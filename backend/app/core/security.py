import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import jwt
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jwt import InvalidTokenError
from passlib.context import CryptContext
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.platform_roles import trusted_platform_role
from app.core.request_context import set_audit_actor
from app.db.session import get_db
from app.models.organization import Employee, Tenant
from app.models.security import AuthSession
from app.models.user import TenantMembership, User

password_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
bearer = HTTPBearer(auto_error=False)


@dataclass
class CurrentActor:
    user_id: uuid.UUID
    tenant_id: uuid.UUID
    role: str
    branch_ids: set[uuid.UUID]
    attributes: dict
    membership_attributes: dict
    # Derived only from the membership's seeded global Role row.
    platform_role: str | None = None
    is_platform_super_admin: bool = False
    is_platform_administrator: bool = False


async def actor_is_platform_super_admin(
    db: AsyncSession, membership: TenantMembership | None,
) -> bool:
    return await trusted_platform_role(db, membership) == "platform_super_admin"


def is_tenant_platform_administrator(actor: CurrentActor) -> bool:
    """Whether an actor has full administrative control of their current tenant.

    ``platform_admin`` is deliberately scoped by its TenantMembership.  Only
    ``platform_super_admin`` may materialise a session in another tenant.

    Both roles must be seeded global roles resolved during authentication.
    """
    return actor.is_platform_administrator


def hash_password(password: str) -> str:
    return password_context.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    return password_context.verify(password, password_hash)


def issue_token(user_id: uuid.UUID, tenant_id: uuid.UUID, role: str,
                branch_ids: list[str], token_type: str, lifetime: timedelta,
                session_id: str | None = None) -> str:
    now = datetime.now(timezone.utc)
    claims = {"iss": settings.jwt_issuer, "aud": settings.jwt_audience,
              "sub": str(user_id), "tenant_id": str(tenant_id), "role": role,
                      "branch_ids": branch_ids, "type": token_type, "iat": now,
                      "exp": now + lifetime}
    if session_id:
        claims["sid"] = session_id
    return jwt.encode(claims, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def issue_token_pair(membership: TenantMembership, user_id: uuid.UUID,
                     session_id: str | None = None, refresh_token: str | None = None) -> dict[str, str]:
    access = issue_token(user_id, membership.tenant_id, membership.role,
                         membership.branch_ids or [], "access",
                         timedelta(minutes=settings.access_token_minutes), session_id)
    if not refresh_token:
        raise ValueError("an opaque refresh token is required for an authenticated session")
    return {"access_token": access, "refresh_token": refresh_token, "token_type": "bearer"}


async def current_actor(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    db: AsyncSession = Depends(get_db),
) -> CurrentActor:
    if not credentials:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="authentication required")
    try:
        claims = jwt.decode(credentials.credentials, settings.jwt_secret,
                            algorithms=[settings.jwt_algorithm],
                            issuer=settings.jwt_issuer, audience=settings.jwt_audience,
                            options={"require": ["exp", "iat", "iss", "aud", "sub"]})
        if claims.get("type") != "access":
            raise ValueError("not an access token")
        user_id = uuid.UUID(claims["sub"])
        tenant_id = uuid.UUID(claims["tenant_id"])
        session_id = str(claims.get("sid") or "")
    except (InvalidTokenError, KeyError, ValueError, TypeError) as error:
        raise HTTPException(status_code=401, detail="invalid access token") from error
    if session_id:
        # Logout, password resets, and admin revocations all set revoked_at.
        # Without this check a stolen/revoked access token would keep working
        # for up to its full 30-minute TTL.
        session = await db.scalar(select(AuthSession.session_id).where(
            AuthSession.session_id == session_id,
            AuthSession.revoked_at.is_(None),
        ))
        if not session:
            raise HTTPException(status_code=401, detail="session revoked")
    actor = await load_active_actor(
        db, user_id, tenant_id,
        allow_password_change=request.url.path == "/api/v1/auth/password",
        allow_cloud_read=request.method in {"GET", "HEAD", "OPTIONS"},
    )
    set_audit_actor(user_id)
    return actor


async def workspace_uses_hub(db: AsyncSession, tenant: Tenant) -> bool:
    if tenant.operating_mode == "offline":
        return True
    from app.models.edge import StoreNode
    return bool(await db.scalar(select(StoreNode.id).where(
        StoreNode.tenant_id == tenant.id, StoreNode.active.is_(True)).limit(1)))


async def load_active_actor(
    db: AsyncSession, user_id: uuid.UUID, tenant_id: uuid.UUID, *,
    allow_password_change: bool = False, allow_cloud_read: bool = False,
) -> CurrentActor:
    """Reload current identity and scope for both HTTP requests and queued work."""
    user = await db.get(User, user_id, populate_existing=True)
    membership = await db.scalar(select(TenantMembership).where(
        TenantMembership.user_id == user_id, TenantMembership.tenant_id == tenant_id,
        TenantMembership.active.is_(True)).execution_options(populate_existing=True))
    tenant = await db.get(Tenant, tenant_id, populate_existing=True)
    if not user or not user.active or not tenant or not membership:
        raise HTTPException(status_code=401, detail="inactive user or membership")
    platform_role = await trusted_platform_role(db, membership)
    platform_privilege = platform_role == "platform_super_admin"
    if not tenant.active and not platform_privilege:
        raise HTTPException(status_code=401, detail="inactive user or membership")
    # An offline-only company is served from its enrolled store-local API.
    # The cloud continues to receive edge replication and permits platform
    # super-admin support, but ordinary tenant sessions must not accidentally
    # bypass the selected local deployment by using the cloud URL directly.
    hub_owned = not settings.edge_mode and not platform_privilege and await workspace_uses_hub(db, tenant)
    if hub_owned and not allow_cloud_read:
        raise HTTPException(status_code=404, detail="workspace is hosted on its local store node")
    if user.password_must_change and not allow_password_change:
        raise HTTPException(status_code=403, detail="password change required")
    primary_branch_id = await db.scalar(
        select(Employee.branch_id).where(
            Employee.tenant_id == tenant_id,
            Employee.user_id == user_id,
        ).limit(1)
    )
    membership_branch_ids = {uuid.UUID(str(item)) for item in (membership.branch_ids or [])}
    effective_branches = {primary_branch_id} if primary_branch_id else membership_branch_ids
    if settings.edge_mode:
        from app.services.local_replication import allowed_local_branches
        enrolled = {uuid.UUID(value) for value in allowed_local_branches()}
        effective_branches = effective_branches & enrolled if effective_branches else enrolled
        if not effective_branches:
            raise HTTPException(403, "user has no assigned branch on this Hub")
    actor = CurrentActor(user_id=user_id, tenant_id=tenant_id, role=membership.role,
                        branch_ids=effective_branches,
                        attributes=user.attributes or {},
                        membership_attributes=membership.attributes or {},
                        platform_role=platform_role,
                        is_platform_super_admin=platform_privilege,
                        is_platform_administrator=platform_role in {
                            "platform_super_admin", "platform_admin",
                        })
    if hub_owned:
        from app.core.authorization import has_permission
        if not await has_permission(db, actor, "reports.read"):
            raise HTTPException(404, "workspace is hosted on its local store node")
    return actor


def require_roles(*roles: str) -> Callable:
    async def dependency(actor: CurrentActor = Depends(current_actor)) -> CurrentActor:
        if actor.role not in roles:
            raise HTTPException(status_code=403, detail="insufficient permissions")
        return actor
    return dependency


async def require_platform_super_admin(
    actor: CurrentActor = Depends(current_actor),
) -> CurrentActor:
    # Identity-based: resolved in current_actor from the membership's role_id
    # against the global Role row. A tenant-local role that merely *shares the
    # name* does not pass, and neither does an arbitrary role string.
    if not actor.is_platform_super_admin:
        # Platform-control-plane routes are intentionally undiscoverable to
        # ordinary tenant users. Authorisation is still enforced here; the
        # outward response simply does not disclose the resource.
        raise HTTPException(status_code=404, detail="not found")
    return actor


def assert_branch_access(actor: CurrentActor, branch_id: uuid.UUID) -> None:
    if actor.branch_ids and branch_id not in actor.branch_ids:
        raise HTTPException(status_code=403, detail="branch access denied")


async def assert_user_administration_access(db: AsyncSession, actor: CurrentActor) -> None:
    """Only actors holding the user-administration capability may manage staff identities.

    Capability-based (role grants live in the RBAC policy tables), so custom
    roles can be granted staff administration without code changes — and no
    built-in role can be "forgotten" the way `owner` once was here.
    """
    # Imported here: authorization.py imports current_actor from this module,
    # so a module-level import would be circular.
    from app.core.authorization import authorize

    await authorize(db, actor, "users.administer")
