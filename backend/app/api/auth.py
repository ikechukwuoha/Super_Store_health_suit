import re
import uuid
import hashlib
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.authorization import authorize, create_default_roles
from app.core.config import settings
from app.core.platform_roles import PLATFORM_ROLE_PREFIX, is_trusted_platform_role
from app.core.security import (
    CurrentActor,
    actor_is_platform_super_admin,
    assert_branch_access,
    assert_user_administration_access,
    current_actor,
    hash_password,
    load_active_actor,
    workspace_uses_hub,
    verify_password,
)
from app.db.session import get_db
from app.models.audit import AuditEvent
from app.services.audit_presentation import describe_audit_events
from app.models.licensing import AdminSystemLicense, LicensePlan, TenantModuleLicense
from app.models.organization import Branch, Employee, Tenant, TenantSettings
from app.models.rbac import Role
from app.models.sales import CashPoint, CashSession
from app.models.security import AuthEvent, AuthSession
from app.models.user import TenantMembership, User
from app.schemas.auth import (
    CompanyCreate,
    EmailVerificationConfirm,
    LoginRequest,
    MembershipUpdate,
    PasswordChange,
    PasswordResetConfirm,
    PasswordResetRequest,
    PermissionCreate,
    RoleCreate,
    RolePermissionUpdate,
    SecurityTokenResponse,
    SignupRequest,
    StaffInvite,
    TokenResponse,
)
from app.schemas.mfa import MfaCode, MfaManagementCode, MfaSetupResponse
from app.services.audit import audit
from app.services.auth import (
    authenticate_user,
    get_active_membership,
    issue_authenticated_session,
    list_sessions,
    revoke_session,
    rotate_authenticated_session,
)
from app.services.auth import change_password as change_password_service
from app.services.employee import create_employee
from app.services.mfa import generate_secret, otpauth_uri, verify_totp, verify_totp_replay_safe
from app.services.mfa_crypto import decrypt_mfa_secret, encrypt_mfa_secret
from app.services.rbac import create_permission as create_permission_service
from app.services.rbac import create_role as create_role_service
from app.services.rbac import get_authorization_context, get_role_permissions
from app.services.rbac import list_permissions as list_permissions_service
from app.services.rbac import list_roles as list_roles_service
from app.services.rbac import replace_role_permissions as replace_role_permissions_service
from app.services.security import (
    consume_security_token,
    issue_security_token,
    queue_security_email,
    reset_password,
    verify_email,
)

router = APIRouter(prefix="/auth", tags=["auth"])


def slugify(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-") or "tenant"


@router.post("/signup", response_model=TokenResponse)
async def signup(data: SignupRequest, response: Response, db: AsyncSession = Depends(get_db)):
    email = str(data.email).lower()
    if await db.scalar(select(User).where(User.email == email)):
        raise HTTPException(409, "email is already registered")
    slug = data.tenant_slug or slugify(data.tenant_name)
    if await db.scalar(select(Tenant).where(Tenant.slug == slug)):
        raise HTTPException(409, "tenant slug is already in use")
    tenant = Tenant(name=data.tenant_name, slug=slug, currency="NGN")
    db.add(tenant)
    await db.flush()
    user = User(email=email, full_name=data.full_name, password_hash=hash_password(data.password))
    db.add(user)
    await db.flush()
    membership = TenantMembership(tenant_id=tenant.id, user_id=user.id, role="owner", branch_ids=[])
    db.add(membership)
    db.add(
        TenantSettings(
            tenant_id=tenant.id,
            brand_name=tenant.name,
            enabled_modules=["store", "inventory", "stock", "accounting"],
        )
    )
    await audit(
        db,
        tenant.id,
        "tenant.created",
        "tenant",
        str(tenant.id),
        {"name": tenant.name, "slug": tenant.slug},
        None,
    )
    await db.commit()
    roles = await create_default_roles(db, tenant.id)
    membership.role_id = roles["owner"].id
    employee = await create_employee(
        db,
        tenant.id,
        {
            "name": user.full_name,
            "email": user.email,
            "role": "owner",
            "employment_status": "active",
        },
        None,
    )
    employee.user_id = user.id
    await db.commit()
    tokens = await issue_authenticated_session(db, membership, user.id, data.device_id)
    await db.commit()
    _set_refresh_cookie(response, tokens["refresh_token"])
    return {"access_token": tokens["access_token"], "token_type": tokens["token_type"],
            "password_change_required": False, "tenant_public_id": str(tenant.public_id)}


@router.post("/companies")
async def create_company(
    data: CompanyCreate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    if actor.role not in {"owner", "admin"}:
        raise HTTPException(403, "only a company owner or administrator can create companies")
    now = datetime.now(timezone.utc)
    license_record = await db.scalar(
        select(AdminSystemLicense).where(
            AdminSystemLicense.user_id == actor.user_id,
            AdminSystemLicense.active.is_(True),
            AdminSystemLicense.expires_at > now,
        )
    )
    if not license_record:
        raise HTTPException(403, "an active annual system license is required to create a company")
    owned = await db.scalar(
        select(func.count())
        .select_from(TenantMembership)
        .where(
            TenantMembership.user_id == actor.user_id,
            TenantMembership.role == "owner",
            TenantMembership.active.is_(True),
        )
    )
    if int(owned or 0) >= license_record.company_limit:
        raise HTTPException(403, "company limit reached for this system license")
    slug = data.slug or slugify(data.name)
    if await db.scalar(select(Tenant).where(Tenant.slug == slug)):
        raise HTTPException(409, "tenant slug is already in use")
    source_tenant = await db.get(Tenant, actor.tenant_id)
    plan = (
        await db.get(LicensePlan, source_tenant.license_plan_id)
        if source_tenant and source_tenant.license_plan_id
        else None
    )
    if (
        not plan
        or not source_tenant
        or not source_tenant.license_plan_expires_at
        or source_tenant.license_plan_expires_at <= now
    ):
        raise HTTPException(
            403,
            "the current company needs an active pricing plan before another company can "
            "be created",
        )
    tenant = Tenant(
        name=data.name,
        slug=slug,
        currency=data.currency.upper(),
        licensed_modules=list(plan.modules or []),
        license_plan_id=plan.id,
        license_plan_expires_at=source_tenant.license_plan_expires_at,
        cash_point_limit=plan.cash_point_limit,
    )
    db.add(tenant)
    await db.flush()
    for module in plan.modules or []:
        db.add(
            TenantModuleLicense(
                tenant_id=tenant.id, module=module, expires_at=source_tenant.license_plan_expires_at
            )
        )
    roles = await create_default_roles(db, tenant.id)
    db.add(
        TenantMembership(
            tenant_id=tenant.id,
            user_id=actor.user_id,
            role="owner",
            role_id=roles["owner"].id,
            branch_ids=[],
        )
    )
    db.add(
        TenantSettings(
            tenant_id=tenant.id,
            brand_name=tenant.name,
            enabled_modules=["store", "inventory", "stock", "accounting"],
        )
    )
    await audit(
        db,
        tenant.id,
        "tenant.created",
        "tenant",
        str(tenant.id),
        {
            "name": tenant.name,
            "owner_id": str(actor.user_id),
            "license_plan_id": str(plan.id),
            "cash_point_limit": plan.cash_point_limit,
        },
        str(actor.user_id),
    )
    owner_user = await db.get(User, actor.user_id)
    if owner_user:
        employee = await create_employee(
            db,
            tenant.id,
            {
                "name": owner_user.full_name,
                "email": owner_user.email,
                "role": "owner",
                "employment_status": "active",
            },
            str(actor.user_id),
        )
        employee.user_id = actor.user_id
    await db.commit()
    return {
        "id": str(tenant.id),
        "public_id": str(tenant.public_id),
        "name": tenant.name,
        "slug": tenant.slug,
        "company_limit": license_record.company_limit,
        "expires_at": license_record.expires_at.isoformat(),
    }


@router.get("/companies/license")
async def company_license(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    record = await db.scalar(
        select(AdminSystemLicense).where(
            AdminSystemLicense.user_id == actor.user_id,
            AdminSystemLicense.active.is_(True),
            AdminSystemLicense.expires_at > datetime.now(timezone.utc),
        )
    )
    owned = await db.scalar(
        select(func.count())
        .select_from(TenantMembership)
        .where(
            TenantMembership.user_id == actor.user_id,
            TenantMembership.role == "owner",
            TenantMembership.active.is_(True),
        )
    )
    return {
        "active": bool(record),
        "company_limit": record.company_limit if record else 0,
        "used_companies": int(owned or 0),
        "expires_at": record.expires_at.isoformat() if record else None,
    }


def _set_refresh_cookie(response: Response, token: str) -> None:
    secure = settings.refresh_cookie_secure
    if secure is None:
        secure = settings.environment == "production"
    response.set_cookie("superstore_refresh", token, httponly=True, secure=secure,
                        samesite=settings.refresh_cookie_samesite,
                        max_age=settings.refresh_token_days * 86400, path=settings.refresh_cookie_path)


@router.post("/logout")
async def logout(request: Request, response: Response, db: AsyncSession = Depends(get_db)):
    # Signing out must invalidate the server-side session, not just drop the
    # cookie: a stolen refresh token would otherwise stay usable for the full
    # refresh-token lifetime. Best-effort — an invalid/absent cookie still
    # yields a normal signed-out response.
    refresh_token = request.cookies.get("superstore_refresh")
    if refresh_token:
        try:
            token_hash = hashlib.sha256(refresh_token.encode()).hexdigest()
            session = await db.scalar(select(AuthSession).where(
                AuthSession.refresh_token_hash == token_hash,
                AuthSession.revoked_at.is_(None),
            ))
            if session:
                session.revoked_at = datetime.now(timezone.utc)
                await db.commit()
        except (ValueError, TypeError):
            pass
    secure = settings.refresh_cookie_secure
    if secure is None:
        secure = settings.environment == "production"
    response.delete_cookie("superstore_refresh", path=settings.refresh_cookie_path, secure=secure,
                           samesite=settings.refresh_cookie_samesite)
    return {"status": "signed_out"}


@router.post("/login", response_model=TokenResponse)
async def login(data: LoginRequest, response: Response, db: AsyncSession = Depends(get_db)):
    user, membership = await authenticate_user(
        db, data.tenant_public_id, str(data.email), data.password, data.otp,
        platform_console=data.platform_console,
    )
    tenant = await db.get(Tenant, membership.tenant_id)
    # Managers may inspect replicated reports on the server. Business writes
    # remain confined to the Hub by current_actor on every mutation endpoint.
    if (not settings.edge_mode and tenant and await workspace_uses_hub(db, tenant)
            and not await actor_is_platform_super_admin(db, membership)):
        await load_active_actor(db, user.id, tenant.id, allow_cloud_read=True,
                                allow_password_change=True)
    tokens = await issue_authenticated_session(db, membership, user.id)
    await db.commit()
    _set_refresh_cookie(response, tokens["refresh_token"])
    return {"access_token": tokens["access_token"], "token_type": tokens["token_type"],
            "password_change_required": user.password_must_change,
            "tenant_public_id": str(data.tenant_public_id)}


async def _require_mfa_step_up(db: AsyncSession, user: User, password: str | None,
                               code: str | None) -> None:
    """Re-enrolling over or removing an active device must prove both factors.

    A bearer token alone (30-minute theft window) must not let an attacker
    swap the authenticator; require the account password and a fresh,
    non-replayed TOTP from the currently enrolled secret.
    """
    if not password or not verify_password(password, user.password_hash):
        raise HTTPException(403, "password confirmation required to change MFA")
    attributes = dict(user.attributes or {})
    ok, counter = verify_totp_replay_safe(
        decrypt_mfa_secret(user.mfa_secret), code, attributes.get("mfa_last_used_counter"))
    if not ok:
        raise HTTPException(403, "a valid current MFA code is required to change MFA")
    attributes["mfa_last_used_counter"] = counter
    user.attributes = attributes


@router.post("/mfa/setup", response_model=MfaSetupResponse)
async def setup_mfa(
    data: MfaManagementCode | None = None,
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    user = await db.get(User, actor.user_id)
    if not user:
        raise HTTPException(404, "user not found")
    if user.mfa_enabled:
        # Overwriting an active device is a step-up action.
        await _require_mfa_step_up(db, user, data.password if data else None,
                                   data.code if data else None)
    secret = generate_secret()
    user.mfa_secret = encrypt_mfa_secret(secret)
    await db.commit()
    return {
        "secret": secret,
        "otpauth_uri": otpauth_uri(secret, user.email, "Superstore Health Suite"),
        "enabled": user.mfa_enabled,
    }


@router.post("/mfa/enable")
async def enable_mfa(
    data: MfaCode, actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    user = await db.get(User, actor.user_id)
    if not user or not verify_totp(decrypt_mfa_secret(user.mfa_secret), data.code):
        raise HTTPException(400, "invalid MFA code")
    user.mfa_enabled = True
    await db.commit()
    return {"status": "mfa_enabled"}


@router.post("/mfa/disable")
async def disable_mfa(
    data: MfaManagementCode, actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db)
):
    user = await db.get(User, actor.user_id)
    if not user:
        raise HTTPException(400, "invalid MFA code")
    await _require_mfa_step_up(db, user, data.password, data.code)
    user.mfa_enabled = False
    user.mfa_secret = None
    await db.commit()
    return {"status": "mfa_disabled"}


@router.get("/events")
async def auth_events(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    await authorize(db, actor, "audit.read")
    events = (
        await db.scalars(
            select(AuthEvent)
            .where(AuthEvent.tenant_id == actor.tenant_id)
            .order_by(AuthEvent.created_at.desc())
            .limit(500)
        )
    ).all()
    return [
        {
            "id": str(item.id),
            "user_id": str(item.user_id) if item.user_id else None,
            "event_type": item.event_type,
            "success": item.success,
            "reason": item.reason,
            "created_at": item.created_at.isoformat(),
        }
        for item in events
    ]


@router.get("/audit")
async def audit_events(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    await authorize(db, actor, "audit.read")
    events = (
        await db.scalars(
            select(AuditEvent)
            .where(AuditEvent.tenant_id == actor.tenant_id)
            .order_by(AuditEvent.created_at.desc())
            .limit(500)
        )
    ).all()
    actor_ids = {item.actor_id for item in events if item.actor_id}
    actors = {
        user.id: user for user in (await db.scalars(select(User).where(User.id.in_(actor_ids)))).all()
    } if actor_ids else {}
    cash_session_ids: list[uuid.UUID] = []
    for event in events:
        if event.entity_type != "cash_session":
            continue
        try:
            cash_session_ids.append(uuid.UUID(event.entity_id))
        except (TypeError, ValueError):
            continue
    cash_context: dict[uuid.UUID, dict] = {}
    if cash_session_ids:
        rows = await db.execute(select(CashSession, CashPoint, Branch, User).outerjoin(
            CashPoint, CashPoint.id == CashSession.cash_point_id).join(
            Branch, Branch.id == CashSession.branch_id).outerjoin(
            User, User.id == CashSession.operator_id).where(
            CashSession.tenant_id == actor.tenant_id,
            CashSession.id.in_(cash_session_ids),
        ))
        for session, point, branch, operator in rows.all():
            cash_context[session.id] = {
                "session_number": session.session_number,
                "branch_name": branch.name,
                "cash_point_number": point.number if point else None,
                "operator": {
                    "id": str(operator.id), "name": operator.full_name,
                    "email": operator.email, "source": "cash_session_operator",
                } if operator else None,
                "opened_at": session.created_at.isoformat() if session.created_at else None,
                "closed_at": session.closed_at.isoformat() if session.closed_at else None,
                "status": session.status,
                "closure_reason": session.closure_reason,
            }

    descriptions = await describe_audit_events(db, list(events), actors=actors)

    response = []
    for item in events:
        context = None
        if item.entity_type == "cash_session":
            try:
                context = cash_context.get(uuid.UUID(item.entity_id))
            except (TypeError, ValueError):
                context = None
        response.append({
            "id": str(item.id), "action": item.action,
            "entity_type": item.entity_type, "entity_id": item.entity_id,
            "actor_id": str(item.actor_id) if item.actor_id else None,
            "device_id": item.device_id,
            "before": item.before_data, "after": item.after_data,
            "context": context, "reason": item.reason,
            **descriptions[item.id],
        })
    return response


async def revoke_session_chain(db: AsyncSession, user_id: uuid.UUID, session_id: str) -> None:
    """Revoke a rotated session family: the session plus its replaced_by descendants.

    The ``replaced_by`` column points parent -> child, so the walk follows it
    forward. A bound on iterations guards against a corrupted cycle.
    """
    now = datetime.now(timezone.utc)
    current = session_id
    for _ in range(64):  # chain depth guard: 64 rotations is already absurd
        await db.execute(update(AuthSession).where(
            AuthSession.session_id == current,
            AuthSession.revoked_at.is_(None),
        ).values(revoked_at=now))
        child = await db.scalar(select(AuthSession.replaced_by).where(
            AuthSession.session_id == current,
            AuthSession.user_id == user_id,
        ))
        if not child:
            break
        current = child


@router.post("/refresh", response_model=TokenResponse)
async def refresh(request: Request, response: Response, db: AsyncSession = Depends(get_db)):
    # Refresh secrets are cookie-only. Accepting one in JSON would expose it
    # to application code, browser history tooling, and request logging.
    refresh_token = request.cookies.get("superstore_refresh")
    if not refresh_token:
        raise HTTPException(401, "refresh token is required")
    token_hash = hashlib.sha256(refresh_token.encode()).hexdigest()
    session = await db.scalar(
        select(AuthSession).where(
            AuthSession.refresh_token_hash == token_hash,
        )
    )
    if not session:
        raise HTTPException(401, "refresh session is invalid or revoked")
    user_id = session.user_id
    tenant_id = session.tenant_id
    session_id = session.session_id
    user, membership = await get_active_membership(db, user_id, tenant_id)
    if (session.revoked_at is not None
            or session.expires_at.replace(tzinfo=timezone.utc) <= datetime.now(timezone.utc)):
        # A valid signature on an already-rotated session means replay — the
        # legitimate owner rotated past this token, so whoever presents it
        # holds a stale secret. Treat compromise of the chain as the default
        # explanation and revoke every descendant of that session.
        replayed = await db.scalar(
            select(AuthSession).where(AuthSession.session_id == session_id, AuthSession.revoked_at.is_not(None))
        )
        if replayed:
            await revoke_session_chain(db, user_id, session_id)
            db.add(AuthEvent(user_id=user_id, tenant_id=tenant_id,
                             event_type="refresh_token_reuse_detected", success=False,
                             ip_address=request.client.host if request.client else None,
                             reason=f"revoked session {session_id[:12]} replayed"))
            await db.commit()
        raise HTTPException(401, "refresh session is invalid or revoked")
    tokens = await rotate_authenticated_session(db, membership, user.id, session)
    await db.commit()
    _set_refresh_cookie(response, tokens["refresh_token"])
    tenant = await db.get(Tenant, tenant_id)
    return {"access_token": tokens["access_token"], "token_type": tokens["token_type"],
            "password_change_required": user.password_must_change,
            "tenant_public_id": str(tenant.public_id) if tenant else None}


@router.post("/password/forgot", response_model=SecurityTokenResponse)
async def request_password_reset(data: PasswordResetRequest, db: AsyncSession = Depends(get_db)):
    user = await db.scalar(select(User).where(User.email == str(data.email).lower()))
    token = await issue_security_token(db, user, "password_reset") if user and user.active else None
    if user and token:
        await queue_security_email(
            db, user, "password_reset",
            f"{settings.password_reset_url}?token={token}",
        )
    await db.commit()
    # Never disclose whether the email exists. Development can expose the token
    # until an email provider is configured; production returns only the generic status.
    return {
        "status": "if the account exists, reset instructions were queued",
        "dev_token": token if settings.expose_dev_tokens else None,
    }


@router.post("/password/reset")
async def confirm_password_reset(data: PasswordResetConfirm, db: AsyncSession = Depends(get_db)):
    user = await consume_security_token(db, data.token, "password_reset")
    if not user or not user.active:
        raise HTTPException(400, "invalid or expired password reset token")
    await reset_password(db, user, data.new_password)
    db.add(AuthEvent(user_id=user.id, tenant_id=None, event_type="password_reset_completed",
                     success=True, ip_address=None, reason=None))
    await db.commit()
    return {"status": "password_reset"}


@router.post("/email/verification/request", response_model=SecurityTokenResponse)
async def request_email_verification(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    user = await db.get(User, actor.user_id)
    if not user:
        raise HTTPException(404, "user not found")
    token = await issue_security_token(db, user, "email_verification")
    await queue_security_email(
        db, user, "email_verification",
        f"{settings.email_verification_url}?token={token}",
    )
    await db.commit()
    return {
        "status": "verification instructions were queued",
        "dev_token": token if settings.expose_dev_tokens else None,
    }


@router.post("/email/verify")
async def confirm_email_verification(
    data: EmailVerificationConfirm, db: AsyncSession = Depends(get_db)
):
    user = await consume_security_token(db, data.token, "email_verification")
    if not user:
        raise HTTPException(400, "invalid or expired email verification token")
    await verify_email(db, user)
    await db.commit()
    return {"status": "email_verified"}


@router.get("/me")
async def me(actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    user = await db.get(User, actor.user_id)
    return {
        "user_id": str(actor.user_id),
        "tenant_id": str(actor.tenant_id),
        "email": user.email,
        "full_name": user.full_name,
        "role": actor.role,
        "branch_ids": [str(value) for value in actor.branch_ids],
        "attributes": user.attributes or {},
    }


@router.get("/me/authorization")
async def authorization_context(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    """Return menu-safe permission metadata; API authorization remains authoritative."""
    membership = await db.scalar(
        select(TenantMembership).where(
            TenantMembership.user_id == actor.user_id,
            TenantMembership.tenant_id == actor.tenant_id,
            TenantMembership.active.is_(True),
        )
    )
    if not membership:
        raise HTTPException(401, "active tenant membership required")
    context = await get_authorization_context(db, membership)
    tenant = await db.get(Tenant, actor.tenant_id)
    read_only = bool(not settings.edge_mode and tenant and await workspace_uses_hub(db, tenant)
                     and not actor.is_platform_super_admin)
    if read_only:
        readable = {code for code in context["permissions"] if code.endswith(".read")
                    or code in {"reports.cross_branch", "pos.history.company", "pos.sessions.company"}}
        context["permissions"] = sorted(readable)
        context["policies"] = [row for row in context["policies"] if row["permission_code"] in readable]
    return {
        "deployment_read_only": read_only,
        "user_id": str(actor.user_id),
        "tenant_id": str(actor.tenant_id),
        "tenant_public_id": str(tenant.public_id) if tenant else None,
        "role": context["role"],
        "role_id": context["role_id"],
        "is_global_role": context["is_global_role"],
        "branch_ids": context["branch_ids"],
        "attributes": actor.attributes,
        "membership_attributes": context["membership_attributes"],
        "permissions": context["permissions"],
        "denied_permissions": context["denied_permissions"],
        "licensed_modules": context["licensed_modules"],
        "policies": context["policies"],
    }


@router.get("/sessions")
async def sessions(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    records = await list_sessions(db, actor.user_id, actor.tenant_id)
    return [
        {
            "session_id": item.session_id,
            "device_id": item.device_id,
            "created_at": item.created_at.isoformat(),
            "expires_at": item.expires_at.isoformat(),
            "revoked": item.revoked_at is not None,
        }
        for item in records
    ]


@router.post("/sessions/{session_id}/revoke")
async def revoke(
    session_id: str,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    session = await db.scalar(
        select(AuthSession).where(
            AuthSession.session_id == session_id, AuthSession.tenant_id == actor.tenant_id
        )
    )
    if not session:
        raise HTTPException(404, "session not found")
    try:
        await revoke_session(db, session, actor.user_id)
    except PermissionError as error:
        raise HTTPException(403, str(error)) from error
    await db.commit()
    return {"status": "revoked", "session_id": session_id}


@router.get("/memberships")
async def list_memberships(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.read")
    rows = (
        await db.execute(
            select(TenantMembership, User)
            .join(User, User.id == TenantMembership.user_id)
            .where(TenantMembership.tenant_id == actor.tenant_id)
        )
    ).all()
    return [
        {
            "user_id": str(membership.user_id),
            "email": user.email,
            "full_name": user.full_name,
            "active": user.active,
            "role": membership.role,
            "role_id": str(membership.role_id) if membership.role_id else None,
            "branch_ids": membership.branch_ids or [],
            "attributes": user.attributes or {},
            "membership_attributes": membership.attributes or {},
            "password_must_change": user.password_must_change,
        }
        for membership, user in rows
    ]


@router.post("/memberships/invite")
async def invite_staff(
    data: StaffInvite,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    for branch_id in data.branch_ids:
        try:
            assert_branch_access(actor, uuid.UUID(branch_id))
        except ValueError as error:
            raise HTTPException(422, "invalid branch scope") from error
    if data.branch_ids:
        available_branch_ids = set(
            (
                await db.scalars(
                    select(Branch.id).where(
                        Branch.tenant_id == actor.tenant_id,
                        Branch.active.is_(True),
                        Branch.id.in_([uuid.UUID(branch_id) for branch_id in data.branch_ids]),
                    )
                )
            ).all()
        )
        if available_branch_ids != {uuid.UUID(branch_id) for branch_id in data.branch_ids}:
            raise HTTPException(422, "one or more selected branches are not available")
    email = str(data.email).lower()
    user = await db.scalar(select(User).where(User.email == email))
    if user:
        if await db.scalar(
            select(TenantMembership).where(
                TenantMembership.tenant_id == actor.tenant_id, TenantMembership.user_id == user.id
            )
        ):
            raise HTTPException(409, "user is already a tenant member")
    else:
        user = User(
            email=email,
            full_name=data.full_name,
            password_hash=hash_password(data.temporary_password),
            attributes=data.user_attributes,
            password_must_change=True,
        )
        db.add(user)
        await db.flush()
    role = None
    if data.role_id:
        role = await db.get(Role, uuid.UUID(data.role_id))
        if not role or role.tenant_id not in {None, actor.tenant_id}:
            raise HTTPException(404, "role not found")
    else:
        role = await db.scalar(
            select(Role).where(Role.tenant_id == actor.tenant_id, Role.name == data.role)
        )
        if not role:
            role = await db.scalar(
                select(Role).where(Role.tenant_id.is_(None), Role.name == data.role)
            )
    if not role:
        raise HTTPException(404, "role not found")
    if role.is_global and role.name.startswith("platform_"):
        raise HTTPException(403, "platform roles cannot be assigned to tenant staff")
    membership = TenantMembership(
        tenant_id=actor.tenant_id,
        user_id=user.id,
        role=role.name,
        role_id=role.id,
        branch_ids=data.branch_ids,
        attributes=data.membership_attributes,
    )
    db.add(membership)
    await db.flush()
    employee = await db.scalar(
        select(Employee).where(Employee.tenant_id == actor.tenant_id, Employee.email == email)
    )
    if employee:
        if employee.user_id and employee.user_id != user.id:
            raise HTTPException(409, "employee record is linked to a different user account")
        if not employee.active:
            raise HTTPException(409, "reactivate the employee before granting system access")
        employee.user_id = user.id
    else:
        employee = await create_employee(
            db,
            actor.tenant_id,
            {
                "name": data.full_name,
                "email": email,
                "role": role.name,
                "employment_status": "active",
            },
            str(actor.user_id),
        )
        employee.user_id = user.id
    await audit(
        db,
        actor.tenant_id,
        "membership.created",
        "tenant_membership",
        str(membership.id),
        {
            "employee_id": str(employee.id),
            "user_id": str(user.id),
            "role": role.name,
            "branch_ids": data.branch_ids,
        },
        None,
    )
    await db.commit()
    return {
        "user_id": str(user.id),
        "email": user.email,
        "role": role.name,
        "temporary_password_must_change": True,
    }


@router.post("/password")
async def change_password(
    data: PasswordChange,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    user = await db.get(User, actor.user_id)
    if not user or (
        data.current_password and not verify_password(data.current_password, user.password_hash)
    ):
        raise HTTPException(400, "current password is incorrect")
    if not data.current_password and not user.password_must_change:
        raise HTTPException(400, "current password is required")
    await change_password_service(db, user, data.new_password)
    await audit(db, actor.tenant_id, "user.password_changed", "user", str(user.id), None, None)
    await db.commit()
    return {"status": "password_changed"}


@router.put("/memberships/{user_id}")
async def update_membership(
    user_id: uuid.UUID,
    data: MembershipUpdate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "users.manage")
    membership = await db.scalar(
        select(TenantMembership).where(
            TenantMembership.user_id == user_id, TenantMembership.tenant_id == actor.tenant_id
        )
    )
    if not membership:
        raise HTTPException(404, "membership not found")
    role = None
    if data.role_id:
        role = await db.get(Role, uuid.UUID(data.role_id))
        if not role or (role.tenant_id not in {None, actor.tenant_id}):
            raise HTTPException(404, "role not found")
    else:
        role = await db.scalar(
            select(Role).where(Role.tenant_id == actor.tenant_id, Role.name == data.role)
        )
        if not role:
            role = await db.scalar(
                select(Role).where(Role.tenant_id.is_(None), Role.name == data.role)
            )
    if (
        role
        and role.name.startswith("platform_")
        and not (actor.is_platform_super_admin and is_trusted_platform_role(role))
    ):
        # Platform-named roles are reserved. Granting the true global platform
        # role requires platform privilege on the *grantor's* side; a
        # tenant-local role wearing a platform name (is_global=False) can no
        # longer slip through the old is_global-only check.
        raise HTTPException(403, "only platform administrators can assign platform roles")
    if (data.role == "owner" or role and role.name == "owner") and actor.role != "owner":
        raise HTTPException(403, "only an owner can grant owner access")
    if "licensed_modules" in data.attributes:
        raise HTTPException(403, "module access is managed by a platform super administrator")
    if not role and data.role.casefold().startswith(PLATFORM_ROLE_PREFIX):
        # No Role row matched the requested name. Storing the raw string would
        # let a name alone occupy a role that name-based checks once trusted.
        raise HTTPException(403, "unknown role")
    membership.role = role.name if role else data.role
    membership.role_id = role.id if role else None
    membership.branch_ids = data.branch_ids
    membership_attributes = dict(data.attributes)
    if "licensed_modules" in (membership.attributes or {}):
        membership_attributes["licensed_modules"] = membership.attributes["licensed_modules"]
    membership.attributes = membership_attributes
    if data.user_attributes is not None:
        member_user = await db.get(User, user_id)
        if member_user:
            member_user.attributes = data.user_attributes
    await audit(
        db,
        actor.tenant_id,
        "membership.updated",
        "tenant_membership",
        str(membership.id),
        {
            "user_id": str(user_id),
            "role": membership.role,
            "branch_ids": data.branch_ids,
        },
        None,
    )
    await db.commit()
    return {
        "user_id": str(user_id),
        "tenant_id": str(actor.tenant_id),
        "role": membership.role,
        "role_id": str(membership.role_id) if membership.role_id else None,
        "branch_ids": membership.branch_ids,
    }


@router.get("/roles")
async def list_roles(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "roles.manage")
    roles = await list_roles_service(db, actor.tenant_id)
    return [
        {
            "id": str(role.id),
            "name": role.name,
            "description": role.description,
            "is_system": role.is_system,
        }
        for role in roles
    ]


@router.get("/permissions")
async def list_permissions(
    actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "roles.manage")
    permissions = await list_permissions_service(db)
    return [{"code": item.code, "description": item.description} for item in permissions]


@router.post("/roles")
async def create_role(
    data: RoleCreate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "roles.manage")
    try:
        role = await create_role_service(
            db,
            actor.tenant_id,
            data.model_dump(),
            allow_global=actor.is_platform_super_admin,
        )
    except PermissionError as error:
        raise HTTPException(403, str(error)) from error
    except ValueError as error:
        status_code = 409 if "already exists" in str(error) else 400
        raise HTTPException(status_code, str(error)) from error
    await audit(
        db,
        actor.tenant_id,
        "role.created",
        "role",
        str(role.id),
        {"name": role.name, "permissions": data.permission_codes},
        None,
    )
    await db.commit()
    return {"id": str(role.id), "name": role.name, "permissions": data.permission_codes}


@router.post("/permissions")
async def create_permission(
    data: PermissionCreate,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    if not actor.is_platform_super_admin:
        raise HTTPException(403, "only platform administrators can create global permissions")
    try:
        permission = await create_permission_service(db, data.model_dump())
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
    await audit(
        db, actor.tenant_id, "permission.created", "permission", data.code, data.model_dump(), None
    )
    await db.commit()
    return {"code": permission.code, "description": permission.description}


@router.put("/roles/{role_id}/permissions")
async def replace_role_permissions(
    role_id: uuid.UUID,
    data: list[RolePermissionUpdate],
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "roles.manage")
    role = await db.get(Role, role_id)
    if not role or (role.tenant_id not in {None, actor.tenant_id}):
        raise HTTPException(404, "role not found")
    if role.is_global and not actor.is_platform_super_admin:
        raise HTTPException(403, "only platform administrators can modify global roles")
    try:
        await replace_role_permissions_service(db, role, [item.model_dump() for item in data])
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    await audit(
        db,
        actor.tenant_id,
        "role.permissions_replaced",
        "role",
        str(role.id),
        {
            "permissions": [item.model_dump() for item in data],
        },
        None,
    )
    await db.commit()
    return {"role_id": str(role.id), "permissions": [item.model_dump() for item in data]}


@router.get("/roles/{role_id}/permissions")
async def get_permissions_for_role(
    role_id: uuid.UUID,
    actor: CurrentActor = Depends(current_actor),
    db: AsyncSession = Depends(get_db),
):
    await assert_user_administration_access(db, actor)
    await authorize(db, actor, "roles.manage")
    role = await db.get(Role, role_id)
    if not role or role.tenant_id not in {None, actor.tenant_id}:
        raise HTTPException(404, "role not found")
    return {
        "role_id": str(role.id),
        "role": role.name,
        "permissions": await get_role_permissions(db, role),
    }


# StoreHub: permission-filtered activity feed. Never return raw audit payloads.
_NOTIFY = {}
def _notify_group(types, permissions, path):
    for name in types.split():
        _NOTIFY[name] = (permissions.split(), path)

_notify_group("purchase_order stock_upload supplier supplier_return", "purchasing.read", "/purchasing")
_notify_group("stock_movement stock_count stock_take stock_import stock_reset inventory_write_off stock_transfer", "inventory.adjust inventory.receive", "/inventory")
_notify_group("product product_catalogue product_category", "catalog.product.read inventory.read", "/inventory?tab=catalogue")
_notify_group("sale held_sale gift_card", "sales.read pos.history.company", "/pos")
_notify_group("sale_return", "sales.refund sales.read", "/returns")
_notify_group("cash_session", "pos.sessions.company", "/terminal-sessions")
_notify_group("cash_point cash_point_set till_device", "pos.cash_points.manage cash_sessions.open", "/pos")
_notify_group("customer", "customers.read", "/contacts")
_notify_group("customer_loyalty_account loyalty_program", "crm.read", "/crm")
_notify_group("promotion", "promotions.read", "/pos")
_notify_group("quote", "quotes.read", "/pos")
_notify_group("account bank_statement budget fiscal_period journal_entry payable receivable", "accounting.read", "/accounting")
_notify_group("tax_rate", "taxes.read", "/accounting")
_notify_group("expense", "expenses.read accounting.read", "/expenses")
_notify_group("employee", "employees.read", "/people")
_notify_group("employee_compensation employee_loan nigerian_payroll_policy payroll_remittance payroll_run", "payroll.read", "/payroll")
_notify_group("permission role tenant_membership user", "users.administer roles.manage", "/security")
_notify_group("license_payment license_plan", "billing.purchase", "/settings/payment")
_notify_group("store_node", "sync.commands.read", "/sync")
_notify_group("branch tenant tenant_settings alert", "tenant.update", "/settings")

def _notify_route(event, own):
    kind, action = event.entity_type, event.action
    perms, path = _NOTIFY.get(kind, (["audit.read"], "/security"))
    if kind in ("stock_upload","purchase_order"):
        if any(x in action for x in ("approved","posted_for_receipt","partially_received")):
            perms = perms + ["purchasing.receive"]
        if any(x in action for x in ("created","submitted","invoice_started","invoice_updated")):
            perms = perms + ["purchasing.approve"]
    if own and kind in ("sale","held_sale","cash_session"):
        perms = perms + ["sales.create" if kind != "cash_session" else "cash_sessions.open"]
        path = "/pos"
    if kind=="stock_transfer": path="/inventory?tab=transfer"
    if kind in ("stock_count","stock_take"): path="/inventory?tab=counts"
    if kind=="inventory_write_off": path="/inventory?tab=writeoffs"
    return perms,path

@router.get("/notifications")
async def storehub_notifications(response: Response, cursor: uuid.UUID | None = None,
        actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    from app.core.authorization import has_permission
    from app.models.purchasing import PurchaseOrder, SupplierReturn
    from app.models.sales import Sale, SaleReturn, HeldSale, Quote
    from app.models.inventory import StockMovement, StockCount, StockTake, InventoryWriteOff, StockTransfer
    from sqlalchemy import tuple_
    response.headers["Cache-Control"]="private, no-store"
    tenant=actor.tenant_id
    query=select(AuditEvent).where(AuditEvent.tenant_id==tenant)
    if cursor:
        anchor=await db.scalar(query.where(AuditEvent.id==cursor))
        if not anchor: raise HTTPException(400,"Unknown activity cursor")
        query=query.where(tuple_(AuditEvent.created_at,AuditEvent.id)<tuple_(anchor.created_at,anchor.id))
    rows=(await db.scalars(query.order_by(AuditEvent.created_at.desc(),AuditEvent.id.desc()).limit(151))).all()
    models={"purchase_order":PurchaseOrder,"stock_upload":PurchaseOrder,"supplier_return":SupplierReturn,
        "sale":Sale,"sale_return":SaleReturn,"held_sale":HeldSale,"quote":Quote,
        "cash_session":CashSession,"cash_point":CashPoint,"stock_movement":StockMovement,
        "stock_count":StockCount,"stock_take":StockTake,"inventory_write_off":InventoryWriteOff,
        "stock_transfer":StockTransfer}
    needed={}
    for event in rows[:150]:
        model=models.get(event.entity_type)
        if model:
            try: needed.setdefault(model,set()).add(uuid.UUID(str(event.entity_id)))
            except ValueError: pass
    records={}
    for model, ids in needed.items():
        if ids:
            for obj in (await db.scalars(select(model).where(model.tenant_id==tenant,model.id.in_(ids)))).all():
                records[model,str(obj.id)]=obj
    allowed={}
    result=[]
    scope={str(x) for x in actor.branch_ids}
    global_types=set("product product_catalogue product_category supplier branch tenant tenant_settings role permission license_payment license_plan loyalty_program tax_rate promotion".split())
    for event in rows[:150]:
        kind=event.entity_type
        obj=records.get((models.get(kind),str(event.entity_id)))
        branches=set()
        for field in ("branch_id","source_branch_id","destination_branch_id"):
            value=getattr(obj,field,None)
            if value: branches.add(str(value))
            elif obj is None:
                for data in (event.after_data,event.before_data):
                    if isinstance(data,dict) and data.get(field): branches.add(str(data[field]))
        if kind=="branch": branches.add(str(event.entity_id))
        if scope:
            if branches and not branches.intersection(scope): continue
            if not branches and kind not in global_types: continue
        branch=next(iter(sorted(branches & scope if scope else branches)),None)
        own=actor.user_id in (event.actor_id,getattr(obj,"operator_id",None),getattr(obj,"sold_by_user_id",None),getattr(obj,"created_by_user_id",None))
        perms,path=_notify_route(event,own)
        for permission in perms:
            key=(permission,branch,kind,event.entity_id,event.action)
            if key not in allowed:
                allowed[key]=await has_permission(db,actor,permission,resource={"branch_id":branch,"entity_type":kind,"entity_id":event.entity_id,"action":event.action})
            if allowed[key]: break
        else: continue
        reference=getattr(obj,"order_number",None) or getattr(obj,"receipt_number",None) or getattr(obj,"session_number",None)
        title=event.action.replace("."," ").replace("_"," ").strip().capitalize()
        result.append({"id":str(event.id),"title":title,"reference":str(reference or ""),
            "time":event.created_at.isoformat(),"path":path})
    return {"scope":str(tenant)+"."+str(actor.user_id),"items":result,
            "next":str(rows[149].id) if len(rows)>150 else None}
