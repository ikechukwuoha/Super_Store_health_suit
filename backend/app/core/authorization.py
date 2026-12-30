from app.core.operation_time import business_now
import fnmatch
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

from fastapi import Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.licensing import require_module_access
from app.core.security import CurrentActor, current_actor
from app.db.session import get_db
from app.models.rbac import MembershipPermission, Permission, Role, RolePermission
from app.models.user import TenantMembership

PERMISSIONS: dict[str, str] = {
    "tenant.read": "Read tenant profile",
    "tenant.update": "Update tenant profile",
    "users.read": "Read users and memberships",
    "catalog.branch.create": "Create branches",
    "catalog.branch.read": "Read branches",
    "catalog.branch.update": "Update branches",
    "catalog.product.create": "Create products",
    "catalog.product.read": "Read products",
    "catalog.product.update": "Update products",
    "catalog.category.read": "Read the product category register",
    "catalog.category.manage": "Manage the product category register",
    "catalog.settings.update": "Update tenant settings",
    "inventory.receive": "Receive inventory",
    "inventory.adjust": "Adjust inventory",
    "inventory.read": "Read inventory",
    "sales.create": "Create sales",
    "sales.read": "Read sales",
    "sales.refund": "Refund sales",
    "accounting.read": "Read accounting records",
    "accounting.post": "Post accounting entries",
    "accounting.manage": "Manage chart of accounts",
    "accounting.period.manage": "Manage fiscal periods",
    "accounting.approve": "Approve journal entries",
    "accounting.payables.manage": "Manage payables",
    "accounting.receivables.manage": "Manage receivables",
    "payroll.read": "Read payroll, staff compensation, and loan records",
    "payroll.manage": "Manage Nigerian payroll policies, compensation, and loan drafts",
    "payroll.run": "Prepare payroll runs",
    "payroll.approve": "Independently approve payroll runs and issue employee loans",
    "payroll.post": "Post approved payroll to the general ledger",
    "payroll.pay": "Pay posted payroll",
    "payroll.remit": "Remit PAYE, pension, NHF, and NSITF liabilities",
    "users.manage": "Manage users and memberships",
    "employees.read": "Read employee records",
    "employees.manage": "Manage employee records",
    "roles.manage": "Manage roles and permissions",
    "audit.read": "Read audit events",
    "sync.commands.read": "Read synchronization commands",
    "sync.conflicts.resolve": "Resolve synchronization conflicts",
    "sync.devices.manage": "Manage synchronization devices",
    "reports.read": "Read operational reports",
    "reports.cross_branch": "Read reports across branch scope",
    "customers.read": "Read customers",
    "customers.manage": "Manage customers",
    "crm.read": "Read customer profiles, CRM activity, and loyalty balances",
    "crm.manage": "Manage customer notes, follow-ups, and loyalty rules",
    "taxes.read": "Read tax rates",
    "taxes.manage": "Manage tax rates",
    "expenses.read": "Read expenses",
    "expenses.manage": "Manage expenses",
    "purchasing.read": "Read purchasing",
    "purchasing.create": "Create purchase orders",
    "purchasing.approve": "Approve purchase orders",
    "purchasing.receive": "Receive purchase orders",
    "purchasing.supplier.manage": "Manage suppliers",
    "cash_sessions.open": "Open cashier sessions",
    "cash_sessions.close": "Close cashier sessions",
    "sales.discount": "Apply discounts",
    "sales.price_override": "Override sale prices",
    "promotions.read": "Read the promotion register",
    "quotes.read": "Read quotes and pro-forma invoices",
    "quotes.manage": "Create and manage quotes",
    "promotions.manage": "Create and edit automatic checkout promotions",
    # Capability codes: management operations previously gated by inline role
    # allowlists. Every new code is automatically granted to owner/admin and
    # platform roles via set(PERMISSIONS); custom roles may be granted them
    # explicitly, and no code may ever be conditionally "forgotten" for one
    # role again â€” that drift class is what these codes eliminate.
    "users.administer": "Administer staff identities, access, and roles",
    "pos.receipts.void": "Void posted receipts",
    "pos.cash_points.manage": "Provision and configure POS cash points",
    "pos.terminal_slots.read": "View the company terminal slot allocation",
    "pos.history.company": "View company-wide receipt history",
    "pos.sessions.company": "View company-wide cash sessions",
    "sales.held.view_all": "View all held sales at a branch",
    "sales.held.manage_all": "Resume or cancel any cashier's held sale",
    "purchasing.locked.read": "Inspect completed, locked purchase orders",
    "purchasing.orders.rollback": "Roll back posted purchase orders",
    "purchasing.invoice.post": "Post supplier invoices",
    "billing.purchase": "Purchase subscription licenses for the company",
}

DEFAULT_ROLE_PERMISSIONS = {
    "owner": set(PERMISSIONS),
    "admin": set(PERMISSIONS),
    "inventory_manager": {"inventory.receive", "inventory.adjust", "inventory.read",
                           "purchasing.read", "purchasing.receive", "catalog.product.create"},
    "accountant": {"accounting.read", "accounting.post", "reports.read", "audit.read", "payroll.read",
                  "payroll.manage", "payroll.run", "payroll.approve", "payroll.post", "payroll.pay",
                  "payroll.remit"},
    "cashier": {
        "catalog.branch.read", "sales.create", "inventory.read", "cash_sessions.open",
        "cash_sessions.close", "promotions.read", "quotes.read",
    },
    "staff": {"inventory.read"},
}


def permission_prefixes(*prefixes: str) -> set[str]:
    return {code for code in PERMISSIONS if any(code.startswith(prefix) for prefix in prefixes)}


# Management capabilities under the purchasing prefix: prefix-based grants
# (store_manager) must not pick these up automatically, because under the
# previous inline role checks they were owner/admin-only.
PURCHASING_MANAGEMENT_CAPABILITIES = {
    "purchasing.locked.read", "purchasing.orders.rollback", "purchasing.invoice.post",
}


GLOBAL_ROLE_PERMISSIONS = {
    "platform_super_admin": set(PERMISSIONS),
    # This role is stored globally so the platform owner can assign the same
    # vetted policy to an administrator of any tenant.  The *membership* is
    # still tied to one tenant, so it never grants cross-platform access and
    # it deliberately does not bypass that tenant's module licences.
    "platform_admin": set(PERMISSIONS),
    "platform_support": {"tenant.read", "users.read", "audit.read", "reports.read"},
    # Management capabilities (purchasing rollback/locked reads, invoice
    # posting) are excluded from operational manager roles: those were
    # owner/admin-only actions under the previous inline role checks, and the
    # prefix grant must not silently widen them.
    "store_manager": permission_prefixes("catalog.", "inventory.", "sales.", "purchasing.",
                                          "cash_sessions.", "customers.", "crm.", "reports.",
                                          "promotions.", "quotes.")
    - PURCHASING_MANAGEMENT_CAPABILITIES | {"accounting.read"},
    "store_cashier": {"catalog.branch.read", "sales.create", "sales.discount", "inventory.read",
                       "cash_sessions.open", "cash_sessions.close", "customers.read",
                       "promotions.read", "quotes.read"},
    "inventory_clerk": {"inventory.read", "inventory.receive", "inventory.adjust",
                         "purchasing.read", "purchasing.receive", "catalog.product.create"},
}


async def seed_permissions(db: AsyncSession, *, commit: bool = True) -> None:
    for code, description in PERMISSIONS.items():
        if not await db.scalar(select(Permission).where(Permission.code == code)):
            db.add(Permission(code=code, description=description))
    if commit:
        await db.commit()
    else:
        await db.flush()


async def create_default_roles(db: AsyncSession, tenant_id: uuid.UUID, *, commit: bool = True) -> dict[str, Role]:
    await seed_permissions(db, commit=False)
    permissions = {item.code: item for item in (await db.scalars(select(Permission))).all()}
    roles: dict[str, Role] = {}
    for name, permission_codes in DEFAULT_ROLE_PERMISSIONS.items():
        role = await db.scalar(select(Role).where(Role.tenant_id == tenant_id, Role.name == name))
        created = role is None
        if created:
            role = Role(tenant_id=tenant_id, name=name, description=f"System {name} role", is_system=True)
            db.add(role)
            await db.flush()
        roles[name] = role
        if not created:
            # A manager may have deliberately restricted a built-in tenant
            # role. Restarting a Hub must not silently restore removed grants.
            continue
        existing = {item.permission_id for item in (await db.scalars(
            select(RolePermission).where(RolePermission.role_id == role.id))).all()}
        for code in permission_codes:
            permission = permissions[code]
            if permission.id not in existing:
                db.add(RolePermission(role_id=role.id, permission_id=permission.id, effect="allow"))
    if commit:
        await db.commit()
    else:
        await db.flush()
    return roles


async def seed_global_roles(db: AsyncSession) -> None:
    await seed_permissions(db)
    permissions = {item.code: item for item in (await db.scalars(select(Permission))).all()}
    for name, permission_codes in GLOBAL_ROLE_PERMISSIONS.items():
        role = await db.scalar(select(Role).where(
            Role.tenant_id.is_(None), Role.name == name,
            Role.is_system.is_(True), Role.is_global.is_(True)))
        if not role:
            role = Role(tenant_id=None, name=name, description=f"Global {name} role",
                        is_system=True, is_global=True)
            db.add(role)
            await db.flush()
        existing = {item.permission_id for item in (await db.scalars(
            select(RolePermission).where(RolePermission.role_id == role.id))).all()}
        for code in permission_codes:
            if code in permissions and permissions[code].id not in existing:
                db.add(RolePermission(role_id=role.id, permission_id=permissions[code].id, effect="allow"))
    await db.commit()


def _lookup(value: Any, field: str) -> Any:
    current = value
    for part in field.split("."):
        if isinstance(current, dict):
            current = current.get(part)
        else:
            current = getattr(current, part, None)
    return current


def condition_matches(condition: dict[str, Any], context: dict[str, Any]) -> bool:
    if not condition:
        return True
    if "all" in condition:
        return all(condition_matches(item, context) for item in condition["all"])
    if "any" in condition:
        return any(condition_matches(item, context) for item in condition["any"])
    field = _lookup(context, condition.get("field", ""))
    op = condition.get("op", "eq")
    expected = condition.get("value")
    if op == "eq":
        return field == expected
    if op == "neq":
        return field != expected
    if op == "in":
        return field in expected
    if op == "not_in":
        return field not in expected
    if op == "contains":
        return expected in field
    if op == "gte":
        return field is not None and field >= expected
    if op == "lte":
        return field is not None and field <= expected
    if op == "gt":
        return field is not None and field > expected
    if op == "lt":
        return field is not None and field < expected
    if op == "matches":
        return isinstance(field, str) and fnmatch.fnmatch(field, expected)
    return False


def permission_assignment_active(expires_at: datetime | None, now: datetime | None = None) -> bool:
    """Return whether a direct user permission has not reached its expiry."""
    if expires_at is None:
        return True
    current_time = now or business_now()
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    return expires_at > current_time


async def has_permission(db: AsyncSession, actor: CurrentActor, permission_code: str,
                         resource: dict[str, Any] | None = None,
                         request: dict[str, Any] | None = None) -> bool:
    """Return whether the actor holds the permission (module- and branch-aware).

    Same policy evaluation as :func:`authorize` (role assignments, direct
    membership overrides, deny-wins, module licensing, branch scope) without
    raising. Used for capability flags embedded in API responses so the UI
    renders affordances from the same source the API enforces.
    """
    try:
        await _evaluate(db, actor, permission_code, resource, request)
        return True
    except HTTPException:
        return False


async def authorize(db: AsyncSession, actor: CurrentActor, permission_code: str,
                    resource: dict[str, Any] | None = None,
                    request: dict[str, Any] | None = None) -> None:
    await _evaluate(db, actor, permission_code, resource, request)


async def _evaluate(db: AsyncSession, actor: CurrentActor, permission_code: str,
                    resource: dict[str, Any] | None = None,
                    request: dict[str, Any] | None = None) -> None:
    membership = await db.scalar(select(TenantMembership).where(
        TenantMembership.tenant_id == actor.tenant_id, TenantMembership.user_id == actor.user_id,
        TenantMembership.active.is_(True)))
    if not membership:
        raise HTTPException(403, "active tenant membership required")
    # Billing stays available to authorized users before they buy or renew a module.
    module = next((name for prefix, name in (
        ("sales.", "store"), ("cash_sessions.", "store"), ("customers.", "store"), ("crm.", "store"),
        ("promotions.", "store"), ("quotes.", "store"),
        ("purchasing.", "store"), ("inventory.", "inventory"),
        ("catalog.product.", "store"),
        ("accounting.", "accounting"), ("expenses.", "accounting"),
        ("payroll.", "accounting"),
        ("pos.", "store"),
    ) if permission_code.startswith(prefix)), None)
    if module:
        # Platform licensing bypass is identity-based (is_platform_super_admin
        # is resolved from the membership's global role_id in current_actor),
        # not name-based â€” a tenant-local role named platform_super_admin has
        # zero grants and must not also bypass module licensing.
        await require_module_access(
            db,
            actor.tenant_id,
            module,
            membership,
            actor.is_platform_super_admin,
        )
    role_id = membership.role_id
    if not role_id:
        role = await db.scalar(select(Role).where(Role.tenant_id == actor.tenant_id,
                                                  Role.name == membership.role))
        if not role:
            role = await db.scalar(select(Role).where(Role.tenant_id.is_(None),
                                                      Role.name == membership.role))
        role_id = role.id if role else None
    permission = await db.scalar(select(Permission).where(Permission.code == permission_code))
    if not permission:
        raise HTTPException(403, f"permission denied: {permission_code}")
    role_assignments = (
        (await db.scalars(select(RolePermission).where(
            RolePermission.role_id == role_id, RolePermission.permission_id == permission.id
        ))).all()
        if role_id
        else []
    )
    user_assignments = (await db.scalars(select(MembershipPermission).where(
        MembershipPermission.membership_id == membership.id,
        MembershipPermission.permission_id == permission.id,
    ))).all()
    assignments = [*role_assignments, *(
        item for item in user_assignments if permission_assignment_active(item.expires_at)
    )]
    context = {"actor": {"user_id": str(actor.user_id), "tenant_id": str(actor.tenant_id),
                          "role": actor.role, "branch_ids": [str(item) for item in actor.branch_ids],
                          "attributes": actor.attributes, "membership_attributes": actor.membership_attributes},
               "resource": resource or {}, "request": request or {}}
    if any(item.effect == "deny" and condition_matches(item.conditions or {}, context)
           for item in assignments):
        raise HTTPException(403, f"permission denied: {permission_code}")
    if not any(item.effect == "allow" and condition_matches(item.conditions or {}, context)
               for item in assignments):
        raise HTTPException(403, f"permission denied: {permission_code}")
    branch_id = (resource or {}).get("branch_id") or (request or {}).get("branch_id")
    if branch_id and actor.branch_ids:
        try:
            in_scope = uuid.UUID(str(branch_id)) in actor.branch_ids
        except (ValueError, TypeError):
            in_scope = False
        if not in_scope:
            raise HTTPException(403, "branch access denied")


def require_permission(permission_code: str) -> Callable:
    async def dependency(actor: CurrentActor = Depends(current_actor),
                         db: AsyncSession = Depends(get_db)) -> CurrentActor:
        await authorize(db, actor, permission_code)
        return actor
    return dependency
