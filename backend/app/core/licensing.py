"""Tenant module definitions, enablement, and add-on licence checks."""

from app.core.operation_time import business_now
import uuid
from datetime import datetime, timezone

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.organization import Tenant, TenantSettings
from app.models.licensing import TenantModuleLicense
from app.models.user import TenantMembership

# These are the operational workspaces.  They remain independently switchable
# so a tenant can, for example, run Accounting while hiding retail Store
# screens, but each workspace must now be covered by a tenant licence.
CORE_MODULES = frozenset({"store", "inventory", "stock", "accounting"})

# Keep this name for the existing billing API and data contracts.  There are
# no unlicensed workspaces: every product module is an entitlement.
CLINICAL_MODULES = frozenset()
ALL_MODULES = CORE_MODULES | CLINICAL_MODULES
LICENSED_MODULES = ALL_MODULES

# Existing workspaces stored these feature names before Store and Stock became
# first-class modules.  Reads remain backwards compatible and writes can use
# the canonical values.
LEGACY_ENABLED_MODULE_ALIASES = {
    "pos": "store",
    "purchasing": "store",
    "reports": "accounting",
}


def _with_inventory_workspace_pair(modules: set[str]) -> set[str]:
    # Stock and Inventory were consolidated into one workspace (2026-09-12):
    # a licence or enablement of either now grants the merged surface.
    if modules & {"inventory", "stock"}:
        return modules | {"inventory", "stock"}
    return modules


def normalize_enabled_modules(modules: list[str]) -> list[str]:
    normalized: set[str] = set()
    for raw in modules:
        value = raw.strip().lower()
        value = LEGACY_ENABLED_MODULE_ALIASES.get(value, value)
        if value in ALL_MODULES:
            normalized.add(value)
            # Stock controls were historically part of the Inventory feature.
            if value == "inventory":
                normalized.add("stock")
    return sorted(_with_inventory_workspace_pair(normalized))


def normalize_licensed_modules(modules: list[str]) -> list[str]:
    normalized = sorted({module.strip().lower() for module in modules})
    invalid = sorted(set(normalized) - LICENSED_MODULES)
    if invalid:
        raise ValueError(f"unsupported licensed module(s): {', '.join(invalid)}")
    return normalized


def filter_licensed_modules(modules: list[str]) -> list[str]:
    """Drop module names this build no longer knows (e.g. removed modules).

    Tenant rows written before a module removal keep the stale names forever;
    reading entitlements must tolerate them, never lock the tenant out.
    """
    return sorted({module.strip().lower() for module in modules if module.strip().lower() in LICENSED_MODULES})


async def get_licensed_modules(db: AsyncSession, tenant_id: uuid.UUID) -> list[str]:
    now = business_now()
    records = (await db.scalars(select(TenantModuleLicense).where(
        TenantModuleLicense.tenant_id == tenant_id))).all()

    def _not_expired(expires_at: datetime) -> bool:
        # SQLite storage round-trips naive datetimes; interpret naive as UTC
        # so expiry comparisons hold regardless of storage engine.
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        return expires_at > now

    rows = [record for record in records if record.active and _not_expired(record.expires_at)]
    if rows:
        # License rows written before a module removal keep the stale names;
        # tolerate them instead of locking the tenant out entirely.
        return sorted(_with_inventory_workspace_pair(
            set(filter_licensed_modules([row.module for row in rows]))))
    # Only pre-annual-license tenants have no entitlement records. Once a
    # record exists, an expired or revoked entitlement must stay unavailable.
    if records:
        return []
    tenant = await db.get(Tenant, tenant_id)
    return filter_licensed_modules(tenant.licensed_modules or []) if tenant else []


def membership_modules(tenant_modules: list[str], membership: TenantMembership | None,
                       is_platform_super_admin: bool = False) -> list[str]:
    if is_platform_super_admin:
        return sorted(ALL_MODULES)
    assigned = (membership.attributes or {}).get("licensed_modules") if membership else None
    if assigned is None:
        return tenant_modules
    return sorted(set(tenant_modules) & set(normalize_licensed_modules(assigned)))


async def get_member_modules(db: AsyncSession, tenant_id: uuid.UUID,
                             membership: TenantMembership | None,
                             is_platform_super_admin: bool = False) -> list[str]:
    if is_platform_super_admin:
        return sorted(ALL_MODULES)
    licensed = await get_licensed_modules(db, tenant_id)
    settings = await db.scalar(select(TenantSettings).where(TenantSettings.tenant_id == tenant_id))
    enabled = set(normalize_enabled_modules(settings.enabled_modules or [])) if settings else set()
    # A workspace is available only when the tenant has licensed it, enabled
    # it in settings, and (where applicable) assigned it to the user.
    return membership_modules(sorted(set(licensed) & enabled), membership, is_platform_super_admin)


async def require_module_access(db: AsyncSession, tenant_id: uuid.UUID, module: str,
                                membership: TenantMembership | None,
                                is_platform_super_admin: bool = False) -> None:
    if module not in ALL_MODULES:
        return
    if module not in await get_member_modules(db, tenant_id, membership, is_platform_super_admin):
        raise HTTPException(403, f"{module} module is not enabled for this user or company")
