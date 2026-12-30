"""Apply the cloud's safe operational reference snapshot to a store-local node."""

import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.authorization import create_default_roles
from app.models.catalog import Product
from app.models.licensing import LicensePlan, TenantModuleLicense
from app.models.inventory import ProductBatch, StockBalance
from app.models.organization import Branch, Tenant, TenantSettings
from app.models.purchasing import Supplier
from app.models.sales import CashPoint
from app.models.user import TenantMembership, User


async def apply_bootstrap(db: AsyncSession, snapshot: dict[str, Any]) -> None:
    """Populate an empty node; never overwrite live store data."""
    tenant_data = snapshot["tenant"]
    tenant_id = uuid.UUID(tenant_data["id"])
    existing = await db.get(Tenant, tenant_id)
    other_tenant = await db.scalar(select(Tenant.id).where(Tenant.id != tenant_id).limit(1))
    if other_tenant:
        raise ValueError("a store node database may contain only its enrolled tenant")
    if existing:
        return
    plan_data = snapshot.get("license_plan")
    if plan_data and await db.get(LicensePlan, uuid.UUID(str(plan_data["id"]))) is None:
        from app.services.edge_operations import column_value
        values = {key: column_value(LicensePlan.__table__.c[key], value) for key, value in plan_data.items()}
        db.add(LicensePlan(**values))
        await db.flush()
    plan_expires = tenant_data.get("license_plan_expires_at")
    tenant = Tenant(id=tenant_id, name=tenant_data["name"], slug=tenant_data["slug"],
                    public_id=uuid.UUID(tenant_data["public_id"]),
                    currency=tenant_data["currency"], active=tenant_data["active"],
                    licensed_modules=tenant_data.get("licensed_modules") or [],
                    cash_point_limit=tenant_data.get("cash_point_limit", 0),
                    license_plan_id=uuid.UUID(tenant_data["license_plan_id"]) if tenant_data.get("license_plan_id") else None,
                    license_plan_expires_at=datetime.fromisoformat(plan_expires) if plan_expires else None)
    db.add(tenant)
    # PostgreSQL enforces foreign keys at insert time and the unit of work
    # does not order unrelated mappers, so each FK boundary is flushed
    # explicitly: tenant first, then everything that references it.
    await db.flush()
    settings_data = snapshot.get("settings") or {}
    db.add(TenantSettings(tenant_id=tenant_id, brand_name=settings_data.get("brand_name") or tenant.name,
                          primary_color=settings_data.get("primary_color", "#2563eb"),
                          secondary_color=settings_data.get("secondary_color", "#0f172a"),
                          timezone=settings_data.get("timezone", "Africa/Lagos"),
                          enabled_modules=settings_data.get("enabled_modules") or [],
                          feature_flags=settings_data.get("feature_flags") or {}))
    for item in snapshot.get("module_licenses", []):
        expires_at = item.get("expires_at")
        db.add(TenantModuleLicense(tenant_id=tenant_id, module=item["module"],
                                   active=item.get("active", True),
                                   expires_at=datetime.fromisoformat(expires_at) if expires_at else None))
    for item in snapshot.get("branches", []):
        db.add(Branch(id=uuid.UUID(item["id"]), tenant_id=tenant_id, name=item["name"],
                      code=item["code"], active=item["active"]))
    await db.flush()
    roles = await create_default_roles(db, tenant_id, commit=False)
    await db.flush()
    for item in snapshot.get("users", []):
        user_id = uuid.UUID(item["id"])
        db.add(User(id=user_id, email=item["email"], full_name=item["full_name"],
                    password_hash=item["password_hash"], attributes=item.get("user_attributes") or {},
                    password_must_change=item.get("password_must_change", False),
                    # MFA secrets are intentionally not copied to a store node.
                    mfa_enabled=False, active=item["active"]))
    await db.flush()
    for item in snapshot.get("users", []):
        user_id = uuid.UUID(item["id"])
        role_name = item["role"]
        db.add(TenantMembership(tenant_id=tenant_id, user_id=user_id, role=role_name,
                                role_id=roles.get(role_name).id if role_name in roles else None,
                                branch_ids=item.get("branch_ids") or [],
                                attributes=item.get("attributes") or {}, active=True))
    for item in snapshot.get("products", []):
        db.add(Product(id=uuid.UUID(item["id"]), tenant_id=tenant_id, sku=item["sku"],
                       barcode=item.get("barcode"), name=item["name"], manufacturer=item.get("manufacturer"),
                       category=item.get("category", "general"),
                       unit=item.get("unit", "unit"), selling_price=Decimal(item["selling_price"]),
                       cost_price=Decimal(item["cost_price"]), reorder_level=item.get("reorder_level", 0),
                       active=item.get("active", True), pos_enabled=item.get("pos_enabled", False)))
    await db.flush()
    for item in snapshot.get("suppliers", []):
        db.add(Supplier(id=uuid.UUID(item["id"]), tenant_id=tenant_id, name=item["name"], code=item["code"],
                        contact_name=item.get("contact_name"), phone=item.get("phone"), email=item.get("email"),
                        payment_terms_days=item.get("payment_terms_days", 0), active=item.get("active", True)))
    for item in snapshot.get("cash_points", []):
        db.add(CashPoint(id=uuid.UUID(item["id"]), tenant_id=tenant_id,
                         branch_id=uuid.UUID(item["branch_id"]), number=item["number"], active=item["active"]))
    for item in snapshot.get("stock_balances", []):
        db.add(StockBalance(id=uuid.UUID(item["id"]) if item.get("id") else uuid.uuid4(), tenant_id=tenant_id, branch_id=uuid.UUID(item["branch_id"]),
                            product_id=uuid.UUID(item["product_id"]), quantity=Decimal(item["quantity"])))
    for item in snapshot.get("product_batches", []):
        db.add(ProductBatch(id=uuid.UUID(item["id"]), tenant_id=tenant_id,
                            branch_id=uuid.UUID(item["branch_id"]), product_id=uuid.UUID(item["product_id"]),
                            batch_number=item["batch_number"],
                            expiry_date=date.fromisoformat(item["expiry_date"]) if item.get("expiry_date") else None,
                            quantity=Decimal(item["quantity"]), unit_cost=Decimal(item["unit_cost"])))
    await db.flush()
    if "access" in snapshot:
        from app.services.edge_access import apply_access_snapshot
        await apply_access_snapshot(db, tenant_id, snapshot["access"])
    if "operations" in snapshot:
        from app.services.edge_snapshot import apply_operational_snapshot
        await apply_operational_snapshot(db, tenant_id, snapshot["operations"])
    from app.models.edge import LocalReplicationState
    state = await db.get(LocalReplicationState, "default")
    if state is None:
        state = LocalReplicationState(key="default")
        db.add(state)
    state.assigned_branch_ids = snapshot.get("assigned_branch_ids") or [item["id"] for item in snapshot.get("branches", [])]
    await db.flush()


async def refresh_reference_data(db: AsyncSession, snapshot: dict[str, Any]) -> None:
    """Upsert cloud-owned reference data without touching local transactions.

    Stock balances, product batches, cash sessions, and sales remain local until
    their individual transactional commands have been sent and acknowledged.
    """
    from app.models.edge import LocalReplicationOutbox
    from app.services.edge_operations import store_write_lease
    await store_write_lease(db, exclusive=True)
    if await db.scalar(select(LocalReplicationOutbox.id).where(
            LocalReplicationOutbox.status != "acknowledged").limit(1)):
        raise ValueError("cloud reference refresh is deferred while local work is unacknowledged")
    tenant_data = snapshot["tenant"]
    tenant_id = uuid.UUID(tenant_data["id"])
    tenant = await db.get(Tenant, tenant_id)
    if not tenant:
        await apply_bootstrap(db, snapshot)
        return
    tenant.name = tenant_data["name"]
    tenant.slug = tenant_data["slug"]
    tenant.public_id = uuid.UUID(tenant_data["public_id"])
    tenant.currency = tenant_data["currency"]
    tenant.active = tenant_data["active"]
    tenant.licensed_modules = tenant_data.get("licensed_modules") or []
    tenant.cash_point_limit = tenant_data.get("cash_point_limit", 0)
    tenant.license_plan_id = uuid.UUID(tenant_data["license_plan_id"]) if tenant_data.get("license_plan_id") else None
    plan_expires = tenant_data.get("license_plan_expires_at")
    tenant.license_plan_expires_at = datetime.fromisoformat(plan_expires) if plan_expires else None

    settings_data = snapshot.get("settings") or {}
    tenant_settings = await db.scalar(select(TenantSettings).where(TenantSettings.tenant_id == tenant_id))
    if not tenant_settings:
        tenant_settings = TenantSettings(tenant_id=tenant_id)
        db.add(tenant_settings)
    tenant_settings.brand_name = settings_data.get("brand_name") or tenant.name
    tenant_settings.primary_color = settings_data.get("primary_color", "#2563eb")
    tenant_settings.secondary_color = settings_data.get("secondary_color", "#0f172a")
    tenant_settings.timezone = settings_data.get("timezone", "Africa/Lagos")
    tenant_settings.enabled_modules = settings_data.get("enabled_modules") or []
    tenant_settings.feature_flags = settings_data.get("feature_flags") or {}
    for item in snapshot.get("module_licenses", []):
        row = await db.scalar(select(TenantModuleLicense).where(
            TenantModuleLicense.tenant_id == tenant_id,
            TenantModuleLicense.module == item["module"]))
        if not row:
            expires_at = item.get("expires_at")
            db.add(TenantModuleLicense(tenant_id=tenant_id, module=item["module"],
                                       active=item.get("active", True),
                                       expires_at=datetime.fromisoformat(expires_at) if expires_at else None))

    for item in snapshot.get("branches", []):
        branch = await db.get(Branch, uuid.UUID(item["id"]))
        if not branch:
            branch = Branch(id=uuid.UUID(item["id"]), tenant_id=tenant_id,
                            name=item["name"], code=item["code"], active=item["active"])
            db.add(branch)
        else:
            branch.name, branch.code, branch.active = item["name"], item["code"], item["active"]

    roles = await create_default_roles(db, tenant_id, commit=False)
    if "access" in snapshot:
        from app.models.rbac import Role
        # Custom roles must exist before assigning refreshed memberships.
        for item in snapshot["access"].get("roles", []):
            role = await db.scalar(select(Role).where(
                Role.tenant_id.is_(None) if item.get("is_global") else Role.tenant_id == tenant_id,
                Role.name == item["name"]))
            if role is None:
                if item["name"].startswith("platform_"):
                    raise ValueError("platform roles cannot be installed as tenant roles")
                role = Role(id=uuid.UUID(item["id"]), tenant_id=None if item.get("is_global") else tenant_id,
                            name=item["name"], is_global=item.get("is_global", False))
                db.add(role)
                await db.flush()
            roles[role.name] = role
    snapshot_user_ids = {uuid.UUID(item["id"]) for item in snapshot.get("users", [])}
    local_memberships = (await db.scalars(select(TenantMembership).where(
        TenantMembership.tenant_id == tenant_id))).all()
    # Explicit inactive memberships are carried in v2 access snapshots.
    # Absence alone may mean this account was created on an older Hub whose
    # user writes were not journaled; never silently disable that local account.
    for item in snapshot.get("users", []):
        user_id = uuid.UUID(item["id"])
        user = await db.get(User, user_id)
        if not user:
            user = User(id=user_id, email=item["email"], full_name=item["full_name"],
                        password_hash=item["password_hash"])
            db.add(user)
        user.email, user.full_name = item["email"], item["full_name"]
        user.password_hash = item["password_hash"]
        user.attributes = item.get("user_attributes") or {}
        user.password_must_change = item.get("password_must_change", False)
        user.active = item["active"]
        membership = await db.scalar(select(TenantMembership).where(
            TenantMembership.tenant_id == tenant_id, TenantMembership.user_id == user_id))
        if not membership:
            membership = TenantMembership(tenant_id=tenant_id, user_id=user_id)
            db.add(membership)
        role_name = item["role"]
        membership.role = role_name
        membership.role_id = roles.get(role_name).id if role_name in roles else None
        membership.branch_ids = item.get("branch_ids") or []
        membership.attributes = item.get("attributes") or {}
        membership.active = True

    for item in snapshot.get("products", []):
        product_id = uuid.UUID(item["id"])
        product = await db.get(Product, product_id)
        if not product:
            product = Product(id=product_id, tenant_id=tenant_id, sku=item["sku"], name=item["name"],
                              selling_price=Decimal(item["selling_price"]),
                              cost_price=Decimal(item["cost_price"]))
            db.add(product)
        product.sku, product.barcode, product.name = item["sku"], item.get("barcode"), item["name"]
        product.manufacturer = item.get("manufacturer")
        product.category, product.unit = item.get("category", "general"), item.get("unit", "unit")
        product.selling_price, product.cost_price = Decimal(item["selling_price"]), Decimal(item["cost_price"])
        product.reorder_level, product.active, product.pos_enabled = (
            item.get("reorder_level", 0), item.get("active", True), item.get("pos_enabled", False))

    for item in snapshot.get("suppliers", []):
        supplier = await db.get(Supplier, uuid.UUID(item["id"]))
        if not supplier:
            supplier = Supplier(id=uuid.UUID(item["id"]), tenant_id=tenant_id,
                                name=item["name"], code=item["code"])
            db.add(supplier)
        supplier.name, supplier.code = item["name"], item["code"]
        supplier.contact_name, supplier.phone, supplier.email = (
            item.get("contact_name"), item.get("phone"), item.get("email"))
        supplier.payment_terms_days = item.get("payment_terms_days", 0)
        supplier.active = item.get("active", True)

    for item in snapshot.get("cash_points", []):
        point = await db.get(CashPoint, uuid.UUID(item["id"]))
        if not point:
            point = CashPoint(id=uuid.UUID(item["id"]), tenant_id=tenant_id,
                              branch_id=uuid.UUID(item["branch_id"]), number=item["number"],
                              active=item["active"])
            db.add(point)
        else:
            point.branch_id, point.number, point.active = (uuid.UUID(item["branch_id"]),
                                                            item["number"], item["active"])

    await db.flush()
    if "access" in snapshot:
        from app.services.edge_access import apply_access_snapshot
        await apply_access_snapshot(db, tenant_id, snapshot["access"])
    if "operations" in snapshot:
        from app.services.edge_snapshot import apply_operational_snapshot
        await apply_operational_snapshot(db, tenant_id, snapshot["operations"], refresh=True)
    from app.models.edge import LocalReplicationState
    state = await db.get(LocalReplicationState, "default")
    if state is not None and snapshot.get("assigned_branch_ids"):
        state.assigned_branch_ids = snapshot["assigned_branch_ids"]
    await db.flush()
