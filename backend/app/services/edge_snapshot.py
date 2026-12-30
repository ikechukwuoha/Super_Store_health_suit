"""Branch-scoped operational history for a newly provisioned Hub."""
import uuid
from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import and_, insert, or_, select, update

from app.models.base import Base
from app.models.user import TenantMembership, User
from app.services.edge_operations import column_value

_EXCLUDED = {
    "license_plans", "permissions", "roles", "role_permissions", "membership_permissions",
    "users", "tenant_memberships", "tenants", "tenant_settings", "tenant_module_licenses",
    "admin_system_licenses", "license_payments", "auth_sessions", "auth_events",
    "security_tokens", "security_email_deliveries", "audit_events", "alert_deliveries",
    "local_replication_state", "local_replication_outbox", "store_nodes", "store_node_releases",
    "store_node_backups", "edge_replication_checkpoints", "edge_replication_inbox", "edge_replication_outbox",
    "sync_commands", "sync_devices", "sync_conflicts", "sync_outbox", "sync_outbox_positions",
}
_REFRESHABLE = {"customers", "product_categories", "tax_rates", "loyalty_programs", "promotions"}


def serial(value):
    if isinstance(value, (uuid.UUID, Decimal)):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


async def operational_snapshot(db, tenant_id, branch_ids):
    branches = {uuid.UUID(str(value)) for value in branch_ids}
    users = set((await db.scalars(select(TenantMembership.user_id).where(
        TenantMembership.tenant_id == tenant_id, ~TenantMembership.role.startswith("platform_")))).all())
    available = {"tenants": {tenant_id}, "branches": branches}
    tables = {}
    actor_ids = set()
    for table in Base.metadata.sorted_tables:
        if table.name in _EXCLUDED:
            continue
        statement = select(table)
        if "tenant_id" in table.c:
            statement = statement.where(table.c.tenant_id == tenant_id)
        if table.name == "branches":
            statement = statement.where(table.c.id.in_(branches))
        if "branch_id" in table.c:
            statement = statement.where(or_(table.c.branch_id.in_(branches), table.c.branch_id.is_(None)))
        for foreign in table.foreign_keys:
            parent = foreign.column.table.name
            if parent == table.name or parent not in available:
                continue
            column = foreign.parent
            statement = statement.where(or_(column.in_(available[parent]), column.is_(None)))
        # A child table must be tied to a selected parent. Never export another
        # tenant's unscoped child rows simply because a filter was missing.
        if "tenant_id" not in table.c and not any(f.column.table.name in available for f in table.foreign_keys):
            continue
        rows = [dict(row) for row in (await db.execute(statement)).mappings()]
        available[table.name] = {row["id"] for row in rows}
        for row in rows:
            for foreign in table.foreign_keys:
                if foreign.column.table.name == "users" and row.get(foreign.parent.key):
                    actor_ids.add(row[foreign.parent.key])
                if foreign.column.table.name == table.name and row.get(foreign.parent.key) not in available[table.name]:
                    if foreign.parent.nullable:
                        row[foreign.parent.key] = None
            for key, value in row.items():
                row[key] = serial(value)
        tables[table.name] = rows
    historical_users = (await db.scalars(select(User).where(User.id.in_(actor_ids - users)))).all()
    return {"schema_version": 1, "tables": tables,
            "historical_actors": [{"id": str(row.id), "email": row.email, "full_name": row.full_name}
                                  for row in historical_users]}


def _parents_first(table, rows):
    by_id = {row["id"]: row for row in rows}
    done, active, result = set(), set(), []
    def visit(row):
        identity = row["id"]
        if identity in done:
            return
        if identity in active:
            raise ValueError("cyclic operational snapshot in " + table.name)
        active.add(identity)
        for foreign in table.foreign_keys:
            if foreign.column.table.name == table.name:
                parent = row.get(foreign.parent.key)
                if parent in by_id:
                    visit(by_id[parent])
        active.remove(identity)
        done.add(identity)
        result.append(row)
    for row in rows:
        visit(row)
    return result


async def apply_operational_snapshot(db, tenant_id, snapshot, *, refresh=False):
    tables = snapshot.get("tables", {})
    for actor in snapshot.get("historical_actors", []):
        actor_id = uuid.UUID(actor["id"])
        if await db.get(User, actor_id) is None:
            from app.core.security import hash_password
            import secrets
            # Preserve historical attribution without copying another tenant's
            # login credentials or granting this historical actor a membership.
            db.add(User(id=actor_id, email=actor["email"], full_name=actor["full_name"],
                        password_hash=hash_password(secrets.token_urlsafe(32)), active=False))
    await db.flush()
    allowed = {table.name: table for table in Base.metadata.sorted_tables if table.name not in _EXCLUDED}
    for name in tables:
        if name not in allowed:
            raise ValueError("snapshot contains a protected or unknown table")
    for table in Base.metadata.sorted_tables:
        if table.name not in tables or refresh and table.name not in _REFRESHABLE:
            continue
        self_columns = [foreign.parent for foreign in table.foreign_keys
                        if foreign.column.table.name == table.name]
        nullable_self = all(column.nullable for column in self_columns)
        rows = tables[table.name] if nullable_self else _parents_first(table, tables[table.name])
        deferred = []
        for raw in rows:
            if set(raw) - set(table.c.keys()):
                raise ValueError("snapshot has unknown columns in " + table.name)
            values = {name: column_value(table.c[name], value) for name, value in raw.items()}
            if nullable_self and self_columns:
                links = {column.key: values[column.key] for column in self_columns
                         if values.get(column.key) is not None}
                if links:
                    deferred.append((values["id"], links))
                    values.update({name: None for name in links})
            if "tenant_id" in values and values["tenant_id"] != tenant_id:
                raise ValueError("snapshot row belongs to another tenant")
            exists = await db.scalar(select(table.c.id).where(table.c.id == values["id"]))
            if exists:
                if "tenant_id" in table.c:
                    owner = await db.scalar(select(table.c.tenant_id).where(table.c.id == exists))
                    if owner != tenant_id:
                        raise ValueError("snapshot cannot overwrite another tenant's row")
                await db.execute(update(table).where(table.c.id == exists).values(**values))
            else:
                await db.execute(insert(table).values(**values))
        for identity, links in deferred:
            await db.execute(update(table).where(table.c.id == identity).values(**links))

