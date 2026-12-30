"""Replay authenticated store operations through their original API endpoints.

Request bodies can contain passwords. Only authenticated encryption of those
bodies is stored in the durable outbox, never the plaintext request.
"""
import base64
import json
import re
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi import FastAPI, HTTPException, Request
from sqlalchemy import Date, DateTime, Numeric, Integer, Boolean, Uuid, inspect, select

from app.core.config import settings


async def store_write_lease(db, *, exclusive=False, tenant_id=None):
    if db.get_bind().dialect.name == "postgresql":
        from sqlalchemy import text
        if tenant_id is None:
            from app.models.organization import Tenant
            tenant_id = await db.scalar(select(Tenant.id).limit(1))
        key = (uuid.UUID(str(tenant_id)).int & 0x7fffffffffffffff) if tenant_id else 173024
        function = "pg_advisory_xact_lock" if exclusive else "pg_advisory_xact_lock_shared"
        await db.execute(text(f"SELECT {function}(:key)"), {"key": key})

_WRITE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
_STORE_PREFIXES = {
    "catalog", "inventory", "purchasing", "pos", "store", "employees",
    "accounting", "payroll", "promotions", "quotes", "gift-cards", "tills",
}
_AUTH_PATH = re.compile(r"^/api/v1/auth/(?:memberships/invite|memberships/[0-9a-f-]+|roles|roles/[0-9a-f-]+/permissions|password)$")
_GENERATED_FIELDS = {"password_hash", "code_hash", "redemption_code_hash", "customer_number", "receipt_number", "session_number", "order_number", "reference", "code", "sku", "device_code", "client_request_id"}


def operation_label(method, path):
    if path == "/api/v1/edge/internal-maintenance":
        return "Scheduled store maintenance"
    if "/pos/sales" in path:
        return "Process refund" if path.endswith("/refund") else "Void sale" if method == "DELETE" else "Record sale"
    rules = [("/auth/memberships/invite", "Create user"), ("/auth/memberships/", "Update user access"),
             ("/auth/password", "Change password"), ("/auth/roles/", "Update role permissions"),
             ("/auth/roles", "Create role"), ("/pos/credit/settle", "Credit repayment"),
             ("/pos/sessions/open", "Open terminal session"), ("/pos/sessions/", "Close terminal session"),
             ("/pos/held-sales", "Update held basket"), ("/pos/customers", "Create customer"),
             ("/pos/returns/", "Void return receipt"), ("/store/customers", "Update customer"),
             ("/catalog/products", "Update product catalogue"), ("/purchasing/", "Update purchasing"),
             ("/inventory/", "Update stock"), ("/accounting/", "Update accounting"),
             ("/payroll/", "Update payroll"), ("/employees", "Update employee"), ("/tills", "Update till device")]
    return next((label for part, label in rules if part in path), "Update store records")


def is_store_mutation(method: str, path: str) -> bool:
    if method.upper() not in _WRITE_METHODS:
        return False
    if _AUTH_PATH.fullmatch(path):
        return True
    parts = path.strip("/").split("/")
    return (len(parts) >= 3 and parts[:2] == ["api", "v1"] and parts[2] in _STORE_PREFIXES
            and path not in {"/api/v1/catalog/tenants", "/api/v1/purchasing/parse-document"})


def column_value(column, value):
    if value is None:
        return None
    if isinstance(column.type, Uuid):
        return uuid.UUID(str(value))
    if isinstance(column.type, DateTime):
        return datetime.fromisoformat(value)
    if isinstance(column.type, Date):
        return date.fromisoformat(value)
    if isinstance(column.type, Numeric):
        return Decimal(str(value))
    return value


async def configure_capture(db, request: Request):
    if not settings.edge_mode:
        return
    if is_store_mutation(request.method, request.url.path):
        await store_write_lease(db, exclusive=request.url.path.startswith(("/api/v1/auth/", "/api/v1/catalog/")))
    from app.models.edge import LocalReplicationState
    from app.services.local_replication import local_branch_scope
    state = await db.get(LocalReplicationState, "default")
    configured = {value.strip() for value in settings.edge_branch_ids.split(",") if value.strip()}
    scoped = set(state.assigned_branch_ids) if state and state.assigned_branch_ids else configured
    db.info["edge_scope_token"] = local_branch_scope.set(scoped)
    if not is_store_mutation(request.method, request.url.path):
        return
    # FastAPI caches the JSON body while validating its request model.
    body = await request.body()
    if request.headers.get("content-type", "application/json").split(";")[0] != "application/json":
        raise HTTPException(415, "store mutations require JSON for durable offline replay")
    db.info["edge_request"] = {
        "method": request.method, "path": request.url.path,
        "query": request.url.query, "body": base64.b64encode(body).decode("ascii"),
        "headers": {key: value for key, value in request.headers.items()
                    if key.lower() in {"content-type", "x-till-id", "x-device-id", "x-till-code", "x-till-device"}},
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }


async def configure_system_capture(db, routine):
    if not settings.edge_mode or db.info.get("edge_request") or db.info.get("edge_replay"):
        return
    if routine not in {"cash_sessions.close_due", "loyalty.expire"}:
        raise ValueError("unsupported store maintenance routine")
    await store_write_lease(db)
    db.info["edge_system"] = routine
    db.info["edge_request"] = {"method": "POST", "path": "/api/v1/edge/internal-maintenance",
                               "system_routine": routine, "query": "", "body": base64.b64encode(b"{}").decode(),
                               "headers": {"content-type": "application/json"},
                               "occurred_at": datetime.now(timezone.utc).isoformat()}


def _json_default(value):
    if isinstance(value, (uuid.UUID, Decimal)):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"unsupported journal value {type(value).__name__}")


async def record_operation(db):
    from app.core.request_context import current_audit_actor
    from app.models.rbac import Permission, Role
    from app.models.user import TenantMembership
    from app.services.edge import hash_node_secret
    from app.services.local_replication import allowed_local_branches, enqueue_local_command
    actor_id = current_audit_actor()
    if db.info.get("edge_system"):
        actor_id = await db.scalar(select(TenantMembership.user_id).where(
            TenantMembership.active.is_(True)).order_by(TenantMembership.role != "owner").limit(1))
    if actor_id is None:
        raise ValueError("store mutation has no authenticated actor")
    member = await db.scalar(select(TenantMembership).where(
        TenantMembership.user_id == actor_id, TenantMembership.active.is_(True)))
    if not member:
        raise ValueError("store mutation actor has no active membership")
    operation = dict(db.info["edge_request"])
    operation["local_date"] = date.today().isoformat()
    allocated = {}
    for obj in db.info.get("edge_entities", []):
        state = inspect(obj)
        generated = {}
        for column in state.mapper.columns:
            value = state.dict.get(column.key)
            if value is not None and (column.key in _GENERATED_FIELDS or column.key.endswith("_number")
                                      or isinstance(column.type, (Date, DateTime))
                                      or isinstance(column.type, Uuid) and not column.foreign_keys and column.key != "id"):
                generated[column.key] = value
        allocated.setdefault(state.mapper.local_table.name, []).append({"id": str(obj.id), "generated": generated})
    operation["allocated"] = allocated
    operation["generated_updates"] = [{"table": table, "id": identity, "values": values}
                                      for (table, identity), values in db.info.get("edge_generated_updates", {}).items()]
    expected = []
    for obj in db.info.get("edge_changed_entities", []):
        state_obj = inspect(obj)
        values = {column.key: state_obj.dict[column.key] for column in state_obj.mapper.columns
                  if column.key in state_obj.dict and (
                      isinstance(column.type, (Numeric, Integer, Boolean, Date)) and not isinstance(column.type, DateTime)
                      and column.key not in {"mfa_enabled", "failed_login_attempts"}
                      or column.key in {"status", "effect", "posted", "approval_status", "active", "pos_enabled", "role", "branch_ids"})}
        if values and state_obj.dict.get("id"):
            expected.append({"table": state_obj.mapper.local_table.name, "id": str(obj.id), "values": values})
    operation["expected"] = expected
    if operation["method"] == "POST" and operation["path"] in {"/api/v1/pos/sales", "/api/v1/pos/held-sales"}:
        from app.models.catalog import Product
        body_data = json.loads(base64.b64decode(operation["body"]))
        prices = {}
        for line in body_data.get("lines", []):
            product = await db.get(Product, uuid.UUID(line["product_id"]))
            prices[line["product_id"]] = str(product.selling_price)
            if line.get("unit_price") is None:
                line["unit_price"] = prices[line["product_id"]]
        operation["product_prices"] = prices
        operation["body"] = base64.b64encode(json.dumps(body_data).encode()).decode()
    from app.models.edge import LocalReplicationState
    state = await db.get(LocalReplicationState, "default", with_for_update=True, populate_existing=True)
    if not state:
        from app.models.organization import Tenant
        await db.scalar(select(Tenant.id).where(Tenant.id == member.tenant_id).with_for_update())
        state = await db.get(LocalReplicationState, "default", with_for_update=True, populate_existing=True)
    if not state:
        state = LocalReplicationState(key="default")
        db.add(state)
    source_branches = set(state.assigned_branch_ids) if state.assigned_branch_ids else allowed_local_branches()
    source_branches.update(entry["id"] for entry in allocated.get("branches", []))
    state.assigned_branch_ids = sorted(source_branches)
    await db.flush()
    # Built-in role/permission IDs differ in older Hub bootstraps. Resolve their
    # references by the server's tenant-scoped role name / permission code.
    operation["roles"] = [{"id": str(row.id), "name": row.name, "global": row.is_global}
                          for row in (await db.scalars(select(Role).where(
                              (Role.tenant_id == member.tenant_id) | Role.tenant_id.is_(None)))).all()]
    operation["permissions"] = [{"id": str(row.id), "code": row.code}
                                for row in (await db.scalars(select(Permission))).all()]
    from app.models.accounting import Account
    operation["accounts"] = [{"id": str(row.id), "code": row.code, "account_type": row.account_type}
                             for row in (await db.scalars(select(Account).where(Account.tenant_id == member.tenant_id))).all()]
    operation["tenant_id"] = str(member.tenant_id)
    nonce = __import__("os").urandom(12)
    aad = (str(member.tenant_id) + ":" + settings.edge_node_id).encode()
    key = bytes.fromhex(hash_node_secret(settings.edge_node_secret))
    plaintext = json.dumps(operation, default=_json_default, separators=(",", ":")).encode()
    sealed = AESGCM(key).encrypt(nonce, plaintext, aad)
    db.info["edge_recording"] = True
    try:
        await enqueue_local_command(db, member.tenant_id, "store.operation", actor_id,
                                    sorted(source_branches), {
                                        "schema_version": 1,
                                        "action": operation_label(operation["method"], operation["path"]),
                                        "nonce": base64.b64encode(nonce).decode(),
                                        "sealed": base64.b64encode(sealed).decode(),
                                    })
    finally:
        db.info.pop("edge_recording", None)


async def replay_operation(db, node, envelope):
    import httpx
    from cryptography.exceptions import InvalidTag
    from fastapi.routing import APIRoute
    from app.core.security import current_actor
    from app.core.request_context import set_audit_actor
    from app.db.session import get_db
    from app.models.rbac import Permission, Role
    from app.services.edge import edge_actor
    sealed = envelope.get("command") or {}
    if sealed.get("schema_version") != 1:
        raise ValueError("unsupported store operation schema")
    try:
        decoded = AESGCM(bytes.fromhex(node.secret_hash)).decrypt(
            base64.b64decode(sealed["nonce"], validate=True),
            base64.b64decode(sealed["sealed"], validate=True),
            (str(node.tenant_id) + ":" + node.node_key).encode())
        operation = json.loads(decoded)
    except (InvalidTag, KeyError, TypeError, ValueError) as error:
        raise ValueError("store operation could not be authenticated") from error
    if operation.get("tenant_id") != str(node.tenant_id):
        raise ValueError("store operation tenant mismatch")
    method, path = operation.get("method", ""), operation.get("path", "")
    routine = operation.get("system_routine")
    system_operation = (routine in {"cash_sessions.close_due", "loyalty.expire"}
                        and method == "POST" and path == "/api/v1/edge/internal-maintenance")
    if not is_store_mutation(method, path) and not system_operation:
        raise ValueError("store operation targets a cloud-only or unknown endpoint")
    from importlib import import_module
    group = path.strip("/").split("/")[2]
    module_name = {"gift-cards": "gift_cards"}.get(group, group)
    if system_operation:
        from fastapi import APIRouter
        router = APIRouter()
        @router.post("/edge/internal-maintenance")
        async def maintenance_endpoint():
            if routine == "cash_sessions.close_due":
                from app.services.pos import close_due_cash_sessions
                await close_due_cash_sessions(db, tenant_id=node.tenant_id, branch_ids=node.branch_ids)
            else:
                from app.services.store import expire_loyalty_points_once
                await expire_loyalty_points_once(db, tenant_id=node.tenant_id)
            await db.commit()
            return {"status": "applied"}
    else:
        router = import_module("app.api." + module_name).router
    scope = {"type": "http", "method": method, "path": path.removeprefix("/api/v1"), "root_path": ""}
    from starlette.routing import Match
    route = next((route for route in router.routes if isinstance(route, APIRoute)
                  and route.matches(scope)[0] == Match.FULL), None)
    if route is None:
        raise ValueError("server version does not support this store endpoint")
    actor = None if system_operation else await edge_actor(db, node, str(envelope.get("actor_user_id")))
    set_audit_actor(actor.user_id if actor else None)
    replacements = {}
    for entry in operation.get("roles", []):
        row = await db.scalar(select(Role).where(
            Role.name == entry["name"],
            Role.tenant_id.is_(None) if entry.get("global") else Role.tenant_id == node.tenant_id))
        if row:
            replacements[entry["id"]] = str(row.id)
    for entry in operation.get("permissions", []):
        row = await db.scalar(select(Permission).where(Permission.code == entry["code"]))
        if row:
            replacements[entry["id"]] = str(row.id)
    # Older semantic sync seeded system ledger accounts independently on each
    # database. Their tenant-scoped account codes are stable across those IDs.
    from app.models.accounting import Account
    existing_accounts = set()
    for entry in operation.get("accounts", []):
        row = await db.scalar(select(Account).where(Account.tenant_id == node.tenant_id,
                                                   Account.code == entry["code"]))
        if row:
            if row.account_type != entry["account_type"]:
                raise ValueError("Hub and server account types differ; baseline review is required")
            replacements[entry["id"]] = str(row.id)
            existing_accounts.add(entry["id"])
    def remap(value):
        if isinstance(value, str):
            return replacements.get(value, value)
        if isinstance(value, list):
            return [remap(item) for item in value]
        if isinstance(value, dict):
            return {key: remap(item) for key, item in value.items()}
        return value
    for old, new in replacements.items():
        path = path.replace(old, new)
    body = base64.b64decode(operation["body"], validate=True)
    if body:
        body = json.dumps(remap(json.loads(body))).encode()
    replay_app = FastAPI()
    replay_app.include_router(router, prefix="/api/v1")
    from app.core.errors import register_exception_handlers
    register_exception_handlers(replay_app)
    async def same_db():
        yield db
    async def same_actor():
        return actor
    replay_app.dependency_overrides[get_db] = same_db
    replay_app.dependency_overrides[current_actor] = same_actor
    allocated = dict(operation.get("allocated", {}))
    allocated["accounts"] = [entry for entry in allocated.get("accounts", []) if entry["id"] not in existing_accounts]
    from app.core.operation_time import operation_time, operation_date
    occurred = datetime.fromisoformat(operation["occurred_at"])
    if occurred.tzinfo is None or (occurred - datetime.now(timezone.utc)).total_seconds() > 300:
        raise ValueError("store operation has an invalid business timestamp")
    local_date = date.fromisoformat(operation.get("local_date", occurred.date().isoformat()))
    db.info["edge_replay"] = {"allocated": allocated,
                              "positions": {}, "id_map": {uuid.UUID(old):uuid.UUID(new) for old,new in replacements.items() if old!=new}, "branches": node.branch_ids,
                              "product_prices": operation.get("product_prices", {})}
    time_token = operation_time.set(occurred)
    date_token = operation_date.set(local_date)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=replay_app, raise_app_exceptions=False), base_url="http://store-replay") as client:
            response = await client.request(method, path, params=operation.get("query", ""),
                                            content=body, headers=operation.get("headers", {}))
        if response.status_code >= 400:
            try:
                error_body = response.json()
                detail = error_body.get("detail") or (error_body.get("error") or {}).get("message")
                if not isinstance(detail, str):
                    detail = f"store replay rejected ({response.status_code})"
            except (ValueError, AttributeError):
                detail = "store replay rejected"
            raise ValueError(str(detail))
        plan = db.info["edge_replay"]
        for table, entries in plan["allocated"].items():
            if plan["positions"].get(table, 0) != len(entries):
                raise ValueError(f"server replay did not reproduce every {table} record")
        from app.models.base import Base
        from sqlalchemy import update
        for changed in operation.get("generated_updates", []):
            table = Base.metadata.tables.get(changed["table"])
            if table is None or set(changed["values"]) - _GENERATED_FIELDS:
                raise ValueError("unsupported generated-field update")
            identity = uuid.UUID(replacements.get(changed["id"], changed["id"]))
            values = {name: column_value(table.c[name], value) for name, value in changed["values"].items()}
            await db.execute(update(table).where(table.c.id == identity).values(**values))
        for expected in operation.get("expected", []):
            table = Base.metadata.tables.get(expected["table"])
            if table is None:
                raise ValueError("server version lacks a recorded business table")
            identity = replacements.get(expected["id"], expected["id"])
            row = (await db.execute(select(table).where(table.c.id == uuid.UUID(identity)))).mappings().first()
            if row is None:
                raise ValueError("server replay did not reproduce a business record")
            for name, value in expected["values"].items():
                actual = row[name]
                if isinstance(table.c[name].type, Numeric):
                    matches = actual is None and value is None or actual is not None and value is not None and Decimal(str(actual)) == Decimal(str(value))
                elif isinstance(actual, date):
                    matches = actual.isoformat() == value
                else:
                    matches = actual == value
                if not matches:
                    raise ValueError(f"server replay differs from the Hub for {table.name}.{name}; baseline review is required")
        new_branches = [entry["id"] for entry in plan["allocated"].get("branches", [])]
        if new_branches:
            node.branch_ids = sorted(set(node.branch_ids or []) | set(new_branches))
        return {"status": "applied", "method": method, "path": operation["path"]}
    finally:
        operation_time.reset(time_token)
        operation_date.reset(date_token)
        db.info.pop("edge_replay", None)

