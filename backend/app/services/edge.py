"""Helpers shared by the cloud edge-sync endpoints."""

import hashlib
import secrets
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Annotated

from fastapi import Depends, Header, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.authorization import authorize, has_permission
from app.core.request_context import set_audit_actor
from app.core.security import CurrentActor
from app.db.session import get_db
from app.models.catalog import Product
from app.models.edge import StoreNode
from app.models.purchasing import PurchaseOrder
from app.models.sales import CashSession, Sale
from app.models.user import TenantMembership, User
from app.services.pos import close_cash_session, open_cash_session
from app.services.sync import execute_command


def new_node_secret() -> str:
    """Create a high-entropy secret shown only at node enrollment."""
    return secrets.token_urlsafe(32)


def hash_node_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()


def payload_hash(payload: dict) -> str:
    import json

    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def sign_release_payload(payload: dict, node_secret: str) -> str:
    """HMAC over the canonical release descriptor, keyed by the node secret.

    The agent holds the same secret and verifies before staging, so a tampered
    or injected release message (wrong digest, replayed descriptor, malicious
    image_ref) is rejected on the node even if the exchange channel itself is
    fooled. The key material never crosses the wire.
    """
    import hashlib
    import hmac as hmac_module
    import json

    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hmac_module.new(node_secret.encode("utf-8"), canonical.encode("utf-8"),
                           hashlib.sha256).hexdigest()


def verify_release_signature(payload: dict, signature: str, node_secret: str) -> bool:
    expected = sign_release_payload(payload, node_secret)
    return secrets.compare_digest(expected, str(signature or ""))


async def current_store_node(
    node_key: Annotated[str, Header(alias="X-Store-Node-ID")],
    node_secret: Annotated[str, Header(alias="X-Store-Node-Secret")],
    db: Annotated[AsyncSession, Depends(get_db)],
) -> StoreNode:
    node = await db.scalar(select(StoreNode).where(StoreNode.node_key == node_key).with_for_update())
    supplied_hash = hash_node_secret(node_secret)
    if not node or not node.active or not secrets.compare_digest(node.secret_hash, supplied_hash):
        raise HTTPException(401, "invalid or inactive store node credentials")
    node.last_seen_at = datetime.now(timezone.utc)
    return node


def command_branch_ids(command_type: str, payload: dict) -> list[str]:
    if command_type == "inventory.transfer":
        return [str(payload.get("source_branch_id")), str(payload.get("destination_branch_id"))]
    if command_type in {
        "cash_session.open", "inventory.receive", "inventory.count", "sale.create",
        "purchasing.create", "purchasing.invoice_draft.create",
    }:
        return [str(payload.get("branch_id"))]
    return []


def edge_datetime(value: object) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


async def edge_actor(db: AsyncSession, node: StoreNode, actor_user_id: str) -> CurrentActor:
    try:
        user_id = uuid.UUID(actor_user_id)
    except ValueError as error:
        raise ValueError("edge command has an invalid actor") from error
    user = await db.get(User, user_id)
    membership = await db.scalar(select(TenantMembership).where(
        TenantMembership.tenant_id == node.tenant_id, TenantMembership.user_id == user_id,
        TenantMembership.active.is_(True)))
    if not user or not user.active or not membership:
        raise ValueError("edge command actor no longer has an active tenant membership")
    node_branches = {uuid.UUID(value) for value in (node.branch_ids or [])}
    membership_branches = {uuid.UUID(value) for value in (membership.branch_ids or [])}
    from app.models.organization import Employee
    primary_branch = await db.scalar(select(Employee.branch_id).where(
        Employee.tenant_id == node.tenant_id, Employee.user_id == user.id).limit(1))
    if primary_branch:
        membership_branches = {primary_branch}
    scoped_branches = node_branches & membership_branches if membership_branches else node_branches
    return CurrentActor(user_id=user.id, tenant_id=node.tenant_id, role=membership.role,
                        branch_ids=scoped_branches, attributes=user.attributes or {},
                        membership_attributes=membership.attributes or {})


async def apply_edge_command(db: AsyncSession, node: StoreNode, command_type: str,
                             envelope: dict) -> dict:
    """Validate and apply one store-local command at the cloud boundary."""
    if command_type == "store.operation":
        from app.services.edge_operations import replay_operation
        return await replay_operation(db, node, envelope)
    payload = envelope.get("command")
    actor_user_id = envelope.get("actor_user_id")
    if not isinstance(payload, dict) or not isinstance(actor_user_id, str):
        raise ValueError("edge command envelope is malformed")
    declared_branches = command_branch_ids(command_type, payload)
    if not declared_branches or any(branch == "None" for branch in declared_branches):
        if command_type == "cash_session.close":
            session = await db.get(CashSession, uuid.UUID(str(payload.get("cash_session_id"))))
            declared_branches = [str(session.branch_id)] if session else []
        elif command_type == "sale.refund":
            sale = await db.get(Sale, uuid.UUID(str(payload.get("sale_id"))))
            declared_branches = [str(sale.branch_id)] if sale else []
        elif command_type in {
            "purchasing.approve", "purchasing.receive", "purchasing.invoice_draft.update",
            "purchasing.invoice_draft.add_line", "purchasing.invoice_draft.remove_line",
            "purchasing.invoice_draft.post", "purchasing.invoice_draft.post_for_receipt",
        }:
            order = await db.get(PurchaseOrder, uuid.UUID(str(payload.get("order_id"))))
            declared_branches = [str(order.branch_id)] if order else []
        if not declared_branches:
            raise ValueError("edge command does not identify an assigned branch")
    if not set(declared_branches).issubset(set(node.branch_ids or [])):
        raise ValueError("edge command is outside this store node's assigned branches")
    actor = await edge_actor(db, node, actor_user_id)
    if not {uuid.UUID(branch) for branch in declared_branches}.issubset(actor.branch_ids):
        raise ValueError("edge command actor is outside the assigned branch scope")
    permission_map = {
        "cash_session.open": "cash_sessions.open", "cash_session.close": "cash_sessions.close",
        "inventory.receive": "inventory.receive", "inventory.transfer": "inventory.adjust",
        "inventory.count": "inventory.adjust", "sale.create": "sales.create",
        "sale.refund": "sales.refund",
        "purchasing.create": "purchasing.create", "purchasing.approve": "purchasing.approve",
        "purchasing.receive": "purchasing.receive",
        "purchasing.invoice_draft.create": "purchasing.create",
        "purchasing.invoice_draft.update": "purchasing.create",
        "purchasing.invoice_draft.add_line": "purchasing.create",
        "purchasing.invoice_draft.remove_line": "purchasing.create",
        "purchasing.invoice_draft.post": "purchasing.approve",
        "purchasing.invoice_draft.post_for_receipt": "purchasing.approve",
    }
    permission = permission_map.get(command_type)
    if not permission:
        raise ValueError(f"unsupported edge command type: {command_type}")
    await authorize(db, actor, permission, request=payload)
    if (command_type == "purchasing.invoice_draft.add_line" and not payload.get("product_id")):
        await authorize(db, actor, "catalog.product.create", request=payload)
    if (command_type in {"purchasing.invoice_draft.post", "purchasing.invoice_draft.post_for_receipt"}
            and not await has_permission(db, actor, "purchasing.invoice.post")):
        raise ValueError("only an administrator can post a supplier invoice")
    if command_type == "purchasing.invoice_draft.post":
        await authorize(db, actor, "purchasing.receive", request=payload)
    if command_type == "sale.create":
        if payload.get("discount", 0):
            await authorize(db, actor, "sales.discount", request=payload)
        raw_lines = payload.get("lines", [])
        priced_lines = [line for line in raw_lines if isinstance(line, dict) and line.get("unit_price") is not None]
        if priced_lines:
            product_ids = [uuid.UUID(str(line["product_id"])) for line in priced_lines]
            requested_prices = {uuid.UUID(str(line["product_id"])): Decimal(str(line["unit_price"]))
                                for line in priced_lines}
            products = (await db.scalars(select(Product).where(
                Product.tenant_id == node.tenant_id, Product.id.in_(product_ids)))).all()
            if any(product.selling_price != requested_prices.get(product.id) for product in products):
                await authorize(db, actor, "sales.price_override", request=payload)
    set_audit_actor(actor.user_id)
    if command_type == "cash_session.open":
        return await open_cash_session(
            db, node.tenant_id, uuid.UUID(str(payload["branch_id"])),
            uuid.UUID(str(payload["cash_point_id"])), actor.user_id,
            Decimal(str(payload["opening_cash"])), node.node_key,
            work_period_started_at=edge_datetime(payload.get("work_period_started_at")),
            work_period_ends_at=edge_datetime(payload.get("work_period_ends_at")),
            session_id=uuid.UUID(str(payload["cash_session_id"])),
            session_number=payload.get("session_number"),
        )
    if command_type == "cash_session.close":
        return await close_cash_session(
            db, node.tenant_id, uuid.UUID(str(payload["cash_session_id"])), actor.user_id,
            Decimal(str(payload["closing_cash"])), payload.get("notes"), node.node_key,
        )
    return await execute_command(db, node.tenant_id, command_type, payload, node.node_key)
