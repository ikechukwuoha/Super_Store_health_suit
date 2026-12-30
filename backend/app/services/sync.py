from app.core.operation_time import business_now
import base64
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.request_context import audit_actor_context
from app.core.security import load_active_actor
from app.models.sync import SyncCommand, SyncConflict, SyncDevice, SyncOutbox
from app.services.sync_authorization import authorize_sync_command
from app.services.inventory import adjust_stock, post_stock_count, receive_stock, transfer_stock
from app.services.pos import create_sale, refund_sale
from app.services.purchasing import (
    add_supplier_invoice_item,
    approve_purchase_order,
    create_purchase_order,
    create_supplier_invoice_draft,
    post_supplier_invoice,
    post_supplier_invoice_for_later_receipt,
    receive_purchase_order,
    remove_supplier_invoice_item,
    update_supplier_invoice_draft,
)

MAX_ATTEMPTS = 5
logger = logging.getLogger(__name__)


class DeviceRegistrationError(ValueError):
    """Raised when a browser tries to claim a device it must not control."""


def encode_cursor(event: SyncOutbox) -> str:
    value = {"version": 2, "tenant_id": str(event.tenant_id), "sequence": event.delivery_sequence}
    return base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode()).decode()


def decode_cursor(cursor: str | None) -> tuple[uuid.UUID | None, int] | None:
    if not cursor:
        return None
    try:
        value = json.loads(base64.b64decode(cursor.encode(), altchars=b"-_", validate=True).decode())
        if not isinstance(value, dict):
            raise ValueError("invalid sync cursor")
        if value.get("version") == 2:
            sequence = value["sequence"]
            if type(sequence) is not int or sequence < 0 or sequence > 9223372036854775807:
                raise ValueError("invalid sync cursor position")
            return uuid.UUID(str(value["tenant_id"])), sequence
        if "version" in value:
            raise ValueError("unsupported sync cursor version")
        datetime.fromisoformat(value["created_at"])
        uuid.UUID(value["id"])
        # Timestamp positions cannot establish which transactions were visible.
        # Replay retained history once rather than carry the old omission bug.
        return None, 0
    except (ValueError, KeyError, TypeError, UnicodeError):
        try:
            datetime.fromisoformat(cursor)
            return None, 0
        except (TypeError, ValueError) as error:
            raise ValueError("invalid sync cursor") from error


async def register_device(db: AsyncSession, tenant_id: uuid.UUID, user_id: uuid.UUID,
                          payload: dict[str, Any]) -> SyncDevice:
    device = await db.scalar(select(SyncDevice).where(
        SyncDevice.tenant_id == tenant_id, SyncDevice.device_id == payload["device_id"]))
    if device:
        if device.user_id != user_id:
            raise DeviceRegistrationError("this browser is already registered to another user")
        if not device.active:
            raise DeviceRegistrationError("this browser has been deactivated; contact an administrator")
        device.name = payload["name"]
        device.platform = payload.get("platform", device.platform)
        device.last_seen_at = business_now()
    else:
        device = SyncDevice(tenant_id=tenant_id, user_id=user_id,
                            device_id=payload["device_id"], name=payload["name"],
                            platform=payload.get("platform", "web"),
                            last_seen_at=business_now())
        db.add(device)
    await db.flush()
    return device


async def record_conflict(db: AsyncSession, record: SyncCommand, error: Exception) -> tuple[str, None, str]:
    """Stop on business/data conflicts instead of retrying a stale command."""
    message = str(error) or "The command could not be applied."
    record.status = "conflict"
    record.dead_lettered = False
    record.next_retry_at = None
    record.last_error = message
    record.result = {"error": message, "attempts": record.attempts}
    existing = await db.scalar(select(SyncConflict).where(
        SyncConflict.command_id == record.id, SyncConflict.status == "open"))
    if not existing:
        db.add(SyncConflict(tenant_id=record.tenant_id, command_id=record.id,
                            reason=message, status="open"))
    return "conflict", None, message


async def schedule_retry(db: AsyncSession, record: SyncCommand, message: str) -> tuple[str, None, str]:
    """Retry only infrastructure failures, with a bounded exponential backoff."""
    record.last_error = message
    record.result = {"error": message, "attempts": record.attempts}
    if record.attempts >= MAX_ATTEMPTS:
        record.status = "dead_letter"
        record.dead_lettered = True
        record.next_retry_at = None
        existing = await db.scalar(select(SyncConflict).where(
            SyncConflict.command_id == record.id, SyncConflict.status == "open"))
        if not existing:
            db.add(SyncConflict(tenant_id=record.tenant_id, command_id=record.id,
                                reason=message, status="open"))
    else:
        record.status = "retrying"
        record.dead_lettered = False
        record.next_retry_at = business_now() + timedelta(
            seconds=min(300, 2 ** record.attempts))
    return record.status, None, message


async def process_command(db: AsyncSession, record: SyncCommand) -> tuple[str, dict[str, Any] | None, str | None]:
    if record.status in {"accepted", "failed", "conflict", "dead_letter"}:
        return record.status, record.result, record.last_error
    record.attempts += 1
    record.next_retry_at = None
    try:
        async with db.begin_nested():
            device = await db.scalar(select(SyncDevice).where(
                SyncDevice.tenant_id == record.tenant_id,
                SyncDevice.device_id == record.device_id, SyncDevice.active.is_(True),
            ).execution_options(populate_existing=True))
            if not device:
                raise ValueError("command device is no longer active or registered")
            actor = await load_active_actor(db, device.user_id, record.tenant_id)
            await authorize_sync_command(db, actor, record.command_type, record.payload)
            payload = dict(record.payload)
            if record.command_type == "sale.create":
                payload["sold_by_user_id"] = str(actor.user_id)
            actor_token = audit_actor_context.set(actor.user_id)
            try:
                result = await execute_command(db, record.tenant_id, record.command_type,
                                               payload, record.device_id)
            finally:
                audit_actor_context.reset(actor_token)
        record.status = "accepted"
        record.result = result
        record.last_error = None
        return "accepted", result, None
    except HTTPException as error:
        return await record_conflict(db, record, ValueError(str(error.detail)))
    except (KeyError, ValueError, TypeError, IntegrityError) as error:
        return await record_conflict(db, record, error)
    except (OperationalError, DBAPIError):
        return await schedule_retry(db, record, "A temporary database error occurred; the command will be retried automatically.")
    except Exception:
        logger.exception("unexpected sync command failure for %s", record.command_id)
        return await schedule_retry(db, record, "An unexpected temporary error occurred; the command will be retried automatically.")


async def list_outbox(db: AsyncSession, tenant_id: uuid.UUID, cursor: str | None,
                      limit: int = 500) -> tuple[list[SyncOutbox], str | None, bool]:
    decoded = decode_cursor(cursor)
    query = select(SyncOutbox).where(SyncOutbox.tenant_id == tenant_id)
    if decoded:
        cursor_tenant, sequence = decoded
        if cursor_tenant is not None and cursor_tenant != tenant_id:
            raise ValueError("sync cursor belongs to another tenant")
        query = query.where(SyncOutbox.delivery_sequence > sequence)
    events = list((await db.scalars(
        query.order_by(SyncOutbox.delivery_sequence).limit(limit + 1)
    )).all())
    has_more = len(events) > limit
    events = events[:limit]
    return events, encode_cursor(events[-1]) if events else cursor, has_more


async def latest_outbox_cursor(db: AsyncSession, tenant_id: uuid.UUID) -> str | None:
    """Return an opaque tenant change marker without disclosing event data."""
    event = await db.scalar(select(SyncOutbox).where(
        SyncOutbox.tenant_id == tenant_id).order_by(
        SyncOutbox.delivery_sequence.desc()).limit(1))
    return encode_cursor(event) if event else None


async def execute_command(db: AsyncSession, tenant_id: uuid.UUID, command_type: str,
                          payload: dict[str, Any], device_id: str) -> dict[str, Any]:
    if command_type in {"inventory.adjust", "inventory.receive"}:
        if command_type == "inventory.receive":
            return await receive_stock(db, tenant_id, payload, device_id)
        return await adjust_stock(db, tenant_id, payload, device_id, "sync")
    if command_type == "inventory.transfer":
        return await transfer_stock(db, tenant_id, payload, device_id)
    if command_type == "inventory.count":
        return await post_stock_count(db, tenant_id, payload, device_id)
    if command_type == "purchasing.create":
        return await create_purchase_order(db, tenant_id, payload, device_id)
    if command_type == "purchasing.approve":
        return await approve_purchase_order(db, tenant_id, uuid.UUID(str(payload["order_id"])), device_id)
    if command_type == "purchasing.receive":
        return await receive_purchase_order(
            db, tenant_id, uuid.UUID(str(payload["order_id"])), payload, device_id)
    if command_type == "purchasing.invoice_draft.create":
        order = await create_supplier_invoice_draft(db, tenant_id, payload, device_id)
        return {"purchase_order_id": str(order.id), "order_number": order.order_number,
                "status": order.status, "supplier_invoice_number": order.supplier_invoice_number}
    if command_type == "purchasing.invoice_draft.update":
        order = await update_supplier_invoice_draft(
            db, tenant_id, uuid.UUID(str(payload["order_id"])), payload, device_id)
        return {"purchase_order_id": str(order.id), "status": order.status}
    if command_type == "purchasing.invoice_draft.add_line":
        order = await add_supplier_invoice_item(
            db, tenant_id, uuid.UUID(str(payload["order_id"])), payload, device_id)
        return {"purchase_order_id": str(order.id), "status": order.status}
    if command_type == "purchasing.invoice_draft.remove_line":
        order = await remove_supplier_invoice_item(
            db, tenant_id, uuid.UUID(str(payload["order_id"])),
            uuid.UUID(str(payload["line_id"])), device_id)
        return {"purchase_order_id": str(order.id), "status": order.status}
    if command_type == "purchasing.invoice_draft.post":
        return await post_supplier_invoice(db, tenant_id, uuid.UUID(str(payload["order_id"])), device_id)
    if command_type == "purchasing.invoice_draft.post_for_receipt":
        return await post_supplier_invoice_for_later_receipt(
            db, tenant_id, uuid.UUID(str(payload["order_id"])), device_id)
    if command_type == "sale.create":
        return await create_sale(db, tenant_id, payload, device_id)
    if command_type == "sale.refund":
        return await refund_sale(db, tenant_id, uuid.UUID(str(payload["sale_id"])), payload, device_id)
    raise ValueError(f"unsupported command type: {command_type}")


__all__ = ["DeviceRegistrationError", "execute_command", "latest_outbox_cursor", "list_outbox", "process_command", "register_device"]
