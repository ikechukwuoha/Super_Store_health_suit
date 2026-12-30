"""Quotes (pro-forma invoices): priced intent with no stock or ledger effect.

A quote is a priced document a customer can take away. It never reserves
stock or posts accounting; conversion happens at the till, where the normal
sale engine applies stock availability, promotions, and journals at the
moment of payment — not at the moment of quoting.
"""

from app.core.operation_time import business_now, business_today
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.organization import Branch
from app.models.sales import Quote, QuoteLine
from app.models.catalog import Product
from app.models.store import Customer
from app.models.user import User
from app.services.audit import audit
from app.services.common import money

QUOTE_STATUSES = {"draft", "sent", "accepted", "declined", "converted", "expired"}


def _quote_is_expired(quote: Quote) -> bool:
    return quote.status in {"draft", "sent", "accepted"} and quote.valid_until < business_today()


def effective_status(quote: Quote) -> str:
    return "expired" if _quote_is_expired(quote) else quote.status


def quote_response(quote: Quote, customer_name: str | None = None,
                   creator_name: str | None = None,
                   lines: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return {"id": str(quote.id), "quote_number": quote.quote_number,
            "branch_id": str(quote.branch_id),
            "customer_id": str(quote.customer_id) if quote.customer_id else None,
            "customer_name": customer_name,
            "created_by_name": creator_name,
            "status": effective_status(quote), "stored_status": quote.status,
            "subtotal": str(quote.subtotal), "discount": str(quote.discount),
            "discount_reason": quote.discount_reason,
            "tax_rate": str(quote.tax_rate), "tax_amount": str(quote.tax_amount),
            "total": str(quote.total),
            "valid_until": quote.valid_until.isoformat(),
            "notes": quote.notes,
            "converted_sale_id": str(quote.converted_sale_id) if quote.converted_sale_id else None,
            "created_at": quote.created_at.isoformat() if quote.created_at else None,
            "lines": lines or []}


async def create_quote(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                       user_id: uuid.UUID, device_id: str) -> dict[str, Any]:
    branch_id = uuid.UUID(str(payload["branch_id"]))
    branch = await db.scalar(select(Branch).where(
        Branch.id == branch_id, Branch.tenant_id == tenant_id))
    if not branch or not branch.active:
        raise ValueError("branch is not available in this company")
    customer_id = uuid.UUID(str(payload["customer_id"])) if payload.get("customer_id") else None
    if customer_id:
        customer = await db.scalar(select(Customer).where(
            Customer.id == customer_id, Customer.tenant_id == tenant_id))
        if not customer:
            raise ValueError("customer is not available in this company")
    valid_until = payload.get("valid_until")
    if isinstance(valid_until, str):
        valid_until = date.fromisoformat(valid_until)
    if not isinstance(valid_until, date):
        raise ValueError("a validity date is required for a quote")

    lines = payload.get("lines") or []
    if not lines:
        raise ValueError("a quote requires at least one line")
    subtotal = Decimal(0)
    prepared = []
    for raw in lines:
        product_id = uuid.UUID(str(raw["product_id"]))
        quantity = Decimal(str(raw["quantity"]))
        if quantity <= 0:
            raise ValueError("quote quantities must be positive")
        product = await db.scalar(select(Product).where(
            Product.id == product_id, Product.tenant_id == tenant_id))
        if not product:
            raise ValueError("product is not available in this company")
        unit_price = money(raw.get("unit_price") if raw.get("unit_price") is not None
                           else product.selling_price)
        line_total = money(unit_price * quantity)
        subtotal += line_total
        prepared.append((product_id, quantity, unit_price, line_total))
    subtotal = money(subtotal)
    discount = money(payload.get("discount", 0))
    if discount > subtotal:
        raise ValueError("quote discount cannot exceed the subtotal")
    tax_rate = Decimal(str(payload.get("tax_rate") or 0))
    taxable = money(subtotal - discount)
    tax_amount = money(taxable * tax_rate / Decimal(100))
    total = money(taxable + tax_amount)

    quote_id = uuid.uuid4()
    quote = Quote(id=quote_id, tenant_id=tenant_id, branch_id=branch_id,
                  quote_number=f"QT-{business_now():%Y%m%d}-{quote_id.hex[:8].upper()}",
                  customer_id=customer_id, created_by_user_id=user_id, status="draft",
                  subtotal=subtotal, discount=discount,
                  discount_reason=(payload.get("discount_reason") or "").strip() or None,
                  tax_rate=tax_rate, tax_amount=tax_amount, total=total,
                  valid_until=valid_until,
                  notes=(payload.get("notes") or "").strip() or None)
    db.add(quote)
    await db.flush()
    for product_id, quantity, unit_price, line_total in prepared:
        db.add(QuoteLine(quote_id=quote.id, product_id=product_id,
                         quantity=quantity, unit_price=unit_price, line_total=line_total))
    await audit(db, tenant_id, "quote.created", "quote", str(quote.id), {
        "quote_number": quote.quote_number, "total": str(total),
        "line_count": len(prepared), "valid_until": valid_until.isoformat(),
    }, device_id)
    return {"quote_id": str(quote.id), "quote_number": quote.quote_number, "total": str(total)}


async def list_quotes(db: AsyncSession, tenant_id: uuid.UUID, status: str | None = None,
                      limit: int = 100) -> list[dict[str, Any]]:
    filters = [Quote.tenant_id == tenant_id]
    rows = (await db.execute(
        select(Quote, Customer.name, User.full_name)
        .outerjoin(Customer, Customer.id == Quote.customer_id)
        .outerjoin(User, User.id == Quote.created_by_user_id)
        .where(*filters)
        .order_by(Quote.created_at.desc()).limit(min(limit, 500)))).all()
    result = []
    for quote, customer_name, creator_name in rows:
        effective = effective_status(quote)
        if status and effective != status:
            continue
        result.append(quote_response(quote, customer_name, creator_name))
    return result


async def quote_details(db: AsyncSession, tenant_id: uuid.UUID,
                        quote_number: str) -> dict[str, Any]:
    quote = await db.scalar(select(Quote).where(
        Quote.tenant_id == tenant_id,
        Quote.quote_number == quote_number.strip().upper()))
    if not quote:
        raise ValueError("quote not found")
    customer = await db.get(Customer, quote.customer_id) if quote.customer_id else None
    lines = (await db.scalars(select(QuoteLine).where(
        QuoteLine.quote_id == quote.id))).all()
    products = {product.id: product for product in (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id,
        Product.id.in_([line.product_id for line in lines] or [uuid.uuid4()])))).all()} if lines else {}
    line_payload = [{"product_id": str(line.product_id),
                     "name": products[line.product_id].name if line.product_id in products else "Unknown product",
                     "sku": products[line.product_id].sku if line.product_id in products else "",
                     "quantity": str(line.quantity), "unit_price": str(line.unit_price),
                     "line_total": str(line.line_total)} for line in lines]
    return quote_response(quote, customer.name if customer else None, None, line_payload)


async def update_quote_status(db: AsyncSession, tenant_id: uuid.UUID, quote_id: uuid.UUID,
                              new_status: str, user_id: uuid.UUID, device_id: str) -> dict[str, Any]:
    if new_status not in {"sent", "accepted", "declined"}:
        raise ValueError("status must be sent, accepted, or declined")
    quote = await db.scalar(select(Quote).where(
        Quote.id == quote_id, Quote.tenant_id == tenant_id).with_for_update())
    if not quote:
        raise ValueError("quote not found")
    if quote.status == "converted":
        raise ValueError("a converted quote can no longer change status")
    if _quote_is_expired(quote) and new_status in {"accepted", "sent"}:
        raise ValueError("this quote has passed its validity date; raise a fresh quote")
    before = quote.status
    quote.status = new_status
    await audit(db, tenant_id, "quote.status_changed", "quote", str(quote.id), {
        "quote_number": quote.quote_number, "from": before, "to": new_status,
    }, device_id)
    return {"quote_id": str(quote.id), "status": new_status}


async def mark_quote_converted(db: AsyncSession, tenant_id: uuid.UUID, quote_id: uuid.UUID,
                               sale_id: uuid.UUID, device_id: str) -> None:
    """Stamp a converted quote exactly once; concurrent conversions lose."""
    quote = await db.scalar(select(Quote).where(
        Quote.id == quote_id, Quote.tenant_id == tenant_id).with_for_update())
    if not quote:
        raise ValueError("quote not found")
    if quote.converted_sale_id:
        raise ValueError(f"quote already converted on receipt {quote.converted_sale_id}")
    if _quote_is_expired(quote):
        raise ValueError("this quote has passed its validity date; raise a fresh quote")
    quote.status = "converted"
    quote.converted_sale_id = sale_id
    await audit(db, tenant_id, "quote.converted", "quote", str(quote.id), {
        "quote_number": quote.quote_number, "sale_id": str(sale_id),
    }, device_id)


__all__ = ["create_quote", "effective_status", "list_quotes", "mark_quote_converted",
           "quote_details", "quote_response", "update_quote_status"]
