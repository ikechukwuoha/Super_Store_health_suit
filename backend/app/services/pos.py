from app.core.operation_time import business_now, business_today
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import (
    Account,
    JournalEntry,
    JournalLine,
    LedgerSettlement,
    Receivable,
)
from app.models.catalog import Product
from app.models.inventory import StockBalance, StockMovement
from app.models.organization import Branch
from app.models.sales import (
    CashPoint,
    CashSession,
    HeldSale,
    HeldSaleLine,
    Payment,
    Sale,
    SaleLine,
    SaleReturn,
    SaleReturnLine,
)
from app.models.store import Customer, TaxRate
from app.models.user import User
from app.services.accounting import account, settle_receivable
from app.services.audit import audit
from app.services.common import money
from app.services.inventory import LOW_STOCK_QUANTITY, adjust_stock, allocate_stock_batches
from app.services.promotions import evaluate_basket
from app.services.store import (
    award_sale_loyalty,
    loyalty_redemption_discount,
    redeem_sale_loyalty,
    reverse_sale_loyalty,
)

FRACTIONAL_UNITS = frozenset({
    "g", "gram", "grams", "kg", "kilogram", "kilograms", "l", "litre", "litres",
    "liter", "liters", "ml", "millilitre", "millilitres", "milliliter", "milliliters",
    "m", "metre", "metres", "meter", "meters",
})

TENDER_ACCOUNTS = {
    "cash": ("1000", "Cash on hand", "asset"),
    "card": ("1010", "Card settlement clearing", "asset"),
    "bank_transfer": ("1020", "Bank transfer clearing", "asset"),
    "mobile_money": ("1030", "Mobile money clearing", "asset"),
    "credit": ("1100", "Accounts receivable", "asset"),
    "gift_card": ("2210", "Gift card liability", "liability"),
}

WALKIN_CUSTOMER_NUMBER = "WALKIN"


async def unknown_customer(db: AsyncSession, tenant_id: uuid.UUID) -> Customer:
    """One canonical per-tenant bucket for walk-in credit sales.

    Credit without a named buyer lands here so the creditors list, refunds,
    and per-customer reporting stay ordinary rows — never special cases.
    """
    existing = await db.scalar(select(Customer).where(
        Customer.tenant_id == tenant_id, Customer.customer_number == WALKIN_CUSTOMER_NUMBER))
    if existing:
        return existing
    try:
        async with db.begin_nested():
            customer = Customer(tenant_id=tenant_id, customer_number=WALKIN_CUSTOMER_NUMBER,
                                name="Unknown customer", active=True)
            db.add(customer)
            await db.flush()
    except IntegrityError:
        existing = await db.scalar(select(Customer).where(
            Customer.tenant_id == tenant_id, Customer.customer_number == WALKIN_CUSTOMER_NUMBER))
        if not existing:
            raise
        return existing
    await audit(db, tenant_id, "customer.walkin_ensured", "customer", str(customer.id),
                {"customer_number": WALKIN_CUSTOMER_NUMBER}, "system:walkin-credit")
    return customer


async def tender_account(db: AsyncSession, tenant_id: uuid.UUID, method: str):
    details = TENDER_ACCOUNTS.get(method)
    if not details:
        raise ValueError("unsupported payment method")
    if details[0] == "1000":
        # Plain cash stays manually postable: opening balances have no other
        # posting path. Clearing/control tenders do not (M7 remediation).
        record = await account(db, tenant_id, *details)
    else:
        record = await account(db, tenant_id, details[0], details[1], details[2],
                               is_system=True, allow_manual_posting=False)
    if not record.active:
        raise ValueError(f"the {record.name.lower()} account is inactive")
    return record


def _refund_allocations(sale: Sale, quantities_prices: list[tuple[Decimal, Decimal]]
                        ) -> list[tuple[Decimal, Decimal]]:
    """Deterministic (net, tax) refund value for each returned line.

    The sale's discount and tax rate are shared out across the returned lines
    in proportion to their gross value, so a refund returns what the customer
    actually paid. Sale facts are immutable after posting, which keeps every
    recomputation of a return's allocation identical.
    """
    subtotal = Decimal(sale.subtotal or 0)
    discount = Decimal(sale.discount or 0) + Decimal(sale.promotion_discount or 0)
    tax_rate = Decimal(sale.tax_rate or 0)
    parts: list[tuple[Decimal, Decimal]] = []
    for quantity, unit_price in quantities_prices:
        gross = money(quantity * unit_price)
        discount_share = money(discount * gross / subtotal) if subtotal else Decimal("0.00")
        net = gross - discount_share
        tax = money(net * tax_rate / Decimal(100))
        parts.append((net, tax))
    return parts


async def _posted_refund_split(db: AsyncSession, tenant_id: uuid.UUID,
                               return_ids: list[uuid.UUID]) -> tuple[Decimal, Decimal]:
    """(refunded to tender/credit notes, refunded to receivables) of posted returns.

    Derived from the returns' journal credit lines, so voided returns are
    excluded and no extra bookkeeping column is needed.
    """
    tender_codes = {details[0] for details in TENDER_ACCOUNTS.values()} | {"2200"}
    rows = (await db.execute(
        select(Account.code, JournalLine.credit)
        .select_from(JournalEntry)
        .join(SaleReturn, SaleReturn.id == JournalEntry.reference_id)
        .join(JournalLine, JournalLine.journal_entry_id == JournalEntry.id)
        .join(Account, Account.id == JournalLine.account_id)
        .where(
            JournalEntry.tenant_id == tenant_id,
            JournalEntry.reference_type == "sale_return",
            JournalEntry.reference_id.in_(return_ids),
            SaleReturn.status == "posted",
            JournalLine.credit > 0,
        )
    )).all() if return_ids else []
    to_tender = sum((Decimal(credit) for code, credit in rows if code in tender_codes),
                    Decimal("0.00"))
    to_ar = sum((Decimal(credit) for code, credit in rows if code == "1100"),
                Decimal("0.00"))
    return to_tender, to_ar


async def _movement_allocations(db: AsyncSession, reference_type: str, reference_id: uuid.UUID) -> list[StockMovement]:
    return (await db.scalars(select(StockMovement).where(
        StockMovement.reference_type == reference_type,
        StockMovement.reference_id == reference_id,
    ).order_by(StockMovement.created_at, StockMovement.id))).all()


async def _restore_sale_line_stock(db: AsyncSession, tenant_id: uuid.UUID, branch_id: uuid.UUID,
                                   sale_line: SaleLine, quantity: Decimal, device_id: str,
                                   reference_type: str, reference_id: uuid.UUID,
                                   reason: str) -> Decimal:
    """Restore a returned/voided sale to its original batch allocations."""
    source = [movement for movement in await _movement_allocations(
        db, "sale_line", sale_line.id,
    ) if Decimal(movement.quantity or 0) < 0]
    if not source:
        # Historic sales pre-date batch allocation.  Retain their known line
        # cost as an unbatched correction rather than fabricating a batch.
        await adjust_stock(db, tenant_id, {
            "branch_id": str(branch_id), "product_id": str(sale_line.product_id),
            "quantity": str(quantity), "unit_cost": str(sale_line.unit_cost or 0),
            "movement_type": reference_type, "reason": reason,
        }, device_id, reference_type, reference_id)
        return money(quantity * Decimal(sale_line.unit_cost or 0))

    restored_by_batch: dict[str | None, Decimal] = {}
    previous_returns = (await db.scalars(select(SaleReturnLine).join(
        SaleReturn, SaleReturn.id == SaleReturnLine.sale_return_id).where(
            SaleReturnLine.source_sale_line_id == sale_line.id,
            SaleReturn.status == "posted"))).all()
    for return_line in previous_returns:
        for movement in await _movement_allocations(db, "sale_return_line", return_line.id):
            if Decimal(movement.quantity or 0) > 0:
                restored_by_batch[movement.batch_number] = restored_by_batch.get(
                    movement.batch_number, Decimal(0)) + Decimal(movement.quantity)

    remaining = quantity
    restored_cost = Decimal(0)
    for movement in source:
        if remaining <= 0:
            break
        original = -Decimal(movement.quantity)
        available = max(Decimal(0), original - restored_by_batch.get(movement.batch_number, Decimal(0)))
        portion = min(remaining, available)
        if not portion:
            continue
        cost = Decimal(movement.unit_cost or sale_line.unit_cost or 0)
        await adjust_stock(db, tenant_id, {
            "branch_id": str(branch_id), "product_id": str(sale_line.product_id),
            "quantity": str(portion), "batch_number": movement.batch_number,
            "unit_cost": str(cost), "movement_type": reference_type, "reason": reason,
        }, device_id, reference_type, reference_id)
        restored_by_batch[movement.batch_number] = restored_by_batch.get(
            movement.batch_number, Decimal(0)) + portion
        restored_cost += portion * cost
        remaining -= portion
    if remaining:
        raise ValueError("return exceeds the original batch allocation")
    return money(restored_cost)


def validate_sale_quantity(product: Product, quantity: Decimal) -> None:
    """Permit fractional quantities only for products measured by weight, volume, or length."""
    unit = product.unit.strip().lower()
    if unit not in FRACTIONAL_UNITS and quantity != quantity.to_integral_value():
        raise ValueError(f"{product.name} is sold in whole {product.unit or 'unit'} quantities")


def _work_period(value: datetime | None, label: str) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label} must include a time zone")
    return value.astimezone(timezone.utc)


async def _cash_session_totals(db: AsyncSession, tenant_id: uuid.UUID,
                               session: CashSession) -> dict[str, Any]:
    sales = (await db.scalars(select(Sale).where(
        Sale.cash_session_id == session.id, Sale.status != "voided"))).all()
    sale_ids = [sale.id for sale in sales]
    payments = (await db.scalars(select(Payment).where(
        Payment.sale_id.in_(sale_ids)))).all() if sale_ids else []
    payments_by_method: dict[str, Decimal] = {}
    for payment in payments:
        payments_by_method[payment.method] = (
            payments_by_method.get(payment.method, Decimal(0)) + Decimal(payment.amount))
    refunds = (await db.scalars(select(SaleReturn).where(
        SaleReturn.tenant_id == tenant_id, SaleReturn.cash_session_id == session.id,
        SaleReturn.refund_method == "cash", SaleReturn.status == "posted"))).all()
    gross_sales = sum((Decimal(sale.total) for sale in sales), Decimal(0))
    refund_total = sum((Decimal(refund.total) for refund in refunds), Decimal(0))
    expected = Decimal(session.opening_cash or 0) + payments_by_method.get("cash", Decimal(0)) - refund_total
    return {
        "sales_count": len(sales), "gross_sales": gross_sales,
        "refund_count": len(refunds), "refund_total": refund_total,
        "payments_by_method": payments_by_method, "expected_cash": expected,
    }


async def open_cash_session(db: AsyncSession, tenant_id: uuid.UUID, branch_id: uuid.UUID,
                            cash_point_id: uuid.UUID, operator_id: uuid.UUID,
                            opening_cash: Decimal, device_id: str,
                            work_period_started_at: datetime | None = None,
                            work_period_ends_at: datetime | None = None,
                            session_id: uuid.UUID | None = None,
                            session_number: str | None = None,
                            till_device_code: str | None = None):
    now = business_now()
    period_start = _work_period(work_period_started_at, "work period opening") or now
    period_end = _work_period(work_period_ends_at, "work period closing")
    if period_start > now:
        raise ValueError("work period opening cannot be in the future")
    if period_end and period_end <= period_start:
        raise ValueError("work period closing must be after the opening time")
    if period_end and period_end <= now:
        raise ValueError("work period closing must be in the future")
    # Release any terminals whose scheduled work period elapsed before
    # checking this terminal's availability.
    await close_due_cash_sessions(db, now=now, tenant_id=tenant_id)
    branch = await db.scalar(select(Branch).where(
        Branch.id == branch_id, Branch.tenant_id == tenant_id, Branch.active.is_(True)))
    if not branch or opening_cash < 0:
        raise ValueError("invalid branch or opening cash")
    cash_point = await db.scalar(select(CashPoint).where(
        CashPoint.id == cash_point_id, CashPoint.tenant_id == tenant_id,
        CashPoint.branch_id == branch_id, CashPoint.active.is_(True)).with_for_update())
    if not cash_point:
        raise ValueError("cash point is not available at this branch")
    # Per-PC licensing control: a terminal bound to a paired till PC only
    # opens for requests presenting that PC's device code. The check lives in
    # the till's own request path (the local API), not in offline replay.
    from app.models.sales import TillDevice
    binding = await db.scalar(select(TillDevice).where(
        TillDevice.cash_point_id == cash_point_id, TillDevice.status == "approved"))
    if binding and (till_device_code or "").strip().upper() != binding.device_code:
        raise ValueError(
            f"terminal {cash_point.number} is bound to till '{binding.name}'; "
            "open the session from that PC or rebind the terminal in Till PCs")
    occupied = await db.scalar(select(CashSession.id).where(
        CashSession.tenant_id == tenant_id, CashSession.cash_point_id == cash_point.id,
        CashSession.status == "open").limit(1))
    if occupied:
        raise ValueError(f"cash point {cash_point.number} is already in use")
    existing = await db.scalar(select(CashSession).where(
        CashSession.tenant_id == tenant_id, CashSession.branch_id == branch_id,
        CashSession.operator_id == operator_id, CashSession.status == "open"))
    if existing:
        raise ValueError("operator already has an open cash session at this branch")
    resolved_session_id = session_id or uuid.uuid4()
    session = CashSession(id=resolved_session_id, tenant_id=tenant_id, branch_id=branch_id, cash_point_id=cash_point.id,
                          operator_id=operator_id,
                          session_number=session_number or f"CS-CP{cash_point.number:02d}-{str(resolved_session_id)[:8].upper()}",
                          opening_cash=opening_cash, work_period_started_at=period_start,
                          work_period_ends_at=period_end)
    db.add(session)
    await db.flush()
    await audit(db, tenant_id, "cash_session.opened", "cash_session", str(session.id), {
        "session_number": session.session_number, "branch_id": str(branch_id),
        "cash_point_id": str(cash_point.id), "cash_point_number": cash_point.number,
        "opening_cash": str(opening_cash),
        "work_period_started_at": period_start.isoformat(),
        "work_period_ends_at": period_end.isoformat() if period_end else None,
    }, device_id)
    return {"cash_session_id": str(session.id), "session_number": session.session_number,
            "cash_point_id": str(cash_point.id), "cash_point_number": cash_point.number,
            "status": session.status,
            "work_period_started_at": session.work_period_started_at.isoformat(),
            "work_period_ends_at": session.work_period_ends_at.isoformat() if session.work_period_ends_at else None}


async def close_cash_session(db: AsyncSession, tenant_id: uuid.UUID, session_id: uuid.UUID,
                             operator_id: uuid.UUID, closing_cash: Decimal, notes: str | None,
                             device_id: str):
    session = await db.scalar(select(CashSession).where(
        CashSession.id == session_id, CashSession.tenant_id == tenant_id).with_for_update())
    if not session or session.operator_id != operator_id or session.status != "open":
        raise ValueError("open cash session not found for operator")
    if closing_cash < 0:
        raise ValueError("closing cash cannot be negative")
    totals = await _cash_session_totals(db, tenant_id, session)
    expected = totals["expected_cash"]
    session.expected_cash = expected
    session.closing_cash = closing_cash
    session.closed_at = business_now()
    session.closing_notes = notes
    session.status = "closed"
    session.closure_reason = "manual"
    cash_point = await db.get(CashPoint, session.cash_point_id) if session.cash_point_id else None
    summary = {
        "cash_session_id": str(session.id), "session_number": session.session_number,
        "status": session.status, "cash_point_id": str(session.cash_point_id) if session.cash_point_id else None,
        "cash_point_number": cash_point.number if cash_point else None,
        "opened_at": session.created_at.isoformat() if session.created_at else None,
        "sales_count": totals["sales_count"], "gross_sales": str(totals["gross_sales"]),
        "refund_count": totals["refund_count"], "refund_total": str(totals["refund_total"]),
        "net_sales": str(totals["gross_sales"] - totals["refund_total"]),
        "payments_by_method": {method: str(amount) for method, amount in totals["payments_by_method"].items()},
        "expected_cash": str(expected), "closing_cash": str(closing_cash),
        "closed_at": session.closed_at.isoformat(),
        "variance": str(closing_cash - expected),
    }
    await audit(db, tenant_id, "cash_session.closed", "cash_session", str(session.id), {
        "expected_cash": str(expected), "closing_cash": str(closing_cash),
        "variance": str(closing_cash - expected),
        "cash_point_number": cash_point.number if cash_point else None,
        "sales_count": totals["sales_count"], "gross_sales": str(totals["gross_sales"]),
        "refund_total": str(totals["refund_total"]),
        "net_sales": str(totals["gross_sales"] - totals["refund_total"]),
        "payments_by_method": summary["payments_by_method"],
    }, device_id)
    return summary


async def close_due_cash_sessions(db: AsyncSession, now: datetime | None = None,
                                  tenant_id: uuid.UUID | None = None,
                                  branch_ids: list[str] | None = None) -> int:
    """Close scheduled sessions without fabricating a physical cash count."""
    closed_at = now or business_now()
    from app.core.config import settings
    from app.services.edge_operations import configure_system_capture
    await configure_system_capture(db, "cash_sessions.close_due")
    statement = select(CashSession).where(
        CashSession.status == "open", CashSession.work_period_ends_at.is_not(None),
        CashSession.work_period_ends_at <= closed_at,
    )
    if tenant_id:
        statement = statement.where(CashSession.tenant_id == tenant_id)
    if branch_ids is None and db.info.get("edge_replay"):
        branch_ids = db.info["edge_replay"].get("branches")
    if branch_ids is not None:
        statement = statement.where(CashSession.branch_id.in_([uuid.UUID(value) for value in branch_ids]))
    elif not settings.edge_mode and not db.info.get("edge_replay"):
        from app.models.edge import StoreNode
        managed = (await db.scalars(select(StoreNode).where(StoreNode.active.is_(True)))).all()
        managed_branches = {uuid.UUID(value) for node in managed for value in (node.branch_ids or [])}
        if managed_branches:
            statement = statement.where(CashSession.branch_id.not_in(managed_branches))
    sessions = (await db.scalars(statement.order_by(CashSession.work_period_ends_at).with_for_update(
        skip_locked=True))).all()
    for session in sessions:
        totals = await _cash_session_totals(db, session.tenant_id, session)
        session.expected_cash = totals["expected_cash"]
        session.closing_cash = None
        session.closed_at = closed_at
        session.closing_notes = (
            "Automatically closed when the scheduled work period ended; "
            "physical cash was not counted."
        )
        session.status = "auto_closed"
        session.closure_reason = "work_period_elapsed"
        point = await db.get(CashPoint, session.cash_point_id) if session.cash_point_id else None
        await audit(db, session.tenant_id, "cash_session.auto_closed", "cash_session", str(session.id), {
            "scheduled_close_at": session.work_period_ends_at.isoformat() if session.work_period_ends_at else None,
            "closed_at": closed_at.isoformat(), "expected_cash": str(totals["expected_cash"]),
            "cash_point_number": point.number if point else None,
            "sales_count": totals["sales_count"], "gross_sales": str(totals["gross_sales"]),
            "refund_total": str(totals["refund_total"]),
            "net_sales": str(totals["gross_sales"] - totals["refund_total"]),
            "payments_by_method": {method: str(amount) for method, amount in totals["payments_by_method"].items()},
        }, "system:pos-session-worker")
    return len(sessions)


async def refund_sale(db: AsyncSession, tenant_id: uuid.UUID, sale_id: uuid.UUID,
                      payload: dict[str, Any], device_id: str):
    requested_return_id = payload.get("sale_return_id")
    if requested_return_id:
        existing_refund = await db.scalar(select(SaleReturn).where(
            SaleReturn.id == uuid.UUID(str(requested_return_id))).with_for_update())
        if existing_refund:
            if existing_refund.tenant_id != tenant_id or existing_refund.sale_id != sale_id:
                raise ValueError("sale return id belongs to a different transaction")
            return {"sale_return_id": str(existing_refund.id), "sale_id": str(sale_id),
                    "total": str(existing_refund.total), "duplicate": True}
    sale = await db.scalar(select(Sale).where(
        Sale.id == sale_id, Sale.tenant_id == tenant_id).with_for_update())
    if not sale or sale.status in {"refunded", "voided"}:
        raise ValueError("sale is not refundable")
    refund_method = payload.get("refund_method", "cash")
    condition = payload.get("item_condition", "resellable")
    cash_session_id = payload.get("cash_session_id")
    if refund_method not in {"cash", "card", "bank_transfer", "credit_note"}:
        raise ValueError("unsupported refund method")
    if condition not in {"resellable", "damaged", "expired"}:
        raise ValueError("unsupported returned item condition")
    if refund_method == "cash" and not cash_session_id:
        raise ValueError("an open cash session is required for a cash refund")
    # A till is only affected when physical cash is handed back.  Do not retain
    # a stale session selection when a user switches the refund method in the
    # return screen.
    if refund_method != "cash":
        cash_session_id = None
    if cash_session_id:
        cash_session = await db.scalar(select(CashSession).where(
            CashSession.id == uuid.UUID(str(cash_session_id)), CashSession.tenant_id == tenant_id,
            CashSession.branch_id == sale.branch_id, CashSession.status == "open"))
        if not cash_session:
            raise ValueError("selected cash session is not open for this branch")
        if (cash_session.work_period_ends_at
                and cash_session.work_period_ends_at <= business_now()):
            raise ValueError("selected cash session work period has ended")
        refunded_by_user_id = payload.get("refunded_by_user_id")
        if not refunded_by_user_id or cash_session.operator_id != uuid.UUID(str(refunded_by_user_id)):
            raise ValueError("selected cash session belongs to another cashier")
    sale_lines = (await db.scalars(select(SaleLine).where(SaleLine.sale_id == sale.id))).all()
    by_product = {str(line.product_id): line for line in sale_lines}
    products = (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id,
        Product.id.in_([line.product_id for line in sale_lines]),
    ))).all()
    products_by_id = {str(product.id): product for product in products}
    prior_returns = (await db.execute(select(SaleReturnLine).join(
        SaleReturn, SaleReturn.id == SaleReturnLine.sale_return_id).where(
        SaleReturn.sale_id == sale.id, SaleReturn.status == "posted"))).scalars().all()
    returned_by_product: dict[str, Decimal] = {}
    for prior in prior_returns:
        key = str(prior.product_id)
        returned_by_product[key] = returned_by_product.get(key, Decimal(0)) + Decimal(prior.quantity)
    requested_by_product: dict[str, Decimal] = {}
    for raw in payload.get("lines", []):
        product_id = str(raw["product_id"])
        quantity = Decimal(str(raw["quantity"]))
        requested_by_product[product_id] = requested_by_product.get(product_id, Decimal(0)) + quantity

    if not requested_by_product:
        raise ValueError("refund requires at least one line")

    # Validate the complete request before creating movements.  In particular,
    # a caller must not be able to repeat a product in two payload lines and
    # receive more than the original quantity.
    for product_id, quantity in requested_by_product.items():
        line = by_product.get(product_id)
        product = products_by_id.get(product_id)
        already_returned = returned_by_product.get(product_id, Decimal(0))
        if not line or not product or quantity <= 0 or quantity + already_returned > line.quantity:
            raise ValueError("refund quantity exceeds sale quantity")
        validate_sale_quantity(product, quantity)

    # Everything below is computed before any row is written, so a rejected
    # refund never leaves a partial return receipt behind.
    payments = (await db.scalars(select(Payment).where(Payment.sale_id == sale.id))).all()
    paid_portion = sum((Decimal(payment.amount) for payment in payments
                        if payment.method != "credit"), Decimal("0.00"))
    prior_posted_ids = sorted({line.sale_return_id for line in prior_returns})
    refunded_to_tender, refunded_to_ar = await _posted_refund_split(
        db, tenant_id, prior_posted_ids)

    allocations = _refund_allocations(sale, [
        (quantity, Decimal(by_product[product_id].unit_price or 0))
        for product_id, quantity in requested_by_product.items()
    ])
    prior_total = sum((net + tax for net, tax in _refund_allocations(sale, [
        (Decimal(line.quantity), Decimal(line.unit_price or 0)) for line in prior_returns
    ])), Decimal("0.00"))
    refund_total = sum((net + tax for net, tax in allocations), Decimal("0.00"))
    # The final return of a sale absorbs the cumulative rounding residual so
    # that all refunds together return exactly what the customer paid.
    if all(
        returned_by_product.get(str(sale_line.product_id), Decimal(0))
        + requested_by_product.get(str(sale_line.product_id), Decimal(0)) >= Decimal(sale_line.quantity)
        for sale_line in sale_lines
    ):
        residual = Decimal(sale.total) - prior_total - refund_total
        if residual:
            index = max(range(len(allocations)), key=lambda i: allocations[i][0] + allocations[i][1])
            net, tax = allocations[index]
            adjusted = net + tax + residual
            allocations[index] = (adjusted if adjusted > 0 else Decimal("0.00"), Decimal("0.00"))
        refund_total = sum((net + tax for net, tax in allocations), Decimal("0.00"))
    total_net = sum((net for net, _ in allocations), Decimal("0.00"))
    total_tax = sum((tax for _, tax in allocations), Decimal("0.00"))
    to_tender = min(refund_total, max(paid_portion - refunded_to_tender, Decimal("0.00")))
    to_ar = refund_total - to_tender
    if refund_method in {"cash", "card", "bank_transfer"} and refund_total > 0 and to_tender <= 0:
        # A cash-like refund must actually move money from the tender. When no
        # paid balance remains, the outstanding credit balance is refunded
        # against the customer's account instead.
        raise ValueError("the sale's paid balance has already been refunded; "
                         "refund the remaining credit balance as a credit note")
    credit_receivables: list[Receivable] = []
    if to_ar > 0:
        credit_receivables = (await db.scalars(select(Receivable).where(
            Receivable.tenant_id == tenant_id, Receivable.source_type == "pos_credit_sale",
            Receivable.source_id == sale.id,
            Receivable.status.in_(["open", "partially_paid"])).order_by(
                Receivable.created_at, Receivable.id))).all()
        outstanding = sum((Decimal(receivable.amount) - Decimal(receivable.received_amount or 0)
                           for receivable in credit_receivables), Decimal("0.00"))
        if outstanding < to_ar:
            raise ValueError(
                "refund exceeds the customer's outstanding credit balance; "
                "settle the account before refunding")

    returned_cost = Decimal(0)
    refund = SaleReturn(id=uuid.UUID(str(requested_return_id)) if requested_return_id else None,
                        tenant_id=tenant_id, sale_id=sale.id, branch_id=sale.branch_id,
                        cash_session_id=uuid.UUID(str(cash_session_id)) if cash_session_id else None,
                        refunded_by_user_id=uuid.UUID(str(payload["refunded_by_user_id"]))
                        if payload.get("refunded_by_user_id") else None,
                        refund_method=refund_method, item_condition=condition,
                        reason=payload.get("reason", "customer return"), total=0)
    db.add(refund)
    await db.flush()
    for product_id, quantity in requested_by_product.items():
        line = by_product[product_id]
        line_total = money(quantity * line.unit_price)
        line_cost = money(quantity * Decimal(line.unit_cost or 0))
        return_line = SaleReturnLine(sale_return_id=refund.id, source_sale_line_id=line.id,
                                     product_id=line.product_id, quantity=quantity,
                                     unit_price=line.unit_price, unit_cost=line.unit_cost,
                                     line_total=line_total)
        db.add(return_line)
        await db.flush()
        if condition == "resellable":
            line_cost = await _restore_sale_line_stock(
                db, tenant_id, sale.branch_id, line, quantity, device_id,
                "sale_return_line", return_line.id, str(sale.receipt_number),
            )
        returned_cost += line_cost
    refund.total = refund_total
    posted_returns = (await db.scalars(select(SaleReturn).where(
        SaleReturn.sale_id == sale.id, SaleReturn.status == "posted"))).all()
    total_returned = sum((Decimal(item.total) for item in posted_returns), Decimal(0))
    if total_returned >= sale.total:
        sale.status = "refunded"
    else:
        sale.status = "partially_refunded"
    journal = JournalEntry(tenant_id=tenant_id, reference_type="sale_return", reference_id=refund.id,
                           description=f"Refund for {sale.receipt_number}")
    db.add(journal)
    await db.flush()
    if refund_total > 0:
        revenue = await account(db, tenant_id, "4000", "Sales revenue", "income")
        db.add(JournalLine(journal_entry_id=journal.id, account_id=revenue.id,
                           debit=total_net, credit=0))
        if total_tax > 0:
            vat_payable = await account(db, tenant_id, "2205", "VAT payable", "liability")
            db.add(JournalLine(journal_entry_id=journal.id, account_id=vat_payable.id,
                               debit=total_tax, credit=0))
        if to_tender > 0:
            settlement_account = (await account(db, tenant_id, "2200", "Customer credit notes", "liability")
                                  if refund_method == "credit_note"
                                  else await tender_account(db, tenant_id, refund_method))
            db.add(JournalLine(journal_entry_id=journal.id, account_id=settlement_account.id,
                               debit=0, credit=to_tender))
        if to_ar > 0:
            receivable_account = await tender_account(db, tenant_id, "credit")
            db.add(JournalLine(journal_entry_id=journal.id, account_id=receivable_account.id,
                               debit=0, credit=to_ar))
    # A fully discounted sale refunds no money; the journal still exists for
    # the COGS lines and the audit trail.
    if condition == "resellable" and returned_cost:
        inventory = await account(db, tenant_id, "1200", "Inventory", "asset")
        cogs = await account(db, tenant_id, "5000", "Cost of goods sold", "expense")
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                           debit=returned_cost, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=cogs.id,
                           debit=0, credit=returned_cost))
    remaining_ar = to_ar
    for receivable in credit_receivables:
        if remaining_ar <= 0:
            break
        relief = min(remaining_ar, Decimal(receivable.amount) - Decimal(receivable.received_amount or 0))
        if relief <= 0:
            continue
        receivable.amount = Decimal(receivable.amount) - relief
        if Decimal(receivable.amount) <= 0:
            # Fully credit-noted: the document no longer represents a debt.
            receivable.status = "voided"
        elif Decimal(receivable.received_amount or 0) >= Decimal(receivable.amount):
            receivable.status = "paid"
        remaining_ar -= relief
    await audit(db, tenant_id, "sale.refunded", "sale_return", str(refund.id), {
        "sale_id": str(sale.id), "total": str(refund_total), "status": sale.status,
        "refund_method": refund_method, "item_condition": condition,
        "returned_to_stock": condition == "resellable",
        "revenue_reversed": str(total_net), "vat_reversed": str(total_tax),
        "refunded_to_tender": str(to_tender), "refunded_to_credit": str(to_ar),
        "journal_entry_id": str(journal.id),
    }, device_id)
    await reverse_sale_loyalty(db, tenant_id, sale, refund.id, refund_total,
                               uuid.UUID(str(payload["refunded_by_user_id"]))
                               if payload.get("refunded_by_user_id") else None)
    return {"sale_return_id": str(refund.id), "sale_id": str(sale.id), "total": str(refund_total)}


async def void_sale(db: AsyncSession, tenant_id: uuid.UUID, sale_id: uuid.UUID,
                    reason: str, device_id: str) -> dict[str, str]:
    """Void an erroneous receipt without erasing its stock, financial, or audit history."""
    sale = await db.scalar(select(Sale).where(
        Sale.id == sale_id, Sale.tenant_id == tenant_id).with_for_update())
    if not sale or sale.status == "voided":
        raise ValueError("sale receipt is not available to void")
    active_return = await db.scalar(select(SaleReturn.id).where(
        SaleReturn.sale_id == sale.id, SaleReturn.status == "posted").limit(1))
    if active_return:
        raise ValueError("void the related return receipt before voiding this sale")
    sale_lines = (await db.scalars(select(SaleLine).where(SaleLine.sale_id == sale.id))).all()
    if not sale_lines:
        raise ValueError("sale receipt has no lines to void")
    for line in sale_lines:
        await _restore_sale_line_stock(
            db, tenant_id, sale.branch_id, line, Decimal(line.quantity), device_id,
            "sale_void_line", sale.id, reason,
        )
    revenue = await account(db, tenant_id, "4000", "Sales revenue", "income")
    inventory = await account(db, tenant_id, "1200", "Inventory", "asset")
    cogs = await account(db, tenant_id, "5000", "Cost of goods sold", "expense")
    journal = JournalEntry(tenant_id=tenant_id, reference_type="sale_void", reference_id=sale.id,
                           description=f"Voided sale {sale.receipt_number}: {reason}")
    db.add(journal)
    await db.flush()
    db.add(JournalLine(journal_entry_id=journal.id, account_id=revenue.id,
                       debit=money(sale.subtotal - sale.discount), credit=0))
    if sale.tax_amount:
        vat_payable = await account(db, tenant_id, "2205", "VAT payable", "liability")
        db.add(JournalLine(journal_entry_id=journal.id, account_id=vat_payable.id,
                           debit=sale.tax_amount, credit=0))
    payments = (await db.scalars(select(Payment).where(Payment.sale_id == sale.id))).all()
    for payment in payments:
        settlement = await tender_account(db, tenant_id, payment.method)
        db.add(JournalLine(journal_entry_id=journal.id, account_id=settlement.id,
                           debit=0, credit=payment.amount))
        if payment.method == "credit":
            receivables = (await db.scalars(select(Receivable).where(
                Receivable.tenant_id == tenant_id, Receivable.reference == sale.receipt_number,
                Receivable.status == "open"))).all()
            for receivable in receivables:
                receivable.status = "voided"
    reversed_cost = sum((Decimal(line.unit_cost or 0) * Decimal(line.quantity)
                         for line in sale_lines), Decimal(0))
    if reversed_cost:
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                           debit=reversed_cost, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=cogs.id,
                           debit=0, credit=reversed_cost))
    sale.status = "voided"
    await audit(db, tenant_id, "sale.voided", "sale", str(sale.id), {
        "receipt_number": sale.receipt_number, "total": str(sale.total),
        "reason": reason, "journal_entry_id": str(journal.id),
    }, device_id)
    return {"sale_id": str(sale.id), "status": sale.status, "journal_entry_id": str(journal.id)}


async def void_sale_return(db: AsyncSession, tenant_id: uuid.UUID, return_id: uuid.UUID,
                           reason: str, device_id: str) -> dict[str, str]:
    """Void an erroneous return and restore the original sale's refundable balance."""
    refund = await db.scalar(select(SaleReturn).where(
        SaleReturn.id == return_id, SaleReturn.tenant_id == tenant_id).with_for_update())
    if not refund or refund.status != "posted":
        raise ValueError("return receipt is not available to void")
    sale = await db.scalar(select(Sale).where(Sale.id == refund.sale_id).with_for_update())
    if not sale or sale.status == "voided":
        raise ValueError("original sale is not available")
    lines = (await db.scalars(select(SaleReturnLine).where(
        SaleReturnLine.sale_return_id == refund.id))).all()
    if refund.item_condition == "resellable":
        for line in lines:
            movements = [movement for movement in await _movement_allocations(
                db, "sale_return_line", line.id,
            ) if Decimal(movement.quantity or 0) > 0]
            if not movements:
                await adjust_stock(db, tenant_id, {
                    "branch_id": str(refund.branch_id), "product_id": str(line.product_id),
                    "quantity": str(-Decimal(line.quantity)), "batch_number": None,
                    "unit_cost": str(line.unit_cost or 0), "movement_type": "sale_return_void",
                    "reason": reason,
                }, device_id, "sale_return_void", refund.id)
                continue
            for movement in movements:
                await adjust_stock(db, tenant_id, {
                    "branch_id": str(refund.branch_id), "product_id": str(line.product_id),
                    "quantity": str(-Decimal(movement.quantity)),
                    "batch_number": movement.batch_number,
                    "unit_cost": str(movement.unit_cost or line.unit_cost or 0),
                    "movement_type": "sale_return_void", "reason": reason,
                }, device_id, "sale_return_void", refund.id)
    revenue = await account(db, tenant_id, "4000", "Sales revenue", "income")
    inventory = await account(db, tenant_id, "1200", "Inventory", "asset")
    cogs = await account(db, tenant_id, "5000", "Cost of goods sold", "expense")
    settlement_account = (await account(db, tenant_id, "2200", "Customer credit notes", "liability")
                          if refund.refund_method == "credit_note"
                          else await tender_account(db, tenant_id, refund.refund_method))
    journal = JournalEntry(tenant_id=tenant_id, reference_type="sale_return_void",
                           reference_id=refund.id,
                           description=f"Voided return for {sale.receipt_number}: {reason}")
    db.add(journal)
    await db.flush()
    # Reversal mirrors the original refund journal. Returns posted before the
    # discount/tax allocation change store gross totals; those reverse gross,
    # exactly as they were posted.
    void_parts = _refund_allocations(sale, [
        (Decimal(line.quantity), Decimal(line.unit_price or 0)) for line in lines
    ])
    void_net = sum((net for net, _ in void_parts), Decimal("0.00"))
    void_tax = sum((tax for _, tax in void_parts), Decimal("0.00"))
    void_to_tender, void_to_ar = (Decimal("0.00"), Decimal("0.00"))
    if Decimal(refund.total) == void_net + void_tax:
        void_to_tender, void_to_ar = await _posted_refund_split(db, tenant_id, [refund.id])
        if void_to_tender > 0:
            db.add(JournalLine(journal_entry_id=journal.id, account_id=settlement_account.id,
                               debit=void_to_tender, credit=0))
        if void_to_ar > 0:
            receivable_account = await tender_account(db, tenant_id, "credit")
            db.add(JournalLine(journal_entry_id=journal.id, account_id=receivable_account.id,
                               debit=void_to_ar, credit=0))
        if void_net > 0:
            db.add(JournalLine(journal_entry_id=journal.id, account_id=revenue.id,
                               debit=0, credit=void_net))
        if void_tax > 0:
            vat_payable = await account(db, tenant_id, "2205", "VAT payable", "liability")
            db.add(JournalLine(journal_entry_id=journal.id, account_id=vat_payable.id,
                               debit=0, credit=void_tax))
    else:
        db.add(JournalLine(journal_entry_id=journal.id, account_id=settlement_account.id,
                           debit=refund.total, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=revenue.id,
                           debit=0, credit=refund.total))
    if void_to_ar > 0:
        # Re-open the receivable documents the refund credited, most recently
        # depleted first, and restore each document's status from its balance.
        receivables = (await db.scalars(select(Receivable).where(
            Receivable.tenant_id == tenant_id, Receivable.source_type == "pos_credit_sale",
            Receivable.source_id == sale.id).order_by(
                Receivable.created_at.desc(), Receivable.id.desc()))).all()
        remaining = void_to_ar
        for receivable in receivables:
            if remaining <= 0:
                break
            receivable.amount = Decimal(receivable.amount) + remaining
            received = Decimal(receivable.received_amount or 0)
            amount = Decimal(receivable.amount)
            if amount <= 0:
                receivable.status = "voided"
            elif received >= amount:
                receivable.status = "paid"
            elif received > 0:
                receivable.status = "partially_paid"
            else:
                receivable.status = "open"
            remaining = Decimal("0.00")
    reversed_return_cost = sum((Decimal(line.unit_cost or 0) * Decimal(line.quantity)
                                for line in lines), Decimal(0))
    if refund.item_condition == "resellable" and reversed_return_cost:
        db.add(JournalLine(journal_entry_id=journal.id, account_id=cogs.id,
                           debit=reversed_return_cost, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                           debit=0, credit=reversed_return_cost))
    refund.status = "voided"
    posted_returns = (await db.scalars(select(SaleReturn).where(
        SaleReturn.sale_id == sale.id, SaleReturn.status == "posted"))).all()
    active_return_total = sum((Decimal(item.total) for item in posted_returns), Decimal(0))
    sale.status = "refunded" if active_return_total >= sale.total else (
        "partially_refunded" if active_return_total > 0 else "posted")
    await audit(db, tenant_id, "sale_return.voided", "sale_return", str(refund.id), {
        "sale_id": str(sale.id), "total": str(refund.total), "reason": reason,
        "journal_entry_id": str(journal.id), "sale_status": sale.status,
    }, device_id)
    return {"sale_return_id": str(refund.id), "status": refund.status,
            "sale_status": sale.status, "journal_entry_id": str(journal.id)}


async def held_sale_details(db: AsyncSession, record: HeldSale) -> dict[str, Any]:
    """Return a parked basket without implying that stock was reserved."""
    customer = await db.get(Customer, record.customer_id) if record.customer_id else None
    lines = (await db.execute(select(HeldSaleLine, Product).join(
        Product, Product.id == HeldSaleLine.product_id).where(
        HeldSaleLine.held_sale_id == record.id))).all()
    return {
        "id": str(record.id), "reference": record.reference, "branch_id": str(record.branch_id),
        "customer_id": str(record.customer_id) if record.customer_id else None,
        "customer_name": customer.name if customer else None,
        "cash_session_id": str(record.cash_session_id) if record.cash_session_id else None,
        "status": record.status, "note": record.note, "subtotal": str(record.subtotal),
        "line_count": record.line_count, "created_at": record.created_at.isoformat() if record.created_at else None,
        "lines": [{"product_id": str(line.product_id), "name": product.name,
                   "stock_code": product.sku, "barcode": product.barcode,
                   "quantity": str(line.quantity), "unit_price": str(line.unit_price)}
                  for line, product in lines],
    }


async def create_held_sale(db: AsyncSession, tenant_id: uuid.UUID, user_id: uuid.UUID,
                           payload: dict[str, Any], device_id: str) -> dict[str, Any]:
    """Park a basket for later.  Holding never reserves or reduces stock."""
    branch_id = uuid.UUID(str(payload["branch_id"]))
    branch = await db.scalar(select(Branch).where(Branch.id == branch_id, Branch.tenant_id == tenant_id,
                                                  Branch.active.is_(True)))
    if not branch:
        raise ValueError("branch is not available in this tenant")
    customer_id = payload.get("customer_id")
    if customer_id:
        customer = await db.scalar(select(Customer).where(
            Customer.id == uuid.UUID(str(customer_id)), Customer.tenant_id == tenant_id))
        if not customer:
            raise ValueError("customer is not available in this tenant")
        if not customer.active:
            raise ValueError("customer is inactive; contact an administrator for clarification")
    raw_lines = payload.get("lines", [])
    if not raw_lines:
        raise ValueError("a held sale needs at least one item")
    product_ids = [uuid.UUID(str(line["product_id"])) for line in raw_lines]
    products = (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id, Product.id.in_(product_ids), Product.active.is_(True),
        Product.pos_enabled.is_(True)))).all()
    products_by_id = {product.id: product for product in products}
    subtotal = Decimal(0)
    prepared: list[tuple[uuid.UUID, Decimal, Decimal]] = []
    for raw in raw_lines:
        product_id = uuid.UUID(str(raw["product_id"]))
        product = products_by_id.get(product_id)
        quantity = Decimal(str(raw["quantity"]))
        unit_price = money(raw["unit_price"])
        if not product or quantity <= 0:
            raise ValueError("invalid product or quantity in held sale")
        validate_sale_quantity(product, quantity)
        # A hold preserves the displayed price, but cannot be used to smuggle
        # an arbitrary override past the checkout permission check.
        approved_price = db.info.get("edge_replay", {}).get("product_prices", {}).get(str(product_id), product.selling_price)
        if unit_price != money(approved_price):
            raise ValueError("held sale price must match the current product price")
        prepared.append((product_id, quantity, unit_price))
        subtotal += money(quantity * unit_price)
    record = HeldSale(
        tenant_id=tenant_id, branch_id=branch_id, created_by_user_id=user_id,
        customer_id=uuid.UUID(str(customer_id)) if customer_id else None,
        cash_session_id=uuid.UUID(str(payload["cash_session_id"])) if payload.get("cash_session_id") else None,
        reference=f"HOLD-{business_now():%Y%m%d}-{uuid.uuid4().hex[:8].upper()}",
        note=(payload.get("note") or "").strip() or None, subtotal=money(subtotal),
        line_count=len(prepared),
    )
    db.add(record)
    await db.flush()
    for product_id, quantity, unit_price in prepared:
        db.add(HeldSaleLine(held_sale_id=record.id, product_id=product_id,
                            quantity=quantity, unit_price=unit_price))
    await audit(db, tenant_id, "sale.held", "held_sale", str(record.id), {
        "reference": record.reference, "branch_id": str(branch_id), "line_count": len(prepared),
        "subtotal": str(record.subtotal), "cash_session_id": str(record.cash_session_id) if record.cash_session_id else None,
    }, device_id)
    await db.flush()
    return await held_sale_details(db, record)


async def cancel_held_sale(db: AsyncSession, tenant_id: uuid.UUID, held_sale_id: uuid.UUID,
                           user_id: uuid.UUID, device_id: str, can_manage: bool) -> dict[str, str]:
    record = await db.scalar(select(HeldSale).where(
        HeldSale.id == held_sale_id, HeldSale.tenant_id == tenant_id).with_for_update())
    if not record or record.status != "held":
        raise ValueError("held sale is no longer available")
    if not can_manage and record.created_by_user_id != user_id:
        raise ValueError("you can cancel only your own held sales")
    record.status = "cancelled"
    await audit(db, tenant_id, "sale_hold.cancelled", "held_sale", str(record.id), {
        "reference": record.reference, "branch_id": str(record.branch_id),
    }, device_id)
    return {"id": str(record.id), "status": record.status}


async def create_sale(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any], device_id: str):
    client_request_id = (payload.get("client_request_id") or "").strip() or None
    if client_request_id:
        previous = await db.scalar(select(Sale).where(
            Sale.tenant_id == tenant_id, Sale.client_request_id == client_request_id))
        if previous:
            previous_session = await db.get(CashSession, previous.cash_session_id) if previous.cash_session_id else None
            previous_point = await db.get(CashPoint, previous_session.cash_point_id) if previous_session and previous_session.cash_point_id else None
            return {"sale_id": str(previous.id), "receipt_number": previous.receipt_number,
                    "cash_point_number": previous_point.number if previous_point else None,
                    "total": str(previous.total), "low_stock": [], "duplicate": True}
    branch_id = uuid.UUID(str(payload["branch_id"]))
    lines = payload.get("lines", [])
    payments = payload.get("payments", [])
    if not lines:
        raise ValueError("a sale requires at least one line")
    if not payments:
        raise ValueError("a sale requires at least one payment")
    branch = await db.scalar(select(Branch).where(Branch.id == branch_id, Branch.tenant_id == tenant_id))
    if not branch or not branch.active:
        raise ValueError("branch is not available in this tenant")
    customer_id = payload.get("customer_id")
    if customer_id:
        customer = await db.scalar(select(Customer).where(
            Customer.id == uuid.UUID(str(customer_id)), Customer.tenant_id == tenant_id))
        if not customer:
            raise ValueError("customer is not available in this tenant")
        if not customer.active:
            raise ValueError("customer is inactive; contact an administrator for clarification")
    cash_session_id = payload.get("cash_session_id")
    if not cash_session_id:
        raise ValueError("open a cash point before completing a sale")
    cash_session = await db.scalar(select(CashSession).where(
        CashSession.id == uuid.UUID(str(cash_session_id)), CashSession.tenant_id == tenant_id,
        CashSession.branch_id == branch_id, CashSession.status == "open"))
    if not cash_session or not cash_session.cash_point_id:
        raise ValueError("cash session must be open at a cash point")
    if cash_session.work_period_ends_at and cash_session.work_period_ends_at <= business_now():
        raise ValueError("cash session work period has ended; open a new terminal session")
    sold_by_user_id = payload.get("sold_by_user_id")
    if not sold_by_user_id or cash_session.operator_id != uuid.UUID(str(sold_by_user_id)):
        raise ValueError("cash session belongs to another cashier")
    cash_point = await db.scalar(select(CashPoint).where(
        CashPoint.id == cash_session.cash_point_id, CashPoint.tenant_id == tenant_id,
        CashPoint.branch_id == branch_id, CashPoint.active.is_(True)))
    if not cash_point:
        raise ValueError("cash point is not available at this branch")
    sale_id = uuid.UUID(str(payload["sale_id"])) if payload.get("sale_id") else uuid.uuid4()
    subtotal = Decimal(0)
    prepared: list[tuple[Product, uuid.UUID, Decimal, Decimal, Decimal, Decimal, list[dict[str, Any]]]] = []
    requested_quantities: dict[uuid.UUID, Decimal] = {}
    for raw in lines:
        product_id = uuid.UUID(str(raw["product_id"]))
        quantity = Decimal(str(raw["quantity"]))
        if quantity <= 0:
            raise ValueError("invalid product or quantity in sale")
        requested_quantities[product_id] = requested_quantities.get(product_id, Decimal(0)) + quantity

    # Hold the inventory rows until this sale is committed. This prevents two
    # tills from both selling the final unit after reading the same balance.
    locked_balances = (await db.scalars(select(StockBalance).where(
        StockBalance.tenant_id == tenant_id,
        StockBalance.branch_id == branch_id,
        StockBalance.product_id.in_(requested_quantities),
    ).order_by(StockBalance.product_id).with_for_update())).all()
    balances_by_product = {balance.product_id: balance for balance in locked_balances}
    for product_id, requested_quantity in requested_quantities.items():
        balance = balances_by_product.get(product_id)
        if not balance or Decimal(balance.quantity or 0) < requested_quantity:
            raise ValueError("item has not been received or has insufficient stock at this branch")

    for raw in lines:
        product_id = uuid.UUID(str(raw["product_id"]))
        product = await db.scalar(select(Product).where(
            Product.id == product_id, Product.tenant_id == tenant_id))
        quantity = Decimal(str(raw["quantity"]))
        if not product or not product.active or not product.pos_enabled or quantity <= 0:
            raise ValueError("invalid product or quantity in sale")
        validate_sale_quantity(product, quantity)
        unit_price = money(raw.get("unit_price") or product.selling_price)
        approved_price = db.info.get("edge_replay", {}).get("product_prices", {}).get(str(product_id), product.selling_price)
        if unit_price != money(approved_price) and not (payload.get("price_override_reason") or "").strip():
            raise ValueError("a price override requires a reason")
        allocations = await allocate_stock_batches(
            db, tenant_id, branch_id, product_id, quantity, product,
        )
        # Capture the weighted cost from the actual FEFO allocations. Later
        # supplier-price changes must not rewrite a posted receipt's margin.
        allocated_cost = sum((entry["quantity"] * entry["unit_cost"] for entry in allocations), Decimal(0))
        unit_cost = money(allocated_cost / quantity) if quantity else money(product.cost_price)
        line_total = money(unit_price * quantity)
        subtotal += line_total
        prepared.append((product, product_id, quantity, unit_price, line_total, unit_cost, allocations))
    # Automatic promotions are evaluated server-side from the configured
    # register: the client cannot post an inflated discount by editing its
    # own basket, and overlapping promotions never stack (best wins).
    promotion_discount, promotions_by_line = await evaluate_basket(
        db, tenant_id, branch_id,
        [{"product": item[0], "quantity": item[2], "unit_price": item[3]} for item in prepared],
    )
    discount = money(payload.get("discount", 0))
    if discount and not (payload.get("discount_reason") or "").strip():
        raise ValueError("a discount requires a reason")
    loyalty_points_to_redeem = Decimal(str(payload.get("loyalty_points_to_redeem") or 0))
    loyalty_discount = await loyalty_redemption_discount(
        db, tenant_id, uuid.UUID(str(customer_id)) if customer_id else None,
        loyalty_points_to_redeem, subtotal - discount - promotion_discount,
    )
    discount += loyalty_discount
    taxable_amount = money(subtotal - discount - promotion_discount)
    # Tax is a declared tenant policy, not a per-request knob: a rate must be
    # approved in the tax-rate register before any sale can charge it. Without
    # this, an empty register would let a client post an arbitrary VAT
    # liability on every sale.
    tax_rate = Decimal(str(payload.get("tax_rate") or 0))
    if tax_rate:
        approved_rates = set((await db.scalars(select(TaxRate.rate).where(
            TaxRate.tenant_id == tenant_id, TaxRate.active.is_(True)))).all())
        if not approved_rates:
            raise ValueError(
                "no approved tax rates are configured for this company; "
                "add the rate to the tax register before charging tax")
        if tax_rate not in approved_rates:
            raise ValueError(
                f"tax rate {tax_rate}% is not an approved rate for this company")
    tax_amount = money(taxable_amount * tax_rate / Decimal(100))
    total = money(taxable_amount + tax_amount)
    if total < 0:
        raise ValueError("discount cannot exceed subtotal")
    paid = sum((money(item["amount"]) for item in payments), Decimal(0))
    if paid != total:
        raise ValueError(f"payment total {paid} does not match sale total {total}")
    walkin_credit = False
    credit_payments = [payment for payment in payments if payment["method"] == "credit"]
    if credit_payments and not customer_id:
        # Walk-in credit lands on the canonical bucket customer: the creditor
        # is tracked and repayable without forcing a buyer record at the till.
        customer_id = (await unknown_customer(db, tenant_id)).id
        walkin_credit = True
    if credit_payments and customer_id:
        await enforce_credit_limit(
            db, tenant_id, uuid.UUID(str(customer_id)),
            sum((money(payment["amount"]) for payment in credit_payments), Decimal(0)))
    receipt = payload.get("receipt_number") or (
        f"CP{cash_point.number:02d}-{business_now():%Y%m%d}-{sale_id.hex[:8].upper()}"
    )
    employee_id = payload.get("employee_id")
    held_sale_id = payload.get("held_sale_id")
    held_sale: HeldSale | None = None
    if held_sale_id:
        held_sale = await db.scalar(select(HeldSale).where(
            HeldSale.id == uuid.UUID(str(held_sale_id)), HeldSale.tenant_id == tenant_id).with_for_update())
        if not held_sale or held_sale.status != "held" or held_sale.branch_id != branch_id:
            raise ValueError("held sale is no longer available for this branch")
        if held_sale.created_by_user_id and held_sale.created_by_user_id != uuid.UUID(str(sold_by_user_id)):
            raise ValueError("held sale belongs to another cashier")
    sale = Sale(id=sale_id, tenant_id=tenant_id, branch_id=branch_id,
                sold_by_user_id=uuid.UUID(str(sold_by_user_id)) if sold_by_user_id else None,
                customer_id=uuid.UUID(str(customer_id)) if customer_id else None,
                employee_id=uuid.UUID(str(employee_id)) if employee_id else None,
                cash_session_id=cash_session.id,
                receipt_number=receipt, client_request_id=client_request_id,
                subtotal=subtotal, discount=discount, promotion_discount=promotion_discount,
                discount_reason=("; ".join(item for item in [
                    (payload.get("discount_reason") or "").strip(),
                    f"Loyalty redemption ({loyalty_points_to_redeem} points)" if loyalty_points_to_redeem else "",
                ]) or None),
                tax_rate=tax_rate, tax_amount=tax_amount, total=total)
    # The uniqueness check above handles normal retries.  The savepoint also
    # makes two simultaneous clicks safe: the loser returns the winner's
    # receipt instead of posting inventory and revenue twice.
    try:
        async with db.begin_nested():
            db.add(sale)
            await db.flush()
    except IntegrityError:
        if not client_request_id:
            raise
        previous = await db.scalar(select(Sale).where(
            Sale.tenant_id == tenant_id, Sale.client_request_id == client_request_id))
        if not previous:
            raise
        return {"sale_id": str(previous.id), "receipt_number": previous.receipt_number,
                "cash_point_number": cash_point.number, "total": str(previous.total),
                "low_stock": [], "duplicate": True}
    if any(payment["method"] == "gift_card" for payment in payments):
        # After the sale exists and duplicates are resolved: any card failure
        # here rolls the entire sale back, so a card is never debited for a
        # receipt that was not posted.
        from app.services.gift_cards import redeem_gift_cards_for_sale
        await redeem_gift_cards_for_sale(db, tenant_id, payments, sale.id, device_id)
    low_stock = []
    reported_low_stock: set[uuid.UUID] = set()
    total_cost = Decimal(0)
    for line_index, (product, product_id, quantity, unit_price, line_total, unit_cost, allocations) in enumerate(prepared):
        applied_promotion_id, line_promo_discount = promotions_by_line.get(line_index, (None, Decimal("0.00")))
        sale_line = SaleLine(sale_id=sale.id, product_id=product_id, quantity=quantity,
                             promotion_id=applied_promotion_id,
                             line_discount=line_promo_discount,
                             unit_price=unit_price, unit_cost=unit_cost, line_total=line_total)
        db.add(sale_line)
        await db.flush()
        remaining = Decimal(0)
        for allocation in allocations:
            adjustment = await adjust_stock(db, tenant_id, {
                "branch_id": str(branch_id), "product_id": str(product_id),
                "quantity": str(-allocation["quantity"]), "movement_type": "sale",
                "batch_number": allocation["batch_number"],
                "unit_cost": str(allocation["unit_cost"]), "reason": receipt,
            }, device_id, "sale_line", sale_line.id)
            remaining = Decimal(adjustment["balance"])
        if product_id not in reported_low_stock and (
            remaining < LOW_STOCK_QUANTITY or remaining <= product.reorder_level
        ):
            reported_low_stock.add(product_id)
            low_stock.append({"product_id": str(product_id), "name": product.name,
                              "stock_code": product.sku, "quantity": str(remaining),
                              "unit": product.unit, "reorder_level": product.reorder_level})
        total_cost += money(unit_cost * quantity)
    for payment in payments:
        db.add(Payment(sale_id=sale.id, method=payment["method"],
                       amount=money(payment["amount"]), reference=payment.get("reference")))
    revenue = await account(db, tenant_id, "4000", "Sales revenue", "income")
    vat_payable = await account(db, tenant_id, "2205", "VAT payable", "liability")
    inventory = await account(db, tenant_id, "1200", "Inventory", "asset")
    cogs = await account(db, tenant_id, "5000", "Cost of goods sold", "expense")
    journal = JournalEntry(tenant_id=tenant_id, reference_type="sale", reference_id=sale.id,
                           description=f"Sale {receipt}")
    db.add(journal)
    await db.flush()
    for payment in payments:
        amount = money(payment["amount"])
        # A fully discounted sale has a zero total: skip zero-value lines so
        # the one-sided journal-line check is not violated.
        if amount <= 0:
            continue
        settlement = await tender_account(db, tenant_id, payment["method"])
        db.add(JournalLine(journal_entry_id=journal.id, account_id=settlement.id, debit=amount, credit=0))
        if payment["method"] == "credit":
            db.add(Receivable(
                tenant_id=tenant_id, customer_id=uuid.UUID(str(customer_id)),
                reference=receipt, description=f"POS credit sale {receipt}", amount=amount,
                received_amount=0, status="open", branch_id=branch_id, due_date=business_today(),
                source_type="pos_credit_sale", source_id=sale.id, source_journal_entry_id=journal.id,
            ))
    if taxable_amount > 0:
        db.add(JournalLine(journal_entry_id=journal.id, account_id=revenue.id, debit=0, credit=taxable_amount))
    if tax_amount:
        db.add(JournalLine(journal_entry_id=journal.id, account_id=vat_payable.id, debit=0, credit=tax_amount))
    if total_cost:
        db.add(JournalLine(journal_entry_id=journal.id, account_id=cogs.id, debit=total_cost, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id, debit=0, credit=total_cost))
    if held_sale:
        held_sale.status = "completed"
        await audit(db, tenant_id, "sale_hold.completed", "held_sale", str(held_sale.id), {
            "reference": held_sale.reference, "sale_id": str(sale.id), "receipt_number": receipt,
        }, device_id)
    # The walk-in bucket never earns or spends loyalty points.
    if not walkin_credit:
        await award_sale_loyalty(db, tenant_id, sale.customer_id, sale.id, total,
                                  sale.sold_by_user_id)
        await redeem_sale_loyalty(db, tenant_id, sale.customer_id, sale.id,
                                   loyalty_points_to_redeem, sale.sold_by_user_id)
    await audit(db, tenant_id, "sale.posted", "sale", str(sale.id), {
        "receipt_number": receipt, "total": str(total), "line_count": len(lines),
        "cash_point_number": cash_point.number, "discount": str(discount),
        "promotion_discount": str(promotion_discount),
        "loyalty_points_redeemed": str(loyalty_points_to_redeem),
        "discount_reason": sale.discount_reason, "tax_rate": str(tax_rate),
        "tax_amount": str(tax_amount), "price_override_reason": payload.get("price_override_reason"),
        "payments": [{"method": item["method"], "amount": str(money(item["amount"]))} for item in payments],
    }, device_id)
    if payload.get("quote_id"):
        # Stamp the quote exactly once; a race with another conversion rolls
        # this sale back so a quote can never turn into two receipts.
        from app.services.quotes import mark_quote_converted
        await mark_quote_converted(db, tenant_id, uuid.UUID(str(payload["quote_id"])),
                                   sale.id, device_id)
    return {"sale_id": str(sale.id), "receipt_number": receipt,
            "cash_point_number": cash_point.number, "total": str(total),
            "promotion_discount": str(promotion_discount),
            "low_stock": low_stock, "duplicate": False}


__all__ = ["cancel_held_sale", "close_cash_session", "close_due_cash_sessions", "create_held_sale", "create_sale",
           "held_sale_details", "open_cash_session", "refund_sale", "void_sale", "void_sale_return"]


SETTLEMENT_METHODS = {
    "1000": "Cash", "1010": "Card", "1020": "Bank transfer", "1030": "Mobile money",
}
RECENT_PAYMENTS_LIMIT = 100


async def outstanding_credit(db: AsyncSession, tenant_id: uuid.UUID,
                             customer_id: uuid.UUID) -> Decimal:
    """Total unpaid POS-credit balance currently carried by one customer."""
    rows = (await db.execute(select(Receivable.amount, Receivable.received_amount).where(
        Receivable.tenant_id == tenant_id, Receivable.customer_id == customer_id,
        Receivable.source_type == "pos_credit_sale",
        Receivable.status.in_(["open", "partially_paid"])))).all()
    return money(sum((Decimal(amount) - Decimal(received or 0) for amount, received in rows), Decimal(0)))


async def enforce_credit_limit(db: AsyncSession, tenant_id: uuid.UUID,
                               customer_id: uuid.UUID, new_credit: Decimal) -> None:
    """Reject a credit sale that would push the customer past their limit.

    A customer without a configured limit is never blocked. The walk-in
    bucket customer is limitable too, which lets a company cap anonymous
    credit as a policy without naming every debtor.
    """
    customer = await db.get(Customer, customer_id)
    if not customer or customer.credit_limit is None:
        return
    outstanding = await outstanding_credit(db, tenant_id, customer_id)
    projected = outstanding + new_credit
    if projected > Decimal(str(customer.credit_limit)):
        label = customer.name if customer.customer_number != WALKIN_CUSTOMER_NUMBER else "Walk-in credit"
        raise ValueError(
            f"credit limit exceeded for {label}: outstanding {outstanding} + {new_credit} "
            f"would exceed the {customer.credit_limit} limit; record a repayment or raise the limit")


async def customer_statement(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID,
                             start: date | None = None, end: date | None = None) -> dict[str, Any]:
    """A printable per-customer credit statement: charges, repayments, balance.

    Rows are dated documents (credit sales) and dated repayments against them.
    The opening balance carries every charge and repayment dated before
    ``start``, so a printed window always reconciles with the live
    outstanding balance regardless of how far back the history goes.
    """
    customer = await db.get(Customer, customer_id)
    if not customer or customer.tenant_id != tenant_id:
        raise ValueError("customer not found")
    receivables = (await db.scalars(select(Receivable).where(
        Receivable.tenant_id == tenant_id, Receivable.customer_id == customer_id,
        Receivable.source_type == "pos_credit_sale",
        Receivable.status.notin_(["voided", "cancelled"])).order_by(Receivable.created_at))).all()
    payment_rows = (await db.scalars(select(LedgerSettlement).where(
        LedgerSettlement.tenant_id == tenant_id,
        LedgerSettlement.receivable_id.in_([r.id for r in receivables] or [uuid.uuid4()])).order_by(
        LedgerSettlement.settled_on, LedgerSettlement.created_at))).all() if receivables else []
    payments_by_document: dict[uuid.UUID, list[LedgerSettlement]] = {}
    for row in payment_rows:
        payments_by_document.setdefault(row.receivable_id, []).append(row)

    def as_date(value) -> date:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        return business_now().date()

    rows: list[dict[str, Any]] = []
    opening_balance = Decimal("0")
    lifetime_charges = Decimal("0")
    lifetime_payments = Decimal("0")
    for receivable in receivables:
        charge_date = as_date(receivable.created_at)
        amount = Decimal(receivable.amount)
        lifetime_charges += amount
        in_window = (start is None or charge_date >= start) and (end is None or charge_date <= end)
        if start is not None and charge_date < start:
            opening_balance += amount
        if in_window:
            rows.append({"date": charge_date.isoformat(), "type": "credit_sale",
                         "reference": receivable.reference, "description": "Credit sale",
                         "charge": str(amount), "payment": "0.00",
                         "status": receivable.status})
        for settlement in payments_by_document.get(receivable.id, []):
            settled_date = as_date(settlement.settled_on)
            paid = Decimal(settlement.amount)
            lifetime_payments += paid
            if start is not None and settled_date < start:
                opening_balance -= paid
            if (start is None or settled_date >= start) and (end is None or settled_date <= end):
                rows.append({"date": settled_date.isoformat(), "type": "repayment",
                             "reference": settlement.reference or receivable.reference,
                             "description": "Payment received",
                             "charge": "0.00", "payment": str(paid),
                             "status": "settled"})
    rows.sort(key=lambda item: (item["date"], 0 if item["type"] == "credit_sale" else 1))
    closing_balance = opening_balance
    for row in rows:
        closing_balance += Decimal(row["charge"]) - Decimal(row["payment"])
    return {
        "customer": {"id": str(customer.id), "customer_number": customer.customer_number,
                     "name": customer.name, "phone": customer.phone, "email": customer.email,
                     "credit_limit": str(customer.credit_limit) if customer.credit_limit is not None else None},
        "period": {"start": start.isoformat() if start else None,
                   "end": end.isoformat() if end else None},
        "opening_balance": str(money(opening_balance)),
        "closing_balance": str(money(closing_balance)),
        "outstanding_balance": str(await outstanding_credit(db, tenant_id, customer_id)),
        "totals": {"charges": str(money(lifetime_charges)), "payments": str(money(lifetime_payments)),
                   "lifetime_balance": str(money(lifetime_charges - lifetime_payments))},
        "rows": rows,
    }


async def credit_accounts(db: AsyncSession, tenant_id: uuid.UUID) -> dict[str, Any]:
    """Who owes what from POS credit sales, grouped per customer.

    Only unpaid documents appear in ``accounts`` — a customer whose every
    receivable is paid has cleared their name from the list. The surrounding
    ``totals`` and ``recent_payments`` keep the full picture (lifetime credit
    given, repayments collected, and the settlement history) on the same
    payload so the creditors page can render it without extra round-trips.
    """
    receivables = (await db.scalars(select(Receivable).where(
        Receivable.tenant_id == tenant_id, Receivable.source_type == "pos_credit_sale",
        Receivable.status.notin_(["voided", "cancelled"])).order_by(
        Receivable.created_at))).all()
    customer_ids = {r.customer_id for r in receivables if r.customer_id}
    customers = {customer.id: customer for customer in (await db.scalars(select(Customer).where(
        Customer.tenant_id == tenant_id, Customer.id.in_(customer_ids)))).all()} \
        if customer_ids else {}
    settlement_rows = (await db.execute(
        select(LedgerSettlement, Receivable.reference, Receivable.customer_id,
               Receivable.status, Account.code, Account.name, User.full_name)
        .join(Receivable, Receivable.id == LedgerSettlement.receivable_id)
        .join(Account, Account.id == LedgerSettlement.payment_account_id)
        .outerjoin(User, User.id == LedgerSettlement.created_by_user_id)
        .where(LedgerSettlement.tenant_id == tenant_id,
               Receivable.tenant_id == tenant_id,
               Receivable.source_type == "pos_credit_sale")
        .order_by(LedgerSettlement.settled_on.desc(), LedgerSettlement.created_at.desc())
    )).all() if receivables else []

    def customer_name(customer_id: uuid.UUID | None) -> str:
        customer = customers.get(customer_id)
        return customer.name if customer else "Unknown customer"

    def method_label(code: str, name: str) -> str:
        return SETTLEMENT_METHODS.get(code, name)

    payments_by_document: dict[uuid.UUID, list[dict[str, Any]]] = {}
    repaid_by_customer: dict[uuid.UUID, Decimal] = {}
    last_payment_by_customer: dict[uuid.UUID, str] = {}
    recent_payments: list[dict[str, Any]] = []
    for settlement, document_reference, debtor_id, document_status, code, name, recorder in settlement_rows:
        payment = {
            "date": settlement.settled_on.isoformat(),
            "amount": str(settlement.amount),
            "method": method_label(code, name),
            "reference": settlement.reference,
            "recorded_by": recorder,
        }
        payments_by_document.setdefault(settlement.receivable_id, []).append(payment)
        repaid_by_customer[debtor_id] = repaid_by_customer.get(debtor_id, Decimal(0)) \
            + Decimal(settlement.amount)
        last_payment_by_customer.setdefault(debtor_id, settlement.settled_on.isoformat())
        recent_payments.append({
            "receivable_id": str(settlement.receivable_id),
            "settled_on": settlement.settled_on.isoformat(),
            "customer_id": str(debtor_id),
            "customer_name": customer_name(debtor_id),
            "document_reference": document_reference,
            "amount": str(settlement.amount),
            "method": method_label(code, name),
            "reference": settlement.reference,
            "recorded_by": recorder,
            "document_status": document_status,
        })
    recent_payments = recent_payments[:RECENT_PAYMENTS_LIMIT]

    accounts: dict[uuid.UUID, dict[str, Any]] = {}
    credited_by_customer: dict[uuid.UUID, Decimal] = {}
    total_outstanding = Decimal(0)
    total_credited = Decimal(0)
    open_documents = 0
    today = business_today()
    for receivable in receivables:
        outstanding = money(Decimal(receivable.amount) - Decimal(receivable.received_amount or 0))
        total_credited += Decimal(receivable.amount)
        credited_by_customer[receivable.customer_id] = credited_by_customer.get(
            receivable.customer_id, Decimal(0)) + Decimal(receivable.amount)
        customer = customers.get(receivable.customer_id)
        if receivable.status in {"open", "partially_paid"}:
            total_outstanding += outstanding
            open_documents += 1
            entry = accounts.setdefault(receivable.customer_id, {
                "customer_id": str(receivable.customer_id),
                "customer_name": customer.name if customer else "Unknown customer",
                "is_walkin": bool(customer and customer.customer_number == WALKIN_CUSTOMER_NUMBER),
                "total_owed": Decimal(0),
                "oldest_date": receivable.created_at,
                "documents": [],
            })
            entry["total_owed"] = money(Decimal(entry["total_owed"]) + outstanding)
            payments = payments_by_document.get(receivable.id, [])
            entry["documents"].append({
                "receivable_id": str(receivable.id),
                "reference": receivable.reference,
                "date": receivable.created_at.date().isoformat(),
                "amount": str(receivable.amount),
                "received_amount": str(receivable.received_amount or 0),
                "outstanding": str(outstanding),
                "status": receivable.status,
                "age_days": max(0, (today - receivable.created_at.date()).days),
                "payments": payments,
                "last_payment": payments[0]["date"] if payments else None,
            })
    result = []
    for debtor_id, entry in accounts.items():
        entry["total_owed"] = str(entry["total_owed"])
        entry["lifetime_credited"] = str(money(credited_by_customer.get(debtor_id, Decimal(0))))
        entry["lifetime_repaid"] = str(money(repaid_by_customer.get(debtor_id, Decimal(0))))
        entry["last_payment"] = last_payment_by_customer.get(debtor_id)
        result.append(entry)
    return {
        "totals": {
            "outstanding": str(money(total_outstanding)),
            "credited": str(money(total_credited)),
            "repaid": str(money(sum(repaid_by_customer.values(), Decimal(0)))),
            "creditors": len(accounts),
            "documents": open_documents,
        },
        "accounts": sorted(result, key=lambda item: Decimal(item["total_owed"]), reverse=True),
        "recent_payments": recent_payments,
    }


async def settle_pos_credit(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                            user_id: uuid.UUID, device_id: str) -> dict[str, Any]:
    """Record a till-level repayment against a POS credit sale.

    Delegates to the accounting module's settlement so the ledger entry
    (Dr cash/bank, Cr accounts receivable) and the settlement allocation are
    identical to a repayment recorded from the accounting workspace.
    """
    receivable = await db.scalar(select(Receivable).where(
        Receivable.id == uuid.UUID(str(payload["receivable_id"])),
        Receivable.tenant_id == tenant_id, Receivable.source_type == "pos_credit_sale"))
    if not receivable or receivable.status in {"paid", "voided", "cancelled"}:
        raise ValueError("this credit sale is not awaiting payment")
    outstanding = money(Decimal(receivable.amount) - Decimal(receivable.received_amount or 0))
    amount = money(payload["amount"]) if payload.get("amount") is not None else outstanding
    if amount <= 0 or amount > outstanding:
        raise ValueError(f"payment must be between 0 and {outstanding}")
    settlement_account = await tender_account(db, tenant_id, payload["method"])
    record = await settle_receivable(db, tenant_id, receivable.id, {
        "amount": str(amount),
        "settled_on": payload.get("settled_on") or business_today(),
        "payment_account_id": settlement_account.id,
        "reference": payload["reference"],
    }, user_id)
    remaining = money(Decimal(receivable.amount) - Decimal(receivable.received_amount or 0))
    await audit(db, tenant_id, "credit.payment_recorded", "receivable", str(receivable.id), {
        "reference": receivable.reference, "customer_id": str(receivable.customer_id),
        "paid_amount": str(record.amount), "outstanding": str(remaining),
        "status": receivable.status, "method": payload["method"],
    }, device_id)
    return {"receivable_id": str(receivable.id), "status": receivable.status,
            "paid": str(record.amount), "outstanding": str(remaining),
            "journal_entry_id": str(record.journal_entry_id)}
