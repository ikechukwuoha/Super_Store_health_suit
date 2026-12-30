"""Read-only operational and financial reporting queries."""

from app.core.operation_time import business_now, business_today
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import and_, false, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import Payable, Receivable
from app.models.catalog import Product
from app.models.inventory import ProductBatch, StockBalance, StockMovement
from app.models.purchasing import PurchaseOrder
from app.models.sales import CashSession, Payment, Sale, SaleLine, SaleReturn, SaleReturnLine
from app.services.common import money
from app.services.inventory import LOW_STOCK_QUANTITY


def _bounds(start: date | None, end: date | None,
            reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos")) -> tuple[datetime | None, datetime | None]:
    """Translate company-local dates to the UTC timestamps stored by the API."""
    return (
        datetime.combine(start, time.min, tzinfo=reporting_timezone).astimezone(timezone.utc) if start else None,
        datetime.combine(end, time.max, tzinfo=reporting_timezone).astimezone(timezone.utc) if end else None,
    )


async def aged_ledger_report(db: AsyncSession, tenant_id: uuid.UUID,
                             as_of: date | None = None) -> dict[str, Any]:
    """Age open AP/AR documents using due date, with undated items explicitly shown."""
    as_of = as_of or business_today()
    result: dict[str, dict[str, Decimal]] = {
        "payables": {"current": Decimal("0"), "1_30": Decimal("0"), "31_60": Decimal("0"), "61_90": Decimal("0"), "90_plus": Decimal("0"), "undated": Decimal("0")},
        "receivables": {"current": Decimal("0"), "1_30": Decimal("0"), "31_60": Decimal("0"), "61_90": Decimal("0"), "90_plus": Decimal("0"), "undated": Decimal("0")},
    }
    for model, key, paid_field in ((Payable, "payables", "paid_amount"), (Receivable, "receivables", "received_amount")):
        rows = (await db.scalars(select(model).where(
            model.tenant_id == tenant_id, model.status.in_(["open", "partially_paid"])
        ))).all()
        for item in rows:
            outstanding = Decimal(item.amount or 0) - Decimal(getattr(item, paid_field) or 0)
            if outstanding <= 0:
                continue
            if not item.due_date:
                bucket = "undated"
            else:
                age = (as_of - item.due_date).days
                bucket = "current" if age <= 0 else "1_30" if age <= 30 else "31_60" if age <= 60 else "61_90" if age <= 90 else "90_plus"
            result[key][bucket] += outstanding
    return {"as_of": as_of.isoformat(), "balance_basis": "current_open_documents",
            "note": "Current outstanding balances aged against this date; not a historical balance reconstruction.",
            **{key: {bucket: str(value) for bucket, value in buckets.items()} for key, buckets in result.items()}}


async def accounting_report(db: AsyncSession, tenant_id: uuid.UUID,
                           start: date | None = None, end: date | None = None,
                           reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos")) -> dict[str, Any]:
    # Keep the reporting workspace consistent with the accounting workspace.
    from app.services.accounting_reports import financial_statements, trial_balance
    end = end or datetime.now(reporting_timezone).date()
    statements = await financial_statements(db, tenant_id, start, end)
    pnl, balance = statements["profit_and_loss"], statements["balance_sheet"]
    return {"period": {"start": start.isoformat() if start else None, "end": end.isoformat()},
            "trial_balance": await trial_balance(db, tenant_id, start, end),
            "profit_and_loss": {"income": pnl["total_income"], "expenses": pnl["total_expenses"],
                                "net_profit": pnl["net_profit"]},
            "balance_sheet": {"assets": balance["total_assets"], "liabilities": balance["total_liabilities"],
                              "equity": balance["total_equity"], "unclosed_earnings": balance["unclosed_earnings"],
                              "balanced": balance["balanced"], "difference": balance["difference"]},
            "cash_flow": {**statements["cash_flow"], "net_operating": None},
            "cash_movement": statements["cash_movement"]}


async def sales_report(db: AsyncSession, tenant_id: uuid.UUID,
                       start: date | None = None, end: date | None = None,
                       branch_id: uuid.UUID | None = None,
                       reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos")) -> dict[str, Any]:
    lower, upper = _bounds(start, end, reporting_timezone)
    filters = [Sale.tenant_id == tenant_id, Sale.status != "voided"]
    if lower: filters.append(Sale.created_at >= lower)
    if upper: filters.append(Sale.created_at <= upper)
    if branch_id: filters.append(Sale.branch_id == branch_id)
    subtotal = await db.scalar(select(func.coalesce(func.sum(Sale.subtotal), 0)).where(*filters))
    discounts = await db.scalar(select(func.coalesce(func.sum(Sale.discount), 0)).where(*filters))
    taxes = await db.scalar(select(func.coalesce(func.sum(Sale.tax_amount), 0)).where(*filters))
    total = await db.scalar(select(func.coalesce(func.sum(Sale.total), 0)).where(*filters))
    count = await db.scalar(select(func.count(Sale.id)).where(*filters))
    refund_filters = [SaleReturn.tenant_id == tenant_id, SaleReturn.status == "posted"]
    if lower: refund_filters.append(SaleReturn.created_at >= lower)
    if upper: refund_filters.append(SaleReturn.created_at <= upper)
    if branch_id: refund_filters.append(SaleReturn.branch_id == branch_id)
    refunds = await db.scalar(select(func.coalesce(func.sum(SaleReturn.total), 0)).where(*refund_filters))
    line_cost = await db.scalar(select(func.coalesce(func.sum(SaleLine.quantity * SaleLine.unit_cost), 0)).join(
        Sale, Sale.id == SaleLine.sale_id).where(*filters, SaleLine.unit_cost.is_not(None)))
    missing_sale_cost_lines = await db.scalar(select(func.count(SaleLine.id)).join(
        Sale, Sale.id == SaleLine.sale_id).where(*filters, SaleLine.unit_cost.is_(None)))
    restocked_return_cost = await db.scalar(select(
        func.coalesce(func.sum(SaleReturnLine.quantity * SaleReturnLine.unit_cost), 0)
    ).join(SaleReturn, SaleReturn.id == SaleReturnLine.sale_return_id).where(
        *refund_filters, SaleReturn.item_condition == "resellable",
        SaleReturnLine.unit_cost.is_not(None)))
    missing_return_cost_lines = await db.scalar(select(func.count(SaleReturnLine.id)).join(
        SaleReturn, SaleReturn.id == SaleReturnLine.sale_return_id).where(
            *refund_filters, SaleReturn.item_condition == "resellable",
            SaleReturnLine.unit_cost.is_(None)))
    methods = (await db.execute(select(Payment.method, func.sum(Payment.amount), func.count(Payment.id)).join(
        Sale, Sale.id == Payment.sale_id).where(*filters).group_by(Payment.method))).all()
    top_products = (await db.execute(select(Product.sku, Product.name, func.sum(SaleLine.quantity),
        func.sum(SaleLine.line_total), func.coalesce(func.sum(SaleLine.quantity * SaleLine.unit_cost), 0),
        func.count(SaleLine.id), func.count(SaleLine.unit_cost)).join(
        SaleLine, SaleLine.product_id == Product.id).join(
        Sale, Sale.id == SaleLine.sale_id).where(*filters).group_by(Product.id).order_by(
            func.sum(SaleLine.line_total).desc()).limit(20))).all()
    daily_sales = (await db.execute(select(
        func.date(Sale.created_at), func.count(Sale.id), func.coalesce(func.sum(Sale.total), 0),
    ).where(*filters).group_by(func.date(Sale.created_at)).order_by(func.date(Sale.created_at)))).all()
    cogs = Decimal(line_cost or 0) - Decimal(restocked_return_cost or 0)
    net_sales = Decimal(total or 0) - Decimal(refunds or 0)
    margin_complete = int(missing_sale_cost_lines or 0) + int(missing_return_cost_lines or 0) == 0
    return {"period": {"start": start.isoformat() if start else None, "end": end.isoformat() if end else None,
                       "timezone": str(reporting_timezone)},
            "sale_count": int(count or 0), "gross_sales": str(subtotal or 0),
            "discounts": str(discounts or 0), "taxes": str(taxes or 0),
            "sales_after_discounts": str(total or 0),
            "refunds": str(refunds or 0), "net_sales": str(net_sales),
            "cost_of_goods_sold": str(cogs) if margin_complete else None,
            "gross_profit": str(net_sales - cogs) if margin_complete else None,
            "gross_margin_percent": str(((net_sales - cogs) / net_sales * 100).quantize(Decimal("0.01")))
            if margin_complete and net_sales else None,
            "margin_status": "complete" if margin_complete else "historical_costs_missing",
            "payments_by_method": [{"method": method, "amount": str(amount or 0), "count": int(number)}
                                    for method, amount, number in methods],
            "daily_sales": [{"date": str(day), "count": int(number), "total": str(amount or 0)}
                            for day, number, amount in daily_sales],
            "top_products": [{"stock_code": sku, "name": name, "quantity": str(quantity or 0),
                              "sales": str(amount or 0), "cost": str(cost or 0),
                              "gross_profit": str(Decimal(amount or 0) - Decimal(cost or 0))
                              if line_count == cost_count else None,
                              "margin_status": "complete" if line_count == cost_count else "cost_missing"}
                             for sku, name, quantity, amount, cost, line_count, cost_count in top_products]}


async def stock_movement_report(db: AsyncSession, tenant_id: uuid.UUID,
                                start: date | None = None, end: date | None = None,
                                branch_id: uuid.UUID | None = None,
                                reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos"),
                                limit: int = 500) -> dict[str, Any]:
    """Traceable stock ledger for drill-down/export without exposing mutations."""
    lower, upper = _bounds(start, end, reporting_timezone)
    filters = [StockMovement.tenant_id == tenant_id]
    if lower:
        filters.append(StockMovement.created_at >= lower)
    if upper:
        filters.append(StockMovement.created_at <= upper)
    if branch_id:
        filters.append(StockMovement.branch_id == branch_id)
    rows = (await db.execute(select(StockMovement, Product).join(
        Product, Product.id == StockMovement.product_id).where(*filters).order_by(
            StockMovement.created_at.desc(), StockMovement.id.desc()).limit(max(1, min(limit, 2000))))).all()
    return {"movements": [{
        "id": str(movement.id), "created_at": movement.created_at.isoformat() if movement.created_at else None,
        "branch_id": str(movement.branch_id), "product_id": str(product.id),
        "stock_code": product.sku, "name": product.name, "quantity": str(movement.quantity),
        "unit_cost": str(movement.unit_cost) if movement.unit_cost is not None else None,
        "movement_type": movement.movement_type, "batch_number": movement.batch_number,
        "reference_type": movement.reference_type, "reason": movement.reason,
    } for movement, product in rows]}


async def inventory_report(db: AsyncSession, tenant_id: uuid.UUID,
                           branch_id: uuid.UUID | None = None, expiry_before: date | None = None,
                           branch_ids: set[uuid.UUID] | None = None,
                           reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos")) -> dict[str, Any]:
    no_branch_access = branch_ids is not None and not branch_ids
    balance_conditions = [StockBalance.product_id == Product.id, StockBalance.tenant_id == tenant_id]
    if branch_id:
        balance_conditions.append(StockBalance.branch_id == branch_id)
    elif branch_ids is not None:
        if branch_ids:
            balance_conditions.append(StockBalance.branch_id.in_(branch_ids))
        else:
            # Keep the outer join valid; the enclosing query below returns no
            # rows, rather than treating every company product as zero stock.
            balance_conditions.append(false())
    # A procurement reference that has never been received is not inventory
    # and must not turn a large drug catalogue into thousands of false
    # out-of-stock alerts or an expensive dashboard response.
    stock_query = select(Product, StockBalance).join(
        StockBalance, and_(*balance_conditions)).where(Product.tenant_id == tenant_id)
    if no_branch_access:
        stock_query = stock_query.where(false())
    rows = (await db.execute(stock_query)).all()
    def stock_item(product: Product, balance: StockBalance | None) -> dict[str, Any]:
        quantity = Decimal(balance.quantity or 0) if balance else Decimal("0")
        return {"product_id": str(product.id), "stock_code": product.sku, "name": product.name,
                "branch_id": str(balance.branch_id) if balance else (str(branch_id) if branch_id else "unassigned"),
                "quantity": str(quantity), "reorder_level": product.reorder_level}
    def needs_replenishment(product: Product, balance: StockBalance | None) -> bool:
        quantity = Decimal(balance.quantity or 0) if balance else Decimal("0")
        return product.active and (quantity < LOW_STOCK_QUANTITY or quantity <= product.reorder_level)
    low_stock = [stock_item(product, balance) for product, balance in rows if needs_replenishment(product, balance)]
    out_of_stock = [stock_item(product, balance) for product, balance in rows if product.active and (
        Decimal(balance.quantity or 0) if balance else Decimal("0")) <= 0]
    # Value tracked quantities at their actual batch cost.  Any remainder is
    # legacy/unbatched stock and retains the product's current recorded cost.
    batch_value_rows = (await db.execute(select(
        ProductBatch.branch_id, ProductBatch.product_id,
        func.coalesce(func.sum(ProductBatch.quantity), 0),
        func.coalesce(func.sum(ProductBatch.quantity * ProductBatch.unit_cost), 0),
    ).where(ProductBatch.tenant_id == tenant_id, ProductBatch.quantity > 0).group_by(
        ProductBatch.branch_id, ProductBatch.product_id))).all()
    batch_values = {(branch, product): (Decimal(quantity or 0), Decimal(value or 0))
                    for branch, product, quantity, value in batch_value_rows}
    inventory_cost = Decimal("0")
    for product, balance in rows:
        if not balance:
            continue
        quantity = Decimal(balance.quantity or 0)
        batch_quantity, batch_value = batch_values.get(
            (balance.branch_id, product.id), (Decimal("0"), Decimal("0")))
        inventory_cost += batch_value + max(Decimal("0"), quantity - batch_quantity) * Decimal(product.cost_price or 0)
    inventory_retail = sum((Decimal(balance.quantity or 0) * Decimal(product.selling_price or 0)
                            for product, balance in rows if balance), Decimal("0"))
    batch_query = select(ProductBatch, Product).join(Product, Product.id == ProductBatch.product_id).where(
        ProductBatch.tenant_id == tenant_id, ProductBatch.quantity > 0)
    if branch_id:
        batch_query = batch_query.where(ProductBatch.branch_id == branch_id)
    elif branch_ids:
        batch_query = batch_query.where(ProductBatch.branch_id.in_(branch_ids))
    elif no_branch_access:
        batch_query = batch_query.where(false())
    expiry_deadline = expiry_before or (datetime.now(reporting_timezone).date() + timedelta(days=90))
    batch_query = batch_query.where(ProductBatch.expiry_date.is_not(None),
                                    ProductBatch.expiry_date <= expiry_deadline)
    batches = (await db.execute(batch_query.order_by(ProductBatch.expiry_date))).all()
    today = datetime.now(reporting_timezone).date()
    expiry_buckets = {"expired": 0, "within_30_days": 0, "within_60_days": 0, "within_90_days": 0}
    expiry_value_at_risk = Decimal("0")
    for batch, _product in batches:
        expiry_value_at_risk += Decimal(batch.quantity or 0) * Decimal(batch.unit_cost or 0)
        if batch.expiry_date and batch.expiry_date < today:
            expiry_buckets["expired"] += 1
        elif batch.expiry_date and batch.expiry_date <= today + timedelta(days=30):
            expiry_buckets["within_30_days"] += 1
        elif batch.expiry_date and batch.expiry_date <= today + timedelta(days=60):
            expiry_buckets["within_60_days"] += 1
        else:
            expiry_buckets["within_90_days"] += 1
    return {"low_stock": low_stock, "out_of_stock": out_of_stock,
            "inventory_value_at_cost": str(inventory_cost),
            "inventory_value_at_retail": str(inventory_retail),
            "expiry_buckets": expiry_buckets, "expiry_value_at_risk": str(expiry_value_at_risk),
            "expiry_before": expiry_deadline.isoformat(), "expiring_batches": [
        {"product_id": str(product.id), "stock_code": product.sku, "name": product.name,
         "branch_id": str(batch.branch_id), "batch_number": batch.batch_number,
         "expiry_date": batch.expiry_date.isoformat() if batch.expiry_date else None,
         "quantity": str(batch.quantity)} for batch, product in batches]}


async def purchasing_report(db: AsyncSession, tenant_id: uuid.UUID,
                            start: date | None = None, end: date | None = None,
                            branch_id: uuid.UUID | None = None,
                            reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos")) -> dict[str, Any]:
    lower, upper = _bounds(start, end, reporting_timezone)
    filters = [PurchaseOrder.tenant_id == tenant_id]
    if lower:
        filters.append(PurchaseOrder.created_at >= lower)
    if upper:
        filters.append(PurchaseOrder.created_at <= upper)
    if branch_id:
        filters.append(PurchaseOrder.branch_id == branch_id)
    rows = (await db.execute(select(PurchaseOrder.status, func.count(PurchaseOrder.id),
        func.coalesce(func.sum(PurchaseOrder.subtotal), 0)).where(
            *filters).group_by(PurchaseOrder.status))).all()
    stale = await db.scalar(select(func.count(PurchaseOrder.id)).where(
        PurchaseOrder.tenant_id == tenant_id, PurchaseOrder.status.in_(["draft", "approved"]),
        PurchaseOrder.created_at < business_now() - timedelta(days=2),
        PurchaseOrder.branch_id == branch_id if branch_id else True))
    return {"orders": [{"status": status, "count": int(count), "subtotal": str(amount or 0)}
                       for status, count, amount in rows], "stale_open_orders": int(stale or 0)}


async def cash_reconciliation_report(db: AsyncSession, tenant_id: uuid.UUID,
                                     start: date | None = None, end: date | None = None,
                                     branch_id: uuid.UUID | None = None,
                                     reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos"),
                                     limit: int = 50) -> dict[str, Any]:
    lower, upper = _bounds(start, end, reporting_timezone)
    filters = [CashSession.tenant_id == tenant_id]
    if lower:
        filters.append(CashSession.created_at >= lower)
    if upper:
        filters.append(CashSession.created_at <= upper)
    if branch_id:
        filters.append(CashSession.branch_id == branch_id)
    sessions = (await db.scalars(select(CashSession).where(*filters).order_by(
        CashSession.created_at.desc()).limit(max(1, min(limit, 200))))).all()
    return {"sessions": [{"id": str(session.id), "session_number": session.session_number,
                          "branch_id": str(session.branch_id), "status": session.status,
                          "expected_cash": str(session.expected_cash or 0),
                          "closing_cash": str(session.closing_cash) if session.closing_cash is not None else None,
                          "variance": str(session.closing_cash - session.expected_cash)
                          if session.closing_cash is not None and session.expected_cash is not None else None}
                         for session in sessions]}


async def vat_report(db: AsyncSession, tenant_id: uuid.UUID,
                     start: date | None = None, end: date | None = None,
                     reporting_timezone: ZoneInfo = ZoneInfo("Africa/Lagos")) -> dict[str, Any]:
    """A period VAT return: output VAT charged on sales, input VAT paid on
    expenses, and the net position payable to (or recoverable from) the
    revenue authority.

    Purchase-side VAT is captured wherever the company records it today —
    expense records carry a tax amount; supplier invoices post at their
    invoiced total, so purchase VAT appears only once expense capture covers
    it. The report is honest about its sources so the figure reconciles.
    """
    from app.models.store import Expense
    lower, upper = _bounds(start, end, reporting_timezone)
    output_filters = [Sale.tenant_id == tenant_id, Sale.status != "voided"]
    input_filters = [Expense.tenant_id == tenant_id, Expense.status == "posted"]
    if lower:
        output_filters.append(Sale.created_at >= lower)
        input_filters.append(Expense.created_at >= lower)
    if upper:
        output_filters.append(Sale.created_at <= upper)
        input_filters.append(Expense.created_at <= upper)
    output_vat = await db.scalar(select(func.coalesce(func.sum(Sale.tax_amount), 0)).where(*output_filters))
    input_vat = await db.scalar(select(func.coalesce(func.sum(Expense.tax_amount), 0)).where(*input_filters))
    sales_count = await db.scalar(select(func.count(Sale.id)).where(*output_filters))
    expense_count = await db.scalar(select(func.count(Expense.id)).where(*input_filters))
    output_value = money(output_vat or 0)
    input_value = money(input_vat or 0)
    return {
        "period": {"start": start.isoformat() if start else None,
                   "end": end.isoformat() if end else None},
        "output_vat": str(output_value), "output_sales_count": int(sales_count or 0),
        "input_vat": str(input_value), "input_expense_count": int(expense_count or 0),
        "net_vat_payable": str(money(output_value - input_value)),
        "sources": {"output": "sales receipts", "input": "expense records"},
    }
