"""Decision-oriented dashboard projections built from operational records."""

from app.core.operation_time import business_now
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import false, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import JournalEntry, Payable, Receivable
from app.models.audit import AuditEvent
from app.models.inventory import StockCount, StockTransfer
from app.models.organization import Branch, Tenant, TenantSettings
from app.models.purchasing import PurchaseOrder
from app.models.sales import CashSession, HeldSale, Sale, SaleReturn
from app.models.sync import SyncCommand, SyncConflict
from app.services.reports import (
    _bounds,
    accounting_report,
    cash_reconciliation_report,
    inventory_report,
    purchasing_report,
    sales_report,
)


MANAGEMENT_ROLES = frozenset({"owner", "admin", "platform_admin", "platform_super_admin"})


def resolve_timezone(value: str | None) -> ZoneInfo:
    try:
        return ZoneInfo(value or "Africa/Lagos")
    except Exception:
        return ZoneInfo("Africa/Lagos")


async def tenant_reporting_context(db: AsyncSession, tenant_id: uuid.UUID) -> tuple[Tenant, ZoneInfo]:
    tenant = await db.get(Tenant, tenant_id)
    if not tenant:
        raise ValueError("tenant not found")
    settings = await db.scalar(select(TenantSettings).where(TenantSettings.tenant_id == tenant_id))
    return tenant, resolve_timezone(settings.timezone if settings else None)


def normalise_period(start: date | None, end: date | None, reporting_timezone: ZoneInfo) -> tuple[date, date]:
    today = datetime.now(reporting_timezone).date()
    resolved_end = end or start or today
    resolved_start = start or resolved_end
    if resolved_start > resolved_end:
        raise ValueError("start date cannot be after end date")
    if (resolved_end - resolved_start).days > 366:
        raise ValueError("dashboard range cannot exceed 366 days")
    return resolved_start, resolved_end


def _change(current: Decimal | int | float, previous: Decimal | int | float) -> dict[str, str | None]:
    current_decimal, previous_decimal = Decimal(current), Decimal(previous)
    difference = current_decimal - previous_decimal
    percent = (difference / previous_decimal * 100) if previous_decimal else None
    return {"value": str(difference), "percent": str(percent.quantize(Decimal("0.01"))) if percent is not None else None}


async def _sales_trend(db: AsyncSession, tenant_id: uuid.UUID, start: date, end: date,
                       branch_id: uuid.UUID | None, reporting_timezone: ZoneInfo) -> list[dict[str, str]]:
    lower, upper = _bounds(start, end, reporting_timezone)
    filters = [Sale.tenant_id == tenant_id, Sale.status != "voided", Sale.created_at >= lower, Sale.created_at <= upper]
    refund_filters = [SaleReturn.tenant_id == tenant_id, SaleReturn.status == "posted",
                      SaleReturn.created_at >= lower, SaleReturn.created_at <= upper]
    if branch_id:
        filters.append(Sale.branch_id == branch_id)
        refund_filters.append(SaleReturn.branch_id == branch_id)
    sales = (await db.execute(select(Sale.created_at, Sale.total).where(*filters))).all()
    refunds = (await db.execute(select(SaleReturn.created_at, SaleReturn.total).where(*refund_filters))).all()
    hourly = start == end
    buckets: dict[str, Decimal] = defaultdict(lambda: Decimal("0"))
    for occurred_at, amount in sales:
        local = occurred_at.astimezone(reporting_timezone)
        label = f"{local.hour:02d}:00" if hourly else local.date().isoformat()
        buckets[label] += Decimal(amount or 0)
    for occurred_at, amount in refunds:
        local = occurred_at.astimezone(reporting_timezone)
        label = f"{local.hour:02d}:00" if hourly else local.date().isoformat()
        buckets[label] -= Decimal(amount or 0)
    if hourly:
        labels = [f"{hour:02d}:00" for hour in range(24)]
    else:
        labels = [(start + timedelta(days=offset)).isoformat() for offset in range((end - start).days + 1)]
    return [{"label": label, "net_sales": str(buckets[label])} for label in labels]


async def _branch_performance(db: AsyncSession, tenant_id: uuid.UUID, start: date, end: date,
                              reporting_timezone: ZoneInfo) -> list[dict[str, str]]:
    lower, upper = _bounds(start, end, reporting_timezone)
    branches = (await db.scalars(select(Branch).where(
        Branch.tenant_id == tenant_id, Branch.active.is_(True)))).all()
    sales_rows = (await db.execute(select(
        Sale.branch_id, func.count(Sale.id), func.coalesce(func.sum(Sale.total), 0),
    ).where(Sale.tenant_id == tenant_id, Sale.status != "voided",
            Sale.created_at >= lower, Sale.created_at <= upper).group_by(Sale.branch_id))).all()
    refund_rows = (await db.execute(select(
        SaleReturn.branch_id, func.coalesce(func.sum(SaleReturn.total), 0),
    ).where(SaleReturn.tenant_id == tenant_id, SaleReturn.status == "posted",
            SaleReturn.created_at >= lower, SaleReturn.created_at <= upper).group_by(SaleReturn.branch_id))).all()
    sales_by_branch = {branch: (int(count), Decimal(total or 0)) for branch, count, total in sales_rows}
    refunds_by_branch = {branch: Decimal(total or 0) for branch, total in refund_rows}
    rows = [{"branch_id": str(branch.id), "branch_name": branch.name,
             "sale_count": str(sales_by_branch.get(branch.id, (0, Decimal("0")))[0]),
             "sales": str(sales_by_branch.get(branch.id, (0, Decimal("0")))[1]
                          - refunds_by_branch.get(branch.id, Decimal("0")))}
            for branch in branches]
    return sorted(rows, key=lambda item: Decimal(item["sales"]), reverse=True)


async def _action_queue(db: AsyncSession, tenant_id: uuid.UUID, inventory: dict[str, Any],
                        purchasing: dict[str, Any], reporting_timezone: ZoneInfo,
                        branch_id: uuid.UUID | None) -> list[dict[str, str]]:
    actions: list[dict[str, str]] = []
    if inventory["out_of_stock"]:
        actions.append({"severity": "critical", "title": "Out-of-stock products",
                        "count": str(len(inventory["out_of_stock"])), "href": "/inventory",
                        "detail": "Sales may be lost until these items are replenished."})
    if inventory["low_stock"]:
        actions.append({"severity": "warning", "title": "Low-stock products",
                        "count": str(len(inventory["low_stock"])), "href": "/inventory",
                        "detail": "Review reorder levels and incoming purchase orders."})
    expired = int(inventory["expiry_buckets"]["expired"])
    near_expiry = expired + int(inventory["expiry_buckets"]["within_30_days"])
    if near_expiry:
        actions.append({"severity": "critical" if expired else "warning", "title": "Expiry exposure",
                        "count": str(near_expiry), "href": "/inventory",
                        "detail": f"{expired} expired batch(es); value at risk {inventory['expiry_value_at_risk']}."})
    if purchasing["stale_open_orders"]:
        actions.append({"severity": "warning", "title": "Open purchase orders need review",
                        "count": str(purchasing["stale_open_orders"]), "href": "/purchasing",
                        "detail": "Draft or approved orders have remained open for more than two days."})

    session_filters = [CashSession.tenant_id == tenant_id, CashSession.status == "open"]
    if branch_id:
        session_filters.append(CashSession.branch_id == branch_id)
    now = business_now()
    overdue_sessions = await db.scalar(select(func.count(CashSession.id)).where(
        *session_filters, CashSession.work_period_ends_at.is_not(None), CashSession.work_period_ends_at <= now))
    if overdue_sessions:
        actions.append({"severity": "critical", "title": "Terminal sessions past their work period",
                        "count": str(overdue_sessions), "href": "/terminal-sessions",
                        "detail": "Close and reconcile these terminals immediately."})

    conflict_count = await db.scalar(select(func.count(SyncConflict.id)).where(
        SyncConflict.tenant_id == tenant_id, SyncConflict.status == "open"))
    failed_commands = await db.scalar(select(func.count(SyncCommand.id)).where(
        SyncCommand.tenant_id == tenant_id,
        (SyncCommand.status.in_(["failed", "conflict"]) | SyncCommand.dead_lettered.is_(True))))
    if conflict_count or failed_commands:
        actions.append({"severity": "critical", "title": "Sync work needs review",
                        "count": str(int(conflict_count or 0) + int(failed_commands or 0)), "href": "/sync",
                        "detail": "Conflicted or failed offline work is waiting for a decision."})

    period_start = datetime.now(reporting_timezone).replace(hour=0, minute=0, second=0, microsecond=0)
    exception_count = await db.scalar(select(func.count(AuditEvent.id)).where(
        AuditEvent.tenant_id == tenant_id, AuditEvent.created_at >= period_start.astimezone(timezone.utc),
        AuditEvent.action.in_(["sale.refunded", "sale.voided", "sale_return.voided"])))
    if exception_count:
        actions.append({"severity": "warning", "title": "Receipt reversals today",
                        "count": str(exception_count), "href": "/security",
                        "detail": "Review refunds and voids with their actor, reason, and receipt context."})
    priority = {"critical": 0, "warning": 1, "info": 2}
    return sorted(actions, key=lambda item: priority[item["severity"]])


async def management_dashboard(db: AsyncSession, tenant_id: uuid.UUID, start: date | None,
                               end: date | None, branch_id: uuid.UUID | None = None) -> dict[str, Any]:
    tenant, reporting_timezone = await tenant_reporting_context(db, tenant_id)
    period_start, period_end = normalise_period(start, end, reporting_timezone)
    span = (period_end - period_start).days
    previous_end = period_start - timedelta(days=1)
    previous_start = previous_end - timedelta(days=span)

    sales = await sales_report(db, tenant_id, period_start, period_end, branch_id, reporting_timezone)
    previous_sales = await sales_report(db, tenant_id, previous_start, previous_end, branch_id, reporting_timezone)
    inventory = await inventory_report(db, tenant_id, branch_id=branch_id, reporting_timezone=reporting_timezone)
    purchasing = await purchasing_report(db, tenant_id, period_start, period_end, branch_id, reporting_timezone)
    accounting = await accounting_report(db, tenant_id, period_start, period_end, reporting_timezone)
    cash = await cash_reconciliation_report(db, tenant_id, period_start, period_end, branch_id, reporting_timezone)

    net_sales = Decimal(sales["net_sales"])
    previous_net_sales = Decimal(previous_sales["net_sales"])
    average_basket = net_sales / Decimal(sales["sale_count"]) if sales["sale_count"] else Decimal("0")
    variances = [Decimal(session["variance"]) for session in cash["sessions"] if session["variance"] is not None]
    variance_total = sum(variances, Decimal("0"))
    terminal_filters = [CashSession.tenant_id == tenant_id, CashSession.status == "open"]
    if branch_id:
        terminal_filters.append(CashSession.branch_id == branch_id)
    open_terminals = await db.scalar(select(func.count(CashSession.id)).where(*terminal_filters))
    actions = await _action_queue(db, tenant_id, inventory, purchasing, reporting_timezone, branch_id)

    return {
        "context": {"currency": tenant.currency, "timezone": str(reporting_timezone),
                    "start": period_start.isoformat(), "end": period_end.isoformat(),
                    "branch_id": str(branch_id) if branch_id else None},
        "summary": {
            "net_sales": sales["net_sales"], "net_sales_change": _change(net_sales, previous_net_sales),
            "gross_profit": sales["gross_profit"], "gross_margin_percent": sales["gross_margin_percent"],
            "margin_status": sales["margin_status"], "sale_count": sales["sale_count"],
            "average_basket": str(average_basket), "refunds": sales["refunds"],
            "refund_rate_percent": str((Decimal(sales["refunds"]) / Decimal(sales["sales_after_discounts"]) * 100).quantize(Decimal("0.01")))
            if Decimal(sales["sales_after_discounts"]) else "0",
            "cash_variance": str(variance_total), "open_terminals": int(open_terminals or 0),
            "inventory_at_risk": inventory["expiry_value_at_risk"],
            "inventory_value_at_cost": inventory["inventory_value_at_cost"],
        },
        "sales": sales, "accounting": accounting, "inventory": inventory, "purchasing": purchasing,
        "cash": cash,
        "trend": await _sales_trend(db, tenant_id, period_start, period_end, branch_id, reporting_timezone),
        "branch_performance": [] if branch_id else await _branch_performance(
            db, tenant_id, period_start, period_end, reporting_timezone),
        "actions": actions,
    }


async def _personal_sales(db: AsyncSession, tenant_id: uuid.UUID, user_id: uuid.UUID,
                          start: date, end: date, reporting_timezone: ZoneInfo) -> dict[str, str]:
    lower, upper = _bounds(start, end, reporting_timezone)
    filters = [Sale.tenant_id == tenant_id, Sale.sold_by_user_id == user_id,
               Sale.status != "voided", Sale.created_at >= lower, Sale.created_at <= upper]
    total = await db.scalar(select(func.coalesce(func.sum(Sale.total), 0)).where(*filters))
    count = await db.scalar(select(func.count(Sale.id)).where(*filters))
    returns = await db.scalar(select(func.coalesce(func.sum(SaleReturn.total), 0)).where(
        SaleReturn.tenant_id == tenant_id, SaleReturn.refunded_by_user_id == user_id,
        SaleReturn.status == "posted", SaleReturn.created_at >= lower, SaleReturn.created_at <= upper))
    return {"sale_count": str(count or 0), "net_sales": str(Decimal(total or 0) - Decimal(returns or 0)),
            "refunds": str(returns or 0)}


async def staff_dashboard(db: AsyncSession, tenant_id: uuid.UUID, user_id: uuid.UUID, role: str,
                          branch_ids: set[uuid.UUID]) -> dict[str, Any]:
    tenant, reporting_timezone = await tenant_reporting_context(db, tenant_id)
    today, _ = normalise_period(None, None, reporting_timezone)
    metrics: list[dict[str, str]] = []
    tasks: list[dict[str, str]] = []
    primary_action = {"label": "Open workspace", "href": "/"}
    kind = "general"
    awareness: dict[str, Any] | None = None

    if role in {"cashier", "store_cashier"}:
        kind = "cashier"
        period_sales = await _personal_sales(db, tenant_id, user_id, today, today, reporting_timezone)
        inventory = await inventory_report(db, tenant_id, branch_ids=branch_ids or None,
                                           reporting_timezone=reporting_timezone)
        session = await db.scalar(select(CashSession).where(
            CashSession.tenant_id == tenant_id, CashSession.operator_id == user_id,
            CashSession.status == "open").order_by(CashSession.created_at.desc()))
        held = await db.scalar(select(func.count(HeldSale.id)).where(
            HeldSale.tenant_id == tenant_id, HeldSale.created_by_user_id == user_id, HeldSale.status == "held"))
        metrics = [
            {"label": "My sales today", "value": period_sales["net_sales"], "note": f"{period_sales['sale_count']} receipts"},
            {"label": "Held sales", "value": str(held or 0), "note": "Awaiting checkout"},
            {"label": "Terminal", "value": "Open" if session else "Closed", "note": session.session_number if session else "Open a work session to sell"},
        ]
        if session and session.work_period_ends_at:
            tasks.append({"severity": "info", "title": "Work period closes", "count": "1",
                          "detail": session.work_period_ends_at.astimezone(reporting_timezone).strftime("%H:%M")})
        if inventory["low_stock"]:
            tasks.append({"severity": "warning", "title": "Stock alerts in your branch scope",
                          "count": str(len(inventory["low_stock"])), "detail": "Tell a supervisor before promising unavailable stock."})
        primary_action = {"label": "Open point of sale", "href": "/pos"}
        awareness = {"title": "Sales availability", "href": "/pos", "items": inventory["low_stock"][:6]}
    elif role in {"inventory_manager", "inventory_clerk"}:
        kind = "inventory"
        inventory = await inventory_report(db, tenant_id, branch_ids=branch_ids or None,
                                           reporting_timezone=reporting_timezone)
        count_scope = [StockCount.tenant_id == tenant_id, StockCount.status != "posted"]
        transfer_scope = [StockTransfer.tenant_id == tenant_id, StockTransfer.status != "posted"]
        if branch_ids:
            count_scope.append(StockCount.branch_id.in_(branch_ids))
            transfer_scope.extend([
                StockTransfer.source_branch_id.in_(branch_ids) | StockTransfer.destination_branch_id.in_(branch_ids)
            ])
        counts = await db.scalar(select(func.count(StockCount.id)).where(*count_scope))
        transfers = await db.scalar(select(func.count(StockTransfer.id)).where(*transfer_scope))
        metrics = [
            {"label": "Low stock", "value": str(len(inventory["low_stock"])), "note": "Needs replenishment"},
            {"label": "Out of stock", "value": str(len(inventory["out_of_stock"])), "note": "Immediate attention"},
            {"label": "Count / transfer tasks", "value": str(int(counts or 0) + int(transfers or 0)), "note": "Open inventory work"},
        ]
        tasks = []
        if inventory["out_of_stock"]:
            tasks.append({"severity": "critical", "title": "Out-of-stock products",
                          "count": str(len(inventory["out_of_stock"])),
                          "detail": "Prioritise replenishment in your branch scope."})
        if inventory["low_stock"]:
            tasks.append({"severity": "warning", "title": "Low-stock products",
                          "count": str(len(inventory["low_stock"])),
                          "detail": "Review stock counts, transfers, or reorders."})
        primary_action = {"label": "Open inventory", "href": "/inventory"}
        awareness = {"title": "Stock and expiry exposure", "href": "/inventory", "items": inventory["low_stock"][:6]}
    elif role == "accountant":
        kind = "finance"
        payables = await db.scalar(select(func.coalesce(func.sum(Payable.amount - Payable.paid_amount), 0)).where(
            Payable.tenant_id == tenant_id, Payable.status.in_(("open", "partially_paid"))))
        receivables = await db.scalar(select(func.coalesce(func.sum(Receivable.amount - Receivable.received_amount), 0)).where(
            Receivable.tenant_id == tenant_id, Receivable.status.in_(("open", "partially_paid"))))
        journals = await db.scalar(select(func.count(JournalEntry.id)).where(
            JournalEntry.tenant_id == tenant_id, JournalEntry.approval_status == "pending"))
        metrics = [{"label": "Open payables", "value": str(payables or 0), "note": "Supplier exposure"},
                   {"label": "Open receivables", "value": str(receivables or 0), "note": "Collection exposure"},
                   {"label": "Journals awaiting approval", "value": str(journals or 0), "note": "Review required"}]
        primary_action = {"label": "Open accounting", "href": "/accounting"}
    else:
        period_sales = await _personal_sales(db, tenant_id, user_id, today, today, reporting_timezone)
        metrics = [{"label": "My sales today", "value": period_sales["net_sales"], "note": f"{period_sales['sale_count']} receipts"},
                   {"label": "My role", "value": role.replace("_", " ").title(), "note": "Use the workspaces assigned to your role"}]
        primary_action = {"label": "Open workspace", "href": "/"}
    return {"context": {"currency": tenant.currency, "timezone": str(reporting_timezone), "date": today.isoformat()},
            "kind": kind, "role": role, "metrics": metrics, "tasks": tasks[:6], "primary_action": primary_action,
            "awareness": awareness}
