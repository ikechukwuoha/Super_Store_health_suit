"""Posted-ledger reports. Decimal amounts; no inferred cash-flow classifications."""

from app.core.operation_time import business_today
from datetime import date
from decimal import Decimal

from sqlalchemy import func, or_, select

from app.models.accounting import Account, JournalEntry, JournalLine, Payable, Receivable

ZERO = Decimal("0.00")
CREDIT_NORMAL = {"liability", "equity", "income", "revenue"}
SETTLEMENT_CODES = {"1000", "1010", "1020", "1030"}


def effective_date():
    # Legacy operational entries have no entry_date. Include them using their
    # recorded creation date without rewriting historical records.
    return func.coalesce(JournalEntry.entry_date, func.date(JournalEntry.created_at))


def validate_dates(from_date=None, to_date=None):
    if from_date and to_date and from_date > to_date:
        raise ValueError("from_date must not be after to_date")


async def ledger_controls(db, tenant_id):
    """Current ledger/subledger exceptions; read-only, never a historical reconstruction."""
    totals = {r["code"]: Decimal(r["balance"]) for r in await account_totals(db, tenant_id)}
    reconciliations = []
    unlinked = 0
    for model, code, paid_field, label, sign in (
        (Payable, "2000", "paid_amount", "Payables", -1),
        (Receivable, "1100", "received_amount", "Receivables", 1),
    ):
        remaining = model.amount - getattr(model, paid_field)
        filters = [model.tenant_id == tenant_id, model.status.not_in(["voided", "cancelled"])]
        outstanding = Decimal(
            await db.scalar(select(func.coalesce(func.sum(remaining), 0)).where(*filters)) or 0
        )
        missing = await db.scalar(
            select(func.count(model.id)).where(
                *filters, remaining != 0, model.source_journal_entry_id.is_(None)
            )
        )
        unlinked += missing or 0
        control = totals.get(code, ZERO) * sign
        reconciliations.append(
            {
                "name": label,
                "account_code": code,
                "control_balance": str(control),
                "document_balance": str(outstanding),
                "difference": str(control - outstanding),
            }
        )
    exceptions = (
        select(JournalEntry.id)
        .outerjoin(JournalLine, JournalLine.journal_entry_id == JournalEntry.id)
        .where(JournalEntry.tenant_id == tenant_id, JournalEntry.posted.is_(True))
        .group_by(JournalEntry.id)
        .having(
            or_(
                func.count(JournalLine.id) < 2,
                func.coalesce(func.sum(JournalLine.debit - JournalLine.credit), 0) != 0,
            )
        )
    )
    invalid = await db.scalar(select(func.count()).select_from(exceptions.subquery()))
    undated = await db.scalar(
        select(func.count(JournalEntry.id)).where(
            JournalEntry.tenant_id == tenant_id, JournalEntry.entry_date.is_(None)
        )
    )
    cross_tenant = await db.scalar(
        select(func.count(JournalLine.id))
        .join(JournalEntry, JournalEntry.id == JournalLine.journal_entry_id)
        .join(Account, Account.id == JournalLine.account_id)
        .where(JournalEntry.tenant_id == tenant_id, Account.tenant_id != tenant_id)
    )
    return {
        "basis": "Current posted ledger and current document balances, not date-filtered",
        "reconciliations": reconciliations,
        "unlinked_open_documents": unlinked,
        "unbalanced_posted_journals": invalid or 0,
        "undated_legacy_journals": undated or 0,
        "cross_tenant_lines": cross_tenant or 0,
    }


async def account_totals(db, tenant_id, from_date=None, to_date=None):
    validate_dates(from_date, to_date)
    query = (
        select(Account, func.sum(JournalLine.debit), func.sum(JournalLine.credit))
        .join(JournalLine, JournalLine.account_id == Account.id)
        .join(JournalEntry, JournalEntry.id == JournalLine.journal_entry_id)
        .where(
            Account.tenant_id == tenant_id,
            JournalEntry.tenant_id == tenant_id,
            JournalEntry.posted.is_(True),
            JournalEntry.approval_status == "approved",
        )
    )
    if from_date:
        query = query.where(effective_date() >= from_date)
    if to_date:
        query = query.where(effective_date() <= to_date)
    rows = (await db.execute(query.group_by(Account.id).order_by(Account.code))).all()
    return [
        {
            "account_id": str(a.id),
            "code": a.code,
            "name": a.name,
            "account_type": a.account_type,
            "movement_debit": str(d or ZERO),
            "movement_credit": str(c or ZERO),
            "balance": str((d or ZERO) - (c or ZERO)),
        }
        for a, d, c in rows
    ]


async def trial_balance(db, tenant_id, from_date=None, to_date=None):
    validate_dates(from_date, to_date)
    closing = await account_totals(db, tenant_id, to_date=to_date)
    movement = {r["account_id"]: r for r in await account_totals(db, tenant_id, from_date, to_date)}
    for row in closing:
        net = Decimal(row["balance"])
        activity = movement.get(row["account_id"], {})
        debit = Decimal(activity.get("movement_debit", "0"))
        credit = Decimal(activity.get("movement_credit", "0"))
        row.update(
            debit=str(max(net, ZERO)),
            credit=str(max(-net, ZERO)),
            opening_balance=str(net - debit + credit),
            movement_debit=str(debit),
            movement_credit=str(credit),
        )
    return closing


async def general_ledger(db, tenant_id, account_id=None, from_date=None, to_date=None):
    validate_dates(from_date, to_date)
    if account_id and not await db.scalar(
        select(Account.id).where(Account.id == account_id, Account.tenant_id == tenant_id)
    ):
        raise ValueError("account not found in this workspace")
    all_totals = await trial_balance(db, tenant_id, from_date, to_date)
    openings = {
        r["account_id"]: r["opening_balance"]
        for r in all_totals
        if account_id is None or r["account_id"] == str(account_id)
    }
    query = (
        select(JournalLine, Account, JournalEntry)
        .join(Account, Account.id == JournalLine.account_id)
        .join(JournalEntry, JournalEntry.id == JournalLine.journal_entry_id)
        .where(
            Account.tenant_id == tenant_id,
            JournalEntry.tenant_id == tenant_id,
            JournalEntry.posted.is_(True),
            JournalEntry.approval_status == "approved",
        )
    )
    if account_id:
        query = query.where(Account.id == account_id)
    if from_date:
        query = query.where(effective_date() >= from_date)
    if to_date:
        query = query.where(effective_date() <= to_date)
    rows = (
        await db.execute(
            query.order_by(Account.code, effective_date(), JournalEntry.created_at, JournalLine.id)
        )
    ).all()
    balances = {key: Decimal(value) for key, value in openings.items()}
    items = []
    for line, account, entry in rows:
        key = str(account.id)
        balances[key] = balances.get(key, ZERO) + line.debit - line.credit
        items.append(
            {
                "line_id": str(line.id),
                "journal_id": str(entry.id),
                "entry_date": str(entry.entry_date or entry.created_at.date()),
                "date_basis": "entry_date" if entry.entry_date else "legacy_creation_date",
                "reference_type": entry.reference_type,
                "reference_id": str(entry.reference_id),
                "description": entry.description,
                "account_id": key,
                "account_code": account.code,
                "account_name": account.name,
                "account_type": account.account_type,
                "debit": str(line.debit),
                "credit": str(line.credit),
                "balance": str(balances[key]),
            }
        )
    return {
        "items": items,
        "opening_balances": openings,
        "from_date": str(from_date) if from_date else None,
        "to_date": str(to_date) if to_date else None,
    }


async def financial_statements(db, tenant_id, from_date=None, to_date=None):
    validate_dates(from_date, to_date)
    to_date = to_date or business_today()
    closing = await account_totals(db, tenant_id, to_date=to_date)
    activity = await account_totals(db, tenant_id, from_date, to_date)

    def group(rows, kinds):
        return [
            {
                **row,
                "balance": str(
                    Decimal(row["balance"]) * (-1 if row["account_type"] in CREDIT_NORMAL else 1)
                ),
            }
            for row in rows
            if row["account_type"] in kinds
        ]

    def total(rows):
        return sum((Decimal(row["balance"]) for row in rows), ZERO)

    income, expenses = group(activity, {"income", "revenue"}), group(activity, {"expense"})
    assets, liabilities, equity = (
        group(closing, {"asset"}),
        group(closing, {"liability"}),
        group(closing, {"equity"}),
    )
    unclosed_earnings = total(group(closing, {"income", "revenue"})) - total(
        group(closing, {"expense"})
    )
    assets_total, liabilities_total = total(assets), total(liabilities)
    equity_total = total(equity) + unclosed_earnings
    # This is a cash/settlement-account movement summary, NOT a classified IAS 7 statement.
    cash_closing = sum(
        (Decimal(r["balance"]) for r in closing if r["code"] in SETTLEMENT_CODES), ZERO
    )
    cash_change = sum(
        (Decimal(r["balance"]) for r in activity if r["code"] in SETTLEMENT_CODES), ZERO
    )
    return {
        "from_date": str(from_date) if from_date else None,
        "to_date": str(to_date),
        "profit_and_loss": {
            "income": income,
            "expenses": expenses,
            "total_income": str(total(income)),
            "total_expenses": str(total(expenses)),
            "net_profit": str(total(income) - total(expenses)),
        },
        "balance_sheet": {
            "assets": assets,
            "liabilities": liabilities,
            "equity": equity,
            "total_assets": str(assets_total),
            "total_liabilities": str(liabilities_total),
            "unclosed_earnings": str(unclosed_earnings),
            "total_equity": str(equity_total),
            "difference": str(assets_total - liabilities_total - equity_total),
            "balanced": assets_total == liabilities_total + equity_total,
        },
        "cash_flow": {
            "status": "classification_required",
            "operating_net": None,
            "note": "A classified cash-flow statement requires reviewed cash-equivalent and transaction mappings.",
        },
        "cash_movement": {
            "account_codes": sorted(SETTLEMENT_CODES),
            "opening": str(cash_closing - cash_change),
            "net_change": str(cash_change),
            "closing": str(cash_closing),
            "basis": "System cash and settlement clearing accounts; not a statutory cash-flow statement",
        },
    }
