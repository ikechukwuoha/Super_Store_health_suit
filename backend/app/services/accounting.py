from app.core.operation_time import business_now
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import (
    Account,
    FiscalPeriod,
    JournalEntry,
    JournalLine,
    LedgerSettlement,
    Payable,
    Receivable,
)
from app.models.organization import Tenant
from app.models.purchasing import Supplier
from app.models.store import Customer
from app.services.accounting_reports import (
    SETTLEMENT_CODES,
    effective_date,
    financial_statements,
    trial_balance,
)
from app.services.common import account, money, tenant_today

PROTECTED_CODES = {"1100", "1200", "2000", "2100", "2110", "2120", "2130", "2205"}


def exact_money(value):
    result = Decimal(str(value))
    if not result.is_finite() or abs(result) >= Decimal("1000000000000") or result != money(result):
        raise ValueError(
            "amounts must be finite, within ledger limits, and use at most two decimal places"
        )
    return result


async def create_account(
    db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any]
) -> Account:
    payload = {**payload, "code": payload["code"].strip(), "name": payload["name"].strip()}
    if not payload["code"] or len(payload["name"]) < 2:
        raise ValueError("account code and name are required")
    if payload["account_type"] not in {
        "asset",
        "liability",
        "equity",
        "income",
        "revenue",
        "expense",
    }:
        raise ValueError("invalid account type")
    reserved_kind = (
        "asset"
        if payload["code"] in SETTLEMENT_CODES | {"1100", "1200"}
        else "liability"
        if payload["code"] in PROTECTED_CODES
        else None
    )
    if reserved_kind and payload["account_type"] != reserved_kind:
        raise ValueError(f"reserved account {payload['code']} must have type {reserved_kind}")
    existing = await db.scalar(
        select(Account).where(Account.tenant_id == tenant_id, Account.code == payload["code"])
    )
    if existing:
        raise ValueError("account code already exists")
    record = Account(
        tenant_id=tenant_id,
        code=payload["code"],
        name=payload["name"],
        account_type=payload["account_type"],
        allow_manual_posting=payload["code"] not in PROTECTED_CODES,
    )
    db.add(record)
    await db.flush()
    return record


async def post_journal(
    db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any], created_by_user_id: uuid.UUID
) -> JournalEntry:
    lines = payload.get("lines", [])
    debit = sum((exact_money(item.get("debit", 0)) for item in lines), Decimal("0"))
    credit = sum((exact_money(item.get("credit", 0)) for item in lines), Decimal("0"))
    if len(lines) < 2 or debit <= 0 or debit != credit:
        raise ValueError("journal must have balanced positive debit and credit totals")
    if any(
        exact_money(item.get("debit", 0)) < 0 or exact_money(item.get("credit", 0)) < 0
        for item in lines
    ):
        raise ValueError("journal line amounts cannot be negative")
    if any(
        bool(Decimal(str(item.get("debit", 0)))) == bool(exact_money(item.get("credit", 0)))
        for item in lines
    ):
        raise ValueError("each journal line must contain either a debit or a credit")
    account_ids = [uuid.UUID(str(item["account_id"])) for item in lines]
    accounts = (
        await db.scalars(
            select(Account).where(Account.tenant_id == tenant_id, Account.id.in_(account_ids))
        )
    ).all()
    if len(accounts) != len(set(account_ids)):
        raise ValueError("journal contains an account outside this tenant")
    if any(not item.active for item in accounts):
        raise ValueError("journal contains an inactive account")
    if any(not item.allow_manual_posting or item.code in PROTECTED_CODES for item in accounts):
        raise ValueError("manual journals cannot post directly to a protected system account")
    # Default to the company-local business date, not the server's (L1).
    entry_date = payload.get("entry_date") or await tenant_today(db, tenant_id)
    if isinstance(entry_date, str):
        entry_date = date.fromisoformat(entry_date)
    period_id = payload.get("period_id")
    if period_id:
        period = await db.scalar(
            select(FiscalPeriod).where(
                FiscalPeriod.id == uuid.UUID(str(period_id)),
                FiscalPeriod.tenant_id == tenant_id,
                FiscalPeriod.status == "open",
                FiscalPeriod.starts_on <= entry_date,
                FiscalPeriod.ends_on >= entry_date,
            )
        )
        if not period:
            raise ValueError("fiscal period is not open for the journal date")
    else:
        period = await db.scalar(
            select(FiscalPeriod)
            .where(
                FiscalPeriod.tenant_id == tenant_id,
                FiscalPeriod.status == "open",
                FiscalPeriod.starts_on <= entry_date,
                FiscalPeriod.ends_on >= entry_date,
            )
            .limit(1)
        )
        if not period:
            raise ValueError("create an open fiscal period covering the journal date")
        period_id = period.id
    entry = JournalEntry(
        tenant_id=tenant_id,
        reference_type="manual",
        reference_id=uuid.UUID(str(payload["reference_id"]))
        if payload.get("reference_id")
        else uuid.uuid4(),
        description=payload["description"],
        entry_date=entry_date,
        period_id=uuid.UUID(str(period_id)) if period_id else None,
        created_by_user_id=created_by_user_id,
        approval_status="pending",
        posted=False,
    )
    db.add(entry)
    await db.flush()
    for item in lines:
        db.add(
            JournalLine(
                journal_entry_id=entry.id,
                account_id=uuid.UUID(str(item["account_id"])),
                debit=Decimal(str(item.get("debit", 0))),
                credit=exact_money(item.get("credit", 0)),
            )
        )
    return entry


async def create_fiscal_period(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any]):
    await db.scalar(select(Tenant).where(Tenant.id == tenant_id).with_for_update())
    if payload["ends_on"] < payload["starts_on"]:
        raise ValueError("fiscal period end must not precede start")
    overlap = await db.scalar(
        select(FiscalPeriod.id)
        .where(
            FiscalPeriod.tenant_id == tenant_id,
            FiscalPeriod.starts_on <= payload["ends_on"],
            FiscalPeriod.ends_on >= payload["starts_on"],
        )
        .limit(1)
    )
    if overlap:
        raise ValueError("fiscal periods cannot overlap")
    record = FiscalPeriod(tenant_id=tenant_id, **payload)
    db.add(record)
    await db.flush()
    return record


async def approve_journal(
    db: AsyncSession, tenant_id: uuid.UUID, journal_id: uuid.UUID, approver_id: uuid.UUID
):
    entry = await db.scalar(
        select(JournalEntry)
        .where(JournalEntry.id == journal_id, JournalEntry.tenant_id == tenant_id)
        .with_for_update()
    )
    if not entry or entry.approval_status != "pending":
        raise ValueError("journal is not awaiting approval")
    if entry.created_by_user_id == approver_id:
        raise ValueError("a journal requires independent approval")
    period = await db.scalar(
        select(FiscalPeriod)
        .where(
            FiscalPeriod.id == entry.period_id,
            FiscalPeriod.tenant_id == tenant_id,
            FiscalPeriod.status == "open",
        )
        .with_for_update()
    )
    if not period:
        raise ValueError("journal fiscal period is not open")
    if not entry.entry_date or not period.starts_on <= entry.entry_date <= period.ends_on:
        raise ValueError("journal date is outside its fiscal period")
    lines = (
        await db.scalars(select(JournalLine).where(JournalLine.journal_entry_id == entry.id))
    ).all()
    if (
        len(lines) < 2
        or sum((line.debit for line in lines), Decimal(0)) <= 0
        or sum((line.debit - line.credit for line in lines), Decimal(0)) != 0
    ):
        raise ValueError("journal must be balanced before approval")
    accounts = (
        await db.scalars(select(Account).where(Account.id.in_([line.account_id for line in lines])))
    ).all()
    if len(accounts) != len({line.account_id for line in lines}) or any(
        a.tenant_id != tenant_id
        or not a.active
        or not a.allow_manual_posting
        or a.code in PROTECTED_CODES
        for a in accounts
    ):
        raise ValueError("journal account is inactive, protected, or outside this workspace")
    entry.approval_status = "approved"
    entry.approved_by = approver_id
    entry.posted = True
    entry.posted_at = business_now()
    return entry


async def close_fiscal_period(
    db: AsyncSession, tenant_id: uuid.UUID, period_id: uuid.UUID, closed_by_user_id: uuid.UUID
) -> FiscalPeriod:
    period = await db.scalar(
        select(FiscalPeriod)
        .where(FiscalPeriod.id == period_id, FiscalPeriod.tenant_id == tenant_id)
        .with_for_update()
    )
    if not period or period.status != "open":
        raise ValueError("fiscal period is not open")
    pending = await db.scalar(
        select(JournalEntry.id)
        .where(
            JournalEntry.tenant_id == tenant_id,
            JournalEntry.approval_status != "rejected",
            or_(
                JournalEntry.period_id == period.id,
                and_(effective_date() >= period.starts_on, effective_date() <= period.ends_on),
            ),
            or_(JournalEntry.posted.is_(False), JournalEntry.approval_status != "approved"),
        )
        .limit(1)
    )
    if pending:
        raise ValueError("approve or reject all pending journals before closing this fiscal period")
    unbalanced = await db.scalar(
        select(JournalEntry.id)
        .outerjoin(JournalLine, JournalLine.journal_entry_id == JournalEntry.id)
        .where(
            JournalEntry.tenant_id == tenant_id,
            JournalEntry.posted.is_(True),
            effective_date() >= period.starts_on,
            effective_date() <= period.ends_on,
        )
        .group_by(JournalEntry.id)
        .having(
            or_(
                func.count(JournalLine.id) < 2,
                func.coalesce(func.sum(JournalLine.debit - JournalLine.credit), 0) != 0,
            )
        )
        .limit(1)
    )
    if unbalanced:
        raise ValueError("review empty or unbalanced journals before closing this fiscal period")
    period.status, period.closed_at, period.closed_by_user_id = (
        "closed",
        business_now(),
        closed_by_user_id,
    )
    return period


async def reverse_journal(
    db: AsyncSession,
    tenant_id: uuid.UUID,
    journal_id: uuid.UUID,
    reason: str,
    user_id: uuid.UUID,
    reversal_date: date | None = None,
) -> JournalEntry:
    entry = await db.scalar(
        select(JournalEntry)
        .where(JournalEntry.id == journal_id, JournalEntry.tenant_id == tenant_id)
        .with_for_update()
    )
    if not entry or not entry.posted or entry.approval_status != "approved":
        raise ValueError("only an approved posted journal can be reversed")
    if entry.reference_type != "manual":
        raise ValueError(
            "reverse this transaction through its source workflow to preserve stock and subledgers"
        )
    if not reason.strip():
        raise ValueError("a reversal reason is required")
    if entry.reversed_by_id or entry.reversal_of_id:
        raise ValueError("journal is already reversed or is itself a reversal")
    reversal_date = reversal_date or await tenant_today(db, tenant_id)
    if reversal_date < (entry.entry_date or entry.created_at.date()):
        raise ValueError("reversal date cannot precede the original journal")
    period = await _open_period_for(db, tenant_id, reversal_date)
    lines = (
        await db.scalars(select(JournalLine).where(JournalLine.journal_entry_id == entry.id))
    ).all()
    if not lines:
        raise ValueError("journal has no lines")
    reversal = JournalEntry(
        tenant_id=tenant_id,
        reference_type="journal_reversal",
        reference_id=entry.id,
        description=f"Reversal of {entry.description}"[:240],
        entry_date=reversal_date,
        posted=True,
        posted_at=business_now(),
        approval_status="approved",
        created_by_user_id=user_id,
        approved_by=user_id,
        period_id=period.id,
        reversal_of_id=entry.id,
        reversal_reason=reason,
    )
    db.add(reversal)
    await db.flush()
    for line in lines:
        db.add(
            JournalLine(
                journal_entry_id=reversal.id,
                account_id=line.account_id,
                debit=line.credit,
                credit=line.debit,
            )
        )
    entry.reversed_by_id, entry.reversal_reason = reversal.id, reason
    return reversal


async def _create_document(db, tenant_id, payload, user_id, payable):
    model, party_model, party_key = (
        (Payable, Supplier, "supplier_id") if payable else (Receivable, Customer, "customer_id")
    )
    party_id = payload.get(party_key)
    party = await db.scalar(
        select(party_model).where(
            party_model.id == party_id,
            party_model.tenant_id == tenant_id,
            party_model.active.is_(True),
        )
    )
    if not party:
        raise ValueError("select an active supplier or customer in this workspace")
    if payload.get("customer_id" if payable else "supplier_id"):
        raise ValueError("a document cannot reference both a supplier and a customer")
    await db.scalar(select(party_model).where(party_model.id == party.id).with_for_update())
    if await db.scalar(
        select(model.id).where(
            model.tenant_id == tenant_id,
            getattr(model, party_key) == party.id,
            model.reference == payload["reference"],
        )
    ):
        raise ValueError("this document reference already exists for the selected contact")
    offset = await db.scalar(
        select(Account).where(
            Account.id == payload["offset_account_id"],
            Account.tenant_id == tenant_id,
            Account.active.is_(True),
        )
    )
    if not offset or not offset.allow_manual_posting or offset.code in PROTECTED_CODES:
        raise ValueError("select an active non-control offset account")
    amount = exact_money(payload["amount"])
    if amount <= 0:
        raise ValueError("document amount must be positive")
    when = payload["entry_date"]
    when = date.fromisoformat(when) if isinstance(when, str) else when
    period = await _open_period_for(db, tenant_id, when)
    control = await account(
        db,
        tenant_id,
        "2000" if payable else "1100",
        "Accounts payable" if payable else "Accounts receivable",
        "liability" if payable else "asset",
        is_system=True,
        allow_manual_posting=False,
    )
    record = model(
        tenant_id=tenant_id,
        **{party_key: party.id},
        reference=payload["reference"],
        description=payload["description"],
        amount=amount,
        due_date=payload.get("due_date"),
        source_type="manual_payable" if payable else "manual_receivable",
    )
    db.add(record)
    await db.flush()
    journal = JournalEntry(
        tenant_id=tenant_id,
        reference_type=record.source_type,
        reference_id=record.id,
        description=record.description,
        entry_date=when,
        period_id=period.id,
        posted=True,
        approval_status="approved",
        created_by_user_id=user_id,
        approved_by=user_id,
    )
    db.add(journal)
    await db.flush()
    debit_account, credit_account = (offset, control) if payable else (control, offset)
    db.add_all(
        [
            JournalLine(
                journal_entry_id=journal.id, account_id=debit_account.id, debit=amount, credit=0
            ),
            JournalLine(
                journal_entry_id=journal.id, account_id=credit_account.id, debit=0, credit=amount
            ),
        ]
    )
    record.source_id, record.source_journal_entry_id = record.id, journal.id
    return record


async def create_payable(db, tenant_id, payload, user_id=None):
    return await _create_document(db, tenant_id, payload, user_id, True)


async def create_receivable(db, tenant_id, payload, user_id=None):
    return await _create_document(db, tenant_id, payload, user_id, False)


async def _settlement_account(
    db: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> Account:
    account_record = await db.scalar(
        select(Account).where(
            Account.id == account_id, Account.tenant_id == tenant_id, Account.active.is_(True)
        )
    )
    if (
        not account_record
        or account_record.account_type != "asset"
        or account_record.code not in SETTLEMENT_CODES
    ):
        raise ValueError("select an active cash, bank, or settlement asset account")
    return account_record


async def _open_period_for(db: AsyncSession, tenant_id: uuid.UUID, when: date) -> FiscalPeriod:
    period = await db.scalar(
        select(FiscalPeriod)
        .where(
            FiscalPeriod.tenant_id == tenant_id,
            FiscalPeriod.status == "open",
            FiscalPeriod.starts_on <= when,
            FiscalPeriod.ends_on >= when,
        )
        .limit(1)
        .with_for_update()
    )
    if not period:
        raise ValueError("create an open fiscal period covering the transaction date")
    return period


async def settle_payable(
    db: AsyncSession,
    tenant_id: uuid.UUID,
    payable_id: uuid.UUID,
    payload: dict[str, Any],
    user_id: uuid.UUID,
) -> LedgerSettlement:
    document = await db.scalar(
        select(Payable)
        .where(Payable.id == payable_id, Payable.tenant_id == tenant_id)
        .with_for_update()
    )
    if not document or document.status in {"paid", "voided", "cancelled"}:
        raise ValueError("payable is not available for settlement")
    if (
        document.source_type
        not in {"manual_payable", "manual_receivable", "purchase_receive", "pos_credit_sale"}
        or not document.source_journal_entry_id
    ):
        raise ValueError(
            "settle this document through its source workflow; legacy unlinked documents require review"
        )
    if await db.scalar(
        select(LedgerSettlement.id).where(
            LedgerSettlement.tenant_id == tenant_id,
            LedgerSettlement.payable_id == document.id,
            LedgerSettlement.reference == payload["reference"],
        )
    ):
        raise ValueError("this payment reference has already been allocated to the document")
    source_journal = await db.scalar(
        select(JournalEntry).where(
            JournalEntry.id == document.source_journal_entry_id,
            JournalEntry.tenant_id == tenant_id,
            JournalEntry.posted.is_(True),
            JournalEntry.approval_status == "approved",
        )
    )
    if not source_journal or source_journal.reversed_by_id:
        raise ValueError("the source journal is missing, unposted, or reversed")
    amount = exact_money(payload["amount"])
    outstanding = Decimal(document.amount) - Decimal(document.paid_amount or 0)
    if amount <= 0 or amount > outstanding:
        raise ValueError("settlement exceeds the payable balance")
    paid_on = payload["settled_on"]
    paid_on = date.fromisoformat(paid_on) if isinstance(paid_on, str) else paid_on
    if paid_on < (source_journal.entry_date or source_journal.created_at.date()):
        raise ValueError("settlement date cannot precede document recognition")
    source = await _settlement_account(db, tenant_id, uuid.UUID(str(payload["payment_account_id"])))
    period = await _open_period_for(db, tenant_id, paid_on)
    payable_account = await account(
        db,
        tenant_id,
        "2000",
        "Accounts payable",
        "liability",
        is_system=True,
        allow_manual_posting=False,
    )
    journal = JournalEntry(
        tenant_id=tenant_id,
        reference_type="payable_settlement",
        reference_id=document.id,
        description=f"Payable {document.reference}: {payload['reference']}",
        entry_date=paid_on,
        posted=True,
        posted_at=business_now(),
        approval_status="approved",
        created_by_user_id=user_id,
        approved_by=user_id,
        period_id=period.id,
    )
    db.add(journal)
    await db.flush()
    db.add(
        JournalLine(
            journal_entry_id=journal.id, account_id=payable_account.id, debit=amount, credit=0
        )
    )
    db.add(JournalLine(journal_entry_id=journal.id, account_id=source.id, debit=0, credit=amount))
    document.paid_amount = money(Decimal(document.paid_amount or 0) + amount)
    document.status = "paid" if document.paid_amount >= document.amount else "partially_paid"
    record = LedgerSettlement(
        tenant_id=tenant_id,
        payable_id=document.id,
        amount=amount,
        settled_on=paid_on,
        payment_account_id=source.id,
        reference=payload["reference"],
        journal_entry_id=journal.id,
        created_by_user_id=user_id,
    )
    db.add(record)
    await db.flush()
    return record


async def settle_receivable(
    db: AsyncSession,
    tenant_id: uuid.UUID,
    receivable_id: uuid.UUID,
    payload: dict[str, Any],
    user_id: uuid.UUID,
) -> LedgerSettlement:
    document = await db.scalar(
        select(Receivable)
        .where(Receivable.id == receivable_id, Receivable.tenant_id == tenant_id)
        .with_for_update()
    )
    if not document or document.status in {"paid", "voided", "cancelled"}:
        raise ValueError("receivable is not available for settlement")
    if (
        document.source_type
        not in {"manual_payable", "manual_receivable", "purchase_receive", "pos_credit_sale"}
        or not document.source_journal_entry_id
    ):
        raise ValueError(
            "settle this document through its source workflow; legacy unlinked documents require review"
        )
    if await db.scalar(
        select(LedgerSettlement.id).where(
            LedgerSettlement.tenant_id == tenant_id,
            LedgerSettlement.receivable_id == document.id,
            LedgerSettlement.reference == payload["reference"],
        )
    ):
        raise ValueError("this payment reference has already been allocated to the document")
    source_journal = await db.scalar(
        select(JournalEntry).where(
            JournalEntry.id == document.source_journal_entry_id,
            JournalEntry.tenant_id == tenant_id,
            JournalEntry.posted.is_(True),
            JournalEntry.approval_status == "approved",
        )
    )
    if not source_journal or source_journal.reversed_by_id:
        raise ValueError("the source journal is missing, unposted, or reversed")
    amount = exact_money(payload["amount"])
    outstanding = Decimal(document.amount) - Decimal(document.received_amount or 0)
    if amount <= 0 or amount > outstanding:
        raise ValueError("settlement exceeds the receivable balance")
    settled_on = payload["settled_on"]
    settled_on = date.fromisoformat(settled_on) if isinstance(settled_on, str) else settled_on
    if settled_on < (source_journal.entry_date or source_journal.created_at.date()):
        raise ValueError("settlement date cannot precede document recognition")
    source = await _settlement_account(db, tenant_id, uuid.UUID(str(payload["payment_account_id"])))
    period = await _open_period_for(db, tenant_id, settled_on)
    receivable_account = await account(
        db,
        tenant_id,
        "1100",
        "Accounts receivable",
        "asset",
        is_system=True,
        allow_manual_posting=False,
    )
    journal = JournalEntry(
        tenant_id=tenant_id,
        reference_type="receivable_settlement",
        reference_id=document.id,
        description=f"Receivable {document.reference}: {payload['reference']}",
        entry_date=settled_on,
        posted=True,
        posted_at=business_now(),
        approval_status="approved",
        created_by_user_id=user_id,
        approved_by=user_id,
        period_id=period.id,
    )
    db.add(journal)
    await db.flush()
    db.add(JournalLine(journal_entry_id=journal.id, account_id=source.id, debit=amount, credit=0))
    db.add(
        JournalLine(
            journal_entry_id=journal.id, account_id=receivable_account.id, debit=0, credit=amount
        )
    )
    document.received_amount = money(Decimal(document.received_amount or 0) + amount)
    document.status = "paid" if document.received_amount >= document.amount else "partially_paid"
    record = LedgerSettlement(
        tenant_id=tenant_id,
        receivable_id=document.id,
        amount=amount,
        settled_on=settled_on,
        payment_account_id=source.id,
        reference=payload["reference"],
        journal_entry_id=journal.id,
        created_by_user_id=user_id,
    )
    db.add(record)
    await db.flush()
    return record


__all__ = [
    "account",
    "approve_journal",
    "close_fiscal_period",
    "create_account",
    "create_fiscal_period",
    "create_payable",
    "create_receivable",
    "financial_statements",
    "post_journal",
    "reverse_journal",
    "settle_payable",
    "settle_receivable",
    "trial_balance",
]
