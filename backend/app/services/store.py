from app.core.operation_time import business_now
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import JournalEntry, JournalLine, Receivable
from app.models.organization import Branch
from app.models.sales import HeldSale, Payment, Sale, SaleReturn
from app.models.store import (Customer, CustomerFollowUp, CustomerLoyaltyAccount,
                              CustomerNote, Expense, LoyaltyProgram,
                              LoyaltyTransaction, TaxRate)
from app.services.accounting import account, exact_money
from app.services.audit import audit
from app.services.common import money


async def create_customer(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any], device_id: str):
    customer = Customer(tenant_id=tenant_id, customer_number=f"CUS-{str(uuid.uuid4())[:12].upper()}", **payload)
    db.add(customer)
    await db.flush()
    await audit(db, tenant_id, "customer.created", "customer", str(customer.id),
                {"name": customer.name, "customer_number": customer.customer_number}, device_id)
    return customer


async def update_customer(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID,
                          payload: dict[str, Any], device_id: str):
    customer = await db.scalar(select(Customer).where(
        Customer.id == customer_id, Customer.tenant_id == tenant_id).with_for_update())
    if not customer:
        raise ValueError("customer not found")
    before = {field: getattr(customer, field) for field in ("name", "phone", "email", "address", "credit_limit", "active")}
    for field in ("name", "phone", "email", "address", "credit_limit", "active"):
        if field in payload:
            value = payload[field]
            setattr(customer, field, value.strip() if isinstance(value, str) else value)
    await audit(db, tenant_id, "customer.updated", "customer", str(customer.id), {
        "customer_number": customer.customer_number, "name": customer.name,
        "phone": customer.phone, "email": customer.email, "address": customer.address,
        "active": customer.active,
    }, device_id, before=before)
    return customer


async def remove_customer(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID,
                          device_id: str) -> dict[str, str]:
    """Permanently remove only a contact that has never been used in a transaction.

    A customer attached to a receipt, a held basket, or a receivable must stay
    in place for auditability. Those records can still be deactivated through
    ``update_customer`` so they cannot be selected for future sales.
    """
    customer = await db.scalar(select(Customer).where(
        Customer.id == customer_id, Customer.tenant_id == tenant_id).with_for_update())
    if not customer:
        raise ValueError("customer not found")
    references = (
        await db.scalar(select(Sale.id).where(Sale.tenant_id == tenant_id,
                                               Sale.customer_id == customer.id).limit(1)),
        await db.scalar(select(HeldSale.id).where(HeldSale.tenant_id == tenant_id,
                                                   HeldSale.customer_id == customer.id).limit(1)),
        await db.scalar(select(Receivable.id).where(Receivable.tenant_id == tenant_id,
                                                     Receivable.customer_id == customer.id).limit(1)),
    )
    if any(references):
        raise ValueError("customer has transaction history and cannot be removed; deactivate it instead")
    before = {
        "customer_number": customer.customer_number, "name": customer.name,
        "phone": customer.phone, "email": customer.email, "address": customer.address,
        "active": customer.active,
    }
    await db.delete(customer)
    await audit(db, tenant_id, "customer.removed", "customer", str(customer_id), None,
                device_id, before=before)
    return {"id": str(customer_id), "status": "removed"}


async def create_tax_rate(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any], device_id: str):
    if await db.scalar(select(TaxRate).where(TaxRate.tenant_id == tenant_id,
                                              TaxRate.name == payload["name"])):
        raise ValueError("tax rate already exists")
    record = TaxRate(tenant_id=tenant_id, **payload)
    db.add(record)
    await db.flush()
    await audit(db, tenant_id, "tax_rate.created", "tax_rate", str(record.id),
                {"name": record.name, "rate": str(record.rate)}, device_id)
    return record


async def create_expense(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any], device_id: str):
    # Account 2100 is PAYE withholding, not an expense input-tax account.
    # Do not silently debit payroll liabilities while tax recovery policy is unconfigured.
    if Decimal(str(payload.get("tax_amount") or 0)) != 0:
        raise ValueError("tax-bearing expenses require a reviewed input-tax account mapping; posting is blocked to protect the ledger")
    payment_accounts = {"cash": ("1000", "Cash on hand"), "card": ("1010", "Card clearing"),
                        "bank_transfer": ("1020", "Bank transfers"), "mobile_money": ("1030", "Mobile money")}
    payment_method = payload.get("payment_method", "cash")
    if payment_method not in payment_accounts:
        raise ValueError("select a supported expense payment method")
    amount = exact_money(payload["amount"])
    if amount <= 0:
        raise ValueError("expense amount must be positive")
    payload = {**payload, "amount": amount, "payment_method": payment_method}
    if payload.get("branch_id"):
        branch = await db.scalar(select(Branch).where(
            Branch.id == uuid.UUID(str(payload["branch_id"])), Branch.tenant_id == tenant_id,
            Branch.active.is_(True)))
        if not branch:
            raise ValueError("branch is not available")
    expense = Expense(tenant_id=tenant_id, **payload)
    db.add(expense)
    await db.flush()
    expense_account = await account(db, tenant_id, "5100", "Operating expenses", "expense")
    tender_code, tender_name = payment_accounts[payment_method]
    if tender_code == "1000":
        # Plain cash stays manually postable: opening balances have no other
        # posting path. Clearing tenders do not (M7 remediation).
        cash = await account(db, tenant_id, tender_code, tender_name, "asset")
    else:
        cash = await account(db, tenant_id, tender_code, tender_name, "asset",
                             is_system=True, allow_manual_posting=False)
    if not cash.active or not expense_account.active:
        raise ValueError("expense or payment account is inactive")
    total = Decimal(expense.amount) + Decimal(expense.tax_amount or 0)
    journal = JournalEntry(tenant_id=tenant_id, reference_type="expense", reference_id=expense.id,
                           description=expense.description)
    db.add(journal)
    await db.flush()
    db.add(JournalLine(journal_entry_id=journal.id, account_id=expense_account.id,
                       debit=expense.amount, credit=0))
    db.add(JournalLine(journal_entry_id=journal.id, account_id=cash.id,
                       debit=0, credit=total))
    await audit(db, tenant_id, "expense.posted", "expense", str(expense.id),
                {"amount": str(expense.amount), "tax_amount": str(expense.tax_amount)}, device_id)
    return expense


async def sales_summary(db: AsyncSession, tenant_id: uuid.UUID) -> dict[str, Any]:
    total = await db.scalar(select(func.coalesce(func.sum(Sale.total), 0)).where(
        Sale.tenant_id == tenant_id, Sale.status != "voided"))
    refunds = await db.scalar(select(func.coalesce(func.sum(SaleReturn.total), 0)).where(
        SaleReturn.tenant_id == tenant_id, SaleReturn.status == "posted"))
    count = await db.scalar(select(func.count(Sale.id)).where(
        Sale.tenant_id == tenant_id, Sale.status != "voided"))
    payments = await db.scalar(select(func.coalesce(func.sum(Payment.amount), 0)).join(
        Sale, Sale.id == Payment.sale_id).where(Sale.tenant_id == tenant_id, Sale.status != "voided"))
    return {"sale_count": int(count or 0), "gross_sales": str((total or 0) - (refunds or 0)),
            "payments_received": str(payments or 0)}


async def customer_for_crm(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID) -> Customer:
    customer = await db.scalar(select(Customer).where(
        Customer.id == customer_id, Customer.tenant_id == tenant_id))
    if not customer:
        raise ValueError("customer not found")
    return customer


async def loyalty_program(db: AsyncSession, tenant_id: uuid.UUID) -> LoyaltyProgram | None:
    return await db.scalar(select(LoyaltyProgram).where(LoyaltyProgram.tenant_id == tenant_id))


async def loyalty_account(db: AsyncSession, tenant_id: uuid.UUID,
                          customer_id: uuid.UUID) -> CustomerLoyaltyAccount:
    account = await db.scalar(select(CustomerLoyaltyAccount).where(
        CustomerLoyaltyAccount.tenant_id == tenant_id,
        CustomerLoyaltyAccount.customer_id == customer_id).with_for_update())
    if account:
        return account
    account = CustomerLoyaltyAccount(tenant_id=tenant_id, customer_id=customer_id, points_balance=0)
    db.add(account)
    await db.flush()
    return account


async def add_customer_note(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID,
                            payload: dict[str, Any], user_id: uuid.UUID) -> CustomerNote:
    await customer_for_crm(db, tenant_id, customer_id)
    note = CustomerNote(tenant_id=tenant_id, customer_id=customer_id, created_by_user_id=user_id,
                        body=payload["body"].strip(), note_type=payload["note_type"].strip().lower())
    db.add(note)
    await db.flush()
    await audit(db, tenant_id, "crm.customer_note_added", "customer", str(customer_id),
                {"note_id": str(note.id), "note_type": note.note_type}, str(user_id))
    return note


async def add_customer_follow_up(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID,
                                 payload: dict[str, Any], user_id: uuid.UUID) -> CustomerFollowUp:
    await customer_for_crm(db, tenant_id, customer_id)
    task = CustomerFollowUp(tenant_id=tenant_id, customer_id=customer_id, created_by_user_id=user_id,
                            title=payload["title"].strip(), due_date=payload.get("due_date"),
                            assigned_to_user_id=payload.get("assigned_to_user_id"))
    db.add(task)
    await db.flush()
    await audit(db, tenant_id, "crm.customer_follow_up_created", "customer", str(customer_id),
                {"follow_up_id": str(task.id), "title": task.title}, str(user_id))
    return task


async def adjust_loyalty_points(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID,
                                points: Decimal, note: str, user_id: uuid.UUID,
                                transaction_type: str = "adjustment") -> CustomerLoyaltyAccount:
    account = await loyalty_account(db, tenant_id, customer_id)
    points = Decimal(points).quantize(Decimal("0.001"))
    if account.points_balance + points < 0:
        raise ValueError("loyalty adjustment would make the customer balance negative")
    account.points_balance += points
    db.add(LoyaltyTransaction(tenant_id=tenant_id, customer_id=customer_id, account_id=account.id,
                              transaction_type=transaction_type, points=points, note=note[:240]))
    await audit(db, tenant_id, "crm.loyalty_adjusted", "customer", str(customer_id),
                {"points": str(points), "balance": str(account.points_balance), "note": note[:240]}, str(user_id))
    return account


async def award_sale_loyalty(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID | None,
                             sale_id: uuid.UUID, total: Decimal, user_id: uuid.UUID | None) -> None:
    if not customer_id:
        return
    program = await loyalty_program(db, tenant_id)
    if not program or not program.active or not program.points_per_currency:
        return
    existing = await db.scalar(select(LoyaltyTransaction.id).where(
        LoyaltyTransaction.sale_id == sale_id, LoyaltyTransaction.transaction_type == "earn"))
    if existing:
        return
    points = (Decimal(total) * Decimal(program.points_per_currency)).quantize(Decimal("0.001"), rounding=ROUND_DOWN)
    if points <= 0:
        return
    account = await loyalty_account(db, tenant_id, customer_id)
    account.points_balance += points
    expiry = business_now() + timedelta(days=program.expiry_days) if program.expiry_days else None
    db.add(LoyaltyTransaction(tenant_id=tenant_id, customer_id=customer_id, account_id=account.id,
                              sale_id=sale_id, transaction_type="earn", points=points,
                              note="Points earned from sale", expires_at=expiry))
    await audit(db, tenant_id, "crm.loyalty_earned", "sale", str(sale_id),
                {"customer_id": str(customer_id), "points": str(points)}, str(user_id) if user_id else None)


async def loyalty_redemption_discount(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID | None,
                                      points: Decimal, maximum_discount: Decimal) -> Decimal:
    points = Decimal(points).quantize(Decimal("0.001"))
    if not points:
        return Decimal("0")
    if not customer_id:
        raise ValueError("select a customer before redeeming loyalty points")
    program = await loyalty_program(db, tenant_id)
    if not program or not program.active or not program.redemption_value_per_point:
        raise ValueError("loyalty point redemption is not enabled")
    if points < program.minimum_redemption_points:
        raise ValueError(f"redeem at least {program.minimum_redemption_points} loyalty points")
    account = await loyalty_account(db, tenant_id, customer_id)
    if account.points_balance < points:
        raise ValueError("customer does not have enough loyalty points")
    discount = money(points * Decimal(program.redemption_value_per_point))
    if discount <= 0 or discount > maximum_discount:
        raise ValueError("loyalty redemption exceeds the eligible sale amount")
    return discount


async def redeem_sale_loyalty(db: AsyncSession, tenant_id: uuid.UUID, customer_id: uuid.UUID | None,
                              sale_id: uuid.UUID, points: Decimal, user_id: uuid.UUID | None) -> None:
    points = Decimal(points).quantize(Decimal("0.001"))
    if not points:
        return
    if not customer_id:
        raise ValueError("select a customer before redeeming loyalty points")
    existing = await db.scalar(select(LoyaltyTransaction.id).where(
        LoyaltyTransaction.sale_id == sale_id, LoyaltyTransaction.transaction_type == "redeem"))
    if existing:
        return
    account = await loyalty_account(db, tenant_id, customer_id)
    if account.points_balance < points:
        raise ValueError("customer loyalty balance changed before checkout completed")
    account.points_balance -= points
    db.add(LoyaltyTransaction(tenant_id=tenant_id, customer_id=customer_id, account_id=account.id,
                              sale_id=sale_id, transaction_type="redeem", points=-points,
                              note="Points redeemed at POS checkout"))
    await audit(db, tenant_id, "crm.loyalty_redeemed", "sale", str(sale_id),
                {"customer_id": str(customer_id), "points": str(points)}, str(user_id) if user_id else None)


async def reverse_sale_loyalty(db: AsyncSession, tenant_id: uuid.UUID, sale: Sale,
                               sale_return_id: uuid.UUID, return_total: Decimal,
                               user_id: uuid.UUID | None) -> None:
    if not sale.customer_id:
        return
    earned = await db.scalar(select(LoyaltyTransaction).where(
        LoyaltyTransaction.sale_id == sale.id, LoyaltyTransaction.transaction_type == "earn"))
    account = await loyalty_account(db, tenant_id, sale.customer_id)
    if earned and sale.total:
        existing = await db.scalar(select(LoyaltyTransaction.id).where(
            LoyaltyTransaction.sale_return_id == sale_return_id, LoyaltyTransaction.transaction_type == "reversal"))
        if not existing:
            points = (Decimal(earned.points) * Decimal(return_total) / Decimal(sale.total)).quantize(Decimal("0.001"), rounding=ROUND_DOWN)
            applied = min(points, Decimal(account.points_balance))
            if applied > 0:
                account.points_balance -= applied
                db.add(LoyaltyTransaction(tenant_id=tenant_id, customer_id=sale.customer_id, account_id=account.id,
                                          sale_id=sale.id, sale_return_id=sale_return_id, transaction_type="reversal",
                                          points=-applied, note="Points reversed for sale return"))
    redeemed = await db.scalar(select(LoyaltyTransaction).where(
        LoyaltyTransaction.sale_id == sale.id, LoyaltyTransaction.transaction_type == "redeem"))
    if redeemed and sale.total:
        existing = await db.scalar(select(LoyaltyTransaction.id).where(
            LoyaltyTransaction.sale_return_id == sale_return_id, LoyaltyTransaction.transaction_type == "restore"))
        if not existing:
            restored = (abs(Decimal(redeemed.points)) * Decimal(return_total) / Decimal(sale.total)).quantize(Decimal("0.001"), rounding=ROUND_DOWN)
            if restored > 0:
                account.points_balance += restored
                db.add(LoyaltyTransaction(tenant_id=tenant_id, customer_id=sale.customer_id, account_id=account.id,
                                          sale_id=sale.id, sale_return_id=sale_return_id, transaction_type="restore",
                                          points=restored, note="Points restored for sale return"))


async def expire_loyalty_points_once(db: AsyncSession,
                                     tenant_id: uuid.UUID | None = None) -> dict[str, Any]:
    """Retire earned points whose expiry date has passed, per account.

    FIFO-approximating standard: an account's expired pool is the sum of
    earned points stamped with a past ``expires_at``, minus points already
    retired by earlier expiry passes. Never drives a balance negative — a
    customer who already spent the points simply has nothing left to expire.
    Returns counters for the maintenance worker log.
    """
    from sqlalchemy import func
    now = business_now()
    from app.core.config import settings
    from app.services.edge_operations import configure_system_capture
    await configure_system_capture(db, "loyalty.expire")
    scope = [LoyaltyTransaction.tenant_id == tenant_id] if tenant_id else []
    if not settings.edge_mode and not db.info.get("edge_replay"):
        from app.models.edge import StoreNode
        managed_tenants = select(StoreNode.tenant_id).where(StoreNode.active.is_(True))
        scope.append(LoyaltyTransaction.tenant_id.not_in(managed_tenants))
    expired_earn = {account_id: Decimal(total or 0) for account_id, total in (await db.execute(
        select(LoyaltyTransaction.account_id, func.sum(LoyaltyTransaction.points)).where(
            *scope, LoyaltyTransaction.transaction_type == "earn",
            LoyaltyTransaction.expires_at.is_not(None),
            LoyaltyTransaction.expires_at <= now,
        ).group_by(LoyaltyTransaction.account_id))).all()}
    if not expired_earn:
        return {"accounts": 0, "expired_points": "0"}
    already_expired = {account_id: Decimal(total or 0) for account_id, total in (await db.execute(
        select(LoyaltyTransaction.account_id, func.sum(func.abs(LoyaltyTransaction.points))).where(
            *scope, LoyaltyTransaction.transaction_type == "expire",
        ).group_by(LoyaltyTransaction.account_id))).all()} if expired_earn else {}
    accounts = {account.id: account for account in (await db.scalars(
        select(CustomerLoyaltyAccount).where(
            CustomerLoyaltyAccount.id.in_(list(expired_earn))).with_for_update())).all()}
    total_expired = Decimal(0)
    touched = 0
    for account_id, expired_total in expired_earn.items():
        account = accounts.get(account_id)
        if not account:
            continue
        candidate = expired_total - already_expired.get(account_id, Decimal(0))
        applied = min(candidate, Decimal(account.points_balance))
        if applied <= 0:
            continue
        account.points_balance = Decimal(account.points_balance) - applied
        db.add(LoyaltyTransaction(tenant_id=account.tenant_id, customer_id=account.customer_id,
                                  account_id=account.id, transaction_type="expire",
                                  points=-applied, note="Points expired"))
        total_expired += applied
        touched += 1
        await audit(db, account.tenant_id, "crm.loyalty_expired", "customer_loyalty_account",
                    str(account.id), {"points": str(applied),
                                      "customer_id": str(account.customer_id)}, None)
    await db.commit()
    return {"accounts": touched, "expired_points": str(total_expired)}
