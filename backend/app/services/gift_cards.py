"""Gift cards / store credit: issued for cash, spent as tender.

Issuing posts Dr cash / Cr gift-card liability — the company owes the card
value until it is spent. Redemption at the till is a payment method: the
liability clears against revenue in the sale's own journal.
"""

from app.core.operation_time import business_now
import secrets
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import JournalEntry, JournalLine
from app.models.sales import GiftCard, GiftCardTransaction
from app.services.accounting import account
from app.services.audit import audit
from app.services.common import money

GIFT_CARD_LIABILITY = ("2210", "Gift card liability", "liability")
MAX_GIFT_CARD_VALUE = Decimal("5000000.00")


def _card_is_usable(card: GiftCard, at: datetime | None = None) -> None:
    now = at or business_now()
    if card.status != "active":
        raise ValueError("this gift card is not active")
    if card.expires_at is not None:
        expires = card.expires_at if card.expires_at.tzinfo else card.expires_at.replace(tzinfo=timezone.utc)
        if expires < now:
            raise ValueError("this gift card has expired")


async def _liability_account(db: AsyncSession, tenant_id: uuid.UUID):
    return await account(db, tenant_id, *GIFT_CARD_LIABILITY)


async def issue_gift_card(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                          user_id: uuid.UUID, device_id: str) -> dict[str, Any]:
    """Sell store value up front: cash in, liability out, card balance in."""
    initial = money(payload.get("initial_amount") or 0)
    if initial <= 0 or initial > MAX_GIFT_CARD_VALUE:
        raise ValueError(f"gift card value must be between 0 and {MAX_GIFT_CARD_VALUE}")
    code = (payload.get("code") or "").strip().upper()
    if not code:
        code = f"GC-{secrets.token_hex(4).upper()}"
    existing = await db.scalar(select(GiftCard.id).where(
        GiftCard.tenant_id == tenant_id, GiftCard.code == code))
    if existing:
        raise ValueError(f"gift card code {code} already exists")
    expires_at = payload.get("expires_at")
    if isinstance(expires_at, str) and expires_at:
        from datetime import datetime as dt
        expires_at = dt.fromisoformat(expires_at)
    elif not isinstance(expires_at, datetime):
        expires_at = None
    card = GiftCard(tenant_id=tenant_id, code=code, initial_amount=initial,
                    balance=initial, status="active",
                    customer_id=uuid.UUID(str(payload["customer_id"])) if payload.get("customer_id") else None,
                    issued_note=(payload.get("note") or "").strip() or None,
                    expires_at=expires_at)
    db.add(card)
    await db.flush()
    db.add(GiftCardTransaction(tenant_id=tenant_id, gift_card_id=card.id,
                               transaction_type="issue", amount=initial,
                               balance_after=initial,
                               note=card.issued_note or "Card issued"))
    cash = await account(db, tenant_id, "1100", "Cash at bank", "asset")
    liability = await _liability_account(db, tenant_id)
    journal = JournalEntry(tenant_id=tenant_id, reference_type="gift_card_issue",
                           reference_id=card.id,
                           description=f"Gift card {code} issued ({initial})")
    db.add(journal)
    await db.flush()
    db.add(JournalLine(journal_entry_id=journal.id, account_id=cash.id, debit=initial, credit=0))
    db.add(JournalLine(journal_entry_id=journal.id, account_id=liability.id, debit=0, credit=initial))
    await audit(db, tenant_id, "gift_card.issued", "gift_card", str(card.id), {
        "code": code, "initial_amount": str(initial),
    }, device_id or str(user_id))
    return {"gift_card_id": str(card.id), "code": code, "balance": str(initial)}


async def redeem_gift_cards_for_sale(db: AsyncSession, tenant_id: uuid.UUID,
                                     payments: list[dict[str, Any]], sale_id: uuid.UUID,
                                     device_id: str) -> None:
    """Consume gift-card tender lines for a sale; called after the sale is safe.

    Runs after the sale row exists and duplicates are resolved, so any
    failure here rolls the whole sale back — a card is never debited for a
    receipt that was not posted.
    """
    from app.models.sales import Payment
    gift_payments = [payment for payment in payments if payment["method"] == "gift_card"]
    if not gift_payments:
        return
    total_redeemed = Decimal(0)
    for payment in gift_payments:
        code = (payment.get("reference") or "").strip().upper()
        if not code:
            raise ValueError("a gift card payment needs the card code as its reference")
        card = await db.scalar(select(GiftCard).where(
            GiftCard.tenant_id == tenant_id, GiftCard.code == code).with_for_update())
        if not card:
            raise ValueError(f"gift card {code} does not exist")
        _card_is_usable(card)
        amount = money(payment["amount"])
        if amount <= 0:
            raise ValueError("gift card payment amounts must be positive")
        if Decimal(card.balance) < amount:
            raise ValueError(f"gift card {code} has {card.balance} left, short of {amount}")
        card.balance = money(Decimal(card.balance) - amount)
        total_redeemed += amount
        db.add(GiftCardTransaction(tenant_id=tenant_id, gift_card_id=card.id,
                                   transaction_type="redeem", amount=-amount,
                                   balance_after=card.balance, sale_id=sale_id,
                                   note="Redeemed at POS checkout"))
    await audit(db, tenant_id, "gift_card.redeemed", "sale", str(sale_id), {
        "redeemed_total": str(total_redeemed),
        "cards": [{"code": payment.get("reference"), "amount": str(money(payment["amount"]))}
                  for payment in gift_payments],
    }, device_id)


    return len(gift_payments)


async def void_gift_card(db: AsyncSession, tenant_id: uuid.UUID, card_id: uuid.UUID,
                         user_id: uuid.UUID, device_id: str) -> dict[str, Any]:
    """Retire a gift card. Only a fully spent card can be voided: any
    remaining balance is real customer money, refundable outside the till."""
    card = await db.scalar(select(GiftCard).where(
        GiftCard.id == card_id, GiftCard.tenant_id == tenant_id).with_for_update())
    if not card:
        raise ValueError("gift card not found")
    if card.status != "active":
        raise ValueError("gift card is already void")
    if Decimal(card.balance) > 0:
        raise ValueError(
            f"gift card {card.code} still holds {card.balance}; refund it to the "
            "customer before voiding")
    card.status = "voided"
    await audit(db, tenant_id, "gift_card.voided", "gift_card", str(card.id), {
        "code": card.code, "initial_amount": str(card.initial_amount),
    }, device_id or str(user_id))
    return {"gift_card_id": str(card.id), "code": card.code, "status": "voided"}


async def list_gift_cards(db: AsyncSession, tenant_id: uuid.UUID,
                          include_voided: bool = True, limit: int = 200) -> list[dict[str, Any]]:
    filters = [GiftCard.tenant_id == tenant_id]
    if not include_voided:
        filters.append(GiftCard.status == "active")
    rows = (await db.scalars(select(GiftCard).where(*filters).order_by(
        GiftCard.created_at.desc()).limit(min(limit, 500)))).all()
    return [{"id": str(card.id), "code": card.code, "initial_amount": str(card.initial_amount),
             "balance": str(card.balance), "status": card.status,
             "customer_id": str(card.customer_id) if card.customer_id else None,
             "expires_at": card.expires_at.isoformat() if card.expires_at else None,
             "issued_note": card.issued_note,
             "created_at": card.created_at.isoformat() if card.created_at else None}
            for card in rows]


__all__ = ["issue_gift_card", "list_gift_cards", "redeem_gift_cards_for_sale", "void_gift_card"]
