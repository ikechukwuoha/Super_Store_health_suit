"""Best-discount-wins promotion evaluation for POS checkout.

The engine is deliberately server-side only: clients may *display* which
promotions are running, but the discount on a posted receipt is always
computed here so it cannot be inflated from the browser or an offline queue.
Overlapping promotions never stack — each sale line gets its single best
eligible promotion, which keeps every receipt's discount explainable.
"""

from app.core.operation_time import business_now
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.store import Promotion
from app.services.common import money

MAX_SCOPE_VALUES = 200


def validate_promotion_payload(data: dict[str, Any]) -> None:
    """Shared validation for create/update requests."""
    kind = (data.get("kind") or "").strip()
    if kind not in {"percent_off", "amount_off"}:
        raise ValueError("kind must be percent_off or amount_off")
    value = Decimal(str(data.get("value") or 0))
    if kind == "percent_off" and not (Decimal("0") < value <= Decimal("100")):
        raise ValueError("percent_off value must be greater than 0 and at most 100")
    if kind == "amount_off" and value <= 0:
        raise ValueError("amount_off value must be greater than 0")
    scope_type = (data.get("scope_type") or "").strip()
    if scope_type not in {"product", "category"}:
        raise ValueError("scope_type must be product or category")
    scope_values = data.get("scope_values")
    if not isinstance(scope_values, list) or not scope_values:
        raise ValueError("scope_values must be a non-empty list")
    if len(scope_values) > MAX_SCOPE_VALUES:
        raise ValueError(f"scope_values supports at most {MAX_SCOPE_VALUES} entries")
    if any(not str(item).strip() for item in scope_values):
        raise ValueError("scope_values entries must be non-empty")
    starts_at = data.get("starts_at")
    if not isinstance(starts_at, datetime):
        raise ValueError("starts_at is required")
    ends_at = data.get("ends_at")
    if ends_at is not None and not isinstance(ends_at, datetime):
        raise ValueError("ends_at must be a timestamp")
    if isinstance(starts_at, datetime) and isinstance(ends_at, datetime) and ends_at <= starts_at:
        raise ValueError("ends_at must be after starts_at")


def _window_matches(promotion: Promotion, now: datetime) -> bool:
    starts_at = promotion.starts_at
    if starts_at.tzinfo is None:
        starts_at = starts_at.replace(tzinfo=timezone.utc)
    if starts_at > now:
        return False
    if promotion.ends_at is None:
        return True
    ends_at = promotion.ends_at
    if ends_at.tzinfo is None:
        ends_at = ends_at.replace(tzinfo=timezone.utc)
    return now < ends_at


def _scope_matches(promotion: Promotion, product: Any) -> bool:
    values = promotion.scope_values or []
    if promotion.scope_type == "product":
        return str(product.id) in {str(item) for item in values}
    names = {str(item).strip().lower() for item in values}
    return (product.category or "").strip().lower() in names


def line_discount(promotion: Promotion, unit_price: Decimal, quantity: Decimal) -> Decimal:
    """Discount for one line under one promotion, capped at the line total."""
    if promotion.kind == "percent_off":
        return money(unit_price * quantity * promotion.value / Decimal(100))
    per_unit = min(Decimal(str(promotion.value)), unit_price)
    return money(per_unit * quantity)


def best_promotion_for_line(eligible: list[Promotion], product: Any,
                            unit_price: Decimal, quantity: Decimal,
                            ) -> tuple[Promotion | None, Decimal]:
    """Best (largest) discount across eligible promotions for one line."""
    best: Promotion | None = None
    best_discount = Decimal("0.00")
    for promotion in eligible:
        if not _scope_matches(promotion, product):
            continue
        discount = line_discount(promotion, unit_price, quantity)
        if discount > best_discount:
            best, best_discount = promotion, discount
    return best, money(best_discount)


async def evaluate_basket(db: AsyncSession, tenant_id: uuid.UUID, branch_id: uuid.UUID,
                          lines: list[dict[str, Any]]) -> tuple[Decimal, dict[int, tuple[uuid.UUID, Decimal]]]:
    """Compute the basket's automatic promotion discount.

    `lines` items need product, quantity, unit_price and are evaluated per
    entry (two lines of the same product are two independent evaluations).
    Returns the total discount and a per-line-index map of
    (promotion_id, line_discount) for stamping sale lines. This is the single
    posting-time source of truth; the POS client mirrors it only for display.
    """
    if not lines:
        return Decimal("0.00"), {}
    now = business_now()
    promotions = (await db.scalars(select(Promotion).where(
        Promotion.tenant_id == tenant_id,
        Promotion.active.is_(True),
        or_(Promotion.branch_id.is_(None), Promotion.branch_id == branch_id),
    ))).all()
    eligible = [item for item in promotions if _window_matches(item, now)]
    if not eligible:
        return Decimal("0.00"), {}
    total = Decimal("0.00")
    applied: dict[int, tuple[uuid.UUID, Decimal]] = {}
    for index, line in enumerate(lines):
        promotion, discount = best_promotion_for_line(eligible, line["product"],
                                                      line["unit_price"], line["quantity"])
        if promotion is None or discount <= 0:
            continue
        total += discount
        applied[index] = (promotion.id, discount)
    return money(total), applied


def promotion_is_running(promotion: Promotion, now: datetime | None = None) -> bool:
    current = now or business_now()
    return bool(promotion.active) and _window_matches(promotion, current)


__all__ = ["best_promotion_for_line", "evaluate_basket", "line_discount",
           "promotion_is_running", "validate_promotion_payload"]
