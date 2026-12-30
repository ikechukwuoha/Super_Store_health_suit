import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, Field


class CashSessionOpen(BaseModel):
    branch_id: uuid.UUID
    cash_point_id: uuid.UUID
    opening_cash: Decimal = Field(ge=0)
    work_period_started_at: datetime | None = None
    work_period_ends_at: datetime | None = None


class CashSessionClose(BaseModel):
    closing_cash: Decimal = Field(ge=0)
    notes: str | None = None


class SaleLineCreate(BaseModel):
    product_id: uuid.UUID
    quantity: Decimal = Field(gt=0)
    unit_price: Decimal | None = Field(default=None, ge=0)


class PaymentCreate(BaseModel):
    method: Literal["cash", "card", "bank_transfer", "mobile_money", "credit"]
    amount: Decimal = Field(gt=0)
    reference: str | None = None


class SaleCreate(BaseModel):
    branch_id: uuid.UUID
    customer_id: uuid.UUID | None = None
    # A completed sale must always belong to the cashier's open POS terminal
    # session.  Keeping this required at the request boundary prevents clients
    # (including offline clients) from creating unassigned sales.
    cash_session_id: uuid.UUID
    lines: list[SaleLineCreate] = Field(min_length=1, max_length=500)
    payments: list[PaymentCreate] = Field(min_length=1, max_length=20)
    discount: Decimal = Field(default=Decimal("0"), ge=0)
    discount_reason: str | None = Field(default=None, max_length=240)
    loyalty_points_to_redeem: Decimal = Field(default=Decimal("0"), ge=0)
    price_override_reason: str | None = Field(default=None, max_length=240)
    tax_rate: Decimal = Field(default=Decimal("0"), ge=0, le=100)
    receipt_number: str | None = None
    client_request_id: str | None = Field(default=None, min_length=8, max_length=80)
    held_sale_id: uuid.UUID | None = None


class HeldSaleLineCreate(BaseModel):
    product_id: uuid.UUID
    quantity: Decimal = Field(gt=0)
    unit_price: Decimal = Field(ge=0)


class HeldSaleCreate(BaseModel):
    branch_id: uuid.UUID
    customer_id: uuid.UUID | None = None
    cash_session_id: uuid.UUID | None = None
    lines: list[HeldSaleLineCreate] = Field(min_length=1, max_length=500)
    note: str | None = Field(default=None, max_length=240)


class SaleRefundLine(BaseModel):
    product_id: uuid.UUID
    quantity: Decimal = Field(gt=0)


class SaleRefund(BaseModel):
    reason: str = Field(min_length=2, max_length=240)
    lines: list[SaleRefundLine] = Field(min_length=1, max_length=500)
    refund_method: Literal["cash", "card", "bank_transfer", "credit_note"] = "cash"
    item_condition: Literal["resellable", "damaged", "expired"] = "resellable"
    cash_session_id: uuid.UUID | None = None


class ReceiptVoid(BaseModel):
    reason: str = Field(min_length=2, max_length=240)


class CashPointCreate(BaseModel):
    branch_id: uuid.UUID
    start_number: int = Field(ge=1, le=10000)
    count: int = Field(default=1, ge=1, le=100)


class CashPointUpdate(BaseModel):
    branch_id: uuid.UUID | None = None
    active: bool | None = None


class CreditSettle(BaseModel):
    """A till-level repayment against one POS credit sale."""
    receivable_id: uuid.UUID
    # None means "settle the full outstanding balance".
    amount: Decimal | None = Field(default=None, gt=0)
    method: Literal["cash", "card", "bank_transfer", "mobile_money"] = "cash"
    reference: str = Field(min_length=4, max_length=120)
    settled_on: date | None = None
