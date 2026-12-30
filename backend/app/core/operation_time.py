"""Business dates for a replayed store operation, isolated to its async task."""
from contextvars import ContextVar
from datetime import date, datetime, timezone

operation_time: ContextVar[datetime | None] = ContextVar("store_operation_time", default=None)
operation_date: ContextVar[date | None] = ContextVar("store_operation_date", default=None)


def business_now():
    return operation_time.get() or datetime.now(timezone.utc)


def business_today():
    return operation_date.get() or date.today()
