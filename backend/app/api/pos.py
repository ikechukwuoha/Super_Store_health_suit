from app.core.operation_time import business_now
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.authorization import authorize, has_permission
from app.core.security import CurrentActor, assert_branch_access, current_actor
from app.db.session import get_db
from app.models.catalog import Product
from app.models.inventory import StockBalance
from app.models.organization import Branch, Tenant
from app.models.sales import (
    CashPoint,
    CashSession,
    HeldSale,
    Payment,
    Sale,
    SaleLine,
    SaleReturn,
    SaleReturnLine,
)
from app.models.store import Customer, CustomerLoyaltyAccount
from app.models.user import User
from app.schemas.pos import (
    CashPointCreate,
    CashPointUpdate,
    CashSessionClose,
    CashSessionOpen,
    CreditSettle,
    HeldSaleCreate,
    ReceiptVoid,
    SaleCreate,
    SaleRefund,
)
from app.schemas.store import CustomerCreate
from app.services.audit import audit
from app.services.catalog import product_search_filter
from app.services.local_replication import (
    assert_local_branch_scope,
    edge_mode_enabled,
    enqueue_local_command,
)
from app.services.pos import (
    cancel_held_sale,
    close_cash_session,
    create_held_sale,
    create_sale,
    credit_accounts,
    customer_statement,
    held_sale_details,
    open_cash_session,
    refund_sale,
    settle_pos_credit,
    void_sale,
    void_sale_return,
)
from app.services.store import create_customer, loyalty_program

router = APIRouter(prefix="/pos", tags=["point-of-sale"])


def return_number(return_id: uuid.UUID) -> str:
    return f"RET-{str(return_id)[:12].upper()}"


async def assert_receipt_void_admin(db: AsyncSession, actor: CurrentActor) -> None:
    """Only actors holding the void capability may reverse an issued receipt."""
    await authorize(db, actor, "pos.receipts.void")


async def assert_cash_point_admin(db: AsyncSession, actor: CurrentActor) -> None:
    await authorize(db, actor, "pos.cash_points.manage")


async def can_view_company_sales_history(db: AsyncSession, actor: CurrentActor) -> bool:
    """Company-wide receipt history is reserved for administrators.

    A salesperson's POS history is their own transaction record, even when
    they share a branch with other cashiers.
    """
    return await has_permission(db, actor, "pos.history.company")


async def return_receipt(db: AsyncSession, record: SaleReturn) -> dict:
    """Build the immutable return receipt shown to staff after posting."""
    sale = await db.get(Sale, record.sale_id)
    if not sale:
        raise HTTPException(404, "original sale not found")
    customer = await db.get(Customer, sale.customer_id) if sale.customer_id else None
    refunded_by = await db.get(User, record.refunded_by_user_id) if record.refunded_by_user_id else None
    cash_session = await db.get(CashSession, record.cash_session_id) if record.cash_session_id else None
    lines = (await db.execute(select(SaleReturnLine, Product).join(
        Product, Product.id == SaleReturnLine.product_id).where(
        SaleReturnLine.sale_return_id == record.id))).all()
    return {
        "id": str(record.id), "return_number": return_number(record.id),
        "sale_id": str(sale.id), "original_receipt_number": sale.receipt_number,
        "branch_id": str(record.branch_id), "status": record.status, "reason": record.reason,
        "refund_method": record.refund_method, "item_condition": record.item_condition,
        "cash_session_number": cash_session.session_number if cash_session else None,
        "refunded_by_name": refunded_by.full_name if refunded_by else "Not recorded",
        "customer_name": customer.name if customer else "Walk-in customer",
        "total": str(record.total), "created_at": record.created_at.isoformat(),
        "lines": [{"product_id": str(line.product_id), "name": product.name,
                   "stock_code": product.sku, "unit": product.unit,
                   "quantity": str(line.quantity), "unit_price": str(line.unit_price),
                   "line_total": str(line.line_total)} for line, product in lines],
    }


async def can_view_company_cash_sessions(db: AsyncSession, actor: CurrentActor) -> bool:
    return await has_permission(db, actor, "pos.sessions.company")


async def cash_session_summaries(
    db: AsyncSession,
    records: list[tuple[CashSession, CashPoint | None, Branch, User | None]],
) -> dict[uuid.UUID, dict]:
    """Build reconciliation-safe summaries without trusting browser totals."""
    session_ids = [session.id for session, _point, _branch, _operator in records]
    if not session_ids:
        return {}

    sales_rows = (await db.execute(select(
        Sale.cash_session_id, func.count(Sale.id), func.coalesce(func.sum(Sale.total), 0),
    ).where(Sale.cash_session_id.in_(session_ids), Sale.status != "voided").group_by(
        Sale.cash_session_id))).all()
    sales_by_session = {
        session_id: {"count": int(count), "gross": Decimal(gross)}
        for session_id, count, gross in sales_rows if session_id
    }
    payment_rows = (await db.execute(select(
        Sale.cash_session_id, Payment.method, func.coalesce(func.sum(Payment.amount), 0),
    ).join(Sale, Sale.id == Payment.sale_id).where(
        Sale.cash_session_id.in_(session_ids), Sale.status != "voided",
    ).group_by(Sale.cash_session_id, Payment.method))).all()
    payments_by_session: dict[uuid.UUID, dict[str, Decimal]] = {}
    for session_id, method, amount in payment_rows:
        if session_id:
            payments_by_session.setdefault(session_id, {})[method] = Decimal(amount)
    refund_rows = (await db.execute(select(
        SaleReturn.cash_session_id, func.count(SaleReturn.id), func.coalesce(func.sum(SaleReturn.total), 0),
    ).where(SaleReturn.cash_session_id.in_(session_ids), SaleReturn.status == "posted").group_by(
        SaleReturn.cash_session_id))).all()
    refunds_by_session = {
        session_id: {"count": int(count), "total": Decimal(total)}
        for session_id, count, total in refund_rows if session_id
    }

    summaries: dict[uuid.UUID, dict] = {}
    for session, point, branch, operator in records:
        sales = sales_by_session.get(session.id, {"count": 0, "gross": Decimal(0)})
        refunds = refunds_by_session.get(session.id, {"count": 0, "total": Decimal(0)})
        payments = payments_by_session.get(session.id, {})
        calculated_expected = Decimal(session.opening_cash or 0) + payments.get("cash", Decimal(0)) - refunds["total"]
        expected = Decimal(session.expected_cash) if session.expected_cash is not None else calculated_expected
        closing = Decimal(session.closing_cash) if session.closing_cash is not None else None
        summaries[session.id] = {
            "id": str(session.id), "session_number": session.session_number, "status": session.status,
            "branch_id": str(session.branch_id), "branch_name": branch.name,
            "cash_point_id": str(session.cash_point_id) if session.cash_point_id else None,
            "cash_point_number": point.number if point else None,
            "opened_by_user_id": str(session.operator_id) if session.operator_id else None,
            "opened_by_name": operator.full_name if operator else "Not recorded",
            "opened_at": session.created_at.isoformat() if session.created_at else None,
            "closed_at": session.closed_at.isoformat() if session.closed_at else (
                session.updated_at.isoformat() if session.status != "open" and session.updated_at else None
            ),
            "work_period_started_at": session.work_period_started_at.isoformat()
            if session.work_period_started_at else None,
            "work_period_ends_at": session.work_period_ends_at.isoformat()
            if session.work_period_ends_at else None,
            "closure_reason": session.closure_reason,
            "opening_cash": str(session.opening_cash or 0),
            "sales_count": sales["count"], "gross_sales": str(sales["gross"]),
            "refund_count": refunds["count"], "refund_total": str(refunds["total"]),
            "net_sales": str(sales["gross"] - refunds["total"]),
            "payments_by_method": {method: str(amount) for method, amount in payments.items()},
            "expected_cash": str(expected), "closing_cash": str(closing) if closing is not None else None,
            "variance": str(closing - expected) if closing is not None else None,
            "closing_notes": session.closing_notes,
        }
    return summaries


@router.get("/products")
async def list_sellable_products(branch_id: uuid.UUID, query: str | None = None, limit: int = 18,
                                 product_ids: list[uuid.UUID] = Query(default=[]),
                                 lookup: str = "prefix", offset: int = 0,
                                 actor: CurrentActor = Depends(current_actor),
                                 db: AsyncSession = Depends(get_db)):
    """Search POS-enabled products without loading the entire catalogue."""
    await authorize(db, actor, "sales.create")
    assert_branch_access(actor, branch_id)
    term = (query or "").strip()
    if lookup == "contains":
        search = Product.name.icontains(term, autoescape=True) if term else Product.id.is_not(None)
    elif lookup == "exact":
        if not term:
            return []
        search = or_(func.lower(Product.sku) == term.lower(),
                     func.lower(Product.barcode) == term.lower())
    else:
        search = product_search_filter(query, db.get_bind().dialect.name)
    if search is None and not product_ids:
        return []
    limit = max(1, min(limit, 50))
    filters = [
        Product.tenant_id == actor.tenant_id,
        Product.active.is_(True),
        Product.pos_enabled.is_(True),
    ]
    if product_ids:
        filters.append(Product.id.in_(product_ids))
    elif search is not None:
        filters.append(search)
    rows = (await db.execute(select(Product, StockBalance).outerjoin(
        StockBalance, and_(StockBalance.product_id == Product.id,
                           StockBalance.tenant_id == actor.tenant_id,
                           StockBalance.branch_id == branch_id)).where(*filters).order_by(
        Product.name, Product.sku, Product.id).offset(max(0, offset)).limit(limit))).all()
    return [{"id": str(product.id), "stock_code": product.sku, "name": product.name,
             "barcode": product.barcode,
             "selling_price": str(product.selling_price), "active": product.active,
             "available_quantity": str(balance.quantity if balance else 0)} for product, balance in rows]


@router.get("/offline-catalog")
async def download_pos_offline_catalog(branch_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                                       db: AsyncSession = Depends(get_db)):
    """Return the approved POS catalogue for an encrypted, user-scoped browser snapshot.

    This deliberately excludes customers, patient data, sales history and any
    other personal record.  It lets a cashier who already opened the POS while
    connected search products during a temporary network outage.
    """
    await authorize(db, actor, "sales.create")
    assert_branch_access(actor, branch_id)
    filters = [
        Product.tenant_id == actor.tenant_id,
        Product.active.is_(True),
        Product.pos_enabled.is_(True),
    ]
    rows = (await db.execute(select(Product, StockBalance).outerjoin(
        StockBalance, and_(StockBalance.product_id == Product.id,
                           StockBalance.tenant_id == actor.tenant_id,
                           StockBalance.branch_id == branch_id)).where(*filters).order_by(
        Product.name, Product.sku).limit(5000))).all()
    return [{"id": str(product.id), "stock_code": product.sku, "name": product.name,
             "barcode": product.barcode, "category": product.category,
             "selling_price": str(product.selling_price),
             "active": product.active, "available_quantity": str(balance.quantity if balance else 0)}
            for product, balance in rows]


@router.get("/customers")
async def list_pos_customers(query: str | None = None, limit: int = 200,
                             include_inactive: bool = False,
                             actor: CurrentActor = Depends(current_actor),
                             db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sales.create")
    statement = select(Customer).where(Customer.tenant_id == actor.tenant_id)
    if not include_inactive:
        statement = statement.where(Customer.active.is_(True))
    if query and query.strip():
        needle = f"%{query.strip()}%"
        statement = statement.where(Customer.name.ilike(needle) | Customer.phone.ilike(needle) |
                                    Customer.customer_number.ilike(needle))
    customers = (await db.scalars(statement.order_by(Customer.name).limit(max(1, min(limit, 500))))).all()
    return [{"id": str(item.id), "customer_number": item.customer_number, "name": item.name,
             "phone": item.phone, "email": item.email, "active": item.active} for item in customers]


@router.post("/customers")
async def create_pos_customer(data: CustomerCreate, actor: CurrentActor = Depends(current_actor),
                              db: AsyncSession = Depends(get_db)):
    """Cashiers may create a buyer account as part of a returning-customer sale."""
    await authorize(db, actor, "sales.create", request=data.model_dump(mode="json"))
    customer = await create_customer(db, actor.tenant_id, data.model_dump(), str(actor.user_id))
    await db.commit()
    return {"id": str(customer.id), "customer_number": customer.customer_number,
            "name": customer.name, "phone": customer.phone, "email": customer.email,
            "active": customer.active}


@router.get("/credit/accounts")
async def list_credit_accounts(actor: CurrentActor = Depends(current_actor),
                               db: AsyncSession = Depends(get_db)):
    """Creditors list: POS credit sales grouped per customer with balances."""
    await authorize(db, actor, "sales.create")
    return await credit_accounts(db, actor.tenant_id)


@router.post("/credit/settle")
async def settle_credit(data: CreditSettle, actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    """Record a repayment against a POS credit sale (full or partial)."""
    await authorize(db, actor, "sales.create", request=data.model_dump(mode="json"))
    try:
        result = await settle_pos_credit(db, actor.tenant_id, data.model_dump(mode="json"),
                                         actor.user_id, str(actor.user_id))
    except ValueError as caught:
        await db.rollback()
        raise HTTPException(400, str(caught)) from caught
    await db.commit()
    return result


@router.get("/credit/customers/{customer_id}/statement")
async def credit_statement(customer_id: uuid.UUID, start: date | None = None,
                           end: date | None = None,
                           actor: CurrentActor = Depends(current_actor),
                           db: AsyncSession = Depends(get_db)):
    """Printable per-customer credit statement: charges, repayments, balances."""
    await authorize(db, actor, "sales.read")
    try:
        return await customer_statement(db, actor.tenant_id, customer_id, start, end)
    except ValueError as caught:
        raise HTTPException(404, str(caught)) from caught


@router.get("/customers/{customer_id}/loyalty")
async def pos_customer_loyalty(customer_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                               db: AsyncSession = Depends(get_db)):
    """Return only the balance and redemption rules needed at checkout."""
    await authorize(db, actor, "sales.create")
    customer = await db.scalar(select(Customer).where(
        Customer.id == customer_id, Customer.tenant_id == actor.tenant_id, Customer.active.is_(True)))
    if not customer:
        raise HTTPException(404, "customer not found")
    program = await loyalty_program(db, actor.tenant_id)
    account = await db.scalar(select(CustomerLoyaltyAccount).where(
        CustomerLoyaltyAccount.tenant_id == actor.tenant_id,
        CustomerLoyaltyAccount.customer_id == customer.id))
    return {
        "points_balance": str(account.points_balance) if account else "0",
        "program": {
            "active": bool(program and program.active),
            "redemption_value_per_point": str(program.redemption_value_per_point) if program else "0",
            "minimum_redemption_points": program.minimum_redemption_points if program else 0,
        },
    }


@router.post("/sessions/open")
async def open_session(data: CashSessionOpen, request: Request,
                       actor: CurrentActor = Depends(current_actor),
                       db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "cash_sessions.open", request=data.model_dump(mode="json"))
    assert_branch_access(actor, data.branch_id)
    branch_ids = [str(data.branch_id)]
    assert_local_branch_scope(branch_ids)
    local_session_id = uuid.uuid4() if edge_mode_enabled() else None
    # The till shell stamps every request with its paired device code; a
    # terminal bound to a till only opens from that PC's requests.
    till_device_code = request.headers.get("x-till-device")
    result = await open_cash_session(db, actor.tenant_id, data.branch_id, data.cash_point_id,
                                     actor.user_id, data.opening_cash, str(actor.user_id),
                                     work_period_started_at=data.work_period_started_at,
                                     work_period_ends_at=data.work_period_ends_at,
                                     session_id=local_session_id,
                                     till_device_code=till_device_code)
    if edge_mode_enabled():
        payload = data.model_dump(mode="json")
        payload.update({"cash_session_id": result["cash_session_id"],
                        "session_number": result["session_number"]})
        await enqueue_local_command(db, actor.tenant_id, "cash_session.open", actor.user_id,
                                    branch_ids, payload)
    await db.commit()
    return result


@router.get("/cash-points")
async def list_cash_points(branch_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                           db: AsyncSession = Depends(get_db)):
    """Cash points that an operator can select while opening their till."""
    await authorize(db, actor, "cash_sessions.open")
    assert_branch_access(actor, branch_id)
    tenant = await db.get(Tenant, actor.tenant_id)
    points = (await db.scalars(select(CashPoint).where(
        CashPoint.tenant_id == actor.tenant_id, CashPoint.branch_id == branch_id,
        CashPoint.active.is_(True)).order_by(CashPoint.number))).all()
    occupied = set((await db.scalars(select(CashSession.cash_point_id).where(
        CashSession.tenant_id == actor.tenant_id, CashSession.branch_id == branch_id,
        CashSession.status == "open", CashSession.cash_point_id.is_not(None)))).all())
    configured_count = await db.scalar(select(func.count(CashPoint.id)).where(
        CashPoint.tenant_id == actor.tenant_id, CashPoint.active.is_(True)))
    next_terminal_number = await db.scalar(select(func.coalesce(func.max(CashPoint.number), 0)).where(
        CashPoint.tenant_id == actor.tenant_id))
    subscription_active = bool(tenant and tenant.license_plan_id and tenant.license_plan_expires_at
                               and tenant.license_plan_expires_at > business_now())
    result = {"cash_point_limit": tenant.cash_point_limit if tenant else 0,
            "configured_count": int(configured_count or 0),
            "next_terminal_number": int(next_terminal_number or 0) + 1,
            "subscription_active": subscription_active,
            "items": [{"id": str(point.id), "number": point.number,
                       "available": point.id not in occupied} for point in points]}
    if tenant and await has_permission(db, actor, "pos.terminal_slots.read"):
        point_query = select(CashPoint, Branch).join(
            Branch, Branch.id == CashPoint.branch_id).where(
            CashPoint.tenant_id == actor.tenant_id, CashPoint.active.is_(True))
        if actor.branch_ids:
            point_query = point_query.where(CashPoint.branch_id.in_(actor.branch_ids))
        point_rows = (await db.execute(point_query)).all()
        point_by_number = {point.number: (point, branch) for point, branch in point_rows}
        point_ids = [point.id for point, _branch in point_rows]
        sessions = (await db.scalars(select(CashSession).where(
            CashSession.cash_point_id.in_(point_ids), CashSession.status == "open"))).all() if point_ids else []
        sessions_by_point = {session.cash_point_id: session for session in sessions if session.cash_point_id}
        operator_ids = [session.operator_id for session in sessions if session.operator_id]
        operators = (await db.scalars(select(User).where(User.id.in_(operator_ids)))).all() if operator_ids else []
        operators_by_id = {user.id: user for user in operators}
        slots = []
        for number in range(1, tenant.cash_point_limit + 1):
            point_branch = point_by_number.get(number)
            if not point_branch:
                slots.append({"number": number, "cash_point_id": None, "branch_id": None,
                              "state": "unassigned", "branch_name": None,
                              "cashier_name": None, "session_number": None, "opened_at": None})
                continue
            point, point_branch_record = point_branch
            session = sessions_by_point.get(point.id)
            cashier = operators_by_id.get(session.operator_id) if session and session.operator_id else None
            slots.append({"number": number, "cash_point_id": str(point.id),
                          "branch_id": str(point_branch_record.id),
                          "state": "in_use" if session else "available",
                          "branch_name": point_branch_record.name,
                          "cashier_name": cashier.full_name if cashier else None,
                          "session_number": session.session_number if session else None,
                          "opened_at": session.created_at.isoformat() if session and session.created_at else None})
        result["terminal_slots"] = slots
    return result


@router.post("/cash-points")
async def create_cash_points(data: CashPointCreate, actor: CurrentActor = Depends(current_actor),
                             db: AsyncSession = Depends(get_db)):
    """Create a numbered range of cash points within the tenant's paid capacity."""
    await assert_cash_point_admin(db, actor)
    branch = await db.scalar(select(Branch).where(
        Branch.id == data.branch_id, Branch.tenant_id == actor.tenant_id, Branch.active.is_(True)))
    if not branch:
        raise HTTPException(404, "branch not found")
    assert_branch_access(actor, branch.id)
    tenant = await db.get(Tenant, actor.tenant_id)
    if not tenant or not tenant.license_plan_id or not tenant.license_plan_expires_at or (
        tenant.license_plan_expires_at <= business_now()
    ):
        raise HTTPException(403, "an active company pricing plan is required before POS terminals can be provisioned")
    limit = tenant.cash_point_limit
    configured_count = await db.scalar(select(func.count(CashPoint.id)).where(
        CashPoint.tenant_id == actor.tenant_id, CashPoint.active.is_(True)))
    if int(configured_count or 0) + data.count > limit:
        raise HTTPException(422, f"your license allows up to {limit} active cash points")
    numbers = list(range(data.start_number, data.start_number + data.count))
    existing_points = (await db.scalars(select(CashPoint).where(
        CashPoint.tenant_id == actor.tenant_id, CashPoint.number.in_(numbers)))).all()
    existing_by_number = {point.number: point for point in existing_points}
    existing = sorted(number for number, point in existing_by_number.items() if point.active)
    if existing:
        raise HTTPException(409, "POS terminal numbers already exist in this company: " +
                            ", ".join(map(str, existing)))
    points = []
    for number in numbers:
        point = existing_by_number.get(number)
        if point:
            point.branch_id, point.active = branch.id, True
        else:
            point = CashPoint(tenant_id=actor.tenant_id, branch_id=branch.id, number=number)
            db.add(point)
        points.append(point)
    await db.flush()
    await audit(db, actor.tenant_id, "cash_points.created", "cash_point_set", str(branch.id), {
        "branch_id": str(branch.id), "numbers": numbers, "cash_point_limit": limit,
    }, str(actor.user_id))
    await db.commit()
    return {"created": [{"id": str(point.id), "number": point.number} for point in points],
            "cash_point_limit": limit}


@router.patch("/cash-points/{cash_point_id}")
async def update_cash_point(cash_point_id: uuid.UUID, data: CashPointUpdate,
                            actor: CurrentActor = Depends(current_actor),
                            db: AsyncSession = Depends(get_db)):
    """Move or unassign an idle terminal without deleting its sales history."""
    await assert_cash_point_admin(db, actor)
    if data.branch_id is None and data.active is None:
        raise HTTPException(422, "provide a destination branch or terminal status")
    point = await db.scalar(select(CashPoint).where(
        CashPoint.id == cash_point_id, CashPoint.tenant_id == actor.tenant_id).with_for_update())
    if not point:
        raise HTTPException(404, "POS terminal not found")
    occupied = await db.scalar(select(CashSession.id).where(
        CashSession.cash_point_id == point.id, CashSession.status == "open").limit(1))
    if occupied:
        raise HTTPException(409, "close the current cash session before moving or unassigning this POS terminal")
    before = {"branch_id": str(point.branch_id), "active": point.active}
    if data.branch_id is not None:
        branch = await db.scalar(select(Branch).where(
            Branch.id == data.branch_id, Branch.tenant_id == actor.tenant_id, Branch.active.is_(True)))
        if not branch:
            raise HTTPException(404, "destination branch is not available")
        point.branch_id = branch.id
    if data.active is not None:
        point.active = data.active
    await audit(db, actor.tenant_id, "cash_point.updated", "cash_point", str(point.id), {
        "number": point.number, "branch_id": str(point.branch_id), "active": point.active,
    }, str(actor.user_id), before=before)
    await db.commit()
    return {"id": str(point.id), "number": point.number, "branch_id": str(point.branch_id),
            "active": point.active}


@router.post("/sessions/{session_id}/close")
async def close_session(session_id: uuid.UUID, data: CashSessionClose,
                        actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "cash_sessions.close")
    session = await db.scalar(select(CashSession).where(
        CashSession.id == session_id, CashSession.tenant_id == actor.tenant_id))
    if not session:
        raise HTTPException(404, "cash session not found")
    branch_ids = [str(session.branch_id)]
    assert_local_branch_scope(branch_ids)
    result = await close_cash_session(db, actor.tenant_id, session_id, actor.user_id,
                                      data.closing_cash, data.notes, str(actor.user_id))
    if edge_mode_enabled():
        payload = data.model_dump(mode="json")
        payload["cash_session_id"] = str(session_id)
        await enqueue_local_command(db, actor.tenant_id, "cash_session.close", actor.user_id,
                                    branch_ids, payload)
    await db.commit()
    return result


@router.get("/sessions/current")
async def current_open_session(branch_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                               db: AsyncSession = Depends(get_db)):
    """Restore the signed-in cashier's open till after a page refresh or new login."""
    await authorize(db, actor, "cash_sessions.open")
    assert_branch_access(actor, branch_id)
    session = await db.scalar(select(CashSession).where(
        CashSession.tenant_id == actor.tenant_id, CashSession.branch_id == branch_id,
        CashSession.operator_id == actor.user_id, CashSession.status == "open").order_by(
            CashSession.created_at.desc()))
    if not session:
        return None
    point = await db.get(CashPoint, session.cash_point_id) if session.cash_point_id else None
    return {"cash_session_id": str(session.id), "session_number": session.session_number,
            "cash_point_id": str(session.cash_point_id) if session.cash_point_id else None,
            "cash_point_number": point.number if point else None, "status": session.status,
            "work_period_started_at": session.work_period_started_at.isoformat()
            if session.work_period_started_at else None,
            "work_period_ends_at": session.work_period_ends_at.isoformat()
            if session.work_period_ends_at else None}


@router.get("/sessions/open")
async def list_open_sessions(branch_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                             db: AsyncSession = Depends(get_db)):
    """Open tills that can receive a cash refund for this branch."""
    await authorize(db, actor, "sales.refund")
    assert_branch_access(actor, branch_id)
    sessions = (await db.scalars(select(CashSession).where(
        CashSession.tenant_id == actor.tenant_id, CashSession.branch_id == branch_id,
        CashSession.operator_id == actor.user_id, CashSession.status == "open").order_by(
            CashSession.created_at.desc()))).all()
    point_ids = [item.cash_point_id for item in sessions if item.cash_point_id]
    points: dict[uuid.UUID, CashPoint] = {}
    if point_ids:
        point_rows = (await db.scalars(select(CashPoint).where(CashPoint.id.in_(point_ids)))).all()
        points = {point.id: point for point in point_rows}
    return [{"cash_session_id": str(item.id), "session_number": item.session_number,
             "cash_point_id": str(item.cash_point_id) if item.cash_point_id else None,
             "cash_point_number": points[item.cash_point_id].number if item.cash_point_id in points else None,
             "opening_cash": str(item.opening_cash),
             "work_period_ends_at": item.work_period_ends_at.isoformat()
             if item.work_period_ends_at else None} for item in sessions]


@router.get("/sessions")
async def list_cash_sessions(branch_id: uuid.UUID | None = None, limit: int = 100,
                             actor: CurrentActor = Depends(current_actor),
                             db: AsyncSession = Depends(get_db)):
    """List terminal sessions with their calculated cash reconciliation.

    Company administrators see the tenant history. Cashiers can audit their
    own sessions only, within their assigned branches.
    """
    await authorize(db, actor, "cash_sessions.open")
    limit = max(1, min(limit, 250))
    statement = select(CashSession, CashPoint, Branch, User).outerjoin(
        CashPoint, CashPoint.id == CashSession.cash_point_id).join(
        Branch, Branch.id == CashSession.branch_id).outerjoin(
        User, User.id == CashSession.operator_id).where(CashSession.tenant_id == actor.tenant_id)
    if branch_id:
        assert_branch_access(actor, branch_id)
        statement = statement.where(CashSession.branch_id == branch_id)
    elif actor.branch_ids:
        statement = statement.where(CashSession.branch_id.in_(actor.branch_ids))
    if not await can_view_company_cash_sessions(db, actor):
        statement = statement.where(CashSession.operator_id == actor.user_id)
    records = (await db.execute(statement.order_by(CashSession.created_at.desc()).limit(limit))).all()
    summaries = await cash_session_summaries(db, records)
    return [summaries[session.id] for session, _point, _branch, _operator in records]


@router.get("/sessions/{session_id}")
async def get_cash_session(session_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                           db: AsyncSession = Depends(get_db)):
    """Show a terminal's opening, closing, sales and return records."""
    await authorize(db, actor, "cash_sessions.open")
    record = (await db.execute(select(CashSession, CashPoint, Branch, User).outerjoin(
        CashPoint, CashPoint.id == CashSession.cash_point_id).join(
        Branch, Branch.id == CashSession.branch_id).outerjoin(
        User, User.id == CashSession.operator_id).where(
            CashSession.id == session_id, CashSession.tenant_id == actor.tenant_id))).one_or_none()
    if not record:
        raise HTTPException(404, "cash session not found")
    session, _point, _branch, _operator = record
    assert_branch_access(actor, session.branch_id)
    if not await can_view_company_cash_sessions(db, actor) and session.operator_id != actor.user_id:
        raise HTTPException(403, "cashiers can view only their own terminal sessions")
    summary = (await cash_session_summaries(db, [record]))[session.id]
    sales = (await db.execute(select(Sale, Customer).outerjoin(
        Customer, Customer.id == Sale.customer_id).where(
            Sale.cash_session_id == session.id).order_by(Sale.created_at.desc()))).all()
    returns = (await db.scalars(select(SaleReturn).where(
        SaleReturn.cash_session_id == session.id).order_by(SaleReturn.created_at.desc()))).all()
    summary["sales"] = [{"id": str(sale.id), "receipt_number": sale.receipt_number,
                          "status": sale.status, "customer_name": customer.name if customer else "Walk-in customer",
                          "total": str(sale.total), "created_at": sale.created_at.isoformat()}
                         for sale, customer in sales]
    summary["returns"] = [{"id": str(item.id), "return_number": return_number(item.id), "status": item.status,
                           "reason": item.reason, "refund_method": item.refund_method,
                           "total": str(item.total), "created_at": item.created_at.isoformat()}
                          for item in returns]
    return summary


@router.post("/sales")
async def create_pos_sale(data: SaleCreate, actor: CurrentActor = Depends(current_actor),
                          db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sales.create", request=data.model_dump(mode="json"))
    assert_branch_access(actor, data.branch_id)
    if data.discount:
        await authorize(db, actor, "sales.discount", request={"discount": str(data.discount)})
    products = (await db.scalars(select(Product).where(
        Product.id.in_([line.product_id for line in data.lines]), Product.tenant_id == actor.tenant_id))).all()
    prices = {item.id: item.selling_price for item in products}
    if db.info.get("edge_replay", {}).get("product_prices"):
        prices = {uuid.UUID(key): Decimal(value) for key, value in db.info["edge_replay"]["product_prices"].items()}
    if any(line.unit_price is not None and line.unit_price != prices.get(line.product_id)
           for line in data.lines):
        await authorize(db, actor, "sales.price_override", request=data.model_dump(mode="json"))
    payload = data.model_dump(mode="json")
    branch_ids = [str(data.branch_id)]
    assert_local_branch_scope(branch_ids)
    payload["employee_id"] = None
    payload["sold_by_user_id"] = str(actor.user_id)
    if edge_mode_enabled():
        payload["sale_id"] = str(uuid.uuid4())
        payload["client_request_id"] = payload.get("client_request_id") or f"local-{uuid.uuid4()}"
    result = await create_sale(db, actor.tenant_id, payload, str(actor.user_id))
    if edge_mode_enabled() and not result.get("duplicate"):
        await enqueue_local_command(db, actor.tenant_id, "sale.create", actor.user_id,
                                    branch_ids, payload)
    await db.commit()
    return result


@router.post("/held-sales")
async def hold_pos_sale(data: HeldSaleCreate, actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    """Park a basket.  The customer can return later without stock being reserved."""
    await authorize(db, actor, "sales.create", request=data.model_dump(mode="json"))
    assert_branch_access(actor, data.branch_id)
    result = await create_held_sale(db, actor.tenant_id, actor.user_id,
                                    data.model_dump(mode="json"), str(actor.user_id))
    await db.commit()
    return result


@router.get("/held-sales")
async def list_held_sales(branch_id: uuid.UUID, limit: int = 50,
                          actor: CurrentActor = Depends(current_actor),
                          db: AsyncSession = Depends(get_db)):
    """Cashiers see their own parked baskets; administrators can recover branch baskets."""
    await authorize(db, actor, "sales.create")
    assert_branch_access(actor, branch_id)
    statement = select(HeldSale).where(HeldSale.tenant_id == actor.tenant_id,
                                       HeldSale.branch_id == branch_id,
                                       HeldSale.status == "held")
    if not await has_permission(db, actor, "sales.held.view_all"):
        statement = statement.where(HeldSale.created_by_user_id == actor.user_id)
    records = (await db.scalars(statement.order_by(HeldSale.created_at.desc()).limit(max(1, min(limit, 100))))).all()
    return [await held_sale_details(db, record) for record in records]


@router.get("/held-sales/{held_sale_id}")
async def get_held_sale(held_sale_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sales.create")
    record = await db.scalar(select(HeldSale).where(
        HeldSale.id == held_sale_id, HeldSale.tenant_id == actor.tenant_id))
    if not record:
        raise HTTPException(404, "held sale not found")
    assert_branch_access(actor, record.branch_id)
    if not await has_permission(db, actor, "sales.held.manage_all") and record.created_by_user_id != actor.user_id:
        raise HTTPException(403, "cashiers can open only their own held sales")
    return await held_sale_details(db, record)


@router.delete("/held-sales/{held_sale_id}")
async def cancel_pos_held_sale(held_sale_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                               db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sales.create")
    record = await db.scalar(select(HeldSale).where(
        HeldSale.id == held_sale_id, HeldSale.tenant_id == actor.tenant_id))
    if not record:
        raise HTTPException(404, "held sale not found")
    assert_branch_access(actor, record.branch_id)
    try:
        result = await cancel_held_sale(db, actor.tenant_id, held_sale_id, actor.user_id,
                                        str(actor.user_id), await has_permission(db, actor, "sales.held.manage_all"))
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
    await db.commit()
    return result


@router.post("/sales/{sale_id}/refund")
async def refund_pos_sale(sale_id: uuid.UUID, data: SaleRefund,
                          actor: CurrentActor = Depends(current_actor),
                          db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sales.refund", request=data.model_dump(mode="json"))
    sale = await db.scalar(select(Sale).where(Sale.id == sale_id, Sale.tenant_id == actor.tenant_id))
    if not sale:
        raise HTTPException(404, "sale not found")
    assert_branch_access(actor, sale.branch_id)
    payload = data.model_dump(mode="json")
    payload["refunded_by_user_id"] = str(actor.user_id)
    branch_ids = [str(sale.branch_id)]
    assert_local_branch_scope(branch_ids)
    if edge_mode_enabled():
        # A stable return identifier makes a retry of the store-local command
        # harmless even if a response is lost after the local write commits.
        payload["sale_return_id"] = str(uuid.uuid4())
    result = await refund_sale(db, actor.tenant_id, sale_id, payload, str(actor.user_id))
    if edge_mode_enabled() and not result.get("duplicate"):
        payload["sale_id"] = str(sale_id)
        await enqueue_local_command(db, actor.tenant_id, "sale.refund", actor.user_id,
                                    branch_ids, payload)
    await db.commit()
    return result


@router.delete("/sales/{sale_id}")
async def void_pos_sale(sale_id: uuid.UUID, data: ReceiptVoid,
                        actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    """Admin-only accounting-safe reversal for an incorrect sales receipt."""
    await assert_receipt_void_admin(db, actor)
    sale = await db.scalar(select(Sale).where(Sale.id == sale_id, Sale.tenant_id == actor.tenant_id))
    if not sale:
        raise HTTPException(404, "sale receipt not found")
    assert_branch_access(actor, sale.branch_id)
    result = await void_sale(db, actor.tenant_id, sale_id, data.reason, str(actor.user_id))
    await db.commit()
    return result


@router.get("/returns")
async def list_return_receipts(branch_id: uuid.UUID | None = None, limit: int = 50,
                               actor: CurrentActor = Depends(current_actor),
                               db: AsyncSession = Depends(get_db)):
    """Return recent posted returns so a cashier can reopen or print their receipt."""
    await authorize(db, actor, "sales.refund")
    limit = max(1, min(limit, 200))
    statement = select(SaleReturn).where(SaleReturn.tenant_id == actor.tenant_id)
    if branch_id:
        assert_branch_access(actor, branch_id)
        statement = statement.where(SaleReturn.branch_id == branch_id)
    elif actor.branch_ids:
        statement = statement.where(SaleReturn.branch_id.in_(actor.branch_ids))
    records = (await db.scalars(statement.order_by(SaleReturn.created_at.desc()).limit(limit))).all()
    receipts = [await return_receipt(db, record) for record in records]
    for receipt in receipts:
        receipt["can_void"] = await has_permission(db, actor, "pos.receipts.void") and receipt["status"] == "posted"
    return receipts


@router.get("/returns/{return_id}")
async def get_return_receipt(return_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                             db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sales.refund")
    record = await db.scalar(select(SaleReturn).where(
        SaleReturn.id == return_id, SaleReturn.tenant_id == actor.tenant_id))
    if not record:
        raise HTTPException(404, "return receipt not found")
    assert_branch_access(actor, record.branch_id)
    receipt = await return_receipt(db, record)
    receipt["can_void"] = await has_permission(db, actor, "pos.receipts.void") and record.status == "posted"
    return receipt


@router.delete("/returns/{return_id}")
async def void_return_receipt(return_id: uuid.UUID, data: ReceiptVoid,
                              actor: CurrentActor = Depends(current_actor),
                              db: AsyncSession = Depends(get_db)):
    """Admin-only accounting-safe reversal for an incorrect return receipt."""
    await assert_receipt_void_admin(db, actor)
    record = await db.scalar(select(SaleReturn).where(
        SaleReturn.id == return_id, SaleReturn.tenant_id == actor.tenant_id))
    if not record:
        raise HTTPException(404, "return receipt not found")
    assert_branch_access(actor, record.branch_id)
    result = await void_sale_return(db, actor.tenant_id, return_id, data.reason, str(actor.user_id))
    await db.commit()
    return result


@router.get("/sales/lookup")
async def lookup_sale_for_return(receipt_number: str, actor: CurrentActor = Depends(current_actor),
                                 db: AsyncSession = Depends(get_db)):
    """Find a receipt and return only quantities that remain eligible for refund."""
    await authorize(db, actor, "sales.refund")
    sale = await db.scalar(select(Sale).where(
        Sale.tenant_id == actor.tenant_id, Sale.receipt_number == receipt_number.strip().upper()))
    if not sale:
        raise HTTPException(404, "receipt not found")
    if sale.status == "voided":
        raise HTTPException(409, "voided receipt cannot be returned")
    assert_branch_access(actor, sale.branch_id)
    lines = (await db.execute(select(SaleLine, Product).join(Product, Product.id == SaleLine.product_id).where(
        SaleLine.sale_id == sale.id))).all()
    returned_rows = (await db.execute(select(SaleReturnLine.product_id, func.coalesce(func.sum(SaleReturnLine.quantity), 0)).join(
        SaleReturn, SaleReturn.id == SaleReturnLine.sale_return_id).where(
        SaleReturn.sale_id == sale.id, SaleReturn.status == "posted").group_by(SaleReturnLine.product_id))).all()
    returned_by_product = {product_id: quantity for product_id, quantity in returned_rows}
    returned_total = await db.scalar(select(func.coalesce(func.sum(SaleReturn.total), 0)).where(
        SaleReturn.sale_id == sale.id, SaleReturn.status == "posted"))
    customer = await db.scalar(select(Customer).where(Customer.id == sale.customer_id)) if sale.customer_id else None
    return {"id": str(sale.id), "receipt_number": sale.receipt_number, "branch_id": str(sale.branch_id),
            "status": sale.status, "total": str(sale.total), "returned_total": str(returned_total or 0),
            "customer_name": customer.name if customer else "Walk-in customer",
            "lines": [{"product_id": str(line.product_id), "name": product.name,
                       "stock_code": product.sku, "unit": product.unit,
                       "quantity_sold": str(line.quantity),
                       "quantity_returned": str(returned_by_product.get(line.product_id, 0)),
                       "quantity_available": str(Decimal(line.quantity) - Decimal(returned_by_product.get(line.product_id, 0))),
                       "unit_price": str(line.unit_price)} for line, product in lines]}


@router.get("/sales/return-search")
async def search_sales_for_return(query: str, branch_id: uuid.UUID | None = None, limit: int = 8,
                                  actor: CurrentActor = Depends(current_actor),
                                  db: AsyncSession = Depends(get_db)):
    """Suggest receipts as a return operator types a receipt or customer reference."""
    await authorize(db, actor, "sales.refund")
    term = query.strip()
    if len(term) < 2:
        return []
    statement = select(Sale, Customer).outerjoin(Customer, Customer.id == Sale.customer_id).where(
        Sale.tenant_id == actor.tenant_id, Sale.status != "voided",
        or_(Sale.receipt_number.ilike(f"%{term}%"), Customer.name.ilike(f"%{term}%"),
            Customer.customer_number.ilike(f"%{term}%"), Customer.phone.ilike(f"%{term}%")))
    if branch_id:
        assert_branch_access(actor, branch_id)
        statement = statement.where(Sale.branch_id == branch_id)
    elif actor.branch_ids:
        statement = statement.where(Sale.branch_id.in_(actor.branch_ids))
    rows = (await db.execute(statement.order_by(Sale.created_at.desc()).limit(max(1, min(limit, 20))))).all()
    return [{"id": str(sale.id), "receipt_number": sale.receipt_number,
             "branch_id": str(sale.branch_id), "customer_name": customer.name if customer else "Walk-in customer",
             "customer_number": customer.customer_number if customer else None,
             "total": str(sale.total), "status": sale.status,
             "created_at": sale.created_at.isoformat()} for sale, customer in rows]


@router.get("/sales")
async def list_sales(branch_id: uuid.UUID | None = None, limit: int = 50,
                     from_date: date | None = None, to_date: date | None = None,
                     actor: CurrentActor = Depends(current_actor),
                     db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "sales.create")
    limit = max(1, min(limit, 200))
    today = business_now().date()
    from_date = from_date or today
    to_date = to_date or today
    if from_date > to_date:
        raise HTTPException(422, "from_date cannot be later than to_date")
    query = select(Sale, Customer, User).outerjoin(Customer, Customer.id == Sale.customer_id).outerjoin(
        User, User.id == Sale.sold_by_user_id).where(
            Sale.tenant_id == actor.tenant_id,
            Sale.created_at >= datetime.combine(from_date, time.min, tzinfo=timezone.utc),
            Sale.created_at < datetime.combine(to_date + timedelta(days=1), time.min, tzinfo=timezone.utc),
        )
    if branch_id:
        assert_branch_access(actor, branch_id)
        query = query.where(Sale.branch_id == branch_id)
    elif actor.branch_ids:
        query = query.where(Sale.branch_id.in_(actor.branch_ids))
    if not await can_view_company_sales_history(db, actor):
        query = query.where(Sale.sold_by_user_id == actor.user_id)
    rows = (await db.execute(query.order_by(Sale.created_at.desc()).limit(limit))).all()
    sales = [sale for sale, _, _ in rows]
    payments = (await db.scalars(select(Payment).where(
        Payment.sale_id.in_([sale.id for sale in sales])))).all() if sales else []
    by_sale: dict[uuid.UUID, list[Payment]] = {}
    for payment in payments:
        by_sale.setdefault(payment.sale_id, []).append(payment)
    line_summaries: dict[uuid.UUID, tuple[int, str]] = {}
    if sales:
        summaries = (await db.execute(select(
            SaleLine.sale_id, func.count(SaleLine.id), func.coalesce(func.sum(SaleLine.quantity), 0),
        ).where(SaleLine.sale_id.in_([sale.id for sale in sales])).group_by(SaleLine.sale_id))).all()
        line_summaries = {sale_id: (int(line_count), str(total_quantity))
                          for sale_id, line_count, total_quantity in summaries}
    return_totals: dict[uuid.UUID, str] = {}
    if sales:
        return_totals = {sale_id: str(total) for sale_id, total in (await db.execute(select(
            SaleReturn.sale_id, func.coalesce(func.sum(SaleReturn.total), 0)).where(
            SaleReturn.sale_id.in_([sale.id for sale in sales]), SaleReturn.status == "posted").group_by(
                SaleReturn.sale_id))).all()}
    return [{"id": str(sale.id), "receipt_number": sale.receipt_number, "branch_id": str(sale.branch_id),
             "customer_id": str(sale.customer_id) if sale.customer_id else None,
             "customer_name": customer.name if customer else None,
             "customer_number": customer.customer_number if customer else None,
             "sold_by_name": seller.full_name if seller else "Not recorded",
             "status": sale.status, "subtotal": str(sale.subtotal), "discount": str(sale.discount),
             "can_void": await has_permission(db, actor, "pos.receipts.void") and sale.status == "posted",
             "returned_total": return_totals.get(sale.id, "0"),
             "total": str(sale.total), "created_at": sale.created_at.isoformat(),
             "line_count": line_summaries.get(sale.id, (0, "0"))[0],
             "total_quantity": line_summaries.get(sale.id, (0, "0"))[1],
             "payments": [{"method": payment.method, "amount": str(payment.amount), "reference": payment.reference}
                          for payment in by_sale.get(sale.id, [])]}
            for sale, customer, seller in rows]
