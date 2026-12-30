from app.core.operation_time import business_now
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.authorization import authorize
from app.core.security import CurrentActor, assert_branch_access, current_actor
from app.db.session import get_db
from app.services.audit import audit
from app.models.sales import Sale
from app.models.store import (Customer, CustomerFollowUp, CustomerLoyaltyAccount,
                              CustomerNote, Expense, LoyaltyProgram,
                              LoyaltyTransaction, TaxRate)
from app.schemas.store import (CustomerCreate, CustomerFollowUpCreate, CustomerFollowUpUpdate,
                               CustomerNoteCreate, CustomerUpdate, ExpenseCreate,
                               LoyaltyAdjustmentCreate, LoyaltyProgramUpdate, TaxRateCreate)
from app.services.store import (
    create_customer,
    create_expense,
    create_tax_rate,
    add_customer_follow_up,
    add_customer_note,
    adjust_loyalty_points,
    customer_for_crm,
    loyalty_program,
    remove_customer,
    sales_summary,
    update_customer,
)

router = APIRouter(prefix="/store", tags=["store-management"])


@router.post("/customers")
async def add_customer(data: CustomerCreate, actor: CurrentActor = Depends(current_actor),
                       db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "customers.manage")
    customer = await create_customer(db, actor.tenant_id, data.model_dump(), str(actor.user_id))
    await db.commit()
    return {"id": str(customer.id), "customer_number": customer.customer_number,
            "name": customer.name, "phone": customer.phone, "email": customer.email,
            "address": customer.address, "credit_limit": str(customer.credit_limit) if customer.credit_limit is not None else None,
            "active": customer.active}


@router.get("/customers")
async def list_customers(include_inactive: bool = False, actor: CurrentActor = Depends(current_actor),
                         db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "customers.read")
    query = select(Customer).where(Customer.tenant_id == actor.tenant_id)
    if not include_inactive:
        query = query.where(Customer.active.is_(True))
    records = (await db.scalars(query.order_by(Customer.name))).all()
    return [{"id": str(item.id), "customer_number": item.customer_number,
             "name": item.name, "phone": item.phone, "email": item.email,
             "address": item.address, "active": item.active} for item in records]


@router.patch("/customers/{customer_id}")
async def edit_customer(customer_id: uuid.UUID, data: CustomerUpdate,
                        actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "customers.manage", request=data.model_dump(mode="json", exclude_unset=True))
    try:
        customer = await update_customer(
            db, actor.tenant_id, customer_id,
            data.model_dump(mode="json", exclude_unset=True), str(actor.user_id))
    except ValueError as error:
        raise HTTPException(404, str(error)) from error
    await db.commit()
    return {"id": str(customer.id), "customer_number": customer.customer_number,
            "name": customer.name, "phone": customer.phone, "email": customer.email,
            "address": customer.address, "credit_limit": str(customer.credit_limit) if customer.credit_limit is not None else None,
            "active": customer.active}


@router.delete("/customers/{customer_id}")
async def delete_customer(customer_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                          db: AsyncSession = Depends(get_db)):
    """Remove an unused customer. Contacts with history are deactivated instead."""
    await authorize(db, actor, "customers.manage")
    try:
        result = await remove_customer(db, actor.tenant_id, customer_id, str(actor.user_id))
    except ValueError as error:
        status = 404 if str(error) == "customer not found" else 409
        raise HTTPException(status, str(error)) from error
    await db.commit()
    return result


def _loyalty_program_response(program: LoyaltyProgram | None) -> dict:
    return {"active": bool(program and program.active),
            "points_per_currency": str(program.points_per_currency) if program else "0",
            "redemption_value_per_point": str(program.redemption_value_per_point) if program else "0",
            "minimum_redemption_points": program.minimum_redemption_points if program else 0,
            "expiry_days": program.expiry_days if program else None}


@router.get("/alert-settings")
async def get_alert_settings(actor: CurrentActor = Depends(current_actor),
                             db: AsyncSession = Depends(get_db)):
    """Operational alert configuration: recipients, toggles, cooldowns."""
    await authorize(db, actor, "catalog.settings.update")
    from app.models.organization import TenantSettings
    from app.services.alerts import alert_settings
    saved = await db.scalar(select(TenantSettings).where(TenantSettings.tenant_id == actor.tenant_id))
    return alert_settings(saved)


@router.put("/alert-settings")
async def save_alert_settings(data: dict,
                              actor: CurrentActor = Depends(current_actor),
                              db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "catalog.settings.update", request=data if isinstance(data, dict) else {})
    from app.services.alerts import update_alert_settings
    return await update_alert_settings(db, actor.tenant_id, data)


@router.get("/crm/loyalty-program")
async def get_loyalty_program(actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "crm.read")
    return _loyalty_program_response(await loyalty_program(db, actor.tenant_id))


@router.put("/crm/loyalty-program")
async def update_loyalty_program(data: LoyaltyProgramUpdate, actor: CurrentActor = Depends(current_actor),
                                 db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "crm.manage")
    program = await loyalty_program(db, actor.tenant_id)
    before = _loyalty_program_response(program)
    if not program:
        program = LoyaltyProgram(tenant_id=actor.tenant_id)
        db.add(program)
    for key, value in data.model_dump().items():
        setattr(program, key, value)
    await audit(db, actor.tenant_id, "crm.loyalty_program_updated", "loyalty_program", str(program.id),
                _loyalty_program_response(program), str(actor.user_id), before=before)
    await db.commit()
    return _loyalty_program_response(program)


@router.get("/customers/{customer_id}/crm")
async def customer_crm_profile(customer_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                               db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "crm.read")
    customer = await customer_for_crm(db, actor.tenant_id, customer_id)
    sales = (await db.scalars(select(Sale).where(Sale.tenant_id == actor.tenant_id, Sale.customer_id == customer.id,
        Sale.status != "voided").order_by(Sale.created_at.desc()).limit(100))).all()
    sale_count, lifetime_value = (await db.execute(select(func.count(Sale.id), func.coalesce(func.sum(Sale.total), 0)).where(
        Sale.tenant_id == actor.tenant_id, Sale.customer_id == customer.id, Sale.status != "voided"))).one()
    notes = (await db.scalars(select(CustomerNote).where(CustomerNote.tenant_id == actor.tenant_id,
        CustomerNote.customer_id == customer.id).order_by(CustomerNote.created_at.desc()).limit(100))).all()
    follow_ups = (await db.scalars(select(CustomerFollowUp).where(CustomerFollowUp.tenant_id == actor.tenant_id,
        CustomerFollowUp.customer_id == customer.id).order_by(CustomerFollowUp.status, CustomerFollowUp.due_date))).all()
    account = await db.scalar(select(CustomerLoyaltyAccount).where(CustomerLoyaltyAccount.tenant_id == actor.tenant_id,
        CustomerLoyaltyAccount.customer_id == customer.id))
    transactions = (await db.scalars(select(LoyaltyTransaction).where(LoyaltyTransaction.tenant_id == actor.tenant_id,
        LoyaltyTransaction.customer_id == customer.id).order_by(LoyaltyTransaction.created_at.desc()).limit(100))).all()
    return {"customer": {"id": str(customer.id), "customer_number": customer.customer_number, "name": customer.name,
            "phone": customer.phone, "email": customer.email, "address": customer.address, "active": customer.active},
            "insights": {"sale_count": int(sale_count or 0), "lifetime_value": str(lifetime_value or 0),
                         "last_sale_at": sales[0].created_at.isoformat() if sales else None},
            "sales": [{"id": str(item.id), "receipt_number": item.receipt_number, "total": str(item.total), "status": item.status,
                       "created_at": item.created_at.isoformat()} for item in sales],
            "notes": [{"id": str(item.id), "body": item.body, "note_type": item.note_type,
                       "created_at": item.created_at.isoformat()} for item in notes],
            "follow_ups": [{"id": str(item.id), "title": item.title, "status": item.status,
                            "due_date": item.due_date.isoformat() if item.due_date else None,
                            "completed_at": item.completed_at.isoformat() if item.completed_at else None} for item in follow_ups],
            "loyalty": {"points_balance": str(account.points_balance) if account else "0",
                         "program": _loyalty_program_response(await loyalty_program(db, actor.tenant_id)),
                         "transactions": [{"id": str(item.id), "type": item.transaction_type, "points": str(item.points), "note": item.note,
                                           "created_at": item.created_at.isoformat(), "expires_at": item.expires_at.isoformat() if item.expires_at else None} for item in transactions]}}


@router.post("/customers/{customer_id}/crm/notes")
async def create_customer_note(customer_id: uuid.UUID, data: CustomerNoteCreate, actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "crm.manage")
    try: note = await add_customer_note(db, actor.tenant_id, customer_id, data.model_dump(), actor.user_id)
    except ValueError as error: raise HTTPException(404, str(error)) from error
    await db.commit()
    return {"id": str(note.id), "body": note.body, "note_type": note.note_type, "created_at": note.created_at.isoformat()}


@router.post("/customers/{customer_id}/crm/follow-ups")
async def create_customer_follow_up(customer_id: uuid.UUID, data: CustomerFollowUpCreate, actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "crm.manage")
    try: task = await add_customer_follow_up(db, actor.tenant_id, customer_id, data.model_dump(), actor.user_id)
    except ValueError as error: raise HTTPException(404, str(error)) from error
    await db.commit()
    return {"id": str(task.id), "title": task.title, "status": task.status, "due_date": task.due_date.isoformat() if task.due_date else None}


@router.patch("/customers/{customer_id}/crm/follow-ups/{follow_up_id}")
async def edit_customer_follow_up(customer_id: uuid.UUID, follow_up_id: uuid.UUID, data: CustomerFollowUpUpdate, actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "crm.manage")
    task = await db.scalar(select(CustomerFollowUp).where(CustomerFollowUp.id == follow_up_id, CustomerFollowUp.tenant_id == actor.tenant_id, CustomerFollowUp.customer_id == customer_id).with_for_update())
    if not task: raise HTTPException(404, "customer follow-up not found")
    values = data.model_dump(exclude_unset=True)
    for key, value in values.items(): setattr(task, key, value)
    if values.get("status") == "completed": task.completed_at = business_now()
    await db.commit()
    return {"id": str(task.id), "title": task.title, "status": task.status, "due_date": task.due_date.isoformat() if task.due_date else None}


@router.post("/customers/{customer_id}/crm/loyalty-adjustments")
async def create_loyalty_adjustment(customer_id: uuid.UUID, data: LoyaltyAdjustmentCreate, actor: CurrentActor = Depends(current_actor), db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "crm.manage")
    try:
        await customer_for_crm(db, actor.tenant_id, customer_id)
        account = await adjust_loyalty_points(db, actor.tenant_id, customer_id, data.points, data.note, actor.user_id)
    except ValueError as error: raise HTTPException(422, str(error)) from error
    await db.commit()
    return {"customer_id": str(customer_id), "points_balance": str(account.points_balance)}


@router.post("/taxes")
async def add_tax_rate(data: TaxRateCreate, actor: CurrentActor = Depends(current_actor),
                       db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "taxes.manage")
    try:
        record = await create_tax_rate(db, actor.tenant_id, data.model_dump(), str(actor.user_id))
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
    await db.commit()
    return {"id": str(record.id), "name": record.name, "rate": str(record.rate)}


@router.get("/taxes")
async def list_tax_rates(actor: CurrentActor = Depends(current_actor),
                         db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "taxes.read")
    records = (await db.scalars(select(TaxRate).where(
        TaxRate.tenant_id == actor.tenant_id, TaxRate.active.is_(True)))).all()
    return [{"id": str(item.id), "name": item.name, "rate": str(item.rate)} for item in records]


@router.post("/expenses")
async def add_expense(data: ExpenseCreate, actor: CurrentActor = Depends(current_actor),
                      db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "expenses.manage", request=data.model_dump(mode="json"))
    if data.branch_id:
        assert_branch_access(actor, data.branch_id)
    try:
        expense = await create_expense(db, actor.tenant_id, data.model_dump(), str(actor.user_id))
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
    await db.commit()
    return {"id": str(expense.id), "amount": str(expense.amount), "status": expense.status}


@router.get("/expenses")
async def list_expenses(branch_id: uuid.UUID | None = None,
                        actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "expenses.read")
    query = select(Expense).where(Expense.tenant_id == actor.tenant_id)
    if branch_id:
        assert_branch_access(actor, branch_id)
        query = query.where(Expense.branch_id == branch_id)
    elif actor.branch_ids:
        query = query.where(Expense.branch_id.in_(actor.branch_ids))
    records = (await db.scalars(query.order_by(Expense.created_at.desc()).limit(300))).all()
    return [{"id": str(item.id), "branch_id": str(item.branch_id) if item.branch_id else None,
             "category": item.category, "description": item.description,
             "amount": str(item.amount), "tax_amount": str(item.tax_amount),
             "payment_method": item.payment_method, "status": item.status,
             "created_at": item.created_at.isoformat()} for item in records]


@router.get("/reports/sales-summary")
async def get_sales_summary(actor: CurrentActor = Depends(current_actor),
                            db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "reports.read")
    return await sales_summary(db, actor.tenant_id)
