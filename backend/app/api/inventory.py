from app.core.operation_time import business_today
import uuid
from datetime import date, timedelta

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.authorization import authorize, has_permission
from app.core.security import CurrentActor, assert_branch_access, current_actor
from app.db.session import get_db
from app.models.accounting import JournalEntry
from app.models.catalog import Product
from app.models.inventory import (
    InventoryWriteOff,
    ProductBatch,
    StockBalance,
    StockCount,
    StockCountLine,
    StockTransfer,
    StockTransferLine,
)
from app.models.organization import Branch
from app.schemas.inventory import (
    BulkInventoryReceive,
    InventoryReceive,
    InventoryTransfer,
    InventoryWriteOffCreate,
    StockCountCreate,
    StockUpsertRequest,
)
from app.services.inventory import (
    LOW_STOCK_QUANTITY,
    cancel_stock_take,
    create_stock_take,
    export_stock_take,
    finalize_stock_take,
    list_stock_takes,
    post_stock_count,
    save_stock_take_lines,
    stock_take_details,
    receive_opening_stock,
    receive_stock,
    transfer_stock,
    write_off_stock,
)
from app.services.local_replication import (
    assert_local_branch_scope,
    edge_mode_enabled,
    enqueue_local_command,
)
from app.services.purchasing import create_stock_upload_order

router = APIRouter(prefix="/inventory", tags=["inventory"])


@router.get("/balances/{branch_id}")
async def balances(branch_id: uuid.UUID, query: str | None = None, limit: int | None = None,
                   actor: CurrentActor = Depends(current_actor),
                   db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.read", resource={"branch_id": str(branch_id)})
    assert_branch_access(actor, branch_id)
    # Optional search and a capped limit keep this screen and its pickers
    # usable on large catalogues (D4 remediation); omit limit for the legacy
    # full listing.
    filters = [Product.tenant_id == actor.tenant_id, Product.active.is_(True)]
    if query and query.strip():
        term = f"%{query.strip()}%"
        filters.append(or_(Product.name.ilike(term), Product.sku.ilike(term),
                           Product.barcode.ilike(term)))
    statement = select(Product, StockBalance).join(
        StockBalance, and_(StockBalance.product_id == Product.id,
                           StockBalance.tenant_id == actor.tenant_id,
                           StockBalance.branch_id == branch_id)).where(
        *filters).order_by(Product.name)
    if limit is not None:
        statement = statement.limit(max(1, min(limit, 1000)))
    rows = (await db.execute(statement)).all()
    # Imported catalogue references have no stock balance and do not belong on
    # an inventory screen. A zero balance here means stock once existed at the
    # branch and has subsequently run out.
    return [{"product_id": str(product.id), "stock_code": product.sku, "barcode": product.barcode,
             "name": product.name, "manufacturer": product.manufacturer,
             "quantity": str(balance.quantity if balance else 0),
             "reorder_level": product.reorder_level}
            for product, balance in rows]


@router.get("/health/{branch_id}")
async def inventory_health(branch_id: uuid.UUID, expiry_within_days: int = 90,
                           actor: CurrentActor = Depends(current_actor),
                           db: AsyncSession = Depends(get_db)):
    """Operational stock warnings for replenishment and expiry safety."""
    await authorize(db, actor, "inventory.read", resource={"branch_id": str(branch_id)})
    assert_branch_access(actor, branch_id)
    expiry_within_days = max(1, min(expiry_within_days, 365))
    balances = (await db.execute(select(Product, StockBalance).join(
        StockBalance, and_(StockBalance.product_id == Product.id,
                           StockBalance.tenant_id == actor.tenant_id,
                           StockBalance.branch_id == branch_id)).where(
            Product.tenant_id == actor.tenant_id, Product.active.is_(True)
        ).order_by(Product.name))).all()
    low_stock = [{"product_id": str(product.id), "stock_code": product.sku, "name": product.name,
                  "quantity": str(balance.quantity if balance else 0), "reorder_level": product.reorder_level}
                 for product, balance in balances
                 if (balance.quantity if balance else 0) < LOW_STOCK_QUANTITY
                 or (balance.quantity if balance else 0) <= product.reorder_level]
    cutoff = business_today() + timedelta(days=expiry_within_days)
    batches = (await db.execute(select(ProductBatch, Product).join(
        Product, Product.id == ProductBatch.product_id).where(
            ProductBatch.tenant_id == actor.tenant_id, ProductBatch.branch_id == branch_id,
            ProductBatch.quantity > 0, ProductBatch.expiry_date.is_not(None),
            ProductBatch.expiry_date <= cutoff).order_by(ProductBatch.expiry_date))).all()
    alerts = [{"product_id": str(batch.product_id), "stock_code": product.sku, "name": product.name,
               "batch_number": batch.batch_number, "quantity": str(batch.quantity),
               "expiry_date": batch.expiry_date.isoformat(), "expired": batch.expiry_date < business_today()}
              for batch, product in batches]
    return {"low_stock": low_stock, "expiry_alerts": alerts,
            "expired_count": sum(1 for item in alerts if item["expired"]),
            "expiry_within_days": expiry_within_days}


@router.get("/batches/{branch_id}")
async def list_batches(branch_id: uuid.UUID, expired_only: bool = False,
                       actor: CurrentActor = Depends(current_actor),
                       db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.read", resource={"branch_id": str(branch_id)})
    assert_branch_access(actor, branch_id)
    statement = select(ProductBatch, Product).join(Product, Product.id == ProductBatch.product_id).where(
        ProductBatch.tenant_id == actor.tenant_id, ProductBatch.branch_id == branch_id,
        ProductBatch.quantity > 0)
    if expired_only:
        statement = statement.where(ProductBatch.expiry_date.is_not(None), ProductBatch.expiry_date < business_today())
    rows = (await db.execute(statement.order_by(ProductBatch.expiry_date, Product.name))).all()
    return [{"product_id": str(product.id), "stock_code": product.sku, "name": product.name,
             "manufacturer": product.manufacturer,
             "batch_number": batch.batch_number, "quantity": str(batch.quantity),
             "unit_cost": str(batch.unit_cost),
             "expiry_date": batch.expiry_date.isoformat() if batch.expiry_date else None}
            for batch, product in rows]


@router.post("/write-offs")
async def write_off(data: InventoryWriteOffCreate, actor: CurrentActor = Depends(current_actor),
                    db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.adjust", request=data.model_dump(mode="json"))
    assert_branch_access(actor, data.branch_id)
    result = await write_off_stock(db, actor.tenant_id, data.model_dump(mode="json"),
                                   actor.user_id, str(actor.user_id))
    await db.commit()
    return result


@router.get("/write-offs/{branch_id}")
async def list_write_offs(branch_id: uuid.UUID, limit: int = 50,
                          actor: CurrentActor = Depends(current_actor),
                          db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.read", resource={"branch_id": str(branch_id)})
    assert_branch_access(actor, branch_id)
    rows = (await db.execute(select(InventoryWriteOff, Product).join(
        Product, Product.id == InventoryWriteOff.product_id).where(
        InventoryWriteOff.tenant_id == actor.tenant_id, InventoryWriteOff.branch_id == branch_id,
    ).order_by(InventoryWriteOff.created_at.desc()).limit(max(1, min(limit, 200))))).all()
    return [{"id": str(item.id), "name": product.name, "stock_code": product.sku,
             "batch_number": item.batch_number, "quantity": str(item.quantity),
             "amount": str(item.amount), "reason": item.reason, "condition": item.condition,
             "created_at": item.created_at.isoformat()} for item, product in rows]


@router.post("/receive")
async def receive(data: InventoryReceive, actor: CurrentActor = Depends(current_actor),
                  db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.receive", request=data.model_dump(mode="json"))
    assert_branch_access(actor, data.branch_id)
    payload = data.model_dump(mode="json")
    branch_ids = [str(data.branch_id)]
    assert_local_branch_scope(branch_ids)
    result = await receive_stock(db, actor.tenant_id, payload, str(actor.user_id))
    if edge_mode_enabled():
        await enqueue_local_command(db, actor.tenant_id, "inventory.receive", actor.user_id,
                                    branch_ids, payload)
    await db.commit()
    return result


@router.post("/bulk-receive")
async def bulk_receive(data: BulkInventoryReceive, actor: CurrentActor = Depends(current_actor),
                       db: AsyncSession = Depends(get_db)):
    """Import opening stock in bulk, with one durable movement per CSV line."""
    await authorize(db, actor, "inventory.receive", request={"branch_id": str(data.branch_id)})
    assert_branch_access(actor, data.branch_id)
    result = await receive_opening_stock(db, actor.tenant_id, data.model_dump(mode="json"),
                                         str(actor.user_id))
    await db.commit()
    return result


from app.models.purchasing import PurchaseOrder, Supplier
from app.schemas.purchasing import SupplierInvoiceItem, SupplierInvoiceDraftCreate
from app.services.purchasing import create_supplier_invoice_draft, add_supplier_invoice_item
from app.services.common import money
from sqlalchemy.exc import IntegrityError
from decimal import Decimal

class HubUpload(StockUpsertRequest):
    supplier_id: uuid.UUID | None = None

async def stock_context(data, actor, db, lock=False):
    bid = data.branch_id
    ref, reason = data.source_reference.strip(), data.reason.strip()
    await authorize(db, actor, "inventory.receive", request={"branch_id": str(bid)})
    assert_branch_access(actor, bid)
    await authorize(db, actor, "purchasing.create", request={"branch_id": str(bid)})
    if len(ref)<2 or len(reason)<2:
        raise HTTPException(422,"Reference and reason each need at least two characters.")
    try:
        assert_local_branch_scope([str(bid)])
    except ValueError as exc:
        raise HTTPException(403,str(exc)) from exc
    if lock:
        # Serialize imports for this tenant, including simultaneous retries.
        from app.models.organization import Tenant
        await db.scalar(select(Tenant.id).where(Tenant.id==actor.tenant_id).with_for_update())
    existing=await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.tenant_id==actor.tenant_id,
        PurchaseOrder.notes.istartswith("Stock upload "+ref+": ",autoescape=True)
    ).limit(1))
    if existing:
        if existing.branch_id != bid:
            raise HTTPException(409,"Reference already used at another branch. Check Purchasing.")
        raise HTTPException(409,f"Already recorded as {existing.order_number} ({existing.status}). Check Purchasing before receiving. No new order was created.")
    suppliers=(await db.scalars(select(Supplier).where(
        Supplier.tenant_id==actor.tenant_id,Supplier.active.is_(True)
    ).order_by(Supplier.name))).all()
    return [{"id":str(x.id),"name":x.name,"code":x.code} for x in suppliers]

@router.post("/stock-upload-check")
async def check_stock_upload(data: HubUpload, actor: CurrentActor = Depends(current_actor),
                             db: AsyncSession = Depends(get_db)):
    return {"suppliers":await stock_context(data,actor,db),"edge":edge_mode_enabled()}

async def save_stock_draft(data, actor, db):
    suppliers=await stock_context(data,actor,db,True)
    if not any(x["id"]==str(data.supplier_id) for x in suppliers):
        raise HTTPException(422,"Select an existing supplier synced from the online store.")
    tid=actor.tenant_id
    branches=[str(data.branch_id)]
    ref=data.source_reference.strip()
    marker="Stock upload "+ref+": "+data.reason.strip()
    items=data.items
    total=sum(money(x.quantity*x.unit_cost) for x in items)
    codes=[(x.stock_code or "").strip().upper() for x in items]
    if not all(codes) or len(set(codes))!=len(items):
        raise ValueError("Use a unique stock code for each row so the same codes reach the cloud.")
    products={p.sku.upper():p for p in (await db.scalars(select(Product).where(
        Product.tenant_id==tid,func.upper(Product.sku).in_(codes)))).all()}
    can_create=await has_permission(db,actor,"catalog.product.create")
    batches=set()
    lines=[]
    for idx,(row,code) in enumerate(zip(items,codes),1):
        product=products.get(code)
        if product and not product.active:
            raise ValueError(f"Stock line {idx}: inactive product.")
        if not product and not can_create:
            raise HTTPException(403,"New items require catalogue product creation permission.")
        name=product.name if product else (row.name or "").strip()
        price=row.selling_price if row.selling_price is not None else (product.selling_price if product else None)
        if len(name)<2 or price is None:
            raise ValueError(f"Stock line {idx}: supply a product name and selling price.")
        if row.expiry_date and row.expiry_date<business_today():
            raise ValueError(f"Stock line {idx}: item is expired.")
        batch=(row.batch_number or "").strip()
        if row.expiry_date and not batch:
            raise ValueError(f"Stock line {idx}: supply a batch number with the expiry date.")
        if batch:
            if batch in batches or await db.scalar(select(ProductBatch.id).where(
                ProductBatch.tenant_id==tid,ProductBatch.branch_id==data.branch_id,ProductBatch.batch_number==batch)):
                raise ValueError(f"Stock line {idx}: batch number already used.")
            batches.add(batch)
        line=SupplierInvoiceItem(product_id=product.id if product else None,stock_code=code,
            name=name,quantity=row.quantity,unit_cost=row.unit_cost,selling_price=price,
            pricing_method="manual",batch_number=batch or None,expiry_date=row.expiry_date).model_dump(mode="json")
        line["purchase_order_line_id"]=str(uuid.uuid4())
        if not product:
            line["created_product_id"]=str(uuid.uuid4())
        lines.append(line)
    payload=SupplierInvoiceDraftCreate(branch_id=data.branch_id,supplier_id=data.supplier_id,
        supplier_invoice_total=total,notes=marker).model_dump(mode="json")
    payload["purchase_order_id"]=str(uuid.uuid4())
    order=await create_supplier_invoice_draft(db,tid,payload,str(actor.user_id))
    payload.update(order_number=order.order_number,supplier_invoice_number=order.supplier_invoice_number)
    await enqueue_local_command(db,tid,"purchasing.invoice_draft.create",actor.user_id,branches,payload)
    for idx,line in enumerate(lines,1):
        try:
            await add_supplier_invoice_item(db,tid,order.id,line,str(actor.user_id))
        except ValueError as exc:
            raise ValueError(f"Stock line {idx}: {exc}") from exc
        line["order_id"]=str(order.id)
        await enqueue_local_command(db,tid,"purchasing.invoice_draft.add_line",actor.user_id,branches,line)
    return {"line_count":len(lines),"order_number":order.order_number,"queued":True,
            "purchase_order_id":str(order.id),"status":order.status}

@router.post("/upsert")
async def upsert_stock(data: HubUpload, actor: CurrentActor = Depends(current_actor),
                       db: AsyncSession = Depends(get_db)):
    if not edge_mode_enabled() or data.supplier_id is None:
        return await online_stock_upload(data,actor,db)
    try:
        result=await save_stock_draft(data,actor,db)
        await db.commit()
        return result
    except (ValueError,IntegrityError) as exc:
        await db.rollback()
        raise HTTPException(400,str(exc) if isinstance(exc,ValueError) else "Import conflict. Check existing products and orders.") from exc
    except Exception:
        await db.rollback()
        raise


@router.get("/stock-upload-reference")
async def find_upload(branch_id: uuid.UUID, reference: str = Query(min_length=2,max_length=120),
                      actor: CurrentActor = Depends(current_actor),db: AsyncSession = Depends(get_db)):
    await authorize(db,actor,"inventory.receive",request={"branch_id":str(branch_id)})
    assert_branch_access(actor,branch_id)
    try:
        assert_local_branch_scope([str(branch_id)])
    except ValueError as exc:
        raise HTTPException(403,str(exc)) from exc
    from app.models.purchasing import PurchaseOrderLine as Line
    rows=(await db.execute(select(PurchaseOrder.order_number,PurchaseOrder.status,
        func.count(Line.id),func.sum(Line.ordered_quantity),func.sum(Line.received_quantity))
        .outerjoin(Line,Line.purchase_order_id==PurchaseOrder.id)
        .where(PurchaseOrder.tenant_id==actor.tenant_id,PurchaseOrder.branch_id==branch_id,
               PurchaseOrder.notes.istartswith("Stock upload "+reference.strip()+": ",autoescape=True))
        .group_by(PurchaseOrder.id,PurchaseOrder.order_number,PurchaseOrder.status))).all()
    return [{"number":n,"status":s,"lines":l,"ordered":str(o or 0),"received":str(r or 0)} for n,s,l,o,r in rows]

async def online_stock_upload(data: StockUpsertRequest, actor: CurrentActor = Depends(current_actor),
                       db: AsyncSession = Depends(get_db)):
    """Spreadsheet upsert: create missing products and one draft purchase order.

    Deliberately online-only â€” product creation has no offline command replay,
    so this must never be enqueued for store nodes. Stock arrives when the
    draft order is reviewed and received in Purchasing, like any other PO.
    """
    await authorize(db, actor, "inventory.receive", request={"branch_id": str(data.branch_id)})
    assert_branch_access(actor, data.branch_id)
    if edge_mode_enabled():
        raise HTTPException(409, "Open Inventory in the cloud to upload this file. The cloud assigns the Stock upload supplier automatically.")
    can_create_products = await has_permission(db, actor, "catalog.product.create")
    try:
        result = await create_stock_upload_order(db, actor.tenant_id, data.model_dump(mode="json"),
                                                 actor.user_id, str(actor.user_id),
                                                 can_create_products)
    except ValueError as caught:
        await db.rollback()
        raise HTTPException(400, str(caught)) from caught
    await db.commit()
    return result


@router.post("/transfers")
async def transfer(data: InventoryTransfer, actor: CurrentActor = Depends(current_actor),
                   db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.adjust", request=data.model_dump(mode="json"))
    assert_branch_access(actor, data.source_branch_id)
    assert_branch_access(actor, data.destination_branch_id)
    payload = data.model_dump(mode="json")
    branch_ids = [str(data.source_branch_id), str(data.destination_branch_id)]
    assert_local_branch_scope(branch_ids)
    result = await transfer_stock(db, actor.tenant_id, payload, str(actor.user_id))
    if edge_mode_enabled():
        await enqueue_local_command(db, actor.tenant_id, "inventory.transfer", actor.user_id,
                                    branch_ids, payload)
    await db.commit()
    return result


@router.get("/transfers")
async def list_transfers(branch_id: uuid.UUID | None = None, limit: int = 50,
                         actor: CurrentActor = Depends(current_actor),
                         db: AsyncSession = Depends(get_db)):
    """Recent inter-branch transfers with their lines, so movements stay
    traceable after posting (D2 remediation)."""
    await authorize(db, actor, "inventory.read",
                    resource={"branch_id": str(branch_id)} if branch_id else None)
    if branch_id:
        assert_branch_access(actor, branch_id)
    statement = select(StockTransfer).where(StockTransfer.tenant_id == actor.tenant_id)
    if branch_id:
        statement = statement.where(or_(StockTransfer.source_branch_id == branch_id,
                                        StockTransfer.destination_branch_id == branch_id))
    transfers = (await db.scalars(
        statement.order_by(StockTransfer.created_at.desc()).limit(max(1, min(limit, 200))))).all()
    lines: dict[uuid.UUID, list[dict]] = {}
    if transfers:
        line_rows = (await db.execute(select(StockTransferLine, Product).join(
            Product, Product.id == StockTransferLine.product_id).where(
            StockTransferLine.transfer_id.in_([transfer.id for transfer in transfers])))).all()
        for line, product in line_rows:
            lines.setdefault(line.transfer_id, []).append(
                {"product_id": str(line.product_id), "stock_code": product.sku,
                 "name": product.name, "quantity": str(line.quantity),
                 "batch_number": line.batch_number})
    return [{"id": str(transfer.id), "status": transfer.status,
             "reference": transfer.reference,
             "source_branch_id": str(transfer.source_branch_id),
             "destination_branch_id": str(transfer.destination_branch_id),
             "created_at": transfer.created_at.isoformat(),
             "lines": lines.get(transfer.id, [])} for transfer in transfers]


@router.post("/counts")
async def stock_count(data: StockCountCreate, actor: CurrentActor = Depends(current_actor),
                      db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.adjust", request=data.model_dump(mode="json"))
    payload = data.model_dump(mode="json")
    branch_ids = [str(data.branch_id)]
    assert_local_branch_scope(branch_ids)
    result = await post_stock_count(db, actor.tenant_id, payload, str(actor.user_id))
    if edge_mode_enabled():
        await enqueue_local_command(db, actor.tenant_id, "inventory.count", actor.user_id,
                                    branch_ids, payload)
    await db.commit()
    return result


@router.post("/stock-takes")
async def start_stock_take(data: dict, actor: CurrentActor = Depends(current_actor),
                           db: AsyncSession = Depends(get_db)):
    """Open a guided counting event with a frozen expected-quantity snapshot."""
    await authorize(db, actor, "inventory.adjust", resource={"branch_id": str(data.get("branch_id"))})
    try:
        result = await create_stock_take(db, actor.tenant_id, data, actor.user_id, str(actor.user_id))
    except ValueError as caught:
        raise HTTPException(400, str(caught)) from caught
    await db.commit()
    return result


@router.get("/stock-takes")
async def list_all_stock_takes(status: str | None = None, limit: int = 50,
                               actor: CurrentActor = Depends(current_actor),
                               db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.read")
    return await list_stock_takes(db, actor.tenant_id, status, limit)


@router.get("/stock-takes/{take_id}")
async def get_stock_take(take_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                         db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.read")
    try:
        return await stock_take_details(db, actor.tenant_id, take_id, reveal_expected=False)
    except ValueError as caught:
        raise HTTPException(404, str(caught)) from caught


@router.post("/stock-takes/{take_id}/lines")
async def save_take_lines(take_id: uuid.UUID, data: dict,
                          actor: CurrentActor = Depends(current_actor),
                          db: AsyncSession = Depends(get_db)):
    """Save counted values (one line or a batch); repeatable while counting."""
    await authorize(db, actor, "inventory.read")
    try:
        result = await save_stock_take_lines(db, actor.tenant_id, take_id,
                                             data.get("entries") or [],
                                             actor.user_id, str(actor.user_id))
    except ValueError as caught:
        raise HTTPException(400, str(caught)) from caught
    await db.commit()
    return result


@router.post("/stock-takes/{take_id}/finalize")
async def finalize_take(take_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                        db: AsyncSession = Depends(get_db)):
    """Post the take: variances adjust stock and hit the ledger as one batch."""
    await authorize(db, actor, "inventory.adjust")
    try:
        result = await finalize_stock_take(db, actor.tenant_id, take_id,
                                           actor.user_id, str(actor.user_id))
    except ValueError as caught:
        raise HTTPException(400, str(caught)) from caught
    detail = await stock_take_details(db, actor.tenant_id, take_id, reveal_expected=True)
    # On a store node the variance adjustments must reach the cloud: enqueue
    # the count as an ordinary inventory.count command in the local outbox.
    await enqueue_local_command(db, actor.tenant_id, "inventory.count", actor.user_id,
                                [detail["branch_id"]],
                                {"branch_id": detail["branch_id"],
                                 "notes": f"Stock take: {detail['name']}",
                                 "lines": [{"product_id": line["product_id"],
                                            "counted_quantity": line["counted_quantity"]}
                                           for line in detail["lines"]
                                           if line["counted_quantity"] is not None]})
    await db.commit()
    return result


@router.post("/stock-takes/{take_id}/cancel")
async def cancel_take(take_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                      db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.adjust")
    try:
        result = await cancel_stock_take(db, actor.tenant_id, take_id,
                                         actor.user_id, str(actor.user_id))
    except ValueError as caught:
        raise HTTPException(400, str(caught)) from caught
    await db.commit()
    return result


@router.get("/stock-takes/{take_id}/sheet")
async def export_take_sheet(take_id: uuid.UUID, expected: bool = Query(default=False),
                            actor: CurrentActor = Depends(current_actor),
                            db: AsyncSession = Depends(get_db)):
    """Printable/importable count rows; expected quantities are blind-mode aware."""
    await authorize(db, actor, "inventory.read")
    try:
        return await export_stock_take(db, actor.tenant_id, take_id, expected)
    except ValueError as caught:
        raise HTTPException(404, str(caught)) from caught


@router.get("/counts")
async def list_counts(branch_id: uuid.UUID | None = None, limit: int = 50,
                      actor: CurrentActor = Depends(current_actor),
                      db: AsyncSession = Depends(get_db)):
    """Recent stock counts with their line counts, so physical verification
    has a reviewable history (D1 remediation)."""
    await authorize(db, actor, "inventory.read",
                    resource={"branch_id": str(branch_id)} if branch_id else None)
    if branch_id:
        assert_branch_access(actor, branch_id)
    statement = select(StockCount, Branch.name).join(
        Branch, Branch.id == StockCount.branch_id).where(
        StockCount.tenant_id == actor.tenant_id)
    if branch_id:
        statement = statement.where(StockCount.branch_id == branch_id)
    rows = (await db.execute(
        statement.order_by(StockCount.created_at.desc()).limit(max(1, min(limit, 200))))).all()
    line_counts = dict((await db.execute(
        select(StockCountLine.stock_count_id, func.count()).where(
            StockCountLine.stock_count_id.in_([count.id for count, _ in rows])
        ).group_by(StockCountLine.stock_count_id))).all()) if rows else {}
    return [{"id": str(count.id), "branch_id": str(count.branch_id),
             "branch_name": branch_name, "status": count.status, "notes": count.notes,
             "line_count": int(line_counts.get(count.id, 0)),
             "created_at": count.created_at.isoformat()} for count, branch_name in rows]


@router.get("/counts/{count_id}")
async def get_count(count_id: uuid.UUID, actor: CurrentActor = Depends(current_actor),
                    db: AsyncSession = Depends(get_db)):
    await authorize(db, actor, "inventory.read")
    count = await db.scalar(select(StockCount).where(
        StockCount.id == count_id, StockCount.tenant_id == actor.tenant_id))
    if not count:
        raise HTTPException(404, "stock count not found")
    assert_branch_access(actor, count.branch_id)
    rows = (await db.execute(select(StockCountLine, Product).join(
        Product, Product.id == StockCountLine.product_id).where(
        StockCountLine.stock_count_id == count.id).order_by(Product.name))).all()
    journal_id = await db.scalar(select(JournalEntry.id).where(
        JournalEntry.tenant_id == actor.tenant_id,
        JournalEntry.reference_type == "stock_count",
        JournalEntry.reference_id == count.id))
    return {"id": str(count.id), "branch_id": str(count.branch_id), "status": count.status,
            "notes": count.notes, "created_at": count.created_at.isoformat(),
            "journal_entry_id": str(journal_id) if journal_id else None,
            "lines": [{"product_id": str(line.product_id), "stock_code": product.sku,
                       "name": product.name,
                       "expected_quantity": str(line.expected_quantity),
                       "counted_quantity": str(line.counted_quantity),
                       "variance": str(line.variance)} for line, product in rows]}
