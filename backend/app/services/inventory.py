from app.core.operation_time import business_now, business_today
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import JournalEntry, JournalLine
from app.models.catalog import Product
from app.models.inventory import (
    InventoryWriteOff,
    ProductBatch,
    StockBalance,
    StockCount,
    StockCountLine,
    StockMovement,
    StockReset,
    StockTransfer,
    StockTransferLine,
)
from app.models.organization import Branch
from app.services.common import account, audit, money

LOW_STOCK_QUANTITY = Decimal(10)


async def get_balance(db: AsyncSession, tenant_id: uuid.UUID, branch_id: uuid.UUID,
                      product_id: uuid.UUID):
    return await db.scalar(select(StockBalance).where(
        StockBalance.tenant_id == tenant_id, StockBalance.branch_id == branch_id,
        StockBalance.product_id == product_id))


def _expiry_date(value: Any) -> date | None:
    """Normalize API and service callers to the model's ``date`` value."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


async def _allocate_batch_numbers(db: AsyncSession, tenant_id: uuid.UUID,
                                  branch_id: uuid.UUID, prefix: str, count: int) -> list[str]:
    """Sequential system batch numbers ``{prefix}-{YYYYMMDD}-{NNNN}``.

    Every stock receipt is batched so COGS follows the real receipt cost; the
    caller supplies one only when a user or offline payload explicitly did.
    Numbers skip anything already taken for this branch and day.
    """
    stamp = business_today().strftime("%Y%m%d")
    taken = set((await db.scalars(select(ProductBatch.batch_number).where(
        ProductBatch.tenant_id == tenant_id, ProductBatch.branch_id == branch_id,
        ProductBatch.batch_number.like(f"{prefix}-{stamp}-%")))).all())
    numbers: list[str] = []
    counter = 0
    while len(numbers) < max(count, 1):
        counter += 1
        candidate = f"{prefix}-{stamp}-{counter:04d}"
        if candidate in taken:
            continue
        taken.add(candidate)
        numbers.append(candidate)
    return numbers


async def _locked_balance(db: AsyncSession, tenant_id: uuid.UUID, branch_id: uuid.UUID,
                          product_id: uuid.UUID) -> StockBalance:
    """Lock one balance row, safely creating it if this is its first movement."""
    statement = select(StockBalance).where(
        StockBalance.tenant_id == tenant_id,
        StockBalance.branch_id == branch_id,
        StockBalance.product_id == product_id,
    ).with_for_update()
    balance = await db.scalar(statement)
    if balance:
        return balance
    try:
        # The unique balance key protects concurrent first receipts. A nested
        # transaction lets the losing writer recover and lock the winner.
        async with db.begin_nested():
            balance = StockBalance(tenant_id=tenant_id, branch_id=branch_id,
                                   product_id=product_id, quantity=0)
            db.add(balance)
            await db.flush()
        return balance
    except IntegrityError:
        balance = await db.scalar(statement)
        if balance:
            return balance
        raise


async def allocate_stock_batches(db: AsyncSession, tenant_id: uuid.UUID, branch_id: uuid.UUID,
                                 product_id: uuid.UUID, quantity: Decimal,
                                 product: Product | None = None,
                                 include_expired: bool = False) -> list[dict[str, Any]]:
    """Allocate sale/write-off stock by FEFO without letting expired stock sell.

    Older receipts and opening balances may be deliberately unbatched.  The
    unbatched remainder is therefore retained as a distinct allocation rather
    than pretending it belongs to a batch.  All tracked batches are locked and
    depleted by earliest expiry first, which keeps the batch ledger, expiry
    report and sale cost snapshots in agreement.
    """
    if quantity <= 0:
        raise ValueError("allocation quantity must be positive")
    balance = await _locked_balance(db, tenant_id, branch_id, product_id)
    if Decimal(balance.quantity or 0) < quantity:
        available = Decimal(balance.quantity or 0)
        raise ValueError(f"insufficient stock: available={available}, requested={quantity}")
    batches = (await db.scalars(select(ProductBatch).where(
        ProductBatch.tenant_id == tenant_id, ProductBatch.branch_id == branch_id,
        ProductBatch.product_id == product_id, ProductBatch.quantity > 0,
    ).order_by(ProductBatch.expiry_date.is_(None), ProductBatch.expiry_date, ProductBatch.created_at)
        .with_for_update())).all()
    today = business_today()
    tracked_quantity = sum((Decimal(batch.quantity or 0) for batch in batches), Decimal(0))
    unbatched_quantity = max(Decimal(0), Decimal(balance.quantity or 0) - tracked_quantity)
    remaining = quantity
    allocations: list[dict[str, Any]] = []
    for batch in batches:
        if remaining <= 0:
            break
        # Expired batches may be written off, but must never be selected by a
        # sale or a customer return as resellable stock.
        if not include_expired and batch.expiry_date and batch.expiry_date < today:
            continue
        allocated = min(remaining, Decimal(batch.quantity or 0))
        if allocated:
            allocations.append({"batch_number": batch.batch_number, "quantity": allocated,
                                "unit_cost": Decimal(batch.unit_cost or 0),
                                "expiry_date": batch.expiry_date})
            remaining -= allocated
    if remaining and unbatched_quantity:
        allocated = min(remaining, unbatched_quantity)
        allocations.append({"batch_number": None, "quantity": allocated,
                            "unit_cost": Decimal((product.cost_price if product else 0) or 0),
                            "expiry_date": None})
        remaining -= allocated
    if remaining:
        raise ValueError("insufficient sellable stock; remaining quantity is expired or unavailable")
    return allocations


async def allocate_stock_batch(db: AsyncSession, tenant_id: uuid.UUID, branch_id: uuid.UUID,
                               product_id: uuid.UUID, batch_number: str, quantity: Decimal,
                               *, include_expired: bool = False) -> list[dict[str, Any]]:
    """Lock and allocate one nominated batch without bypassing expiry controls."""
    if quantity <= 0:
        raise ValueError("allocation quantity must be positive")
    balance = await _locked_balance(db, tenant_id, branch_id, product_id)
    if Decimal(balance.quantity or 0) < quantity:
        raise ValueError("insufficient stock for selected batch allocation")
    batch = await db.scalar(select(ProductBatch).where(
        ProductBatch.tenant_id == tenant_id,
        ProductBatch.branch_id == branch_id,
        ProductBatch.product_id == product_id,
        ProductBatch.batch_number == batch_number,
    ).with_for_update())
    if not batch or Decimal(batch.quantity or 0) < quantity:
        raise ValueError("insufficient stock in selected batch")
    if not include_expired and batch.expiry_date and batch.expiry_date < business_today():
        raise ValueError("selected medicine batch has expired")
    return [{
        "batch_number": batch.batch_number,
        "quantity": quantity,
        "unit_cost": Decimal(batch.unit_cost or 0),
        "expiry_date": batch.expiry_date,
    }]


async def adjust_stock(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                       device_id: str, reference_type: str = "offline",
                       reference_id: uuid.UUID | None = None) -> dict[str, Any]:
    branch_id = uuid.UUID(str(payload["branch_id"]))
    product_id = uuid.UUID(str(payload["product_id"]))
    quantity = Decimal(str(payload["quantity"]))
    if quantity == 0:
        raise ValueError("quantity must not be zero")
    branch = await db.scalar(select(Branch).where(Branch.id == branch_id,
                                                   Branch.tenant_id == tenant_id))
    product = await db.scalar(select(Product).where(Product.id == product_id,
                                                     Product.tenant_id == tenant_id))
    if not branch or not product or not branch.active or not product.active:
        raise ValueError("branch or product is not available in this tenant")
    balance = await _locked_balance(db, tenant_id, branch_id, product_id)
    new_quantity = Decimal(balance.quantity or 0) + quantity
    if new_quantity < 0:
        raise ValueError(f"insufficient stock: available={balance.quantity}, requested={abs(quantity)}")
    balance.quantity = new_quantity
    batch_number = payload.get("batch_number")
    movement_cost: Decimal | None = None
    if batch_number:
        batch = await db.scalar(select(ProductBatch).where(
            ProductBatch.tenant_id == tenant_id, ProductBatch.branch_id == branch_id,
            ProductBatch.product_id == product_id, ProductBatch.batch_number == batch_number,
        ).with_for_update())
        if not batch:
            if quantity < 0:
                raise ValueError("batch does not exist for this stock deduction")
            expiry = payload.get("expiry_date")
            batch = ProductBatch(
                tenant_id=tenant_id, branch_id=branch_id, product_id=product_id,
                batch_number=batch_number,
                expiry_date=_expiry_date(expiry),
                quantity=0,
                unit_cost=Decimal(str(payload.get("unit_cost") or product.cost_price)),
            )
            db.add(batch)
            await db.flush()
        elif quantity > 0 and payload.get("expiry_date"):
            supplied_expiry = _expiry_date(payload["expiry_date"])
            if batch.expiry_date and batch.expiry_date != supplied_expiry:
                raise ValueError("batch expiry does not match the existing batch record")
            if not batch.expiry_date:
                batch.expiry_date = supplied_expiry
        batch_quantity = Decimal(batch.quantity or 0) + quantity
        if batch_quantity < 0:
            raise ValueError(f"insufficient batch stock: available={batch.quantity}, requested={abs(quantity)}")
        batch.quantity = batch_quantity
        movement_cost = Decimal(batch.unit_cost or 0)
    else:
        value = payload.get("unit_cost")
        movement_cost = Decimal(str(value)) if value is not None else Decimal(product.cost_price or 0)
    movement = StockMovement(
        tenant_id=tenant_id, branch_id=branch_id, product_id=product_id,
        quantity=quantity, unit_cost=movement_cost,
        movement_type=payload.get("movement_type", "adjustment"),
        batch_number=batch_number, reference_type=reference_type,
        reference_id=reference_id, reason=payload.get("reason"),
    )
    db.add(movement)
    await db.flush()
    await audit(db, tenant_id, "stock.adjusted", "stock_movement", str(movement.id), {
        "product_id": str(product_id), "branch_id": str(branch_id),
        "quantity": str(quantity), "balance": str(new_quantity),
    }, device_id)
    return {"movement_id": str(movement.id), "balance": str(new_quantity),
            "unit_cost": str(movement_cost or 0)}


async def receive_stock(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                        device_id: str) -> dict[str, Any]:
    """Post a controlled non-PO receipt with its balancing accounting entry.

    This is deliberately shared by the live and offline-sync routes so a
    receipt cannot become inventory-only simply because a cashier was offline.
    Supplier deliveries still go through PO receiving and must not call this
    manual-receipt path.
    """
    source_reference = str(payload.get("source_reference") or "").strip()
    reason = str(payload.get("reason") or "").strip()
    receipt_type = str(payload.get("receipt_type") or "adjustment")
    if len(source_reference) < 2 or len(reason) < 2:
        raise ValueError("manual receipts require a source reference and approval note")
    if receipt_type not in {"opening_balance", "adjustment", "donation"}:
        raise ValueError("unsupported manual receipt type")
    # adjust_stock stores the reason verbatim as "{source_reference}: {reason}"
    # on an inventory_receipt movement, so that exact row identifies a retry.
    stored_reason = f"{source_reference}: {reason}"
    if await db.scalar(select(StockMovement.id).where(
        StockMovement.tenant_id == tenant_id, StockMovement.movement_type == receipt_type,
        StockMovement.reference_type == "inventory_receipt",
        StockMovement.reason == stored_reason,
    ).limit(1)):
        raise ValueError("a receipt with this source reference has already been posted")
    quantity = Decimal(str(payload.get("quantity") or 0))
    if quantity <= 0:
        raise ValueError("received quantity must be positive")
    expiry_value = payload.get("expiry_date")
    if expiry_value:
        expiry = expiry_value if isinstance(expiry_value, date) else date.fromisoformat(str(expiry_value))
        if expiry < business_today():
            raise ValueError("cannot receive already-expired stock")
    # Batch numbers are system-assigned; a user-supplied one (offline payload
    # or API client) is honoured, an absent one is generated so receipts are
    # never unbatched.
    batch_number = str(payload.get("batch_number") or "").strip() or None
    if batch_number is None:
        [batch_number] = await _allocate_batch_numbers(
            db, tenant_id, uuid.UUID(str(payload["branch_id"])), "RCPT", 1)
    result = await adjust_stock(db, tenant_id, {
        **payload,
        "batch_number": batch_number,
        "movement_type": receipt_type,
        "reason": f"{source_reference}: {reason}",
    }, device_id, "inventory_receipt")
    amount = money(quantity * Decimal(result["unit_cost"]))
    journal_id = None
    if amount:
        inventory = await account(db, tenant_id, "1200", "Inventory asset", "asset")
        # 2100 is reserved for PAYE. Keep non-PO stock clearing separate from
        # tax liabilities so a statutory report can never include inventory.
        clearing_code = "3100" if receipt_type == "opening_balance" else "2130"
        clearing_name = ("Opening inventory clearing" if receipt_type == "opening_balance"
                         else "Inventory receipt clearing")
        clearing_type = "equity" if receipt_type == "opening_balance" else "liability"
        clearing = await account(db, tenant_id, clearing_code, clearing_name, clearing_type,
                                 is_system=receipt_type != "opening_balance",
                                 allow_manual_posting=receipt_type == "opening_balance")
        journal = JournalEntry(
            tenant_id=tenant_id, reference_type="inventory_receipt",
            reference_id=uuid.UUID(result["movement_id"]),
            description=f"{receipt_type.replace('_', ' ').title()}: {source_reference}",
        )
        db.add(journal)
        await db.flush()
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id, debit=amount, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=clearing.id, debit=0, credit=amount))
        journal_id = str(journal.id)
    await audit(db, tenant_id, "stock.manual_receipt", "stock_movement", result["movement_id"], {
        "source_reference": source_reference, "receipt_type": receipt_type,
        "reason": reason, "journal_entry_id": journal_id,
    }, device_id)
    return {**result, "journal_entry_id": journal_id}


async def receive_opening_stock(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                                device_id: str) -> dict[str, Any]:
    """Import opening stock in bulk, one durable movement per line.

    Kept in the service layer so balances, batches, movements and the journal
    share the locking and validation rules of every other stock mutation. The
    import id links the journal to its movements in both directions through
    the existing reference columns.
    """
    branch_id = uuid.UUID(str(payload["branch_id"]))
    source_reference = str(payload.get("source_reference") or "").strip()
    reason = str(payload.get("reason") or "").strip()
    items = payload.get("items") or []
    if len(source_reference) < 2 or len(reason) < 2:
        raise ValueError("a bulk import requires a source reference and reason")
    if not items:
        raise ValueError("a bulk import requires at least one line")
    if await db.scalar(select(Branch.id).where(
        Branch.id == branch_id, Branch.tenant_id == tenant_id, Branch.active.is_(True)).limit(1)
    ) is None:
        raise ValueError("active branch not found")
    stored_reason = f"{source_reference}: {reason}"
    if await db.scalar(select(StockMovement.id).where(
        StockMovement.tenant_id == tenant_id, StockMovement.movement_type == "bulk_opening_stock",
        StockMovement.reason == stored_reason,
    ).limit(1)):
        raise ValueError("a bulk import with this source reference has already been posted")

    stock_codes = {str(item["stock_code"]).strip().upper() for item in items}
    products = (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id, Product.sku.in_(stock_codes), Product.active.is_(True)))).all()
    products_by_code = {product.sku: product for product in products}
    unknown_codes = sorted(stock_codes - set(products_by_code))
    if unknown_codes:
        raise ValueError("unknown stock code: " + ", ".join(unknown_codes[:10]))

    for position, item in enumerate(items, start=1):
        expiry = _expiry_date(item.get("expiry_date"))
        if expiry and expiry < business_today():
            raise ValueError(f"row {position}: cannot receive already-expired stock")

    product_ids = [product.id for product in products]
    balances_by_product = {
        balance.product_id: balance for balance in (await db.scalars(
            select(StockBalance).where(
                StockBalance.tenant_id == tenant_id, StockBalance.branch_id == branch_id,
                StockBalance.product_id.in_(product_ids)).with_for_update())).all()
    }
    batches_by_key = {
        (batch.product_id, batch.batch_number): batch for batch in (await db.scalars(
            select(ProductBatch).where(
                ProductBatch.tenant_id == tenant_id, ProductBatch.branch_id == branch_id,
                ProductBatch.product_id.in_(product_ids)).with_for_update())).all()
    }

    import_id = uuid.uuid4()
    # Batch numbers are system-assigned when the sheet does not carry one, so
    # bulk imports never land as unbatched stock.
    generated_batches = iter(await _allocate_batch_numbers(
        db, tenant_id, branch_id, "UP",
        sum(1 for item in items if not (item.get("batch_number") and str(item["batch_number"]).strip()))))
    movements: list[StockMovement] = []
    total_quantity = Decimal(0)
    amount = Decimal(0)
    for item in items:
        stock_code = str(item["stock_code"]).strip().upper()
        product = products_by_code[stock_code]
        quantity = Decimal(str(item["quantity"]))
        unit_cost = money(item.get("unit_cost") or 0)
        balance = balances_by_product.get(product.id)
        if not balance:
            balance = await _locked_balance(db, tenant_id, branch_id, product.id)
            balances_by_product[product.id] = balance
        balance.quantity = Decimal(balance.quantity or 0) + quantity
        batch_number = (str(item["batch_number"]).strip() if item.get("batch_number")
                        else next(generated_batches))
        expiry = _expiry_date(item.get("expiry_date"))
        if batch_number:
            key = (product.id, batch_number)
            batch = batches_by_key.get(key)
            if not batch:
                batch = ProductBatch(tenant_id=tenant_id, branch_id=branch_id,
                                     product_id=product.id, batch_number=batch_number,
                                     expiry_date=expiry, quantity=0, unit_cost=unit_cost)
                db.add(batch)
                batches_by_key[key] = batch
            batch.quantity = Decimal(batch.quantity or 0) + quantity
            batch.unit_cost = unit_cost
            if expiry and not batch.expiry_date:
                batch.expiry_date = expiry
        movements.append(StockMovement(
            tenant_id=tenant_id, branch_id=branch_id, product_id=product.id,
            quantity=quantity, unit_cost=unit_cost, movement_type="bulk_opening_stock",
            batch_number=batch_number, reference_type="bulk_opening_stock",
            reference_id=import_id, reason=stored_reason,
        ))
        total_quantity += quantity
        amount += money(quantity * unit_cost)
    db.add_all(movements)
    await db.flush()
    journal_id = None
    if amount > 0:
        inventory = await account(db, tenant_id, "1200", "Inventory asset", "asset")
        clearing = await account(db, tenant_id, "3100", "Opening inventory clearing", "equity")
        journal = JournalEntry(tenant_id=tenant_id, reference_type="bulk_opening_stock",
                               reference_id=import_id,
                               description=f"Opening stock: {source_reference}")
        db.add(journal)
        await db.flush()
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                           debit=amount, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=clearing.id,
                           debit=0, credit=amount))
        journal_id = str(journal.id)
    await audit(db, tenant_id, "stock.bulk_received", "stock_import", str(import_id), {
        "branch_id": str(branch_id), "line_count": len(movements),
        "total_quantity": str(total_quantity),
        "source_reference": source_reference, "reason": reason,
        "journal_entry_id": journal_id,
        "stock_codes": sorted(stock_codes)[:20]}, device_id)
    return {"received": len(movements), "branch_id": str(branch_id),
            "total_quantity": str(total_quantity), "import_id": str(import_id),
            "journal_entry_id": journal_id}


async def write_off_stock(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                          user_id: uuid.UUID, device_id: str) -> dict[str, Any]:
    """Destroy expired/damaged/lost batch stock and post its financial cost."""
    branch_id = uuid.UUID(str(payload["branch_id"]))
    product_id = uuid.UUID(str(payload["product_id"]))
    batch_number = str(payload["batch_number"]).strip()
    quantity = Decimal(str(payload["quantity"]))
    if not batch_number or quantity <= 0:
        raise ValueError("a positive quantity and batch number are required for a write-off")
    batch = await db.scalar(select(ProductBatch).where(
        ProductBatch.tenant_id == tenant_id, ProductBatch.branch_id == branch_id,
        ProductBatch.product_id == product_id, ProductBatch.batch_number == batch_number,
    ).with_for_update())
    if not batch or Decimal(batch.quantity or 0) < quantity:
        raise ValueError("write-off quantity exceeds available batch stock")
    product = await db.scalar(select(Product).where(Product.id == product_id,
                                                     Product.tenant_id == tenant_id))
    if not product:
        raise ValueError("product is not available in this tenant")
    write_off = InventoryWriteOff(
        tenant_id=tenant_id, branch_id=branch_id, product_id=product_id,
        batch_number=batch_number, quantity=quantity, unit_cost=money(batch.unit_cost),
        amount=money(quantity * Decimal(batch.unit_cost or 0)), reason=payload["reason"],
        condition=payload.get("condition", "expired"), written_off_by_user_id=user_id,
    )
    db.add(write_off)
    await db.flush()
    await adjust_stock(db, tenant_id, {
        "branch_id": str(branch_id), "product_id": str(product_id), "quantity": str(-quantity),
        "movement_type": "inventory_write_off", "batch_number": batch_number,
        "reason": payload["reason"],
    }, device_id, "inventory_write_off", write_off.id)
    # A zero-cost batch has nothing to expense: a 0/0 journal would violate the
    # one-sided journal-line constraint, so only post when value moved.
    journal_id = None
    if write_off.amount > 0:
        expense = await account(db, tenant_id, "5300", "Inventory adjustments", "expense")
        inventory = await account(db, tenant_id, "1200", "Inventory asset", "asset")
        journal = JournalEntry(tenant_id=tenant_id, reference_type="inventory_write_off",
                               reference_id=write_off.id,
                               description=f"{write_off.condition.title()} stock write-off: {product.name}")
        db.add(journal)
        await db.flush()
        db.add(JournalLine(journal_entry_id=journal.id, account_id=expense.id,
                           debit=write_off.amount, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                           debit=0, credit=write_off.amount))
        journal_id = str(journal.id)
    await audit(db, tenant_id, "inventory.written_off", "inventory_write_off", str(write_off.id), {
        "product_id": str(product_id), "stock_code": product.sku, "batch_number": batch_number,
        "quantity": str(quantity), "unit_cost": str(write_off.unit_cost),
        "amount": str(write_off.amount), "condition": write_off.condition,
        "reason": write_off.reason, "journal_entry_id": journal_id,
    }, device_id)
    return {"write_off_id": str(write_off.id), "quantity": str(quantity),
            "amount": str(write_off.amount), "journal_entry_id": journal_id}


async def transfer_stock(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                        device_id: str):
    source = uuid.UUID(str(payload["source_branch_id"]))
    destination = uuid.UUID(str(payload["destination_branch_id"]))
    if source == destination:
        raise ValueError("source and destination branches must differ")
    lines = payload.get("lines", [])
    if not lines:
        raise ValueError("a transfer requires at least one line")
    for branch_id in (source, destination):
        branch = await db.scalar(select(Branch).where(Branch.id == branch_id,
                                                       Branch.tenant_id == tenant_id))
        if not branch or not branch.active:
            raise ValueError("branch is not available in this tenant")
    prepared_lines: list[tuple[dict[str, Any], uuid.UUID, Decimal, Product]] = []
    for line in lines:
        quantity = Decimal(str(line["quantity"]))
        if quantity <= 0:
            raise ValueError("transfer quantity must be positive")
        product_id = uuid.UUID(str(line["product_id"]))
        product = await db.scalar(select(Product).where(
            Product.id == product_id, Product.tenant_id == tenant_id,
        ))
        if not product:
            raise ValueError("product is not available in this tenant")
        prepared_lines.append((line, product_id, quantity, product))

    # Transfers can lock two branches at once. Every caller takes the same
    # branch/product order, preventing opposing transfers from deadlocking.
    balance_keys = sorted(
        {(branch_id, product_id)
         for _line, product_id, _quantity, _product in prepared_lines
         for branch_id in (source, destination)},
        key=lambda item: (str(item[0]), str(item[1])),
    )
    for branch_id, product_id in balance_keys:
        await _locked_balance(db, tenant_id, branch_id, product_id)

    transfer = StockTransfer(tenant_id=tenant_id, source_branch_id=source,
                             destination_branch_id=destination,
                             reference=payload.get("reference"))
    db.add(transfer)
    await db.flush()
    for line, product_id, quantity, product in prepared_lines:
        # A transfer must preserve the source batch and its cost.  When an
        # operator does not nominate a batch, use the same FEFO allocation as
        # checkout rather than silently moving an untraceable aggregate.
        if line.get("batch_number"):
            allocations = await allocate_stock_batch(
                db, tenant_id, source, product_id, str(line["batch_number"]), quantity,
            )
        else:
            allocations = await allocate_stock_batches(
                db, tenant_id, source, product_id, quantity, product,
            )
        for allocation in allocations:
            moved_quantity = Decimal(allocation["quantity"])
            common = {
                "product_id": str(product_id),
                "batch_number": allocation["batch_number"], "movement_type": "transfer",
            }
            source_movement = await adjust_stock(
                db, tenant_id, {**common, "branch_id": str(source),
                                "quantity": str(-moved_quantity)},
                device_id, "stock_transfer", transfer.id,
            )
            await adjust_stock(db, tenant_id, {
                **common, "branch_id": str(destination), "quantity": str(moved_quantity),
                "expiry_date": allocation.get("expiry_date"),
                "unit_cost": allocation.get("unit_cost") or source_movement["unit_cost"],
            }, device_id, "stock_transfer", transfer.id)
            db.add(StockTransferLine(transfer_id=transfer.id, product_id=product_id,
                                     quantity=moved_quantity,
                                     batch_number=allocation["batch_number"]))
    await audit(db, tenant_id, "stock.transferred", "stock_transfer", str(transfer.id), {
        "source_branch_id": str(source), "destination_branch_id": str(destination),
        "line_count": len(lines),
    }, device_id)
    return {"transfer_id": str(transfer.id), "status": transfer.status}


async def post_stock_count(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                           device_id: str):
    branch_id = uuid.UUID(str(payload["branch_id"]))
    lines = payload.get("lines", [])
    if not lines:
        raise ValueError("a stock count requires at least one line")
    count = StockCount(tenant_id=tenant_id, branch_id=branch_id, notes=payload.get("notes"))
    db.add(count)
    await db.flush()
    # Shortage and surplus are tracked separately: a count that contains both
    # must leave a ledger trace of both directions, not just their net.
    shortage_cost = Decimal(0)
    surplus_cost = Decimal(0)
    for line in lines:
        product_id = uuid.UUID(str(line["product_id"]))
        counted = Decimal(str(line["counted_quantity"]))
        if counted < 0:
            raise ValueError("counted quantity cannot be negative")
        # Locked expected read: a concurrent sale between the read and the
        # adjustment would otherwise record a variance against a stale shelf.
        balance = await _locked_balance(db, tenant_id, branch_id, product_id)
        expected = Decimal(balance.quantity if balance else 0)
        variance = counted - expected
        if variance:
            product = await db.scalar(select(Product).where(
                Product.id == product_id, Product.tenant_id == tenant_id,
            ))
            if not product:
                raise ValueError("product is not available in this tenant")
            if variance < 0:
                # Deplete specific batches for a short count so the physical
                # count cannot leave positive batch quantities above balance.
                allocations = await allocate_stock_batches(
                    db, tenant_id, branch_id, product_id, -variance, product,
                    include_expired=True,
                )
                for allocation in allocations:
                    shortage_cost += money(Decimal(allocation["quantity"]) * Decimal(allocation["unit_cost"] or 0))
                    await adjust_stock(db, tenant_id, {
                        "branch_id": str(branch_id), "product_id": str(product_id),
                        "quantity": str(-Decimal(allocation["quantity"])),
                        "batch_number": allocation["batch_number"],
                        "unit_cost": str(allocation["unit_cost"]),
                        "movement_type": "stock_count", "reason": str(count.id),
                    }, device_id, "stock_count", count.id)
            else:
                # A surplus without a counted batch is intentionally marked
                # unbatched; receiving it into a fabricated batch would make
                # a later traceability investigation less reliable.
                surplus_cost += money(variance * Decimal(product.cost_price or 0))
                await adjust_stock(db, tenant_id, {
                    "branch_id": str(branch_id), "product_id": str(product_id),
                    "quantity": str(variance), "movement_type": "stock_count",
                    "reason": str(count.id), "unit_cost": str(product.cost_price or 0),
                }, device_id, "stock_count", count.id)
        db.add(StockCountLine(stock_count_id=count.id, product_id=product_id,
                              expected_quantity=expected, counted_quantity=counted,
                              variance=variance))
    # Count variances move asset value, so they must hit the ledger like every
    # other stock mutation: shortage expenses the inventory, surplus credits
    # it. Without this, the trial balance silently diverges from the shelf.
    shortage_cost = money(shortage_cost)
    surplus_cost = money(surplus_cost)
    journal_id = None
    if shortage_cost > 0 or surplus_cost > 0:
        adjustments = await account(db, tenant_id, "5300", "Inventory adjustments", "expense")
        inventory = await account(db, tenant_id, "1200", "Inventory asset", "asset")
        journal = JournalEntry(tenant_id=tenant_id, reference_type="stock_count",
                               reference_id=count.id,
                               description=f"Stock count variance: {count.notes or 'count'}")
        db.add(journal)
        await db.flush()
        if shortage_cost > 0:
            db.add(JournalLine(journal_entry_id=journal.id, account_id=adjustments.id,
                               debit=shortage_cost, credit=0))
            db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                               debit=0, credit=shortage_cost))
        if surplus_cost > 0:
            db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                               debit=surplus_cost, credit=0))
            db.add(JournalLine(journal_entry_id=journal.id, account_id=adjustments.id,
                               debit=0, credit=surplus_cost))
        journal_id = str(journal.id)
    # Net convention preserved from the historical field: negative means the
    # shelf lost value (shortage), positive means it gained (surplus).
    variance_cost = surplus_cost - shortage_cost
    await audit(db, tenant_id, "stock.count_posted", "stock_count", str(count.id), {
        "branch_id": str(branch_id), "line_count": len(lines),
        "variance_cost": str(variance_cost), "shortage_cost": str(shortage_cost),
        "surplus_cost": str(surplus_cost), "journal_entry_id": journal_id,
    }, device_id)
    return {"stock_count_id": str(count.id), "status": count.status,
            "variance_cost": str(variance_cost), "shortage_cost": str(shortage_cost),
            "surplus_cost": str(surplus_cost)}


async def reset_stock_to_zero(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                              user_id: uuid.UUID, device_id: str) -> dict[str, Any]:
    """Zero a tenant's stock as a platform super admin, preserving every trace.

    A phantom delivery or a bad import can leave balances that never existed
    physically.  This is the platform-level correction: each product is
    depleted through the same FEFO, batch-aware, movement-writing path as a
    short stock count, so the ledger keeps the complete before-state.  Nothing
    is deleted — balances reach zero, movements and batches carry
    reference_type="stock_reset", and the audit event snapshots what was zeroed.
    """
    reason = str(payload.get("reason") or "").strip()
    if len(reason) < 4:
        raise ValueError("a stock reset requires a reason of at least 4 characters")
    branch_id = payload.get("branch_id")
    if branch_id:
        branch_id = uuid.UUID(str(branch_id))
        if await db.scalar(select(Branch.id).where(
            Branch.id == branch_id, Branch.tenant_id == tenant_id, Branch.active.is_(True)).limit(1)
        ) is None:
            raise ValueError("active branch not found")
    product_ids = [uuid.UUID(str(value)) for value in (payload.get("product_ids") or [])]

    # Enumerate first (ordered), then lock and deplete in the same order: POS
    # sales lock single rows without ordering, so a deterministic sweep is the
    # deadlock guard.
    filters = [StockBalance.tenant_id == tenant_id, StockBalance.quantity > 0]
    if branch_id:
        filters.append(StockBalance.branch_id == branch_id)
    if product_ids:
        filters.append(StockBalance.product_id.in_(product_ids))
    balances = (await db.scalars(select(StockBalance).where(*filters).order_by(
        StockBalance.branch_id, StockBalance.product_id))).all()
    if not balances:
        raise ValueError("no stock to reset in the requested scope")

    reset = StockReset(tenant_id=tenant_id, branch_id=branch_id, reason=reason,
                       requested_by_user_id=user_id)
    db.add(reset)
    await db.flush()

    branches = {branch.id: branch for branch in (await db.scalars(select(Branch).where(
        Branch.tenant_id == tenant_id)))}
    products = {product.id: product for product in (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id, Product.id.in_({b.product_id for b in balances}))))}

    total_value = Decimal(0)
    before_snapshot: list[dict[str, Any]] = []
    for balance in balances:
        # Re-lock: a concurrent sale between enumeration and here may have
        # changed the shelf; the locked value is the real before-state.
        locked = await _locked_balance(db, tenant_id, balance.branch_id, balance.product_id)
        quantity = Decimal(locked.quantity or 0)
        if quantity <= 0:
            continue
        product = products.get(balance.product_id)
        allocations = await allocate_stock_batches(
            db, tenant_id, balance.branch_id, balance.product_id, quantity, product,
            include_expired=True,
        )
        product_value = Decimal(0)
        batch_lines: list[dict[str, Any]] = []
        for allocation in allocations:
            product_value += money(Decimal(allocation["quantity"]) * Decimal(allocation["unit_cost"] or 0))
            await adjust_stock(db, tenant_id, {
                "branch_id": str(balance.branch_id), "product_id": str(balance.product_id),
                "quantity": str(-Decimal(allocation["quantity"])),
                "batch_number": allocation["batch_number"],
                "unit_cost": str(allocation["unit_cost"]),
                "movement_type": "stock_reset", "reason": reason,
            }, device_id, "stock_reset", reset.id)
            batch_lines.append({
                "batch_number": allocation["batch_number"],
                "quantity": str(allocation["quantity"]),
                "unit_cost": str(allocation["unit_cost"]),
                "expiry_date": str(allocation["expiry_date"]) if allocation["expiry_date"] else None,
            })
        total_value += product_value
        before_snapshot.append({
            "branch_id": str(balance.branch_id),
            "branch_name": branches[balance.branch_id].name if balance.branch_id in branches else None,
            "product_id": str(balance.product_id),
            "sku": product.sku if product else None,
            "name": product.name if product else None,
            "quantity": str(quantity),
            "value": str(money(product_value)),
            "batches": batch_lines,
        })

    total_value = money(total_value)
    reset.products_affected = len(before_snapshot)
    reset.total_value = total_value
    journal_id = None
    if total_value > 0:
        adjustments = await account(db, tenant_id, "5300", "Inventory adjustments", "expense")
        inventory = await account(db, tenant_id, "1200", "Inventory asset", "asset")
        journal = JournalEntry(tenant_id=tenant_id, reference_type="stock_reset",
                               reference_id=reset.id,
                               description=f"Stock reset to zero: {reason}")
        db.add(journal)
        await db.flush()
        db.add(JournalLine(journal_entry_id=journal.id, account_id=adjustments.id,
                           debit=total_value, credit=0))
        db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                           debit=0, credit=total_value))
        journal_id = str(journal.id)
    await audit(db, tenant_id, "platform.stock_zeroed", "stock_reset", str(reset.id), {
        "reason": reason,
        "branch_id": str(branch_id) if branch_id else None,
        "products_affected": len(before_snapshot),
        "total_value": str(total_value),
        "journal_entry_id": journal_id,
        "requested_by": str(user_id),
    }, device_id, before={"stock": before_snapshot})
    return {"stock_reset_id": str(reset.id), "products_affected": len(before_snapshot),
            "total_value": str(total_value), "journal_entry_id": journal_id}


# ------------------------------------------------------------------ stock takes
async def create_stock_take(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                            user_id: uuid.UUID | None, device_id: str) -> dict[str, Any]:
    """Open a counting event: snapshot every active product's shelf quantity.

    The snapshot is frozen at creation so counters see a stable list; final
    variances are still computed against the live shelf at posting time by
    the ordinary count engine, so sales during a long count are respected.
    """
    from app.models.inventory import StockBalance, StockTake, StockTakeLine
    branch_id = uuid.UUID(str(payload["branch_id"]))
    branch = await db.scalar(select(Branch).where(
        Branch.id == branch_id, Branch.tenant_id == tenant_id))
    if not branch or not branch.active:
        raise ValueError("branch is not available in this company")
    mode = payload.get("mode") or "open"
    if mode not in {"blind", "open"}:
        raise ValueError("mode must be blind or open")
    name = (payload.get("name") or "").strip()
    if not name:
        raise ValueError("give the stock take a name, e.g. 'Annual count 2026'")
    open_takes = (await db.scalars(select(StockTake).where(
        StockTake.tenant_id == tenant_id, StockTake.branch_id == branch_id,
        StockTake.status == "counting"))).all()
    if open_takes:
        raise ValueError(f"'{open_takes[0].name}' is still counting at this branch; "
                         "post or cancel it before starting another")
    products = (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id, Product.active.is_(True)).order_by(
        Product.name))).all()
    if not products:
        raise ValueError("the catalogue is empty; there is nothing to count")
    balances = {balance.product_id: Decimal(balance.quantity) for balance in
                (await db.scalars(select(StockBalance).where(
                    StockBalance.tenant_id == tenant_id,
                    StockBalance.branch_id == branch_id))).all()}
    take_id = uuid.uuid4()
    take = StockTake(id=take_id, tenant_id=tenant_id, branch_id=branch_id, name=name,
                     mode=mode, status="counting", created_by_user_id=user_id,
                     notes=(payload.get("notes") or "").strip() or None)
    db.add(take)
    await db.flush()
    for product in products:
        db.add(StockTakeLine(
            stock_take_id=take_id, product_id=product.id,
            expected_snapshot=balances.get(product.id, Decimal(0))))
    await db.flush()
    await audit(db, tenant_id, "stock_take.started", "stock_take", str(take_id), {
        "name": name, "branch": branch.name, "mode": mode,
        "product_count": len(products),
    }, device_id)
    return {"stock_take_id": str(take_id), "name": name,
            "line_count": len(products), "status": "counting"}


def _take_line_payload(line, product, include_expected: bool) -> dict[str, Any]:
    payload: dict[str, Any] = {"id": str(line.id), "product_id": str(line.product_id),
                               "name": product.name, "sku": product.sku, "unit": product.unit,
                               "counted_quantity": str(line.counted_quantity) if line.counted_quantity is not None else None,
                               "skipped": line.skipped, "notes": line.notes,
                               "counted_at": line.counted_at.isoformat() if line.counted_at else None}
    if include_expected:
        payload["expected_snapshot"] = str(line.expected_snapshot)
    return payload


async def stock_take_details(db: AsyncSession, tenant_id: uuid.UUID, take_id: uuid.UUID,
                             reveal_expected: bool) -> dict[str, Any]:
    from app.models.inventory import StockTake, StockTakeLine
    take = await db.scalar(select(StockTake).where(
        StockTake.id == take_id, StockTake.tenant_id == tenant_id))
    if not take:
        raise ValueError("stock take not found")
    # Blind discipline: expected quantities stay hidden while counting, no
    # matter who asks. They open up in review (finalizing) or for open takes.
    include_expected = take.mode == "open" or take.status in {"posted", "cancelled"}
    lines = (await db.scalars(select(StockTakeLine).where(
        StockTakeLine.stock_take_id == take.id).order_by(
        StockTakeLine.created_at, StockTakeLine.id))).all()
    # Take lines can exceed asyncpg's 32767 bind-parameter limit, so resolve
    # products tenant-wide instead of an IN over every line's product id.
    products = {product.id: product for product in (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id, Product.active.is_(True)))).all()}
    counted = sum(1 for line in lines if line.counted_quantity is not None or line.skipped)
    return {"id": str(take.id), "name": take.name, "branch_id": str(take.branch_id),
            "mode": take.mode, "status": take.status, "notes": take.notes,
            "created_at": take.created_at.isoformat() if take.created_at else None,
            "posted_count_id": str(take.posted_count_id) if take.posted_count_id else None,
            "progress": {"counted": counted, "total": len(lines)},
            "reveal_expected": include_expected or reveal_expected,
            "lines": [_take_line_payload(line, products[line.product_id],
                                         include_expected or reveal_expected)
                      for line in lines if line.product_id in products]}


async def save_stock_take_lines(db: AsyncSession, tenant_id: uuid.UUID, take_id: uuid.UUID,
                                entries: list[dict[str, Any]], user_id: uuid.UUID | None,
                                device_id: str) -> dict[str, int]:
    """Save counted values for one or many lines; safe to call repeatedly.

    Counters submit figures line by line (a scan, a shelf) or in batches; the
    take stays in `counting` until someone with posting rights finalizes it.
    """
    from app.models.inventory import StockTake, StockTakeLine
    take = await db.scalar(select(StockTake).where(
        StockTake.id == take_id, StockTake.tenant_id == tenant_id).with_for_update())
    if not take:
        raise ValueError("stock take not found")
    if take.status != "counting":
        raise ValueError(f"this stock take is {take.status}; counted values can only change while counting")
    if not entries:
        raise ValueError("no counted values were supplied")
    lines = {line.id: line for line in (await db.scalars(select(StockTakeLine).where(
        StockTakeLine.stock_take_id == take.id,
        StockTakeLine.id.in_([uuid.UUID(str(entry["line_id"])) for entry in entries]))))}

    saved = 0
    for entry in entries:
        line = lines.get(uuid.UUID(str(entry["line_id"])))
        if not line:
            raise ValueError("one of the counted lines does not belong to this stock take")
        if entry.get("skipped") is True:
            line.skipped = True
            line.counted_quantity = None
            line.counted_by_user_id = user_id
            line.counted_at = business_now()
            saved += 1
            continue
        counted = Decimal(str(entry.get("counted_quantity")))
        if counted < 0:
            raise ValueError("counted quantity cannot be negative")
        line.counted_quantity = counted
        line.skipped = False
        line.counted_by_user_id = user_id
        line.counted_at = business_now()
        if entry.get("notes") is not None:
            line.notes = (str(entry["notes"]) or "").strip()[:240] or None
        saved += 1
    await audit(db, tenant_id, "stock_take.lines_saved", "stock_take", str(take.id), {
        "saved": saved,
    }, device_id)
    return {"saved": saved}


async def finalize_stock_take(db: AsyncSession, tenant_id: uuid.UUID, take_id: uuid.UUID,
                              user_id: uuid.UUID | None, device_id: str) -> dict[str, Any]:
    """Post the take through the ordinary count engine and close the event.

    Expected quantities are re-read at posting (the live shelf), so sales
    that happened during a long count never distort variances; the snapshot
    remains on each line for audit. Lines with no count are recorded as the
    snapshot value only if marked skipped, otherwise finalize refuses so an
    unfinished count is never posted by accident.
    """
    from app.models.inventory import StockTake, StockTakeLine
    take = await db.scalar(select(StockTake).where(
        StockTake.id == take_id, StockTake.tenant_id == tenant_id).with_for_update())
    if not take:
        raise ValueError("stock take not found")
    if take.status != "counting":
        raise ValueError(f"this stock take is already {take.status}")
    lines = (await db.scalars(select(StockTakeLine).where(
        StockTakeLine.stock_take_id == take.id).order_by(StockTakeLine.created_at))).all()
    uncounted = [line for line in lines if line.counted_quantity is None and not line.skipped]
    if uncounted:
        raise ValueError(f"{len(uncounted)} product(s) have not been counted yet; "
                         "count them or mark them skipped before posting")
    counted_lines = [{"product_id": str(line.product_id),
                      "counted_quantity": str(line.counted_quantity if line.counted_quantity is not None
                                              else line.expected_snapshot)}
                     for line in lines]
    result = await post_stock_count(db, tenant_id, {
        "branch_id": str(take.branch_id),
        "notes": f"Stock take: {take.name}",
        "lines": counted_lines,
    }, device_id)
    take.status = "posted"
    take.posted_count_id = uuid.UUID(result["stock_count_id"])
    await audit(db, tenant_id, "stock_take.posted", "stock_take", str(take.id), {
        "name": take.name, "line_count": len(counted_lines),
        "count_id": result["stock_count_id"],
        "variance_cost": result.get("variance_cost"),
    }, device_id)
    return {"stock_take_id": str(take.id), "status": "posted", "count": result}


async def cancel_stock_take(db: AsyncSession, tenant_id: uuid.UUID, take_id: uuid.UUID,
                            user_id: uuid.UUID | None, device_id: str) -> dict[str, Any]:
    from app.models.inventory import StockTake
    take = await db.scalar(select(StockTake).where(
        StockTake.id == take_id, StockTake.tenant_id == tenant_id).with_for_update())
    if not take:
        raise ValueError("stock take not found")
    if take.status != "counting":
        raise ValueError(f"only a counting stock take can be cancelled (this one is {take.status})")
    take.status = "cancelled"
    await audit(db, tenant_id, "stock_take.cancelled", "stock_take", str(take.id), {
        "name": take.name,
    }, device_id)
    return {"stock_take_id": str(take.id), "status": "cancelled"}


async def list_stock_takes(db: AsyncSession, tenant_id: uuid.UUID,
                           status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
    from app.models.inventory import StockTake, StockTakeLine
    from sqlalchemy import func
    filters = [StockTake.tenant_id == tenant_id]
    if status:
        filters.append(StockTake.status == status)
    rows = (await db.execute(
        select(StockTake, func.count(StockTakeLine.id))
        .outerjoin(StockTakeLine, StockTakeLine.stock_take_id == StockTake.id)
        .where(*filters).group_by(StockTake.id)
        .order_by(StockTake.created_at.desc()).limit(min(limit, 200)))).all()
    return [{"id": str(take.id), "name": take.name, "branch_id": str(take.branch_id),
             "mode": take.mode, "status": take.status, "line_count": int(count or 0),
             "notes": take.notes,
             "created_at": take.created_at.isoformat() if take.created_at else None}
            for take, count in rows]


async def export_stock_take(db: AsyncSession, tenant_id: uuid.UUID, take_id: uuid.UUID,
                            include_expected: bool) -> dict[str, Any]:
    """Printable/importable sheet rows for clipboard counting or offline entry."""
    from app.models.inventory import StockTake, StockTakeLine
    take = await db.scalar(select(StockTake).where(
        StockTake.id == take_id, StockTake.tenant_id == tenant_id))
    if not take:
        raise ValueError("stock take not found")
    lines = (await db.scalars(select(StockTakeLine).where(
        StockTakeLine.stock_take_id == take.id).order_by(StockTakeLine.created_at))).all()
    products = {product.id: product for product in (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id,
        Product.id.in_([line.product_id for line in lines] or [uuid.uuid4()])))).all()}
    rows = []
    for line in lines:
        product = products.get(line.product_id)
        if not product:
            continue
        row = {"sku": product.sku, "name": product.name, "unit": product.unit}
        if include_expected:
            row["expected"] = str(line.expected_snapshot)
        row["counted"] = str(line.counted_quantity) if line.counted_quantity is not None else ""
        rows.append(row)
    return {"name": take.name, "mode": take.mode, "status": take.status, "rows": rows}

