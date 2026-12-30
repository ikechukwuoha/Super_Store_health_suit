from app.core.operation_time import business_now, business_today
import re
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.accounting import JournalEntry, JournalLine, Payable
from app.models.catalog import Product, ProductPriceHistory
from app.models.inventory import ProductBatch, StockBalance, StockMovement
from app.models.organization import Branch
from app.models.user import User
from app.models.purchasing import PurchaseOrder, PurchaseOrderLine, Supplier
from app.services import product_category as category_register
from app.services.accounting import account
from app.services.audit import audit
from app.services.catalog import supplied_or_generated_sku
from app.services.common import money
from app.services.inventory import (_allocate_batch_numbers, _expiry_date, adjust_stock,
                                    allocate_stock_batches)


async def generate_supplier_code(db: AsyncSession, tenant_id: uuid.UUID) -> str:
    """Return a collision-safe, tenant-scoped supplier code."""
    for _ in range(8):
        code = f"SUP-{uuid.uuid4().hex[:12].upper()}"
        exists = await db.scalar(select(Supplier.id).where(
            Supplier.tenant_id == tenant_id, Supplier.code == code))
        if not exists:
            return code
    raise RuntimeError("could not generate a unique supplier code")


async def assert_supplier_invoice_reference_available(db: AsyncSession, tenant_id: uuid.UUID,
                                                      supplier_id: uuid.UUID, reference: str | None,
                                                      exclude_order_id: uuid.UUID | None = None) -> None:
    """Keep one supplier invoice from becoming two stock/payable postings."""
    value = (reference or "").strip()
    if not value:
        return
    query = select(PurchaseOrder.id).where(
        PurchaseOrder.tenant_id == tenant_id,
        PurchaseOrder.supplier_id == supplier_id,
        func.lower(PurchaseOrder.supplier_invoice_number) == value.lower(),
    )
    if exclude_order_id:
        query = query.where(PurchaseOrder.id != exclude_order_id)
    if await db.scalar(query.limit(1)):
        raise ValueError("this supplier invoice number is already recorded")


async def create_purchase_order(db: AsyncSession, tenant_id: uuid.UUID, payload: dict[str, Any],
                                device_id: str, user_id: uuid.UUID | None = None):
    requested_order_id = payload.get("purchase_order_id")
    if requested_order_id:
        existing_order = await db.get(PurchaseOrder, uuid.UUID(str(requested_order_id)))
        if existing_order:
            if existing_order.tenant_id != tenant_id:
                raise ValueError("purchase order id belongs to a different tenant")
            return {"purchase_order_id": str(existing_order.id), "order_number": existing_order.order_number,
                    "status": existing_order.status, "subtotal": str(existing_order.subtotal),
                    "duplicate": True}
    branch_id = uuid.UUID(str(payload["branch_id"]))
    supplier_id = uuid.UUID(str(payload["supplier_id"]))
    lines = payload.get("lines", [])
    if not lines:
        raise ValueError("a purchase order requires at least one line")
    branch = await db.scalar(select(Branch).where(Branch.id == branch_id,
                                                   Branch.tenant_id == tenant_id))
    supplier = await db.scalar(select(Supplier).where(
        Supplier.id == supplier_id, Supplier.tenant_id == tenant_id))
    if not branch or not branch.active or not supplier:
        raise ValueError("branch or supplier is not available")
    if not supplier.active:
        raise ValueError("supplier is inactive; contact an administrator for clarification")
    await assert_supplier_invoice_reference_available(
        db, tenant_id, supplier_id, payload.get("supplier_invoice_number"))
    order_kwargs = {
        "tenant_id": tenant_id, "branch_id": branch_id, "supplier_id": supplier_id,
        "order_number": payload.get("order_number") or f"PO-{str(uuid.uuid4())[:12].upper()}",
        "supplier_invoice_number": payload.get("supplier_invoice_number") or None,
        "delivery_note_number": (payload.get("delivery_note_number") or "").strip() or None,
        "supplier_invoice_total": money(payload["supplier_invoice_total"])
        if payload.get("supplier_invoice_total") is not None else None,
        "notes": payload.get("notes"), "subtotal": 0,
        "created_by_user_id": user_id,
    }
    if requested_order_id:
        order_kwargs["id"] = uuid.UUID(str(requested_order_id))
    order = PurchaseOrder(**order_kwargs)
    db.add(order)
    await db.flush()
    subtotal = Decimal(0)
    for raw in lines:
        product_id = uuid.UUID(str(raw["product_id"]))
        product = await db.scalar(select(Product).where(
            Product.id == product_id, Product.tenant_id == tenant_id, Product.active.is_(True)))
        quantity = Decimal(str(raw["quantity"]))
        unit_cost = money(raw["unit_cost"])
        if not product or quantity <= 0 or unit_cost < 0:
            raise ValueError("invalid purchase order line")
        subtotal += unit_cost * quantity
        line_kwargs = {"purchase_order_id": order.id, "product_id": product_id,
                       "ordered_quantity": quantity, "unit_cost": unit_cost,
                       "received_quantity": 0}
        # Optional line detail carried from the source document (stock-upload
        # sheets, offline payloads): the sheet's selling price stays pending on
        # the line and becomes the POS price only at receipt.
        if raw.get("selling_price") is not None:
            line_kwargs["selling_price"] = money(raw["selling_price"])
        if raw.get("batch_number") and str(raw["batch_number"]).strip():
            line_kwargs["batch_number"] = str(raw["batch_number"]).strip()
        raw_expiry = raw.get("expiry_date")
        if raw_expiry:
            line_kwargs["expiry_date"] = (raw_expiry if isinstance(raw_expiry, date)
                                          else date.fromisoformat(str(raw_expiry)))
        if raw.get("purchase_order_line_id"):
            line_kwargs["id"] = uuid.UUID(str(raw["purchase_order_line_id"]))
        db.add(PurchaseOrderLine(**line_kwargs))
    order.subtotal = subtotal
    await audit(db, tenant_id, "purchase_order.created", "purchase_order", str(order.id), {
        "order_number": order.order_number, "supplier_id": str(supplier_id),
        "subtotal": str(subtotal),
    }, device_id)
    return {"purchase_order_id": str(order.id), "order_number": order.order_number,
            "status": order.status, "subtotal": str(subtotal)}


STOCK_UPLOAD_SUPPLIER_CODE = "UPLOAD"


async def stock_upload_supplier(db: AsyncSession, tenant_id: uuid.UUID) -> Supplier:
    """One canonical per-tenant supplier for spreadsheet stock uploads.

    Upload sheets rarely name a supplier, but a purchase order needs one for
    review, receipt, and the payable that receipt creates. Landing those rows
    here keeps creditors and per-supplier reporting ordinary rows — never
    special cases (same pattern as the walk-in POS credit customer).
    """
    existing = await db.scalar(select(Supplier).where(
        Supplier.tenant_id == tenant_id, Supplier.code == STOCK_UPLOAD_SUPPLIER_CODE))
    if existing:
        return existing
    try:
        async with db.begin_nested():
            supplier = Supplier(tenant_id=tenant_id, code=STOCK_UPLOAD_SUPPLIER_CODE,
                                name="Stock upload", active=True)
            db.add(supplier)
            await db.flush()
    except IntegrityError:
        existing = await db.scalar(select(Supplier).where(
            Supplier.tenant_id == tenant_id, Supplier.code == STOCK_UPLOAD_SUPPLIER_CODE))
        if not existing:
            raise
        return existing
    await audit(db, tenant_id, "supplier.stock_upload_ensured", "supplier", str(supplier.id),
                {"code": STOCK_UPLOAD_SUPPLIER_CODE}, "system:stock-upload")
    return supplier


async def create_stock_upload_order(db: AsyncSession, tenant_id: uuid.UUID,
                                    payload: dict[str, Any], user_id: uuid.UUID,
                                    device_id: str, can_create_products: bool) -> dict[str, Any]:
    """Spreadsheet upsert: build the catalogue and one draft PO — never stock.

    The sheet creates missing products and lands every row on a draft purchase
    order for the canonical "Stock upload" supplier, so the upload shows up in
    purchasing history exactly like any other order. Stock batches, price
    activation, and the payable exist only once that order is reviewed,
    approved, and received through the ordinary GRN path. Validation is
    all-or-nothing: any bad row aborts the whole upload before anything is
    written.
    """
    branch_id = uuid.UUID(str(payload["branch_id"]))
    source_reference = str(payload.get("source_reference") or "").strip()
    reason = str(payload.get("reason") or "").strip()
    items = payload.get("items") or []
    if len(source_reference) < 2 or len(reason) < 2:
        raise ValueError("a stock upload requires a source reference and reason")
    if not items:
        raise ValueError("a stock upload requires at least one line")
    if await db.scalar(select(Branch.id).where(
        Branch.id == branch_id, Branch.tenant_id == tenant_id, Branch.active.is_(True)).limit(1)
    ) is None:
        raise ValueError("active branch not found")
    # Same sheet + same stated reason ⇒ same order. A re-upload must be a
    # deliberate correction (change the reason), never a silent duplicate.
    upload_marker = f"Stock upload {source_reference}: {reason}"
    if await db.scalar(select(PurchaseOrder.id).where(
        PurchaseOrder.tenant_id == tenant_id, PurchaseOrder.notes == upload_marker,
    ).limit(1)):
        raise ValueError("a stock upload with this source reference has already been posted")

    codes = {str(item["stock_code"]).strip().upper() for item in items
             if item.get("stock_code") and str(item["stock_code"]).strip()}
    products_by_code: dict[str, Product] = {}
    inactive_codes: set[str] = set()
    if codes:
        for product in (await db.scalars(select(Product).where(
            Product.tenant_id == tenant_id, Product.sku.in_(codes)))).all():
            if product.active:
                products_by_code[product.sku] = product
            else:
                inactive_codes.add(product.sku)

    # Collect every row error up front: a partial upload that half-creates a
    # catalogue is worse than one that refuses to start.
    row_errors: list[str] = []
    for position, item in enumerate(items, start=1):
        label = str(item.get("stock_code") or item.get("name") or f"row {position}").strip()
        code = str(item.get("stock_code") or "").strip().upper()
        if code in inactive_codes:
            row_errors.append(f"row {position} ({label}): product exists but is inactive")
            continue
        if code not in products_by_code:
            if not str(item.get("name") or "").strip():
                row_errors.append(f"row {position} ({label}): unknown stock code; add a product name to create it")
            elif not can_create_products:
                row_errors.append(f"row {position} ({label}): creating a product requires the catalogue product permission")
        expiry = _expiry_date(item.get("expiry_date"))
        if expiry and expiry < business_today():
            row_errors.append(f"row {position} ({label}): cannot receive already-expired stock")
    seen_codes: set[str] = set()
    seen_new_names: set[str] = set()
    for position, item in enumerate(items, start=1):
        code = str(item.get("stock_code") or "").strip().upper()
        if code:
            if code in seen_codes:
                row_errors.append(f"row {position}: stock code {code} appears more than once")
            seen_codes.add(code)
        else:
            name_key = str(item.get("name") or "").strip().lower()
            if name_key in seen_new_names:
                row_errors.append(f"row {position}: product name appears more than once")
            seen_new_names.add(name_key)
    if row_errors:
        raise ValueError("; ".join(row_errors[:8]) + ("; …" if len(row_errors) > 8 else ""))

    # Sheet batch numbers must not collide with batches already on the shelf:
    # receiving would otherwise reuse (and misprice) an existing batch.
    supplied_batches = {str(item["batch_number"]).strip() for item in items
                        if item.get("batch_number") and str(item["batch_number"]).strip()}
    if supplied_batches:
        taken = {batch for batch in (await db.scalars(select(ProductBatch.batch_number).where(
            ProductBatch.tenant_id == tenant_id, ProductBatch.branch_id == branch_id,
            ProductBatch.batch_number.in_(supplied_batches)))).all()}
        if taken:
            raise ValueError("batch number already in use: " + ", ".join(sorted(taken)[:8]))

    supplier = await stock_upload_supplier(db, tenant_id)
    created_products: list[str] = []
    resolved: list[Product] = []
    for item in items:
        code = str(item.get("stock_code") or "").strip().upper()
        product = products_by_code.get(code) if code else None
        if product is None:
            name = str(item["name"]).strip()
            sku = supplied_or_generated_sku(code or None, name)
            if await db.scalar(select(Product.id).where(
                Product.tenant_id == tenant_id, Product.sku == sku).limit(1)):
                raise ValueError(f"product code {sku} already exists but is not active; reactivate it instead")
            category = await category_register.get_or_create_category(db, tenant_id, "store")
            # The sheet records intent, not availability: the product is created
            # unsellable and becomes POS-available only when its PO is received.
            product = Product(tenant_id=tenant_id, sku=sku, name=name,
                              selling_price=money(item.get("selling_price") or 0),
                              cost_price=money(item.get("unit_cost") or 0),
                              category=category.name, unit="unit",
                              pos_enabled=False)
            db.add(product)
            await db.flush()
            db.add(ProductPriceHistory(tenant_id=tenant_id, product_id=product.id,
                                       selling_price=product.selling_price,
                                       cost_price=product.cost_price,
                                       reason=f"Stock upload: {source_reference}",
                                       source_type="stock_upload", changed_by_user_id=user_id))
            created_products.append(sku)
        resolved.append(product)

    lines = [{
        "product_id": str(product.id),
        "quantity": str(item["quantity"]),
        "unit_cost": str(item["unit_cost"]),
        "selling_price": item.get("selling_price"),
        "batch_number": item.get("batch_number"),
        "expiry_date": item.get("expiry_date"),
    } for item, product in zip(items, resolved)]
    result = await create_purchase_order(db, tenant_id, {
        "branch_id": str(branch_id), "supplier_id": str(supplier.id),
        "notes": upload_marker, "lines": lines,
    }, device_id)
    await audit(db, tenant_id, "stock.upload_order_created", "stock_upload",
                result["purchase_order_id"], {
        "branch_id": str(branch_id), "line_count": len(items),
        "total_quantity": str(sum(Decimal(str(item["quantity"])) for item in items)),
        "total_value": str(sum(money(Decimal(str(item["quantity"])) * Decimal(str(item["unit_cost"])))
                               for item in items)),
        "created_products": created_products,
        "source_reference": source_reference, "reason": reason,
        "supplier_id": str(supplier.id),
    }, device_id)
    return {**result, "created_products": created_products, "line_count": len(items),
            "supplier_id": str(supplier.id)}


async def cancel_purchase_order(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                payload: dict[str, Any], device_id: str) -> dict[str, str]:
    """Cancel a draft purchase order that will never be received.

    Draft-only by design: once a PO carries stock receipts or a posted invoice
    it is a financial record, and corrections belong to reversal workflows.
    Cancelling keeps the order visible in history (labelled, not deleted) and
    clears it from the dashboard's stale-order queue.
    """
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id).with_for_update())
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "draft":
        raise ValueError(f"only draft purchase orders can be cancelled; this one is {order.status}")
    reason = str(payload.get("reason") or "").strip() or None
    order.status = "cancelled"
    await audit(db, tenant_id, "purchase_order.cancelled", "purchase_order", str(order.id),
                {"order_number": order.order_number, "status": "cancelled"}, device_id,
                reason=reason)
    return {"purchase_order_id": str(order.id), "status": "cancelled"}


async def update_supplier(db: AsyncSession, tenant_id: uuid.UUID, supplier_id: uuid.UUID,
                          payload: dict[str, Any], device_id: str):
    supplier = await db.scalar(select(Supplier).where(
        Supplier.id == supplier_id, Supplier.tenant_id == tenant_id).with_for_update())
    if not supplier:
        raise ValueError("supplier not found")
    if "code" in payload:
        code = (payload["code"] or "").strip()
        if not code:
            raise ValueError("supplier code is required")
        duplicate = await db.scalar(select(Supplier.id).where(
            Supplier.tenant_id == tenant_id, Supplier.code == code, Supplier.id != supplier.id))
        if duplicate:
            raise ValueError("supplier code already exists")
    before = {field: getattr(supplier, field) for field in (
        "name", "code", "contact_name", "phone", "email", "payment_terms_days", "active")}
    for field in ("name", "code", "contact_name", "phone", "email", "payment_terms_days", "active"):
        if field in payload:
            value = payload[field]
            setattr(supplier, field, value.strip() if isinstance(value, str) else value)
    await audit(db, tenant_id, "supplier.updated", "supplier", str(supplier.id), {
        "name": supplier.name, "code": supplier.code, "active": supplier.active,
    }, device_id, before=before)
    return supplier


async def remove_supplier(db: AsyncSession, tenant_id: uuid.UUID, supplier_id: uuid.UUID,
                          device_id: str) -> dict[str, str]:
    """Permanently remove an unused supplier while preserving financial history."""
    supplier = await db.scalar(select(Supplier).where(
        Supplier.id == supplier_id, Supplier.tenant_id == tenant_id).with_for_update())
    if not supplier:
        raise ValueError("supplier not found")
    references = (
        await db.scalar(select(PurchaseOrder.id).where(
            PurchaseOrder.tenant_id == tenant_id, PurchaseOrder.supplier_id == supplier.id).limit(1)),
        await db.scalar(select(Payable.id).where(
            Payable.tenant_id == tenant_id, Payable.supplier_id == supplier.id).limit(1)),
    )
    if any(references):
        raise ValueError("supplier has purchase or payable history and cannot be removed; deactivate it instead")
    before = {
        "name": supplier.name, "code": supplier.code, "contact_name": supplier.contact_name,
        "phone": supplier.phone, "email": supplier.email,
        "payment_terms_days": supplier.payment_terms_days, "active": supplier.active,
    }
    await db.delete(supplier)
    await audit(db, tenant_id, "supplier.removed", "supplier", str(supplier_id), None,
                device_id, before=before)
    return {"id": str(supplier_id), "status": "removed"}


async def create_supplier_invoice_draft(db: AsyncSession, tenant_id: uuid.UUID,
                                        payload: dict[str, Any], device_id: str):
    """Start a PO from a physical supplier invoice before any stock is posted."""
    requested_order_id = payload.get("purchase_order_id")
    if requested_order_id:
        existing_order = await db.get(PurchaseOrder, uuid.UUID(str(requested_order_id)))
        if existing_order:
            if existing_order.tenant_id != tenant_id:
                raise ValueError("purchase order id belongs to a different tenant")
            return existing_order
    branch_id = uuid.UUID(str(payload["branch_id"]))
    supplier_id = uuid.UUID(str(payload["supplier_id"]))
    branch = await db.scalar(select(Branch).where(Branch.id == branch_id,
                                                   Branch.tenant_id == tenant_id))
    supplier = await db.scalar(select(Supplier).where(
        Supplier.id == supplier_id, Supplier.tenant_id == tenant_id))
    if not branch or not branch.active or not supplier:
        raise ValueError("branch or supplier is not available")
    if not supplier.active:
        raise ValueError("supplier is inactive; contact an administrator for clarification")
    supplied_reference = (payload.get("supplier_invoice_number") or "").strip()
    await assert_supplier_invoice_reference_available(db, tenant_id, supplier_id, supplied_reference)
    supplier_key = "".join(character for character in supplier.code.upper() if character.isalnum())[:12] or "SUPPLIER"
    generated_reference = (
        f"SIN-{supplier_key}-{business_now():%Y%m%d}-{uuid.uuid4().hex[:6].upper()}"
    )
    order_kwargs = {
        "tenant_id": tenant_id, "branch_id": branch_id, "supplier_id": supplier_id,
        "order_number": payload.get("order_number") or f"PO-{str(uuid.uuid4())[:12].upper()}",
        "supplier_invoice_number": supplied_reference or generated_reference,
        "delivery_note_number": (payload.get("delivery_note_number") or "").strip() or None,
        "supplier_invoice_total": money(payload["supplier_invoice_total"]),
        "notes": payload.get("notes") or None, "subtotal": 0, "status": "draft",
    }
    if requested_order_id:
        order_kwargs["id"] = uuid.UUID(str(requested_order_id))
    order = PurchaseOrder(**order_kwargs)
    db.add(order)
    await db.flush()
    await audit(db, tenant_id, "purchase_order.invoice_started", "purchase_order", str(order.id), {
        "order_number": order.order_number,
        "supplier_id": str(supplier_id),
        "supplier_invoice_number": order.supplier_invoice_number,
        "supplier_invoice_reference_generated": not bool(supplied_reference),
        "supplier_invoice_total": str(order.supplier_invoice_total),
    }, device_id)
    return order


async def add_supplier_invoice_item(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                    payload: dict[str, Any], device_id: str):
    """Add one checked item to a draft invoice, creating its product master when needed."""
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id))
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "draft":
        raise ValueError("items can be entered only while the supplier invoice is a draft")
    requested_line_id = payload.get("purchase_order_line_id")
    if requested_line_id:
        existing_line = await db.get(PurchaseOrderLine, uuid.UUID(str(requested_line_id)))
        if existing_line:
            if existing_line.purchase_order_id != order.id:
                raise ValueError("purchase order line id belongs to a different order")
            return order
    if payload.get("expiry_date") and not payload.get("batch_number"):
        raise ValueError("batch number is required when an expiry date is supplied")
    if payload.get("expiry_date"):
        candidate_expiry = payload["expiry_date"]
        candidate_expiry = candidate_expiry if isinstance(candidate_expiry, date) else date.fromisoformat(str(candidate_expiry))
        if candidate_expiry < business_today():
            raise ValueError("supplier invoice cannot contain already-expired stock")
    pricing_method = payload.get("pricing_method", "multiplier")
    unit_cost_for_price = money(payload["unit_cost"])
    markup_raw = payload.get("markup_value")
    markup_value = Decimal(str(markup_raw)) if markup_raw is not None else None
    if pricing_method == "manual":
        # Sync/edge payloads skip Pydantic validation, so enforce this here
        # rather than letting a missing key surface as a KeyError (500).
        manual_price = payload.get("selling_price")
        if manual_price is None or str(manual_price).strip() == "":
            raise ValueError("a selling price is required when entering the price directly")
        selling_price = money(manual_price)
    elif pricing_method == "multiplier":
        if markup_value is None:
            raise ValueError("price multiplier is required")
        if markup_value <= 0:
            raise ValueError("price multiplier must be greater than zero")
        selling_price = money(unit_cost_for_price * markup_value)
    elif pricing_method == "markup_rate":
        if markup_value is None:
            raise ValueError("markup rate is required")
        selling_price = money(unit_cost_for_price * (Decimal(1) + markup_value))
    else:
        raise ValueError("unsupported pricing method")

    product = None
    if payload.get("product_id"):
        product = await db.scalar(select(Product).where(
            Product.id == uuid.UUID(str(payload["product_id"])),
            Product.tenant_id == tenant_id,
            Product.active.is_(True),
        ))
        if not product:
            raise ValueError("selected product is not available")
    else:
        stock_code = supplied_or_generated_sku(payload.get("stock_code"), payload["name"])
        existing = await db.scalar(select(Product).where(
            Product.tenant_id == tenant_id, Product.sku == stock_code))
        if existing:
            raise ValueError("stock code already belongs to another item; select that product instead")
        barcode = (payload.get("barcode") or "").strip()
        if barcode and await db.scalar(select(Product.id).where(
            Product.tenant_id == tenant_id, Product.barcode == barcode)):
            raise ValueError("barcode already belongs to another item; select that product instead")
        # Inline invoice creation joins the tenant's category register like
        # every other product path, so the dropdown vocabulary stays the one
        # source of truth (an invoice line must never mint a divergent name).
        category = await category_register.get_or_create_category(
            db, tenant_id, (payload.get("category") or "general").strip() or "general")
        product_kwargs = {
            "tenant_id": tenant_id,
            "sku": stock_code,
            "barcode": (payload.get("barcode") or "").strip() or None,
            "name": payload["name"].strip(),
            "manufacturer": (payload.get("manufacturer") or "").strip() or None,
            "generic_name": (payload.get("generic_name") or "").strip() or None,
            "strength": (payload.get("strength") or "").strip() or None,
            "dosage_form": (payload.get("dosage_form") or "").strip() or None,
            "pack_description": (payload.get("pack_description") or "").strip() or None,
            "category": category.name,
            "unit": (payload.get("unit") or "unit").strip() or "unit",
            "purchase_unit": (payload.get("purchase_unit") or "").strip() or None,
            "purchase_unit_quantity": payload.get("purchase_unit_quantity"),
            "selling_price": selling_price,
            "cost_price": unit_cost_for_price,
            "pricing_method": pricing_method,
            "markup_value": markup_value,
            "reorder_level": payload.get("reorder_level", 0),
            "active": True,
            "pos_enabled": False,
        }
        if payload.get("created_product_id"):
            product_kwargs["id"] = uuid.UUID(str(payload["created_product_id"]))
        product = Product(**product_kwargs)
        db.add(product)
        await db.flush()
        db.add(ProductPriceHistory(
            tenant_id=tenant_id, product_id=product.id,
            selling_price=selling_price, cost_price=unit_cost_for_price,
            reason=f"Supplier invoice {order.supplier_invoice_number}",
            source_type="purchase_invoice", changed_by_user_id=None,
        ))
        await audit(db, tenant_id, "product.created_from_invoice", "product", str(product.id), {
            "stock_code": product.sku, "name": product.name, "manufacturer": product.manufacturer,
            "order_number": order.order_number,
        }, device_id)

    if payload.get("product_id") and payload.get("manufacturer") and product.manufacturer != payload["manufacturer"].strip():
        raise ValueError("manufacturer does not match the selected product")

    quantity = Decimal(str(payload["quantity"]))
    unit_cost = unit_cost_for_price
    expiry_value = payload.get("expiry_date")
    if isinstance(expiry_value, str):
        expiry_value = date.fromisoformat(expiry_value)
    line_kwargs = {
        "purchase_order_id": order.id, "product_id": product.id,
        "ordered_quantity": quantity, "received_quantity": 0, "unit_cost": unit_cost,
        "selling_price": selling_price, "pricing_method": pricing_method,
        "markup_value": markup_value,
        "batch_number": (payload.get("batch_number") or "").strip() or None,
        "expiry_date": expiry_value,
    }
    if requested_line_id:
        line_kwargs["id"] = uuid.UUID(str(requested_line_id))
    line = PurchaseOrderLine(**line_kwargs)
    db.add(line)
    await db.flush()
    order.subtotal = money(order.subtotal) + money(quantity * unit_cost)
    await audit(db, tenant_id, "purchase_order.invoice_item_added", "purchase_order", str(order.id), {
        "line_id": str(line.id), "product_id": str(product.id), "stock_code": product.sku,
        "quantity": str(quantity), "unit_cost": str(unit_cost),
        "line_total": str(money(quantity * unit_cost)), "subtotal": str(order.subtotal),
    }, device_id)
    return order


async def update_supplier_invoice_draft(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                        payload: dict[str, Any], device_id: str):
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id))
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "draft":
        raise ValueError("only a draft supplier invoice can be updated")
    if payload.get("supplier_invoice_number") is not None:
        supplied_reference = payload["supplier_invoice_number"].strip()
        await assert_supplier_invoice_reference_available(
            db, tenant_id, order.supplier_id, supplied_reference, order.id)
        order.supplier_invoice_number = supplied_reference
    if payload.get("supplier_invoice_total") is not None:
        order.supplier_invoice_total = money(payload["supplier_invoice_total"])
    if payload.get("delivery_note_number") is not None:
        order.delivery_note_number = payload["delivery_note_number"].strip() or None
    if payload.get("notes") is not None:
        order.notes = payload["notes"] or None
    await audit(db, tenant_id, "purchase_order.invoice_updated", "purchase_order", str(order.id), {
        "order_number": order.order_number,
        "supplier_invoice_number": order.supplier_invoice_number,
        "delivery_note_number": order.delivery_note_number,
        "supplier_invoice_total": str(order.supplier_invoice_total),
    }, device_id)
    return order


async def remove_supplier_invoice_item(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                       line_id: uuid.UUID, device_id: str):
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id))
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "draft":
        raise ValueError("items can be removed only while the supplier invoice is a draft")
    line = await db.scalar(select(PurchaseOrderLine).where(
        PurchaseOrderLine.id == line_id, PurchaseOrderLine.purchase_order_id == order.id))
    if not line:
        raise ValueError("invoice item not found")
    line_total = money(line.ordered_quantity * line.unit_cost)
    await db.delete(line)
    order.subtotal = money(order.subtotal) - line_total
    await audit(db, tenant_id, "purchase_order.invoice_item_removed", "purchase_order", str(order.id), {
        "line_id": str(line_id), "line_total": str(line_total), "subtotal": str(order.subtotal),
    }, device_id)
    return order


async def post_supplier_invoice(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                device_id: str):
    """Balance and post a checked invoice, moving every line into stock atomically."""
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id))
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "draft":
        raise ValueError("only a draft supplier invoice can be posted")
    lines = (await db.scalars(select(PurchaseOrderLine).where(
        PurchaseOrderLine.purchase_order_id == order.id))).all()
    if not lines:
        raise ValueError("add at least one confirmed item before posting this invoice")
    if order.supplier_invoice_total is None:
        raise ValueError("supplier invoice total is required before posting")
    subtotal = money(sum((line.ordered_quantity * line.unit_cost for line in lines), Decimal(0)))
    order.subtotal = subtotal
    if subtotal != money(order.supplier_invoice_total):
        difference = money(order.supplier_invoice_total) - subtotal
        raise ValueError(f"supplier invoice does not balance: difference={difference}")
    order.status = "approved"
    receipt = await receive_purchase_order(db, tenant_id, order.id, {"lines": [
        {"line_id": str(line.id), "quantity": str(line.ordered_quantity),
         "batch_number": line.batch_number,
         "expiry_date": line.expiry_date.isoformat() if line.expiry_date else None}
        for line in lines
    ]}, device_id)
    await audit(db, tenant_id, "purchase_order.invoice_posted", "purchase_order", str(order.id), {
        "order_number": order.order_number, "invoice_total": str(order.supplier_invoice_total),
        "subtotal": str(subtotal),
    }, device_id)
    return receipt


async def post_supplier_invoice_for_later_receipt(db: AsyncSession, tenant_id: uuid.UUID,
                                                  order_id: uuid.UUID, device_id: str):
    """Lock a balanced supplier invoice without increasing branch stock.

    This records that the invoice was checked and approved while leaving the
    physical receipt to an inventory user.  ``receive_purchase_order`` later
    records a partial or full quantity and creates the financial entry only
    for stock actually received.
    """
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id))
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "draft":
        raise ValueError("only a draft supplier invoice can be posted")
    lines = (await db.scalars(select(PurchaseOrderLine).where(
        PurchaseOrderLine.purchase_order_id == order.id))).all()
    if not lines:
        raise ValueError("add at least one confirmed item before posting this invoice")
    if order.supplier_invoice_total is None:
        raise ValueError("supplier invoice total is required before posting")
    subtotal = money(sum((line.ordered_quantity * line.unit_cost for line in lines), Decimal(0)))
    order.subtotal = subtotal
    if subtotal != money(order.supplier_invoice_total):
        difference = money(order.supplier_invoice_total) - subtotal
        raise ValueError(f"supplier invoice does not balance: difference={difference}")
    order.status = "approved"
    await audit(db, tenant_id, "purchase_order.invoice_posted_for_receipt", "purchase_order", str(order.id), {
        "order_number": order.order_number, "invoice_total": str(order.supplier_invoice_total),
        "subtotal": str(subtotal), "status": order.status,
        "inventory_received": False,
    }, device_id)
    return {"purchase_order_id": str(order.id), "status": order.status,
            "received_total": "0", "inventory_received": False}


async def rollback_unreceived_purchase_order(db: AsyncSession, tenant_id: uuid.UUID,
                                             order_id: uuid.UUID, reason: str,
                                             device_id: str):
    """Return an approved-but-unreceived supplier invoice to editable draft.

    A partial/full receipt has already affected inventory and accounting, so
    it requires a proper reversal rather than silently changing history.
    """
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id).with_for_update())
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "approved":
        raise ValueError("only an approved invoice with no stock received can be rolled back")
    lines = (await db.scalars(select(PurchaseOrderLine).where(
        PurchaseOrderLine.purchase_order_id == order.id))).all()
    if any(Decimal(line.received_quantity or 0) > 0 for line in lines):
        raise ValueError("a received purchase order cannot be rolled back; reverse its receipt instead")
    before = {"status": order.status, "locked_at": order.locked_at.isoformat() if order.locked_at else None}
    order.status = "draft"
    order.locked_at = None
    await audit(db, tenant_id, "purchase_order.rolled_back_to_draft", "purchase_order", str(order.id), {
        "order_number": order.order_number, "status": order.status,
    }, device_id, before=before, reason=reason)
    return {"purchase_order_id": str(order.id), "status": order.status}


async def submit_purchase_order(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                user_id: uuid.UUID | None, device_id: str) -> dict[str, Any]:
    """Send a draft PO for approval: draft -> pending_approval.

    Only the purchasing.create permission is needed to submit; approval is a
    separate purchasing.approve decision by somebody other than the creator.
    """
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id).with_for_update())
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "draft":
        raise ValueError(f"cannot submit a purchase order in {order.status} status")
    lines = (await db.scalars(select(PurchaseOrderLine).where(
        PurchaseOrderLine.purchase_order_id == order.id))).all()
    if not lines:
        raise ValueError("add at least one item before submitting for approval")
    order.status = "pending_approval"
    order.submitted_at = business_now()
    order.subtotal = money(sum((line.ordered_quantity * line.unit_cost for line in lines), Decimal(0)))
    await audit(db, tenant_id, "purchase_order.submitted", "purchase_order", str(order.id), {
        "order_number": order.order_number, "subtotal": str(order.subtotal),
        "line_count": len(lines),
    }, device_id)
    return {"purchase_order_id": str(order.id), "status": order.status}


async def approve_purchase_order(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                 device_id: str, approver_user_id: uuid.UUID | None = None):
    """Approve a submitted PO: pending_approval -> approved.

    Separation of duties: the order's creator cannot approve their own
    purchase. System-automated approvals (offline sync replay, stock upload)
    carry no approver identity and skip that check deliberately.
    """
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id).with_for_update())
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "pending_approval":
        raise ValueError(
            f"only a purchase order sent for approval can be approved (this one is {order.status})")
    if (approver_user_id is not None and order.created_by_user_id is not None
            and uuid.UUID(str(approver_user_id)) == uuid.UUID(str(order.created_by_user_id))):
        raise ValueError("you cannot approve a purchase order you raised; "
                         "another approver must review it")
    if order.supplier_invoice_total is not None and money(order.subtotal) != money(order.supplier_invoice_total):
        difference = money(order.supplier_invoice_total) - order.subtotal
        raise ValueError(f"supplier invoice does not balance: difference={difference}")
    order.status = "approved"
    order.approved_by_user_id = approver_user_id
    await audit(db, tenant_id, "purchase_order.approved", "purchase_order", str(order.id),
                {"order_number": order.order_number}, device_id)
    return {"purchase_order_id": str(order.id), "status": order.status}


async def reject_purchase_order(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                reason: str, approver_user_id: uuid.UUID | None,
                                device_id: str) -> dict[str, Any]:
    """Send a submitted PO back to draft with the approver's reason recorded."""
    reason = (reason or "").strip()
    if not reason:
        raise ValueError("a rejection requires a reason")
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id).with_for_update())
    if not order:
        raise ValueError("purchase order not found")
    if order.status != "pending_approval":
        raise ValueError(f"cannot reject a purchase order in {order.status} status")
    if (approver_user_id is not None and order.created_by_user_id is not None
            and uuid.UUID(str(approver_user_id)) == uuid.UUID(str(order.created_by_user_id))):
        raise ValueError("you cannot review a purchase order you raised; "
                         "another approver must review it")
    order.status = "draft"
    order.submitted_at = None
    order.notes = f"{order.notes or ''}\nRejected {business_now():%Y-%m-%d}: {reason}".strip()
    await audit(db, tenant_id, "purchase_order.rejected", "purchase_order", str(order.id), {
        "order_number": order.order_number, "reason": reason,
    }, device_id, reason=reason)
    return {"purchase_order_id": str(order.id), "status": order.status}


async def list_purchase_orders(db: AsyncSession, tenant_id: uuid.UUID,
                               status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
    """Recent POs with supplier and creator names, for queues and registers."""
    filters = [PurchaseOrder.tenant_id == tenant_id]
    if status:
        filters.append(PurchaseOrder.status == status)
    rows = (await db.execute(
        select(PurchaseOrder, Supplier.name, User.full_name)
        .join(Supplier, Supplier.id == PurchaseOrder.supplier_id)
        .outerjoin(User, User.id == PurchaseOrder.created_by_user_id)
        .where(*filters)
        .order_by(PurchaseOrder.created_at.desc()).limit(min(limit, 500)))).all()
    return [{"id": str(order.id), "order_number": order.order_number,
             "supplier_name": supplier_name,
             "branch_id": str(order.branch_id), "status": order.status,
             "subtotal": str(order.subtotal),
             "invoice_total": str(order.supplier_invoice_total) if order.supplier_invoice_total is not None else None,
             "created_by_user_id": str(order.created_by_user_id) if order.created_by_user_id else None,
             "created_by_name": creator_name,
             "submitted_at": order.submitted_at.isoformat() if order.submitted_at else None,
             "created_at": order.created_at.isoformat() if order.created_at else None,
             "notes": order.notes}
            for order, supplier_name, creator_name in rows]


async def receive_purchase_order(db: AsyncSession, tenant_id: uuid.UUID, order_id: uuid.UUID,
                                 payload: dict[str, Any], device_id: str):
    # The order row lock serializes concurrent receipts, so the outstanding
    # quantity check below cannot be defeated by two simultaneous requests.
    order = await db.scalar(select(PurchaseOrder).where(
        PurchaseOrder.id == order_id, PurchaseOrder.tenant_id == tenant_id).with_for_update())
    if not order or order.status not in {"approved", "partially_received"}:
        raise ValueError("purchase order is not available for receiving")
    supplier = await db.scalar(select(Supplier).where(
        Supplier.id == order.supplier_id, Supplier.tenant_id == tenant_id))
    lines = (await db.scalars(select(PurchaseOrderLine).where(
        PurchaseOrderLine.purchase_order_id == order.id))).all()
    by_id = {str(line.id): line for line in lines}
    received_total = Decimal(0)
    # Batch numbers are system-assigned: every receipt line without one gets a
    # GRN- number so PO stock never lands unbatched. Supplied numbers (offline
    # payloads / API clients) are honoured.
    generated_batches = iter(await _allocate_batch_numbers(
        db, tenant_id, order.branch_id, "GRN",
        sum(1 for raw in payload.get("lines", [])
            if not (raw.get("batch_number") and str(raw["batch_number"]).strip()))))
    for raw in payload.get("lines", []):
        line = by_id.get(str(raw["line_id"]))
        quantity = Decimal(str(raw["quantity"]))
        if not line or quantity <= 0 or line.received_quantity + quantity > line.ordered_quantity:
            raise ValueError("received quantity exceeds outstanding purchase order quantity")
        if raw.get("expiry_date"):
            received_expiry = raw["expiry_date"]
            received_expiry = received_expiry if isinstance(received_expiry, date) else date.fromisoformat(str(received_expiry))
            if received_expiry < business_today():
                raise ValueError("cannot receive already-expired stock")
        batch_number = (str(raw["batch_number"]).strip()
                        if raw.get("batch_number") and str(raw["batch_number"]).strip()
                        else next(generated_batches))
        await adjust_stock(db, tenant_id, {
            "branch_id": str(order.branch_id), "product_id": str(line.product_id),
            "quantity": str(quantity), "movement_type": "purchase_receive",
            "batch_number": batch_number, "expiry_date": raw.get("expiry_date"),
            "unit_cost": str(line.unit_cost), "reason": order.order_number,
        }, device_id, "purchase_order", order.id)
        product = await db.scalar(select(Product).where(
            Product.id == line.product_id, Product.tenant_id == tenant_id))
        if product:
            old_selling_price, old_cost_price = product.selling_price, product.cost_price
            product.cost_price = line.unit_cost
            # Draft PO pricing remains pending; it becomes the active POS price
            # only once this stock receipt is posted.
            if line.selling_price is not None:
                product.selling_price = line.selling_price
            if line.pricing_method:
                product.pricing_method = line.pricing_method
            # A direct price supersedes a prior markup rule.  Leaving the old
            # value in place would make the product appear markup-priced even
            # though its active selling price was entered manually.
            if line.pricing_method == "manual":
                product.markup_value = None
            elif line.markup_value is not None:
                product.markup_value = line.markup_value
            # An imported catalogue record does not become sellable merely by
            # appearing on a draft PO. Receipt confirms stock and promotes it
            # to POS availability.
            product.pos_enabled = True
            if product.selling_price != old_selling_price or product.cost_price != old_cost_price:
                db.add(ProductPriceHistory(
                    tenant_id=tenant_id, product_id=product.id,
                    selling_price=product.selling_price, cost_price=product.cost_price,
                    reason=f"PO receipt {order.order_number}", source_type="purchase_receipt",
                    changed_by_user_id=None,
                ))
        line.received_quantity += quantity
        # Quantize per line so the journal and payable carry exact 2-dp values
        # in every dialect instead of relying on database column rounding.
        received_total += money(quantity * line.unit_cost)
    if received_total <= 0:
        raise ValueError("a receipt requires at least one positive line")
    order.status = "received" if all(line.received_quantity >= line.ordered_quantity
                                      for line in lines) else "partially_received"
    if order.status == "received":
        # A completed supplier invoice is a financial and stock record. It is
        # deliberately immutable after this point; corrections need a future
        # reversal workflow rather than editing historical movements.
        order.locked_at = business_now()
    inventory = await account(db, tenant_id, "1200", "Inventory asset", "asset")
    payable = await account(db, tenant_id, "2000", "Accounts payable", "liability")
    journal = JournalEntry(tenant_id=tenant_id, reference_type="purchase_receive",
                           reference_id=order.id,
                           description=f"Receipt for {order.order_number}")
    db.add(journal)
    await db.flush()
    db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                       debit=received_total, credit=0))
    db.add(JournalLine(journal_entry_id=journal.id, account_id=payable.id,
                       debit=0, credit=received_total))
    receipt_reference = f"{order.supplier_invoice_number or order.order_number}-RCPT-{journal.id.hex[:8].upper()}"
    due_date = business_today()
    if supplier and supplier.payment_terms_days:
        from datetime import timedelta
        due_date = due_date + timedelta(days=int(supplier.payment_terms_days))
    db.add(Payable(
        tenant_id=tenant_id, supplier_id=order.supplier_id, branch_id=order.branch_id,
        reference=receipt_reference, description=f"Received stock for {order.order_number}",
        amount=received_total, paid_amount=0, status="open", due_date=due_date,
        source_type="purchase_receive",
        source_id=order.id, source_journal_entry_id=journal.id,
    ))
    await audit(db, tenant_id, "purchase_order.received", "purchase_order", str(order.id), {
        "order_number": order.order_number, "received_total": str(received_total),
        "status": order.status,
    }, device_id)
    if order.status == "received":
        await audit(db, tenant_id, "purchase_order.locked", "purchase_order", str(order.id), {
            "order_number": order.order_number,
            "reason": "fully_received",
            "locked_at": order.locked_at.isoformat(),
        }, device_id)
    return {"purchase_order_id": str(order.id), "status": order.status,
            "received_total": str(received_total)}


async def reorder_suggestions(db: AsyncSession, tenant_id: uuid.UUID,
                              branch_id: uuid.UUID) -> list[dict[str, Any]]:
    """Products at or below their reorder level, with an order-up-to quantity.

    The suggested quantity tops the stock back up to ``reorder_max`` when one
    is configured, otherwise to twice the reorder level — the conventional
    order-up-to heuristic. Products without a reorder level are untracked and
    never suggested. Each row carries the last supplier the product was
    purchased from, so a buyer can raise the draft PO without research.
    """
    products = (await db.scalars(select(Product).where(
        Product.tenant_id == tenant_id, Product.active.is_(True),
        Product.reorder_level > 0).order_by(Product.name))).all()
    if not products:
        return []
    balances = {balance.product_id: Decimal(balance.quantity) for balance in
                (await db.scalars(select(StockBalance).where(
                    StockBalance.tenant_id == tenant_id,
                    StockBalance.branch_id == branch_id))).all()}
    supplier_rows = (await db.execute(
        select(PurchaseOrderLine.product_id, PurchaseOrder.supplier_id, Supplier.name,
               PurchaseOrder.created_at)
        .join(PurchaseOrder, PurchaseOrder.id == PurchaseOrderLine.purchase_order_id)
        .join(Supplier, Supplier.id == PurchaseOrder.supplier_id)
        .where(PurchaseOrder.tenant_id == tenant_id,
               PurchaseOrder.status.notin_(["cancelled"]))
        .order_by(PurchaseOrder.created_at.desc()))).all()
    last_supplier: dict[uuid.UUID, tuple[uuid.UUID, str]] = {}
    for product_id, supplier_id, supplier_name, _created in supplier_rows:
        if product_id not in last_supplier:
            last_supplier[product_id] = (supplier_id, supplier_name)
    suggestions = []
    for product in products:
        on_hand = balances.get(product.id, Decimal(0))
        if on_hand > Decimal(product.reorder_level):
            continue
        target = Decimal(product.reorder_max) if product.reorder_max is not None \
            else Decimal(product.reorder_level) * 2
        suggested = max(target - on_hand, Decimal(1))
        supplier_id, supplier_name = last_supplier.get(product.id, (None, None))
        suggestions.append({
            "product_id": str(product.id), "sku": product.sku, "name": product.name,
            "unit": product.unit, "on_hand": str(on_hand),
            "reorder_level": product.reorder_level,
            "reorder_max": product.reorder_max,
            "target": str(target), "suggested_quantity": str(suggested),
            "unit_cost": str(product.cost_price),
            "supplier_id": str(supplier_id) if supplier_id else None,
            "supplier_name": supplier_name,
        })
    return suggestions


async def draft_purchase_order_from_suggestions(db: AsyncSession, tenant_id: uuid.UUID,
                                                 payload: dict[str, Any],
                                                 device_id: str) -> dict[str, Any]:
    """Raise a draft PO straight from accepted reorder suggestions."""
    items = payload.get("items") or []
    if not items:
        raise ValueError("select at least one suggested product")
    payload = {
        "branch_id": payload["branch_id"], "supplier_id": payload["supplier_id"],
        "lines": [{"product_id": item["product_id"],
                   "quantity": item["quantity"],
                   "unit_cost": item.get("unit_cost") or 0} for item in items],
        "notes": payload.get("notes") or "Raised from reorder suggestions",
    }
    return await create_purchase_order(db, tenant_id, payload, device_id)


async def create_supplier_return(db: AsyncSession, tenant_id: uuid.UUID,
                                 payload: dict[str, Any], user_id: uuid.UUID,
                                 device_id: str) -> dict[str, Any]:
    """Return goods to a supplier: stock leaves at cost, money follows.

    ``credit_note`` reduces what the company owes that supplier (the debit
    note), ``cash`` records money the supplier owes back. Stock allocation is
    FEFO with expired stock allowed — returning expired goods is the point.
    """
    branch_id = uuid.UUID(str(payload["branch_id"]))
    supplier_id = uuid.UUID(str(payload["supplier_id"]))
    refund_method = payload.get("refund_method") or "credit_note"
    if refund_method not in {"credit_note", "cash"}:
        raise ValueError("refund method must be credit_note or cash")
    reason = (payload.get("reason") or "").strip()
    if not reason:
        raise ValueError("a supplier return requires a reason")
    lines = payload.get("lines") or []
    if not lines:
        raise ValueError("a supplier return requires at least one line")
    branch = await db.scalar(select(Branch).where(
        Branch.id == branch_id, Branch.tenant_id == tenant_id))
    supplier = await db.scalar(select(Supplier).where(
        Supplier.id == supplier_id, Supplier.tenant_id == tenant_id))
    if not branch or not branch.active or not supplier:
        raise ValueError("branch or supplier is not available in this company")

    total = Decimal(0)
    prepared = []
    for raw in lines:
        product_id = uuid.UUID(str(raw["product_id"]))
        quantity = Decimal(str(raw["quantity"]))
        if quantity <= 0:
            raise ValueError("return quantities must be positive")
        product = await db.scalar(select(Product).where(
            Product.id == product_id, Product.tenant_id == tenant_id))
        if not product:
            raise ValueError("product is not available in this company")
        unit_cost = money(raw.get("unit_cost") if raw.get("unit_cost") is not None
                          else product.cost_price)
        allocations = await allocate_stock_batches(
            db, tenant_id, branch_id, product_id, quantity, product,
            include_expired=True)
        line_total = money(unit_cost * quantity)
        total += line_total
        prepared.append((product_id, quantity, unit_cost, line_total, allocations))
    total = money(total)

    from app.models.purchasing import SupplierReturn, SupplierReturnLine
    return_id = uuid.UUID(str(payload["supplier_return_id"])) if payload.get("supplier_return_id") else uuid.uuid4()
    return_number = payload.get("return_number") or f"SR-{business_now():%Y%m%d}-{return_id.hex[:8].upper()}"
    supplier_return = SupplierReturn(
        id=return_id, tenant_id=tenant_id, branch_id=branch_id, supplier_id=supplier_id,
        return_number=return_number, refund_method=refund_method, reason=reason,
        total=total, status="posted")
    try:
        async with db.begin_nested():
            db.add(supplier_return)
            await db.flush()
    except IntegrityError:
        if payload.get("supplier_return_id"):
            existing = await db.get(SupplierReturn, return_id)
            if existing:
                return {"supplier_return_id": str(existing.id),
                        "return_number": existing.return_number,
                        "total": str(existing.total), "duplicate": True}
        raise
    for product_id, quantity, unit_cost, line_total, allocations in prepared:
        line = SupplierReturnLine(supplier_return_id=supplier_return.id, product_id=product_id,
                                  quantity=quantity, unit_cost=unit_cost, line_total=line_total)
        db.add(line)
        await db.flush()
        for allocation in allocations:
            await adjust_stock(db, tenant_id, {
                "branch_id": str(branch_id), "product_id": str(product_id),
                "quantity": str(-allocation["quantity"]),
                "batch_number": allocation["batch_number"],
                "unit_cost": str(allocation["unit_cost"]),
                "movement_type": "supplier_return", "reason": return_number,
            }, device_id, "supplier_return_line", line.id)

    inventory = await account(db, tenant_id, "1200", "Inventory", "asset")
    accounts_payable = await account(db, tenant_id, "2000", "Accounts payable", "liability")
    journal = JournalEntry(tenant_id=tenant_id, reference_type="supplier_return",
                           reference_id=supplier_return.id,
                           description=f"Supplier return {return_number} ({supplier.name})")
    db.add(journal)
    await db.flush()
    if refund_method == "credit_note":
        # Reduce what we owe the supplier: apply against their oldest open
        # payables first so supplier balances stay document-accurate.
        remaining = total
        payables = (await db.scalars(select(Payable).where(
            Payable.tenant_id == tenant_id, Payable.supplier_id == supplier_id,
            Payable.status.in_(["open", "partially_paid"])).order_by(
            Payable.created_at).with_for_update())).all()
        for payable in payables:
            if remaining <= 0:
                break
            outstanding = money(Decimal(payable.amount) - Decimal(payable.paid_amount or 0))
            applied = min(outstanding, remaining)
            payable.paid_amount = money(Decimal(payable.paid_amount or 0) + applied)
            if Decimal(payable.paid_amount) >= Decimal(payable.amount):
                payable.status = "paid"
            elif payable.status == "open":
                payable.status = "partially_paid"
            remaining = money(remaining - applied)
        db.add(JournalLine(journal_entry_id=journal.id, account_id=accounts_payable.id,
                           debit=total, credit=0))
    else:
        cash = await account(db, tenant_id, "1100", "Cash at bank", "asset")
        db.add(JournalLine(journal_entry_id=journal.id, account_id=cash.id,
                           debit=total, credit=0))
    db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id,
                       debit=0, credit=total))
    await audit(db, tenant_id, "supplier_return.posted", "supplier_return",
                str(supplier_return.id), {
                    "return_number": return_number, "supplier": supplier.name,
                    "refund_method": refund_method, "total": str(total), "reason": reason,
                }, device_id or str(user_id))
    return {"supplier_return_id": str(supplier_return.id),
            "return_number": return_number, "total": str(total), "status": "posted"}


async def void_supplier_return(db: AsyncSession, tenant_id: uuid.UUID, return_id: uuid.UUID,
                               reason: str, device_id: str) -> dict[str, Any]:
    """Void an erroneous supplier return: stock comes back, money reverses."""
    from app.models.purchasing import SupplierReturn, SupplierReturnLine
    supplier_return = await db.scalar(select(SupplierReturn).where(
        SupplierReturn.id == return_id, SupplierReturn.tenant_id == tenant_id).with_for_update())
    if not supplier_return or supplier_return.status != "posted":
        raise ValueError("supplier return is not available to void")
    lines = (await db.scalars(select(SupplierReturnLine).where(
        SupplierReturnLine.supplier_return_id == supplier_return.id))).all()
    for line in lines:
        # Undo exactly what the posting removed, batch by batch.
        movements = (await db.scalars(select(StockMovement).where(
            StockMovement.reference_type == "supplier_return_line",
            StockMovement.reference_id == line.id))).all()
        outbound = [movement for movement in movements if Decimal(movement.quantity or 0) < 0]
        if outbound:
            for movement in outbound:
                await adjust_stock(db, tenant_id, {
                    "branch_id": str(supplier_return.branch_id),
                    "product_id": str(line.product_id),
                    "quantity": str(-Decimal(movement.quantity)),
                    "batch_number": movement.batch_number,
                    "unit_cost": str(movement.unit_cost or line.unit_cost),
                    "movement_type": "supplier_return_void", "reason": reason,
                }, device_id, "supplier_return_void", supplier_return.id)
        else:
            await adjust_stock(db, tenant_id, {
                "branch_id": str(supplier_return.branch_id), "product_id": str(line.product_id),
                "quantity": str(Decimal(line.quantity)), "batch_number": None,
                "unit_cost": str(line.unit_cost), "movement_type": "supplier_return_void",
                "reason": reason,
            }, device_id, "supplier_return_void", supplier_return.id)

    inventory = await account(db, tenant_id, "1200", "Inventory", "asset")
    accounts_payable = await account(db, tenant_id, "2000", "Accounts payable", "liability")
    settlement_account = (accounts_payable if supplier_return.refund_method == "credit_note"
                          else await account(db, tenant_id, "1100", "Cash at bank", "asset"))
    journal = JournalEntry(tenant_id=tenant_id, reference_type="supplier_return_void",
                           reference_id=supplier_return.id,
                           description=f"Voided supplier return {supplier_return.return_number}: {reason}")
    db.add(journal)
    await db.flush()
    total = Decimal(supplier_return.total)
    db.add(JournalLine(journal_entry_id=journal.id, account_id=inventory.id, debit=total, credit=0))
    db.add(JournalLine(journal_entry_id=journal.id, account_id=settlement_account.id,
                       debit=0, credit=total))
    if supplier_return.refund_method == "credit_note":
        # Give the reversal back to the supplier's open balance: their oldest
        # partially-paid document first, else a fresh payable row.
        payable = (await db.scalars(select(Payable).where(
            Payable.tenant_id == tenant_id, Payable.supplier_id == supplier_return.supplier_id,
            Payable.status == "partially_paid").order_by(Payable.created_at).limit(1))).first()
        if payable:
            payable.paid_amount = money(Decimal(payable.paid_amount or 0) - total)
            if Decimal(payable.paid_amount) <= 0:
                payable.paid_amount = money(0)
                payable.status = "open"
        else:
            db.add(Payable(tenant_id=tenant_id, supplier_id=supplier_return.supplier_id,
                           reference=supplier_return.return_number,
                           description=f"Reversed supplier return {supplier_return.return_number}",
                           amount=total, paid_amount=0, status="open",
                           branch_id=supplier_return.branch_id, due_date=business_today(),
                           source_type="supplier_return_void", source_id=supplier_return.id,
                           source_journal_entry_id=journal.id))
    supplier_return.status = "voided"
    await audit(db, tenant_id, "supplier_return.voided", "supplier_return",
                str(supplier_return.id), {"return_number": supplier_return.return_number,
                                          "total": str(total), "reason": reason}, device_id)
    return {"supplier_return_id": str(supplier_return.id), "status": "voided"}


async def list_supplier_returns(db: AsyncSession, tenant_id: uuid.UUID,
                                limit: int = 100) -> list[dict[str, Any]]:
    """Recent supplier returns with supplier names for the returns register."""
    from app.models.purchasing import SupplierReturn, SupplierReturnLine
    rows = (await db.execute(
        select(SupplierReturn, Supplier.name)
        .join(Supplier, Supplier.id == SupplierReturn.supplier_id)
        .where(SupplierReturn.tenant_id == tenant_id)
        .order_by(SupplierReturn.created_at.desc()).limit(min(limit, 500)))).all()
    return [{"id": str(item.id), "return_number": item.return_number,
             "supplier_name": name, "branch_id": str(item.branch_id),
             "refund_method": item.refund_method, "reason": item.reason,
             "total": str(item.total), "status": item.status,
             "created_at": item.created_at.isoformat() if item.created_at else None}
            for item, name in rows]


# ---------------------------------------------------------------- document parsing
import csv
import io

from app.models.catalog import Product as _Product

_HEADER_ALIASES = {
    "sku": {"sku", "stock code", "stock_code", "code", "item code", "product code", "barcode"},
    "name": {"name", "item", "item name", "product", "product name", "description", "item description"},
    "quantity": {"qty", "quantity", "units", "ordered", "ordered qty", "count"},
    "unit_cost": {"cost", "unit cost", "unit_cost", "unit price", "price", "rate", "buy price", "cost price"},
}
_QTY_RE = {"quantity", "qty", "units", "ordered", "count"}


def _normalise_header(value: str) -> str:
    return str(value or "").strip().lower()


def _match_columns(header: list[str]) -> dict[str, int]:
    """Map sku/name/quantity/unit_cost to column indexes from a header row."""
    mapping: dict[str, int] = {}
    for index, value in enumerate(header):
        normalised = _normalise_header(value)
        if not normalised:
            continue
        for field, aliases in _HEADER_ALIASES.items():
            if field in mapping:
                continue
            if normalised in aliases or any(normalised.startswith(alias) for alias in aliases):
                mapping[field] = index
                break
    return mapping


def _parse_quantity(value) -> Decimal | None:
    if value is None:
        return None
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        number = Decimal(text)
    except Exception:
        return None
    return number if number > 0 else None


def _parse_cost(value) -> Decimal | None:
    if value is None:
        return None
    text = str(value).strip().replace(",", "").replace("₦", "").replace("NGN", "").replace("#", "")
    if not text:
        return None
    try:
        number = Decimal(text)
    except Exception:
        return None
    return number if number >= 0 else None


async def _match_products(db: AsyncSession, tenant_id: uuid.UUID,
                          rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Attach product_id where the SKU, barcode, or name matches the catalogue."""
    candidates = [row for row in rows if not row["product_id"]]
    if not candidates:
        return rows
    codes = {row["sku"].strip().upper() for row in candidates if row.get("sku")}
    names = {row["name"].strip().lower() for row in candidates if row.get("name")}
    products = (await db.scalars(select(_Product).where(
        _Product.tenant_id == tenant_id))).all()
    by_code = {}
    by_name = {}
    for product in products:
        if product.sku:
            by_code[product.sku.strip().upper()] = product
        if product.barcode:
            by_code.setdefault(product.barcode.strip().upper(), product)
        if product.name:
            by_name.setdefault(product.name.strip().lower(), product)
    for row in rows:
        if row["product_id"]:
            continue
        product = by_code.get((row.get("sku") or "").strip().upper()) \
            or by_name.get((row.get("name") or "").strip().lower())
        if product:
            row["product_id"] = str(product.id)
            row["product_name"] = product.name
            if row.get("unit_cost") is None:
                row["unit_cost"] = str(product.cost_price)
    return rows


async def parse_purchase_document(db: AsyncSession, tenant_id: uuid.UUID,
                                  filename: str, content: bytes) -> dict[str, Any]:
    """Extract order lines from an uploaded supplier sheet (xlsx/csv/pdf).

    Everything parsed lands in the editable review grid on the client —
    nothing here creates an order, matches are suggestions the buyer can
    override row by row before submitting.
    """
    lower = (filename or "").lower()
    raw_rows: list[list[str]] = []
    warnings: list[str] = []
    if lower.endswith((".xlsx", ".xlsm")):
        from openpyxl import load_workbook
        try:
            workbook = load_workbook(io.BytesIO(content), read_only=True, data_only=True)
        except Exception:
            raise ValueError("that file could not be read as an .xlsx spreadsheet")
        sheet = workbook.active
        for row in sheet.iter_rows(values_only=True):
            raw_rows.append(["" if value is None else str(value) for value in row])
        workbook.close()
    elif lower.endswith(".csv") or lower.endswith(".txt"):
        text = content.decode("utf-8-sig", errors="replace")
        raw_rows = [row for row in csv.reader(io.StringIO(text))]
    elif lower.endswith(".pdf"):
        from pypdf import PdfReader
        try:
            reader = PdfReader(io.BytesIO(content))
            pages = [page.extract_text() or "" for page in reader.pages]
        except Exception:
            raise ValueError("that file could not be read as a PDF document")
        for page in pages:
            for line in page.splitlines():
                line = line.strip()
                if len(line) < 4:
                    continue
                # "3 Paracetamol 500mg 1,250.00" or "SKU-1 3 Paracetamol 1,250.00"
                match = re.match(
                    r"^(?:([A-Za-z0-9][A-Za-z0-9\-_/]{2,})\s+)?(\d+(?:[.,]\d+)?)\s+(.+?)\s+([\d,]+\.\d{2})$",
                    line)
                if match and not match.group(1).lower() in {"total", "subtotal", "grand", "amount"}:
                    raw_rows.append([match.group(1) or "", match.group(2), match.group(3), match.group(4)])
        if not raw_rows:
            warnings.append("No line items could be recognised in the PDF text; "
                            "type the lines manually or upload the sheet as Excel/CSV.")
    else:
        raise ValueError("upload an .xlsx, .csv, or .pdf supplier sheet")

    if not raw_rows:
        return {"items": [], "warnings": ["The file has no rows."]}

    header = [_normalise_header(value) for value in raw_rows[0]]
    columns = _match_columns(header)
    data_rows = raw_rows[1:] if columns else raw_rows
    if not columns:
        # Positional fallback: code/name, quantity, price.
        if raw_rows and len(raw_rows[0]) >= 3 and _parse_quantity(raw_rows[0][1]) is None \
                and _parse_quantity(raw_rows[0][1]) is None:
            warnings.append("No header row was recognised; using column order (item, qty, price).")
        columns = {"sku": 0, "quantity": 1, "unit_cost": 2}
        if raw_rows and all(len(row) < 3 for row in raw_rows[:5]):
            columns = {"name": 0, "quantity": 1}
            warnings.append("Only two columns were found; the file needs item, quantity, and price columns.")

    items: list[dict[str, Any]] = []
    skipped = 0
    for row in data_rows[:500]:
        if not any(str(cell or "").strip() for cell in row):
            continue
        name = str(row[columns["name"]]).strip() if columns.get("name") is not None and columns["name"] < len(row) \
            else (str(row[columns["sku"]]).strip() if columns.get("sku") is not None and columns["sku"] < len(row) else "")
        sku = str(row[columns["sku"]]).strip() if columns.get("sku") is not None and columns["sku"] < len(row) else ""
        quantity = _parse_quantity(row[columns["quantity"]]) if columns.get("quantity") is not None and columns["quantity"] < len(row) else None
        unit_cost = _parse_cost(row[columns["unit_cost"]]) if columns.get("unit_cost") is not None and columns["unit_cost"] < len(row) else None
        if not name and not sku:
            skipped += 1
            continue
        if quantity is None:
            skipped += 1
            continue
        items.append({"sku": sku, "name": name or sku, "quantity": str(quantity),
                      "unit_cost": str(unit_cost) if unit_cost is not None else None,
                      "product_id": None, "product_name": None, "matched": False})
    if skipped:
        warnings.append(f"{skipped} row(s) skipped: no item name or a missing/zero quantity.")
    items = await _match_products(db, tenant_id, items)
    for item in items:
        item["matched"] = bool(item["product_id"])
    return {"items": items[:500], "warnings": warnings}



