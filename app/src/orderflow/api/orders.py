"""Order checkout, history, settlement, and batch refund endpoints."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, date, datetime, timedelta

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from orderflow.cache import get_cached_price, set_cached_price
from orderflow.db import get_session, get_session_factory
from orderflow.models import LedgerEntry, Order, OrderItem, OutboxEvent, Product, WebhookDelivery
from orderflow.mq import BILLING_ROUTING_KEY, WEBHOOK_ROUTING_KEY, flush_outbox_events

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/orders", tags=["orders"])


class CheckoutItemRequest(BaseModel):
    sku: str = Field(..., min_length=1, max_length=64)
    quantity: int = Field(..., gt=0)


class CheckoutRequest(BaseModel):
    customer_id: str = Field(..., min_length=1, max_length=64)
    items: list[CheckoutItemRequest] = Field(..., min_length=1)
    idempotency_key: str | None = Field(default=None, max_length=128)
    webhook_url: str | None = Field(default=None, max_length=512)


class OrderItemResponse(BaseModel):
    id: int
    product_id: int
    sku: str
    quantity: int
    unit_price_cents: int


class OrderResponse(BaseModel):
    id: uuid.UUID
    customer_id: str
    status: str
    total_cents: int
    created_at: datetime
    items: list[OrderItemResponse]


class BatchRefundRequest(BaseModel):
    order_ids: list[uuid.UUID] = Field(..., min_length=1)


class BatchRefundResponse(BaseModel):
    refunded_order_ids: list[uuid.UUID]
    skipped_order_ids: list[uuid.UUID]


class SettlementResponse(BaseModel):
    date: str
    charge_cents: int
    refund_cents: int
    net_cents: int
    entry_count: int


def _serialize_order(order: Order) -> OrderResponse:
    return OrderResponse(
        id=order.id,
        customer_id=order.customer_id,
        status=order.status,
        total_cents=order.total_cents,
        created_at=order.created_at,
        items=[
            OrderItemResponse(
                id=item.id,
                product_id=item.product_id,
                sku=item.sku,
                quantity=item.quantity,
                unit_price_cents=item.unit_price_cents,
            )
            for item in order.items
        ],
    )


async def _resolve_sku_price(product: Product) -> int:
    cached = await get_cached_price(product.sku)
    if cached is not None:
        return cached
    await set_cached_price(product.sku, product.price_cents)
    return product.price_cents


@router.post("/checkout", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def checkout(
    req: CheckoutRequest,
    session: AsyncSession = Depends(get_session),
) -> OrderResponse:
    if req.idempotency_key:
        existing_res = await session.execute(
            select(Order)
            .options(selectinload(Order.items))
            .where(Order.idempotency_key == req.idempotency_key)
        )
        existing_order = existing_res.scalar_one_or_none()
        if existing_order is not None:
            return _serialize_order(existing_order)

    # Aggregate requested quantities per SKU
    qty_by_sku: dict[str, int] = {}
    for item in req.items:
        qty_by_sku[item.sku] = qty_by_sku.get(item.sku, 0) + item.quantity

    requested_skus = sorted(qty_by_sku.keys())

    # Acquire row-level locks in deterministic ascending product.id order
    prod_res = await session.execute(
        select(Product)
        .where(Product.sku.in_(requested_skus))
        .order_by(Product.id.asc())
        .with_for_update()
    )
    products = list(prod_res.scalars().all())
    products_by_sku = {p.sku: p for p in products}

    missing = [sku for sku in requested_skus if sku not in products_by_sku]
    if missing:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Unknown SKU(s): {', '.join(missing)}",
        )

    total_cents = 0
    order_items_data: list[tuple[Product, int, int]] = []
    for product in products:
        qty = qty_by_sku[product.sku]
        if product.inventory < qty:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Insufficient inventory for SKU {product.sku}",
            )
        unit_price = await _resolve_sku_price(product)
        product.inventory -= qty
        product.updated_at = datetime.now(UTC)
        total_cents += unit_price * qty
        order_items_data.append((product, qty, unit_price))

    now = datetime.now(UTC)
    order = Order(
        id=uuid.uuid4(),
        idempotency_key=req.idempotency_key,
        customer_id=req.customer_id,
        status="PAID",
        total_cents=total_cents,
        created_at=now,
        updated_at=now,
    )
    session.add(order)
    await session.flush()

    created_items: list[OrderItem] = []
    for product, qty, unit_price in order_items_data:
        oi = OrderItem(
            order_id=order.id,
            product_id=product.id,
            sku=product.sku,
            quantity=qty,
            unit_price_cents=unit_price,
        )
        session.add(oi)
        created_items.append(oi)

    billing_payload = {
        "event_id": f"charge-{order.id}",
        "order_id": str(order.id),
        "customer_id": order.customer_id,
        "total_cents": order.total_cents,
        "created_at": now.isoformat(),
    }
    session.add(
        OutboxEvent(
            aggregate_id=str(order.id),
            routing_key=BILLING_ROUTING_KEY,
            payload=billing_payload,
            published=False,
        )
    )

    if req.webhook_url:
        delivery = WebhookDelivery(
            order_id=order.id,
            target_url=req.webhook_url,
            status="PENDING",
            created_at=now,
            updated_at=now,
        )
        session.add(delivery)
        await session.flush()
        session.add(
            OutboxEvent(
                aggregate_id=str(order.id),
                routing_key=WEBHOOK_ROUTING_KEY,
                payload={
                    "delivery_id": delivery.id,
                    "order_id": str(order.id),
                    "target_url": req.webhook_url,
                    "event": "order.paid",
                    "total_cents": order.total_cents,
                },
                published=False,
            )
        )

    await session.commit()

    # Best-effort immediate outbox relay; background worker retries on transient broker failure
    try:
        await flush_outbox_events(get_session_factory())
    except Exception as exc:
        logger.warning("Immediate outbox flush deferred: %s", exc)

    refreshed = await session.execute(
        select(Order).options(selectinload(Order.items)).where(Order.id == order.id)
    )
    return _serialize_order(refreshed.scalar_one())


@router.get("", response_model=list[OrderResponse])
async def list_orders(
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
) -> list[OrderResponse]:
    result = await session.execute(
        select(Order)
        .options(selectinload(Order.items))
        .order_by(Order.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    orders = list(result.scalars().all())
    return [_serialize_order(o) for o in orders]


@router.get("/settlement", response_model=SettlementResponse)
async def get_daily_settlement(
    settlement_date: date = Query(..., alias="date"),
    session: AsyncSession = Depends(get_session),
) -> SettlementResponse:
    """Compute daily settlement strictly on UTC day boundaries."""
    start_utc = datetime(
        settlement_date.year,
        settlement_date.month,
        settlement_date.day,
        tzinfo=UTC,
    )
    end_utc = start_utc + timedelta(days=1)

    result = await session.execute(
        select(
            LedgerEntry.entry_type,
            func.coalesce(func.sum(LedgerEntry.amount_cents), 0),
            func.count(LedgerEntry.id),
        )
        .where(
            LedgerEntry.created_at >= start_utc,
            LedgerEntry.created_at < end_utc,
        )
        .group_by(LedgerEntry.entry_type)
    )

    charge_cents = 0
    refund_cents = 0
    entry_count = 0
    for entry_type, total_amt, cnt in result.all():
        entry_count += int(cnt)
        if entry_type == "CHARGE":
            charge_cents += int(total_amt)
        elif entry_type == "REFUND":
            refund_cents += int(total_amt)

    return SettlementResponse(
        date=settlement_date.isoformat(),
        charge_cents=charge_cents,
        refund_cents=refund_cents,
        net_cents=charge_cents + refund_cents,
        entry_count=entry_count,
    )


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: uuid.UUID,
    session: AsyncSession = Depends(get_session),
) -> OrderResponse:
    result = await session.execute(
        select(Order).options(selectinload(Order.items)).where(Order.id == order_id)
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")
    return _serialize_order(order)


@router.post("/batch-refund", response_model=BatchRefundResponse)
async def batch_refund(
    req: BatchRefundRequest,
    session: AsyncSession = Depends(get_session),
) -> BatchRefundResponse:
    """Refund a batch of orders while acquiring product locks in ascending ID order."""
    unique_order_ids = sorted(set(req.order_ids))

    # First discover which products are referenced by these orders
    item_res = await session.execute(
        select(OrderItem.product_id).where(OrderItem.order_id.in_(unique_order_ids)).distinct()
    )
    product_ids = sorted({int(pid) for pid in item_res.scalars().all()})

    # Lock products in ascending ID order FIRST (matches checkout lock ordering)
    products_by_id: dict[int, Product] = {}
    if product_ids:
        prod_res = await session.execute(
            select(Product)
            .where(Product.id.in_(product_ids))
            .order_by(Product.id.asc())
            .with_for_update()
        )
        products_by_id = {p.id: p for p in prod_res.scalars().all()}

    # Lock target orders in deterministic ascending order
    ord_res = await session.execute(
        select(Order)
        .options(selectinload(Order.items))
        .where(Order.id.in_(unique_order_ids))
        .order_by(Order.id.asc())
        .with_for_update()
    )
    orders = list(ord_res.scalars().all())
    orders_by_id = {o.id: o for o in orders}

    refunded: list[uuid.UUID] = []
    skipped: list[uuid.UUID] = []
    now = datetime.now(UTC)

    for oid in unique_order_ids:
        order = orders_by_id.get(oid)
        if order is None or order.status not in ("PAID", "COMPLETED"):
            skipped.append(oid)
            continue

        for item in order.items:
            product = products_by_id.get(item.product_id)
            if product is not None:
                product.inventory += item.quantity
                product.updated_at = now

        order.status = "REFUNDED"
        order.updated_at = now

        # Check if refund ledger entry already exists
        existing_refund = await session.execute(
            select(LedgerEntry.id).where(
                LedgerEntry.order_id == order.id,
                LedgerEntry.entry_type == "REFUND",
            )
        )
        if existing_refund.scalar_one_or_none() is None:
            session.add(
                LedgerEntry(
                    order_id=order.id,
                    entry_type="REFUND",
                    amount_cents=-order.total_cents,
                    event_id=f"refund-{order.id}",
                    created_at=now,
                )
            )
        refunded.append(oid)

    await session.commit()
    return BatchRefundResponse(refunded_order_ids=refunded, skipped_order_ids=skipped)
