"""Admin endpoints for SKU pricing, inventory, and warehouse stock."""

from __future__ import annotations

from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.cache import invalidate_cached_price
from orderflow.db import get_session
from orderflow.models import Product, WarehouseSku

router = APIRouter(prefix="/admin", tags=["admin"])


class UpdatePriceRequest(BaseModel):
    price_cents: int = Field(..., gt=0)


class UpdateInventoryRequest(BaseModel):
    inventory: int = Field(..., ge=0)


class ProductResponse(BaseModel):
    id: int
    sku: str
    name: str
    price_cents: int
    inventory: int


class WarehouseStockRequest(BaseModel):
    warehouse_id: str = Field(..., min_length=1, max_length=64)
    sku: str = Field(..., min_length=1, max_length=64)
    stock_qty: int = Field(..., ge=0)


class WarehouseStockResponse(BaseModel):
    id: int
    warehouse_id: str
    sku: str
    stock_qty: int


@router.put("/products/{sku}/price", response_model=ProductResponse)
async def update_product_price(
    sku: str,
    req: UpdatePriceRequest,
    session: AsyncSession = Depends(get_session),
) -> ProductResponse:
    res = await session.execute(select(Product).where(Product.sku == sku))
    product = res.scalar_one_or_none()
    if product is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Product not found")

    product.price_cents = req.price_cents
    product.updated_at = datetime.now(UTC)
    await session.commit()

    await invalidate_cached_price(sku)

    return ProductResponse(
        id=product.id,
        sku=product.sku,
        name=product.name,
        price_cents=product.price_cents,
        inventory=product.inventory,
    )


@router.put("/products/{sku}/inventory", response_model=ProductResponse)
async def update_product_inventory(
    sku: str,
    req: UpdateInventoryRequest,
    session: AsyncSession = Depends(get_session),
) -> ProductResponse:
    res = await session.execute(select(Product).where(Product.sku == sku))
    product = res.scalar_one_or_none()
    if product is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Product not found")

    product.inventory = req.inventory
    product.updated_at = datetime.now(UTC)
    await session.commit()

    return ProductResponse(
        id=product.id,
        sku=product.sku,
        name=product.name,
        price_cents=product.price_cents,
        inventory=product.inventory,
    )


@router.post("/warehouse-stock", response_model=WarehouseStockResponse)
async def upsert_warehouse_stock(
    req: WarehouseStockRequest,
    session: AsyncSession = Depends(get_session),
) -> WarehouseStockResponse:
    now = datetime.now(UTC)
    stmt = (
        pg_insert(WarehouseSku)
        .values(
            warehouse_id=req.warehouse_id,
            sku=req.sku,
            stock_qty=req.stock_qty,
            updated_at=now,
        )
        .on_conflict_do_update(
            constraint="uq_warehouse_sku",
            set_={"stock_qty": req.stock_qty, "updated_at": now},
        )
        .returning(WarehouseSku)
    )
    res = await session.execute(stmt)
    row = res.scalar_one()
    await session.commit()

    return WarehouseStockResponse(
        id=row.id,
        warehouse_id=row.warehouse_id,
        sku=row.sku,
        stock_qty=row.stock_qty,
    )
