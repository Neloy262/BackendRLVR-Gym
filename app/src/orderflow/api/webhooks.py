"""HMAC-SHA256 signed payment webhook receiver."""

from __future__ import annotations

import hashlib
import hmac
import json
import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.config import get_settings
from orderflow.db import get_session
from orderflow.models import Order

router = APIRouter(prefix="/webhooks", tags=["webhooks"])


def compute_hmac_signature(secret: str, raw_body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_hmac_signature(secret: str, raw_body: bytes, provided_signature: str | None) -> bool:
    if not provided_signature or not provided_signature.startswith("sha256="):
        return False
    expected = compute_hmac_signature(secret, raw_body)
    return hmac.compare_digest(expected, provided_signature)


@router.post("/payment")
async def receive_payment_webhook(
    request: Request,
    x_signature_256: str | None = Header(default=None, alias="X-Signature-256"),
    session: AsyncSession = Depends(get_session),
) -> dict:
    raw_body = await request.body()
    settings = get_settings()

    if not verify_hmac_signature(settings.webhook_secret, raw_body, x_signature_256):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing webhook signature",
        )

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid JSON payload",
        ) from exc

    order_id_raw = payload.get("order_id")
    event_id = payload.get("event_id", "")
    new_status = payload.get("status")

    updated = False
    if order_id_raw:
        try:
            order_uuid = uuid.UUID(str(order_id_raw))
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid order_id UUID",
            ) from exc

        res = await session.execute(select(Order).where(Order.id == order_uuid))
        order = res.scalar_one_or_none()
        if order is not None:
            if new_status in ("PAID", "COMPLETED", "FAILED"):
                order.status = new_status
            order.updated_at = datetime.now(UTC)
            await session.commit()
            updated = True

    return {"received": True, "event_id": event_id, "order_updated": updated}
