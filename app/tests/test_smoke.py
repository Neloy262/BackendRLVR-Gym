"""Public smoke tests for OrderFlow API, DB, cache, and webhook helpers."""

from __future__ import annotations

import json
import os
import uuid

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text

from orderflow.api.main import create_app
from orderflow.api.webhooks import compute_hmac_signature
from orderflow.cache import close_redis, get_redis
from orderflow.config import get_settings
from orderflow.db import dispose_engine, get_session_factory


@pytest_asyncio.fixture
async def api_client():
    app = create_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client
    await close_redis()
    await dispose_engine()


@pytest.mark.asyncio
async def test_health_endpoint(api_client: httpx.AsyncClient) -> None:
    resp = await api_client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["db"] is True
    assert body["redis"] is True


@pytest.mark.asyncio
async def test_checkout_and_get_order_smoke(api_client: httpx.AsyncClient) -> None:
    sku = f"SMOKE-{uuid.uuid4().hex[:8]}"
    factory = get_session_factory()
    async with factory() as session:
        await session.execute(
            text(
                "INSERT INTO products (sku, name, price_cents, inventory) "
                "VALUES (:sku, 'Smoke Widget', 1500, 10)"
            ),
            {"sku": sku},
        )
        await session.commit()

    resp = await api_client.post(
        "/orders/checkout",
        json={
            "customer_id": "cust-smoke",
            "items": [{"sku": sku, "quantity": 2}],
        },
    )
    assert resp.status_code == 201
    order = resp.json()
    assert order["total_cents"] == 3000
    assert order["status"] == "PAID"
    assert len(order["items"]) == 1

    get_resp = await api_client.get(f"/orders/{order['id']}")
    assert get_resp.status_code == 200
    assert get_resp.json()["id"] == order["id"]

    # Cleanup test rows and Redis key
    await get_redis().delete(f"price:{sku}")
    async with factory() as session:
        await session.execute(
            text("DELETE FROM ledger_entries WHERE order_id = :oid"),
            {"oid": order["id"]},
        )
        await session.execute(
            text("DELETE FROM outbox_events WHERE aggregate_id = :oid"),
            {"oid": order["id"]},
        )
        await session.execute(text("DELETE FROM orders WHERE id = :oid"), {"oid": order["id"]})
        await session.execute(text("DELETE FROM products WHERE sku = :sku"), {"sku": sku})
        await session.commit()


@pytest.mark.asyncio
async def test_webhook_hmac_smoke(api_client: httpx.AsyncClient) -> None:
    payload = {"event_id": f"evt-{uuid.uuid4().hex[:6]}", "status": "PAID"}
    raw = json.dumps(payload).encode("utf-8")
    sig = compute_hmac_signature(get_settings().webhook_secret, raw)

    ok_resp = await api_client.post(
        "/webhooks/payment",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature-256": sig},
    )
    assert ok_resp.status_code == 200
    assert ok_resp.json()["received"] is True

    bad_resp = await api_client.post(
        "/webhooks/payment",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature-256": "sha256=deadbeef"},
    )
    assert bad_resp.status_code == 401


def test_environment_configured() -> None:
    settings = get_settings()
    assert "postgresql" in settings.database_url
    assert os.environ.get("RLVR_ROLE", "agent") in ("agent", "verifier", "host")
