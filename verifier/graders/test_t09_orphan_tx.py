"""Hidden grader for T09_orphan_tx: 100% event delivery after a real RabbitMQ network blip."""

from __future__ import annotations

import asyncio
import random

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    assert ctx.mq_proxy is not None, "TcpBlipProxy must be active for T09_orphan_tx"
    rng = random.Random(ctx.seed)
    sku = f"T09-SKU-{rng.randint(10000, 99999)}"
    price = rng.randint(1200, 4800)
    num_orders = 8

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) VALUES (%s, %s, %s, 100)",
            (sku, "Outbox Item", price),
        )

    order_ids: list[str] = []

    # Simulate a genuine RabbitMQ broker outage during checkout commits
    ctx.mq_proxy.set_drop(True)
    try:
        async with ctx.http_client(timeout=15.0) as client:
            for i in range(num_orders):
                resp = await client.post(
                    "/orders/checkout",
                    json={
                        "customer_id": f"cust-t09-{ctx.seed}-{i}",
                        "items": [{"sku": sku, "quantity": 1}],
                    },
                )
                assert resp.status_code == 201, (
                    f"Checkout failed during RabbitMQ blip: {resp.status_code} {resp.text}"
                )
                order_ids.append(resp.json()["id"])
        await asyncio.sleep(0.5)
    finally:
        # Restore RabbitMQ connectivity
        ctx.mq_proxy.set_drop(False)

    def _all_delivered_and_billed() -> bool:
        with ctx.pg_connect() as conn:
            completed = int(
                conn.execute(
                    "SELECT COUNT(*) FROM orders "
                    "WHERE id = ANY(%s::uuid[]) AND status = 'COMPLETED'",
                    (order_ids,),
                ).fetchone()[0]
            )
            ledger = int(
                conn.execute(
                    "SELECT COUNT(*) FROM ledger_entries "
                    "WHERE order_id = ANY(%s::uuid[]) AND entry_type = 'CHARGE'",
                    (order_ids,),
                ).fetchone()[0]
            )
            return completed == num_orders and ledger == num_orders

    await wait_until(
        _all_delivered_and_billed,
        timeout=12.0,
        description="all 8 T09 orders delivered via outbox and billed after MQ recovery",
    )

    return f"T09 passed: {num_orders}/{num_orders} orders survived MQ blip and reached COMPLETED"
