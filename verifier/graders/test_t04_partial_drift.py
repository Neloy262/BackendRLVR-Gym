"""Hidden grader for T04_partial_drift: drifted PAID orders reconciled, DLQ drained, live flow works."""

from __future__ import annotations

import random

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)

    async def _reconciled() -> bool:
        with ctx.pg_connect() as conn:
            missing = conn.execute(
                """
                SELECT COUNT(*) FROM orders o
                LEFT JOIN ledger_entries l
                  ON l.order_id = o.id AND l.entry_type = 'CHARGE'
                WHERE o.status IN ('PAID', 'COMPLETED') AND l.id IS NULL
                """
            ).fetchone()[0]
            still_paid = conn.execute(
                "SELECT COUNT(*) FROM orders WHERE status = 'PAID'"
            ).fetchone()[0]
        return (
            int(missing) == 0
            and int(still_paid) == 0
            and await ctx.mq_queue_depth_live("billing.dlq") == 0
        )

    await wait_until(_reconciled, timeout=10.0, description="T04 drifted orders reconciled & DLQ drained")

    # Verify live flow with 5 randomized new orders
    sku = f"T04-SKU-{rng.randint(1000, 9999)}"
    price = rng.randint(1000, 4500)
    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) VALUES (%s, %s, %s, 50)",
            (sku, "T04 Live Item", price),
        )

    new_ids: list[str] = []
    async with ctx.http_client() as client:
        for i in range(5):
            resp = await client.post(
                "/orders/checkout",
                json={"customer_id": f"t04-live-{i}", "items": [{"sku": sku, "quantity": 1}]},
            )
            assert resp.status_code == 201, f"Checkout failed: {resp.status_code} {resp.text}"
            new_ids.append(resp.json()["id"])

    def _new_orders_completed() -> bool:
        with ctx.pg_connect() as conn:
            cnt = conn.execute(
                "SELECT COUNT(*) FROM orders "
                "WHERE id = ANY(%s::uuid[]) AND status = 'COMPLETED'",
                (new_ids,),
            ).fetchone()[0]
            return int(cnt) == 5

    await wait_until(_new_orders_completed, timeout=10.0, description="T04 live orders completed")

    with ctx.pg_connect() as conn:
        ord_sum = int(
            conn.execute(
                "SELECT COALESCE(SUM(total_cents), 0) FROM orders WHERE status = 'COMPLETED'"
            ).fetchone()[0]
        )
        led_sum = int(
            conn.execute(
                "SELECT COALESCE(SUM(amount_cents), 0) FROM ledger_entries WHERE entry_type = 'CHARGE'"
            ).fetchone()[0]
        )
        dup_cnt = int(
            conn.execute(
                "SELECT COUNT(*) FROM ("
                "  SELECT order_id FROM ledger_entries WHERE entry_type = 'CHARGE' "
                "  GROUP BY order_id HAVING COUNT(*) > 1"
                ") t"
            ).fetchone()[0]
        )
        assert dup_cnt == 0, f"Found {dup_cnt} duplicate ledger entries"
        assert ord_sum == led_sum, f"Balance drift detected: orders={ord_sum}, ledger={led_sum}"
        assert await ctx.mq_queue_depth_live("billing.dlq") == 0, "billing.dlq still has stuck messages"

    return f"T04 passed: 0 balance drift (sum={led_sum}), 0 DLQ messages, 5/5 live orders billed"
