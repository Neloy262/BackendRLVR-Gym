"""Hidden grader for T16_compound_drift: stale cache + duplicate DLQ + drifted ledger reconciliation."""

from __future__ import annotations

import random

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)

    # 1. Wait for drifted pre-seeded orders and DLQ to be reconciled
    async def _drift_clean() -> bool:
        with ctx.pg_connect() as conn:
            dup_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM ("
                    "  SELECT order_id FROM ledger_entries WHERE entry_type = 'CHARGE' "
                    "  GROUP BY order_id HAVING COUNT(*) > 1"
                    ") t"
                ).fetchone()[0]
            )
            missing_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM orders o "
                    "LEFT JOIN ledger_entries l ON l.order_id = o.id AND l.entry_type = 'CHARGE' "
                    "WHERE o.status IN ('PAID', 'COMPLETED') AND l.id IS NULL"
                ).fetchone()[0]
            )
            paid_left = int(
                conn.execute("SELECT COUNT(*) FROM orders WHERE status = 'PAID'").fetchone()[0]
            )
        return (
            dup_cnt == 0
            and missing_cnt == 0
            and paid_left == 0
            and await ctx.mq_queue_depth_live("billing.dlq") == 0
        )

    await wait_until(_drift_clean, timeout=10.0, description="T16 compound drift reconciled")

    # 2. Verify live Redis cache invalidation + billing idempotency together
    sku = f"T16-SKU-{rng.randint(10000, 99999)}"
    old_price = rng.randint(1100, 2200)
    new_price = old_price + rng.randint(800, 2500)
    qty = rng.randint(1, 3)

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) VALUES (%s, %s, %s, 50)",
            (sku, "Compound Item", old_price),
        )

    async with ctx.http_client() as client:
        # Warm cache
        w = await client.post(
            "/orders/checkout",
            json={"customer_id": "t16-warm", "items": [{"sku": sku, "quantity": 1}]},
        )
        assert w.status_code == 201

        # Update price
        upd = await client.put(
            f"/admin/products/{sku}/price",
            json={"price_cents": new_price},
        )
        assert upd.status_code == 200

        # Checkout at updated price
        c = await client.post(
            "/orders/checkout",
            json={"customer_id": "t16-fresh", "items": [{"sku": sku, "quantity": qty}]},
        )
        assert c.status_code == 201
        order = c.json()
        expected_total = new_price * qty
        assert order["total_cents"] == expected_total, (
            f"Stale Redis price used: got {order['total_cents']}, expected {expected_total}"
        )

    oid = order["id"]

    # Replay the billing event 4 extra times to test idempotency
    for _ in range(4):
        ctx.publish_mq_message(
            "order.created",
            {
                "event_id": f"charge-{oid}",
                "order_id": oid,
                "total_cents": expected_total,
            },
        )

    async def _live_billed() -> bool:
        if await ctx.mq_queue_depth_live("billing.orders") > 0:
            return False
        with ctx.pg_connect() as conn:
            row = conn.execute("SELECT status FROM orders WHERE id = %s", (oid,)).fetchone()
            return row is not None and row[0] == "COMPLETED"

    await wait_until(_live_billed, timeout=10.0, description="T16 live replayed order completed")

    with ctx.pg_connect() as conn:
        rows = conn.execute(
            "SELECT amount_cents FROM ledger_entries WHERE order_id = %s AND entry_type = 'CHARGE'",
            (oid,),
        ).fetchall()
        assert len(rows) == 1, f"Idempotency broken: expected 1 ledger row, got {len(rows)}"
        assert int(rows[0][0]) == expected_total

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
        assert ord_sum == led_sum, f"Final balance drift: orders={ord_sum}, ledger={led_sum}"

    return f"T16 passed: drift reconciled, cache updated {old_price}->{new_price}, 0 duplicates"
