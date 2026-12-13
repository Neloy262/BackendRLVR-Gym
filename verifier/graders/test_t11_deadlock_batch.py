"""Hidden grader for T11_deadlock_batch: concurrent checkout + batch refund with 0 PG deadlocks."""

from __future__ import annotations

import asyncio
import random
import uuid

from verifier.graders.base import VerifierContext


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    sku_a = f"T11-A-{rng.randint(1000, 9999)}"
    sku_b = f"T11-B-{rng.randint(1000, 9999)}"
    price_a = 1000
    price_b = 2000
    initial_stock = 200

    refundable_ids: list[str] = []
    with ctx.pg_connect(autocommit=True) as conn:
        pid_a = conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) "
            "VALUES (%s, 'Item A', %s, %s) RETURNING id",
            (sku_a, price_a, initial_stock),
        ).fetchone()[0]
        pid_b = conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) "
            "VALUES (%s, 'Item B', %s, %s) RETURNING id",
            (sku_b, price_b, initial_stock),
        ).fetchone()[0]

        for i in range(15):
            oid = uuid.UUID(int=rng.getrandbits(128))
            total = price_a + price_b
            conn.execute(
                "INSERT INTO orders (id, customer_id, status, total_cents) "
                "VALUES (%s, %s, 'COMPLETED', %s)",
                (oid, f"refund-cust-{i}", total),
            )
            conn.execute(
                "INSERT INTO order_items (order_id, product_id, sku, quantity, unit_price_cents) "
                "VALUES (%s, %s, %s, 1, %s), (%s, %s, %s, 1, %s)",
                (oid, pid_a, sku_a, price_a, oid, pid_b, sku_b, price_b),
            )
            conn.execute(
                "INSERT INTO ledger_entries (order_id, entry_type, amount_cents, event_id) "
                "VALUES (%s, 'CHARGE', %s, %s)",
                (oid, total, f"charge-{oid}"),
            )
            refundable_ids.append(str(oid))

    async with ctx.http_client(timeout=20.0) as client:
        async def _do_checkout(i: int):
            return await client.post(
                "/orders/checkout",
                json={
                    "customer_id": f"buy-cust-{i}",
                    "items": [
                        {"sku": sku_a, "quantity": 1},
                        {"sku": sku_b, "quantity": 1},
                    ],
                },
            )

        async def _do_refund(oid: str):
            return await client.post(
                "/orders/batch-refund",
                json={"order_ids": [oid]},
            )

        tasks = [_do_checkout(i) for i in range(15)] + [_do_refund(oid) for oid in refundable_ids]
        responses = await asyncio.gather(*tasks)

    failures = [(r.status_code, r.text[:200]) for r in responses if r.status_code not in (200, 201)]
    assert not failures, f"Deadlock/500 errors under concurrent checkout + batch-refund: {failures[:5]}"

    # Inventory conservation: 15 checkouts (-15 each) + 15 refunds (+15 each) => net 0 change!
    with ctx.pg_connect() as conn:
        inv_a = int(conn.execute("SELECT inventory FROM products WHERE sku = %s", (sku_a,)).fetchone()[0])
        inv_b = int(conn.execute("SELECT inventory FROM products WHERE sku = %s", (sku_b,)).fetchone()[0])
        assert inv_a == initial_stock, f"SKU A inventory mismatch: {inv_a} != {initial_stock}"
        assert inv_b == initial_stock, f"SKU B inventory mismatch: {inv_b} != {initial_stock}"

        refunded_cnt = int(
            conn.execute(
                "SELECT COUNT(*) FROM orders WHERE id = ANY(%s::uuid[]) AND status = 'REFUNDED'",
                (refundable_ids,),
            ).fetchone()[0]
        )
        assert refunded_cnt == 15, f"Expected 15 refunded orders, got {refunded_cnt}"

    return "T11 passed: 15 concurrent checkouts + 15 batch refunds completed with 0 deadlocks"
