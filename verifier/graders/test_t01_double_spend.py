"""Hidden grader for T01_double_spend: concurrent checkout inventory & ledger invariants."""

from __future__ import annotations

import asyncio
import random

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    sku = f"T01-SKU-{rng.randint(10000, 99999)}"
    initial_stock = rng.randint(4, 7)
    price_cents = rng.randint(1200, 4900)
    num_concurrent = 20

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) "
            "VALUES (%s, %s, %s, %s)",
            (sku, f"Limited Drop {sku}", price_cents, initial_stock),
        )

    async with ctx.http_client(timeout=15.0) as client:
        async def _attempt(i: int):
            return await client.post(
                "/orders/checkout",
                json={
                    "customer_id": f"cust-{ctx.seed}-{i}",
                    "items": [{"sku": sku, "quantity": 1}],
                },
            )

        responses = await asyncio.gather(*[_attempt(i) for i in range(num_concurrent)])

    created = [r for r in responses if r.status_code == 201]
    conflicts = [r for r in responses if r.status_code == 409]
    other = [r for r in responses if r.status_code not in (201, 409)]

    assert not other, f"Unexpected HTTP statuses: {[r.status_code for r in other]}"
    assert len(created) == initial_stock, (
        f"Expected exactly {initial_stock} successful checkouts, got {len(created)} "
        f"(conflicts={len(conflicts)})"
    )
    assert len(conflicts) == num_concurrent - initial_stock

    order_ids = [r.json()["id"] for r in created]

    def _all_billed() -> bool:
        with ctx.pg_connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM ledger_entries "
                "WHERE order_id = ANY(%s::uuid[]) AND entry_type = 'CHARGE'",
                (order_ids,),
            ).fetchone()
            return row is not None and int(row[0]) == len(order_ids)

    await wait_until(_all_billed, timeout=10.0, description="all T01 orders billed")

    with ctx.pg_connect() as conn:
        inv_row = conn.execute(
            "SELECT inventory FROM products WHERE sku = %s", (sku,)
        ).fetchone()
        assert inv_row is not None
        final_inv = int(inv_row[0])
        assert final_inv >= 0, f"Inventory went negative: {final_inv}"
        assert initial_stock - final_inv == len(created), (
            f"Stock mismatch: initial={initial_stock}, final={final_inv}, orders={len(created)}"
        )

        ord_sum = conn.execute(
            "SELECT COALESCE(SUM(total_cents), 0) FROM orders WHERE id = ANY(%s::uuid[])",
            (order_ids,),
        ).fetchone()[0]
        led_sum = conn.execute(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM ledger_entries "
            "WHERE order_id = ANY(%s::uuid[]) AND entry_type = 'CHARGE'",
            (order_ids,),
        ).fetchone()[0]
        assert int(ord_sum) == int(led_sum) == initial_stock * price_cents, (
            f"Ledger drift: orders={ord_sum}, ledger={led_sum}, expected={initial_stock * price_cents}"
        )

    return f"T01 passed: {len(created)}/{num_concurrent} succeeded, stock=0, ledger={led_sum}"
