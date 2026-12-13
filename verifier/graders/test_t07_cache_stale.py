"""Hidden grader for T07_cache_stale: admin price update invalidates Redis cache immediately."""

from __future__ import annotations

import random

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    sku = f"T07-SKU-{rng.randint(10000, 99999)}"
    old_price = rng.randint(1000, 2500)
    new_price = old_price + rng.randint(700, 2500)
    qty = rng.randint(1, 3)

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) VALUES (%s, %s, %s, 50)",
            (sku, "Cached Gadget", old_price),
        )

    async with ctx.http_client() as client:
        # 1. First checkout warms the Redis price cache with old_price
        r1 = await client.post(
            "/orders/checkout",
            json={"customer_id": "warm-user", "items": [{"sku": sku, "quantity": 1}]},
        )
        assert r1.status_code == 201
        assert r1.json()["total_cents"] == old_price

        # Verify cache key was populated
        r_cli = ctx.redis_client()
        assert r_cli.get(f"price:{sku}") == str(old_price)

        # 2. Admin updates price to new_price
        upd = await client.put(
            f"/admin/products/{sku}/price",
            json={"price_cents": new_price},
        )
        assert upd.status_code == 200
        assert upd.json()["price_cents"] == new_price

        # 3. Immediate checkout must charge new_price, NOT stale cached old_price
        r2 = await client.post(
            "/orders/checkout",
            json={"customer_id": "fresh-user", "items": [{"sku": sku, "quantity": qty}]},
        )
        assert r2.status_code == 201
        order2 = r2.json()
        expected_total = new_price * qty
        assert order2["total_cents"] == expected_total, (
            f"Stale price charged! got {order2['total_cents']}, expected {expected_total} (old={old_price})"
        )

    order2_id = order2["id"]

    def _billed() -> bool:
        with ctx.pg_connect() as conn:
            row = conn.execute(
                "SELECT amount_cents FROM ledger_entries "
                "WHERE order_id = %s AND entry_type = 'CHARGE'",
                (order2_id,),
            ).fetchone()
            return row is not None and int(row[0]) == expected_total

    await wait_until(_billed, timeout=10.0, description="T07 updated-price ledger entry")
    r_cli.close()
    return f"T07 passed: price updated {old_price}->{new_price}, ledger={expected_total}"
