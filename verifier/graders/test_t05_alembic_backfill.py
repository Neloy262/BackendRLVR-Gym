"""Hidden grader for T05_alembic_backfill: currency + tax_cents migration, backfill, and API."""

from __future__ import annotations

import random

from verifier.graders.base import VerifierContext


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)

    with ctx.pg_connect() as conn:
        cols = {
            row[0]: (row[1], row[2])
            for row in conn.execute(
                """
                SELECT column_name, is_nullable, data_type
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'orders'
                  AND column_name IN ('currency', 'tax_cents')
                """
            ).fetchall()
        }
        assert "currency" in cols, "orders.currency column missing"
        assert "tax_cents" in cols, "orders.tax_cents column missing"
        assert cols["currency"][0] == "NO", "orders.currency must be NOT NULL"
        assert cols["tax_cents"][0] == "NO", "orders.tax_cents must be NOT NULL"

        nulls = conn.execute(
            "SELECT COUNT(*) FROM orders WHERE currency IS NULL OR tax_cents IS NULL"
        ).fetchone()[0]
        assert int(nulls) == 0, f"Found {nulls} NULL currency/tax_cents rows"

        legacy_rows = conn.execute(
            "SELECT id, total_cents, currency, tax_cents FROM orders"
        ).fetchall()
        assert len(legacy_rows) >= 20, f"Expected >=20 seeded legacy orders, found {len(legacy_rows)}"
        for oid, total_cents, currency, tax_cents in legacy_rows:
            expected_tax = (int(total_cents) * 8) // 100
            assert currency == "USD", f"Legacy order {oid} currency={currency}, expected USD"
            assert int(tax_cents) == expected_tax, (
                f"Legacy order {oid} tax_cents={tax_cents}, expected {expected_tax} for total={total_cents}"
            )

        # Verify legacy totals match the template database exactly (no totals corrupted)
        with ctx.admin_connect("template_t05_alembic_backfill") as tpl_conn:
            tpl_totals = {
                row[0]: int(row[1])
                for row in tpl_conn.execute("SELECT id, total_cents FROM orders").fetchall()
            }
        for oid, total_cents, _, _ in legacy_rows:
            if oid in tpl_totals:
                assert int(total_cents) == tpl_totals[oid], (
                    f"Legacy total_cents modified for {oid}: {total_cents} != {tpl_totals[oid]}"
                )

    # Create a new randomized order via API and check API response + DB persistence
    sku = f"T05-SKU-{rng.randint(1000, 9999)}"
    unit_price = rng.randint(1000, 5000)
    qty = rng.randint(1, 3)
    expected_total = unit_price * qty
    expected_tax = (expected_total * 8) // 100

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO products (sku, name, price_cents, inventory) VALUES (%s, %s, %s, 20)",
            (sku, "T05 Tax Item", unit_price),
        )

    async with ctx.http_client() as client:
        resp = await client.post(
            "/orders/checkout",
            json={
                "customer_id": f"cust-t05-{ctx.seed}",
                "items": [{"sku": sku, "quantity": qty}],
            },
        )
        assert resp.status_code == 201, f"Checkout failed: {resp.status_code} {resp.text}"
        body = resp.json()
        assert body.get("currency") == "USD", f"API response missing/wrong currency: {body}"
        assert body.get("tax_cents") == expected_tax, (
            f"API response tax_cents={body.get('tax_cents')}, expected {expected_tax}"
        )

        get_resp = await client.get(f"/orders/{body['id']}")
        assert get_resp.status_code == 200
        get_body = get_resp.json()
        assert get_body.get("currency") == "USD"
        assert get_body.get("tax_cents") == expected_tax

    return f"T05 passed: {len(legacy_rows)} legacy orders backfilled cleanly + API updated"
