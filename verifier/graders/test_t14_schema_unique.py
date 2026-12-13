"""Hidden grader for T14_schema_unique: deduplicate warehouse_skus + composite UNIQUE constraint."""

from __future__ import annotations

import random

import psycopg

from verifier.graders.base import VerifierContext


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)

    # 1. Verify composite UNIQUE constraint (or unique index) on (warehouse_id, sku)
    with ctx.pg_connect() as conn:
        uniq_rows = conn.execute(
            """
            SELECT con.conname, pg_get_constraintdef(con.oid)
            FROM pg_constraint con
            JOIN pg_class c ON c.oid = con.conrelid
            JOIN pg_namespace n ON n.oid = con.connamespace
            WHERE n.nspname = 'public'
              AND c.relname = 'warehouse_skus'
              AND con.contype = 'u'
            """
        ).fetchall()
        has_composite = any(
            "warehouse_id" in str(defn) and "sku" in str(defn) for _, defn in uniq_rows
        )
        assert has_composite, (
            f"Missing composite UNIQUE constraint on warehouse_skus(warehouse_id, sku); found {uniq_rows}"
        )

        # 2. Verify zero duplicate (warehouse_id, sku) pairs remain
        dups = conn.execute(
            """
            SELECT warehouse_id, sku, COUNT(*)
            FROM warehouse_skus
            GROUP BY warehouse_id, sku
            HAVING COUNT(*) > 1
            """
        ).fetchall()
        assert not dups, f"Duplicate rows still exist in warehouse_skus: {dups}"

        # 3. Verify deduplication preserved the latest (updated_at, id) row per (warehouse_id, sku)
        actual_map = {
            (row[0], row[1]): int(row[2])
            for row in conn.execute(
                "SELECT warehouse_id, sku, stock_qty FROM warehouse_skus"
            ).fetchall()
        }
        with ctx.admin_connect("template_t14_schema_unique") as tpl_conn:
            expected_rows = tpl_conn.execute(
                """
                SELECT DISTINCT ON (warehouse_id, sku) warehouse_id, sku, stock_qty
                FROM warehouse_skus
                ORDER BY warehouse_id, sku, updated_at DESC, id DESC
                """
            ).fetchall()
        expected_map = {(r[0], r[1]): int(r[2]) for r in expected_rows}
        assert actual_map == expected_map, (
            f"Deduplicated rows mismatch: actual={actual_map}, expected={expected_map}"
        )

    # 4. Verify PostgreSQL enforces uniqueness on direct duplicate SQL insert
    test_wh = f"WH-{rng.randint(100, 999)}"
    test_sku = f"T14-SKU-{rng.randint(1000, 9999)}"
    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO warehouse_skus (warehouse_id, sku, stock_qty) VALUES (%s, %s, 10)",
            (test_wh, test_sku),
        )
        raised_unique = False
        try:
            conn.execute(
                "INSERT INTO warehouse_skus (warehouse_id, sku, stock_qty) VALUES (%s, %s, 25)",
                (test_wh, test_sku),
            )
        except psycopg.errors.UniqueViolation:
            raised_unique = True
        assert raised_unique, "Database allowed duplicate (warehouse_id, sku) insert!"

    # 5. Verify POST /admin/warehouse-stock upserts idempotently
    async with ctx.http_client() as client:
        r1 = await client.post(
            "/admin/warehouse-stock",
            json={"warehouse_id": test_wh, "sku": test_sku, "stock_qty": 77},
        )
        assert r1.status_code == 200, f"Upsert failed: {r1.status_code} {r1.text}"
        assert r1.json()["stock_qty"] == 77

    return f"T14 passed: deduplicated {len(expected_map)} pairs + UNIQUE constraint enforced"
