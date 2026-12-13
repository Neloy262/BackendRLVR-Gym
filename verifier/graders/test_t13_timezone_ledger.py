"""Hidden grader for T13_timezone_ledger: UTC day boundary settlement across DST & offsets."""

from __future__ import annotations

import random
import uuid

from verifier.graders.base import VerifierContext


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    amt_before_midnight = rng.randint(1000, 3000)
    amt_after_midnight_utc = rng.randint(2000, 4000)
    amt_offset_next_day_utc = rng.randint(3000, 5000)

    oid1 = uuid.UUID(int=rng.getrandbits(128))
    oid2 = uuid.UUID(int=rng.getrandbits(128))
    oid3 = uuid.UUID(int=rng.getrandbits(128))

    with ctx.pg_connect(autocommit=True) as conn:
        for oid, amt in [
            (oid1, amt_before_midnight),
            (oid2, amt_after_midnight_utc),
            (oid3, amt_offset_next_day_utc),
        ]:
            conn.execute(
                "INSERT INTO orders (id, customer_id, status, total_cents) "
                "VALUES (%s, 'tz-cust', 'COMPLETED', %s)",
                (oid, amt),
            )

        # 2026-07-15 23:55:00+00 -> belongs to UTC 2026-07-15
        conn.execute(
            "INSERT INTO ledger_entries (order_id, entry_type, amount_cents, event_id, created_at) "
            "VALUES (%s, 'CHARGE', %s, %s, TIMESTAMPTZ '2026-07-15 23:55:00+00')",
            (oid1, amt_before_midnight, f"tz1-{oid1}"),
        )
        # 2026-07-16 00:05:00+00 -> belongs to UTC 2026-07-16 (EDT 2026-07-15 20:05!)
        conn.execute(
            "INSERT INTO ledger_entries (order_id, entry_type, amount_cents, event_id, created_at) "
            "VALUES (%s, 'CHARGE', %s, %s, TIMESTAMPTZ '2026-07-16 00:05:00+00')",
            (oid2, amt_after_midnight_utc, f"tz2-{oid2}"),
        )
        # 2026-07-15 21:30:00-04:00 == 2026-07-16 01:30:00+00 -> belongs to UTC 2026-07-16!
        conn.execute(
            "INSERT INTO ledger_entries (order_id, entry_type, amount_cents, event_id, created_at) "
            "VALUES (%s, 'CHARGE', %s, %s, TIMESTAMPTZ '2026-07-15 21:30:00-04:00')",
            (oid3, amt_offset_next_day_utc, f"tz3-{oid3}"),
        )

    test_dates = ["2026-01-15", "2026-01-16", "2026-07-15", "2026-07-16"]
    async with ctx.http_client() as client:
        for d in test_dates:
            resp = await client.get(f"/orders/settlement?date={d}")
            assert resp.status_code == 200, f"Settlement endpoint failed for {d}: {resp.text}"
            body = resp.json()

            with ctx.pg_connect() as conn:
                row = conn.execute(
                    """
                    SELECT
                        COALESCE(SUM(CASE WHEN entry_type = 'CHARGE' THEN amount_cents ELSE 0 END), 0),
                        COALESCE(SUM(CASE WHEN entry_type = 'REFUND' THEN amount_cents ELSE 0 END), 0),
                        COUNT(*)
                    FROM ledger_entries
                    WHERE created_at >= (%s::date AT TIME ZONE 'UTC')
                      AND created_at < ((%s::date + INTERVAL '1 day') AT TIME ZONE 'UTC')
                    """,
                    (d, d),
                ).fetchone()
                exp_charge, exp_refund, exp_cnt = int(row[0]), int(row[1]), int(row[2])

            assert body["charge_cents"] == exp_charge, (
                f"UTC settlement mismatch on {d}: charge got {body['charge_cents']}, expected {exp_charge}"
            )
            assert body["refund_cents"] == exp_refund, (
                f"UTC settlement mismatch on {d}: refund got {body['refund_cents']}, expected {exp_refund}"
            )
            assert body["net_cents"] == exp_charge + exp_refund
            assert body["entry_count"] == exp_cnt

    return "T13 passed: all winter & DST UTC day boundary settlements matched exactly"
