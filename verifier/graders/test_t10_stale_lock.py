"""Hidden grader for T10_stale_lock: Redis distributed lock has safe TTL and recovers cleanly."""

from __future__ import annotations

import importlib
import random
import sys
import uuid

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    order_id = uuid.UUID(int=rng.getrandbits(128))
    total_cents = rng.randint(1500, 6500)

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO orders (id, customer_id, status, total_cents) "
            "VALUES (%s, %s, 'PAID', %s)",
            (order_id, f"cust-t10-{ctx.seed}", total_cents),
        )

    # Import patched orderflow.cache to simulate a crashed worker acquiring the lock and dying
    eval_src = str(ctx.eval_app_dir / "src")
    if eval_src not in sys.path:
        sys.path.insert(0, eval_src)
    for mod_name in [m for m in sys.modules if m == "orderflow" or m.startswith("orderflow.")]:
        del sys.modules[mod_name]

    cache_mod = importlib.import_module("orderflow.cache")
    try:
        acquired = await cache_mod.acquire_order_lock(str(order_id), "crashed-worker-99")
        assert acquired is True, "Failed to acquire initial order lock"

        r = ctx.redis_client()
        try:
            ttl = r.ttl(f"lock:order:{order_id}")
            assert ttl > 0, f"Distributed lock missing TTL (ttl={ttl}); crashed worker stalls forever!"
            assert ttl <= 30, f"Distributed lock TTL too long ({ttl}s)"
        finally:
            r.close()
    finally:
        await cache_mod.close_redis()

    # Publish the order event while the crashed worker's lock is still held;
    # once TTL expires, billing_worker must recover and complete the order exactly once.
    ctx.publish_mq_message(
        "order.created",
        {
            "event_id": f"charge-{order_id}",
            "order_id": str(order_id),
            "total_cents": total_cents,
        },
    )

    def _recovered() -> bool:
        with ctx.pg_connect() as conn:
            row = conn.execute(
                "SELECT status FROM orders WHERE id = %s", (order_id,)
            ).fetchone()
            return row is not None and row[0] == "COMPLETED"

    await wait_until(_recovered, timeout=14.0, description="T10 stalled order recovered after lock TTL")

    with ctx.pg_connect() as conn:
        cnt = int(
            conn.execute(
                "SELECT COUNT(*) FROM ledger_entries "
                "WHERE order_id = %s AND entry_type = 'CHARGE'",
                (order_id,),
            ).fetchone()[0]
        )
        assert cnt == 1, f"Expected exactly 1 CHARGE ledger entry after recovery, got {cnt}"

    return f"T10 passed: lock TTL={ttl}s, stalled order recovered with 1 ledger entry"
