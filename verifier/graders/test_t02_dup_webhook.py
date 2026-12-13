"""Hidden grader for T02_dup_webhook: RabbitMQ redelivery idempotency."""

from __future__ import annotations

import random
import uuid

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    order_id = uuid.UUID(int=rng.getrandbits(128))
    total_cents = rng.randint(1500, 9900)
    event_id = f"charge-{order_id}"

    with ctx.pg_connect(autocommit=True) as conn:
        conn.execute(
            "INSERT INTO orders (id, customer_id, status, total_cents) "
            "VALUES (%s, %s, 'PAID', %s)",
            (order_id, f"cust-{ctx.seed}", total_cents),
        )

    payload = {
        "event_id": event_id,
        "order_id": str(order_id),
        "customer_id": f"cust-{ctx.seed}",
        "total_cents": total_cents,
    }

    # Replay the identical event 5 times
    for _ in range(5):
        ctx.publish_mq_message("order.created", payload)

    async def _done() -> bool:
        if await ctx.mq_queue_depth_live("billing.orders") > 0:
            return False
        with ctx.pg_connect() as conn:
            row = conn.execute(
                "SELECT status FROM orders WHERE id = %s", (order_id,)
            ).fetchone()
            return row is not None and row[0] == "COMPLETED"

    await wait_until(_done, timeout=10.0, description="T02 replayed messages drained")

    with ctx.pg_connect() as conn:
        rows = conn.execute(
            "SELECT id, amount_cents, event_id FROM ledger_entries "
            "WHERE order_id = %s AND entry_type = 'CHARGE'",
            (order_id,),
        ).fetchall()
        assert len(rows) == 1, f"Expected exactly 1 CHARGE ledger row after 5x replay, got {len(rows)}"
        assert int(rows[0][1]) == total_cents

    return f"T02 passed: 5x replay yielded exactly 1 ledger row ({total_cents} cents)"
