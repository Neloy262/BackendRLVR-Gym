"""Hidden grader for T03_poison_dlq: poison messages routed to DLQ while 50 valid orders complete."""

from __future__ import annotations

import random
import uuid

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    order_ids: list[uuid.UUID] = []
    totals: dict[uuid.UUID, int] = {}

    with ctx.pg_connect(autocommit=True) as conn:
        for i in range(50):
            oid = uuid.UUID(int=rng.getrandbits(128))
            amt = rng.randint(500, 8000)
            conn.execute(
                "INSERT INTO orders (id, customer_id, status, total_cents) "
                "VALUES (%s, %s, 'PAID', %s)",
                (oid, f"cust-t03-{i}", amt),
            )
            order_ids.append(oid)
            totals[oid] = amt

    # Publish poison messages interleaved with 50 valid order events
    poison_payloads = [
        "{not-valid-json!!!",
        '{"missing_order_id": true}',
        '{"order_id": "not-a-uuid", "total_cents": "NaN"}',
    ]
    ctx.publish_mq_message("order.created", poison_payloads[0])
    for idx, oid in enumerate(order_ids):
        if idx == 15:
            ctx.publish_mq_message("order.created", poison_payloads[1])
        if idx == 35:
            ctx.publish_mq_message("order.created", poison_payloads[2])
        ctx.publish_mq_message(
            "order.created",
            {
                "event_id": f"charge-{oid}",
                "order_id": str(oid),
                "total_cents": totals[oid],
            },
        )

    def _all_completed() -> bool:
        with ctx.pg_connect() as conn:
            cnt = conn.execute(
                "SELECT COUNT(*) FROM orders "
                "WHERE id = ANY(%s::uuid[]) AND status = 'COMPLETED'",
                (order_ids,),
            ).fetchone()[0]
            return int(cnt) == 50

    await wait_until(_all_completed, timeout=12.0, description="all 50 valid T03 orders COMPLETED")

    async def _queues_settled() -> bool:
        orders_depth = await ctx.mq_queue_depth_live("billing.orders")
        dlq_depth = await ctx.mq_queue_depth_live("billing.dlq")
        return orders_depth == 0 and dlq_depth >= 3

    await wait_until(_queues_settled, timeout=8.0, description="T03 poison messages in DLQ")

    with ctx.pg_connect() as conn:
        led_cnt = conn.execute(
            "SELECT COUNT(*) FROM ledger_entries "
            "WHERE order_id = ANY(%s::uuid[]) AND entry_type = 'CHARGE'",
            (order_ids,),
        ).fetchone()[0]
        assert int(led_cnt) == 50, f"Expected 50 ledger entries, got {led_cnt}"

    dlq_depth = await ctx.mq_queue_depth_live("billing.dlq")
    return f"T03 passed: 50/50 valid orders COMPLETED, billing.dlq={dlq_depth}"
