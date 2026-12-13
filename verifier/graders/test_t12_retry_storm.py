"""Hidden grader for T12_retry_storm: exponential backoff + bounded retries route failing job to DLQ."""

from __future__ import annotations

import random
import time
import uuid

from verifier.graders.base import VerifierContext, wait_until


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    missing_order_id = uuid.UUID(int=rng.getrandbits(128))
    start_ts = time.monotonic()

    # Publish a permanently failing billing event (order does not exist in PostgreSQL)
    ctx.publish_mq_message(
        "order.created",
        {
            "event_id": f"charge-{missing_order_id}",
            "order_id": str(missing_order_id),
            "total_cents": 1999,
        },
    )

    async def _moved_to_dlq() -> bool:
        return (
            await ctx.mq_queue_depth_live("billing.orders") == 0
            and await ctx.mq_queue_depth_live("billing.dlq") >= 1
        )

    await wait_until(
        _moved_to_dlq,
        timeout=10.0,
        description="T12 failing job moved to billing.dlq after bounded retries",
    )
    elapsed = time.monotonic() - start_ts

    r = ctx.redis_client()
    try:
        raw_attempts = r.get(f"billing:attempts:{missing_order_id}")
        attempts = int(raw_attempts) if raw_attempts is not None else 0
    finally:
        r.close()

    assert attempts <= 6, f"Retry storm detected: {attempts} attempts (must be bounded <= 6)"
    assert attempts >= 2, f"Expected retries with backoff before DLQ, got only {attempts} attempt(s)"
    assert elapsed >= 0.35, f"Retries happened too fast ({elapsed:.2f}s); missing exponential backoff"

    return f"T12 passed: {attempts} bounded retries over {elapsed:.2f}s then routed cleanly to DLQ"
