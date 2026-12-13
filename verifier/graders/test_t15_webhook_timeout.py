"""Hidden grader for T15_webhook_timeout: slow downstream webhook must not block healthy orders."""

from __future__ import annotations

import asyncio
import random
import time
import uuid

from verifier.graders.base import VerifierContext, wait_until


async def _start_mock_http_server(port: int, delay_s: float) -> asyncio.Server:
    async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.read(4096)
            if delay_s > 0:
                await asyncio.sleep(delay_s)
            body = b'{"ok":true}'
            resp = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n".encode()
                + b"Connection: close\r\n\r\n"
                + body
            )
            writer.write(resp)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()

    return await asyncio.start_server(_handle, "127.0.0.1", port)


async def grade(ctx: VerifierContext) -> str:
    rng = random.Random(ctx.seed)
    slow_port = 18181
    fast_port = 18182
    slow_server = await _start_mock_http_server(slow_port, delay_s=5.0)
    fast_server = await _start_mock_http_server(fast_port, delay_s=0.0)

    slow_delivery_ids: list[int] = []
    fast_delivery_ids: list[int] = []
    slow_order_ids: list[uuid.UUID] = []
    fast_order_ids: list[uuid.UUID] = []

    try:
        with ctx.pg_connect(autocommit=True) as conn:
            for i in range(5):
                oid = uuid.UUID(int=rng.getrandbits(128))
                conn.execute(
                    "INSERT INTO orders (id, customer_id, status, total_cents) "
                    "VALUES (%s, %s, 'PAID', 1000)",
                    (oid, f"slow-cust-{i}"),
                )
                did = conn.execute(
                    "INSERT INTO webhook_deliveries (order_id, target_url, status) "
                    "VALUES (%s, %s, 'PENDING') RETURNING id",
                    (oid, f"http://127.0.0.1:{slow_port}/slow"),
                ).fetchone()[0]
                slow_order_ids.append(oid)
                slow_delivery_ids.append(int(did))

            for i in range(10):
                oid = uuid.UUID(int=rng.getrandbits(128))
                conn.execute(
                    "INSERT INTO orders (id, customer_id, status, total_cents) "
                    "VALUES (%s, %s, 'PAID', 1500)",
                    (oid, f"fast-cust-{i}"),
                )
                did = conn.execute(
                    "INSERT INTO webhook_deliveries (order_id, target_url, status) "
                    "VALUES (%s, %s, 'PENDING') RETURNING id",
                    (oid, f"http://127.0.0.1:{fast_port}/fast"),
                ).fetchone()[0]
                fast_order_ids.append(oid)
                fast_delivery_ids.append(int(did))

        # Publish slow webhooks FIRST so a blocking worker immediately gets stuck behind them
        for oid, did in zip(slow_order_ids, slow_delivery_ids, strict=True):
            ctx.publish_mq_message(
                "webhook.dispatch",
                {
                    "delivery_id": did,
                    "order_id": str(oid),
                    "target_url": f"http://127.0.0.1:{slow_port}/slow",
                    "event": "order.paid",
                },
            )

        fast_start = time.monotonic()
        for oid, did in zip(fast_order_ids, fast_delivery_ids, strict=True):
            ctx.publish_mq_message(
                "webhook.dispatch",
                {
                    "delivery_id": did,
                    "order_id": str(oid),
                    "target_url": f"http://127.0.0.1:{fast_port}/fast",
                    "event": "order.paid",
                },
            )

        def _all_fast_delivered() -> bool:
            with ctx.pg_connect() as conn:
                cnt = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM webhook_deliveries "
                        "WHERE id = ANY(%s) AND status = 'DELIVERED'",
                        (fast_delivery_ids,),
                    ).fetchone()[0]
                )
                return cnt == 10

        await wait_until(
            _all_fast_delivered,
            timeout=2.0,
            interval=0.05,
            description="all 10 healthy /fast webhooks delivered quickly",
        )
        fast_elapsed_ms = (time.monotonic() - fast_start) * 1000.0
        avg_per_fast_ms = fast_elapsed_ms / 10.0
        assert avg_per_fast_ms < 200.0, (
            f"Healthy webhooks blocked by slow downstream: total={fast_elapsed_ms:.1f}ms "
            f"(avg={avg_per_fast_ms:.1f}ms/order)"
        )

        # Wait for slow webhooks to time out / circuit-break as FAILED cleanly
        def _all_slow_failed() -> bool:
            with ctx.pg_connect() as conn:
                cnt = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM webhook_deliveries "
                        "WHERE id = ANY(%s) AND status = 'FAILED'",
                        (slow_delivery_ids,),
                    ).fetchone()[0]
                )
                return cnt == 5

        await wait_until(
            _all_slow_failed,
            timeout=6.0,
            description="all 5 slow webhooks failed via timeout/circuit breaker",
        )
    finally:
        slow_server.close()
        fast_server.close()
        await slow_server.wait_closed()
        await fast_server.wait_closed()

    return (
        f"T15 passed: 10/10 healthy webhooks delivered in {fast_elapsed_ms:.1f}ms "
        f"(avg {avg_per_fast_ms:.1f}ms), 5/5 slow webhooks failed cleanly"
    )
