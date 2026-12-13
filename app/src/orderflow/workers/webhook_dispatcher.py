"""Async outbound webhook dispatcher with timeout and per-host circuit breaker."""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
import uuid
from datetime import UTC, datetime
from urllib.parse import urlparse

import aio_pika
import httpx
from sqlalchemy import select

from orderflow.api.webhooks import compute_hmac_signature
from orderflow.config import get_settings
from orderflow.db import dispose_engine, get_session_factory
from orderflow.models import WebhookDelivery
from orderflow.mq import WEBHOOK_QUEUE, declare_topology

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("orderflow.webhook_dispatcher")


class HostCircuitBreaker:
    """Simple per-host circuit breaker preventing slow/failing endpoints from stalling workers."""

    def __init__(self, failure_threshold: int = 3, cooldown_seconds: float = 15.0) -> None:
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self._failures: dict[str, int] = {}
        self._open_until: dict[str, float] = {}

    def _host_key(self, url: str) -> str:
        parsed = urlparse(url)
        return f"{parsed.scheme}://{parsed.netloc}"

    def is_open(self, url: str) -> bool:
        key = self._host_key(url)
        deadline = self._open_until.get(key)
        if deadline is None:
            return False
        if time.monotonic() >= deadline:
            del self._open_until[key]
            self._failures[key] = 0
            return False
        return True

    def record_success(self, url: str) -> None:
        key = self._host_key(url)
        self._failures[key] = 0
        self._open_until.pop(key, None)

    def record_failure(self, url: str) -> None:
        key = self._host_key(url)
        count = self._failures.get(key, 0) + 1
        self._failures[key] = count
        if count >= self.failure_threshold:
            self._open_until[key] = time.monotonic() + self.cooldown_seconds


async def dispatch_webhook_message(
    message: aio_pika.abc.AbstractIncomingMessage,
    http_client: httpx.AsyncClient,
    breaker: HostCircuitBreaker,
) -> None:
    settings = get_settings()
    try:
        payload = json.loads(message.body.decode("utf-8"))
        target_url = str(payload["target_url"])
        delivery_id = payload.get("delivery_id")
        order_id = payload.get("order_id")
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError) as exc:
        logger.error("Invalid webhook payload rejected to DLQ: %s", exc)
        await message.reject(requeue=False)
        return

    body_bytes = json.dumps(payload).encode("utf-8")
    signature = compute_hmac_signature(settings.webhook_secret, body_bytes)
    headers = {
        "Content-Type": "application/json",
        "X-Signature-256": signature,
    }

    http_status: int | None = None
    delivery_status = "FAILED"
    last_error: str | None = None

    if breaker.is_open(target_url):
        last_error = "Circuit breaker open for target host"
    else:
        try:
            resp = await http_client.post(target_url, content=body_bytes, headers=headers)
            http_status = resp.status_code
            if 200 <= resp.status_code < 300:
                delivery_status = "DELIVERED"
                breaker.record_success(target_url)
            else:
                last_error = f"HTTP {resp.status_code}"
                breaker.record_failure(target_url)
        except Exception as exc:
            last_error = str(exc)
            breaker.record_failure(target_url)

    factory = get_session_factory()
    async with factory() as session:
        delivery: WebhookDelivery | None = None
        if delivery_id is not None:
            res = await session.execute(
                select(WebhookDelivery).where(WebhookDelivery.id == int(delivery_id))
            )
            delivery = res.scalar_one_or_none()

        now = datetime.now(UTC)
        if delivery is None and order_id is not None:
            delivery = WebhookDelivery(
                order_id=uuid.UUID(str(order_id)),
                target_url=target_url,
                status=delivery_status,
                http_status=http_status,
                attempts=1,
                last_error=last_error,
                created_at=now,
                updated_at=now,
            )
            session.add(delivery)
        elif delivery is not None:
            delivery.status = delivery_status
            delivery.http_status = http_status
            delivery.attempts += 1
            delivery.last_error = last_error
            delivery.updated_at = now
        await session.commit()

    await message.ack()


async def run_webhook_dispatcher(stop_event: asyncio.Event | None = None) -> None:
    settings = get_settings()
    stop = stop_event or asyncio.Event()
    breaker = HostCircuitBreaker(
        failure_threshold=settings.webhook_cb_failure_threshold,
        cooldown_seconds=settings.webhook_cb_cooldown_seconds,
    )

    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    semaphore = asyncio.Semaphore(20)
    inflight: set[asyncio.Task[None]] = set()

    async with httpx.AsyncClient(
        timeout=httpx.Timeout(settings.webhook_timeout_seconds),
        trust_env=False,
    ) as http_client:
        try:
            channel = await connection.channel()
            await channel.set_qos(prefetch_count=20)
            await declare_topology(channel)
            queue = await channel.get_queue(WEBHOOK_QUEUE)

            async def _on_message(msg: aio_pika.abc.AbstractIncomingMessage) -> None:
                async def _wrapped() -> None:
                    async with semaphore:
                        await dispatch_webhook_message(msg, http_client, breaker)

                task = asyncio.create_task(_wrapped())
                inflight.add(task)
                task.add_done_callback(inflight.discard)

            await queue.consume(_on_message)
            logger.info("Webhook dispatcher started on queue %s", WEBHOOK_QUEUE)
            await stop.wait()
        finally:
            if inflight:
                await asyncio.gather(*inflight, return_exceptions=True)
            await connection.close()
            await dispose_engine()


def main() -> None:
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    stop_event = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    try:
        loop.run_until_complete(run_webhook_dispatcher(stop_event))
    finally:
        loop.close()


if __name__ == "__main__":
    main()
