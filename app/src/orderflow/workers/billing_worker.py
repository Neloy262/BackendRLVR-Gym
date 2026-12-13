"""Async RabbitMQ consumer for order billing and ledger posting."""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import uuid
from datetime import UTC, datetime

import aio_pika
from aio_pika import DeliveryMode, Message
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from orderflow.cache import (
    acquire_order_lock,
    close_redis,
    record_billing_attempt,
    release_order_lock,
)
from orderflow.config import get_settings
from orderflow.db import dispose_engine, get_session_factory
from orderflow.models import LedgerEntry, Order
from orderflow.mq import (
    BILLING_QUEUE,
    BILLING_ROUTING_KEY,
    EVENTS_EXCHANGE,
    declare_topology,
    flush_outbox_events,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("orderflow.billing_worker")


async def process_billing_message(
    message: aio_pika.abc.AbstractIncomingMessage,
    exchange: aio_pika.abc.AbstractExchange,
    worker_id: str,
) -> None:
    settings = get_settings()

    # 1. Parse and validate JSON payload; route poison messages straight to DLQ
    try:
        payload = json.loads(message.body.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("Payload must be a JSON object")
        order_id_raw = payload["order_id"]
        total_cents = int(payload["total_cents"])
        event_id = str(payload.get("event_id") or f"charge-{order_id_raw}")
        order_uuid = uuid.UUID(str(order_id_raw))
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError, TypeError) as exc:
        logger.error("Poison billing message rejected to DLQ: %s", exc)
        await message.reject(requeue=False)
        return

    order_id_str = str(order_uuid)

    # 2. Acquire distributed Redis lock with TTL
    acquired = await acquire_order_lock(
        order_id_str, worker_id, ttl_seconds=settings.order_lock_ttl_seconds
    )
    if not acquired:
        logger.info("Lock busy for order %s; deferring redelivery", order_id_str)
        await asyncio.sleep(0.5)
        await message.nack(requeue=True)
        return

    try:
        await record_billing_attempt(order_id_str)
        factory = get_session_factory()
        async with factory() as session:
            res = await session.execute(
                select(Order).where(Order.id == order_uuid).with_for_update()
            )
            order = res.scalar_one_or_none()
            if order is None:
                raise LookupError(f"Order {order_id_str} not found in database")

            existing_res = await session.execute(
                select(LedgerEntry.id).where(
                    LedgerEntry.order_id == order.id,
                    LedgerEntry.entry_type == "CHARGE",
                )
            )
            if existing_res.scalar_one_or_none() is None:
                stmt = (
                    pg_insert(LedgerEntry)
                    .values(
                        order_id=order.id,
                        entry_type="CHARGE",
                        amount_cents=total_cents,
                        event_id=event_id,
                        created_at=datetime.now(UTC),
                    )
                    .on_conflict_do_nothing(constraint="uq_ledger_order_event")
                )
                await session.execute(stmt)

            if order.status in ("PENDING", "PAID"):
                order.status = "COMPLETED"
                order.updated_at = datetime.now(UTC)

            await session.commit()

        await message.ack()
    except Exception as exc:
        retry_count = int((message.headers or {}).get("x-retry-count", 0))
        logger.warning(
            "Billing error for order %s (attempt %d/%d): %s",
            order_id_str,
            retry_count + 1,
            settings.billing_max_retries + 1,
            exc,
        )
        if retry_count < settings.billing_max_retries:
            delay = settings.billing_retry_base_delay * (2**retry_count)
            await asyncio.sleep(delay)
            new_headers = dict(message.headers or {})
            new_headers["x-retry-count"] = retry_count + 1
            retry_msg = Message(
                body=message.body,
                content_type="application/json",
                delivery_mode=DeliveryMode.PERSISTENT,
                headers=new_headers,
            )
            await exchange.publish(retry_msg, routing_key=BILLING_ROUTING_KEY)
            await message.ack()
        else:
            logger.error(
                "Order %s exceeded max retries (%d); rejecting to DLQ",
                order_id_str,
                settings.billing_max_retries,
            )
            await message.reject(requeue=False)
    finally:
        await release_order_lock(order_id_str, worker_id)


async def _outbox_loop(stop_event: asyncio.Event) -> None:
    settings = get_settings()
    factory = get_session_factory()
    while not stop_event.is_set():
        try:
            await flush_outbox_events(factory)
        except Exception as exc:
            logger.debug("Billing outbox loop warning: %s", exc)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=settings.outbox_poll_interval)
        except TimeoutError:
            pass


async def run_billing_worker(stop_event: asyncio.Event | None = None) -> None:
    settings = get_settings()
    worker_id = f"billing-{uuid.uuid4().hex[:8]}"
    stop = stop_event or asyncio.Event()

    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    outbox_task = asyncio.create_task(_outbox_loop(stop))
    semaphore = asyncio.Semaphore(10)
    inflight: set[asyncio.Task[None]] = set()

    try:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=10)
        await declare_topology(channel)
        exchange = await channel.get_exchange(EVENTS_EXCHANGE)
        queue = await channel.get_queue(BILLING_QUEUE)

        async def _on_message(msg: aio_pika.abc.AbstractIncomingMessage) -> None:
            async def _wrapped() -> None:
                async with semaphore:
                    await process_billing_message(msg, exchange, worker_id)

            task = asyncio.create_task(_wrapped())
            inflight.add(task)
            task.add_done_callback(inflight.discard)

        await queue.consume(_on_message)
        logger.info("Billing worker %s started on queue %s", worker_id, BILLING_QUEUE)
        await stop.wait()
    finally:
        outbox_task.cancel()
        if inflight:
            await asyncio.gather(*inflight, return_exceptions=True)
        await connection.close()
        await close_redis()
        await dispose_engine()


def main() -> None:
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    stop_event = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    try:
        loop.run_until_complete(run_billing_worker(stop_event))
    finally:
        loop.close()


if __name__ == "__main__":
    main()
