"""RabbitMQ topology, publisher, and outbox relay helpers."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orderflow.config import get_settings
from orderflow.models import OutboxEvent

logger = logging.getLogger(__name__)

EVENTS_EXCHANGE = "orderflow.events"
DLX_EXCHANGE = "orderflow.dlx"

BILLING_QUEUE = "billing.orders"
BILLING_DLQ = "billing.dlq"
BILLING_ROUTING_KEY = "order.created"

WEBHOOK_QUEUE = "webhook.dispatch"
WEBHOOK_DLQ = "webhook.dlq"
WEBHOOK_ROUTING_KEY = "webhook.dispatch"


async def declare_topology(channel: aio_pika.abc.AbstractChannel) -> None:
    """Idempotently declare exchanges, main queues, DLQs, and bindings."""
    events_exchange = await channel.declare_exchange(
        EVENTS_EXCHANGE, ExchangeType.TOPIC, durable=True
    )
    dlx_exchange = await channel.declare_exchange(
        DLX_EXCHANGE, ExchangeType.DIRECT, durable=True
    )

    billing_dlq = await channel.declare_queue(BILLING_DLQ, durable=True)
    await billing_dlq.bind(dlx_exchange, routing_key=BILLING_DLQ)

    billing_queue = await channel.declare_queue(
        BILLING_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_EXCHANGE,
            "x-dead-letter-routing-key": BILLING_DLQ,
        },
    )
    await billing_queue.bind(events_exchange, routing_key=BILLING_ROUTING_KEY)

    webhook_dlq = await channel.declare_queue(WEBHOOK_DLQ, durable=True)
    await webhook_dlq.bind(dlx_exchange, routing_key=WEBHOOK_DLQ)

    webhook_queue = await channel.declare_queue(
        WEBHOOK_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_EXCHANGE,
            "x-dead-letter-routing-key": WEBHOOK_DLQ,
        },
    )
    await webhook_queue.bind(events_exchange, routing_key=WEBHOOK_ROUTING_KEY)


async def publish_event(
    routing_key: str,
    payload: dict[str, Any],
    headers: dict[str, Any] | None = None,
    rabbitmq_url: str | None = None,
) -> None:
    """Publish a durable JSON event to the main topic exchange."""
    url = rabbitmq_url or get_settings().rabbitmq_url
    connection = await aio_pika.connect_robust(url, timeout=3.0)
    try:
        channel = await connection.channel()
        await declare_topology(channel)
        exchange = await channel.get_exchange(EVENTS_EXCHANGE)
        body = json.dumps(payload).encode("utf-8")
        message = Message(
            body=body,
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            headers=headers or {},
        )
        await exchange.publish(message, routing_key=routing_key)
    finally:
        await connection.close()


async def flush_outbox_events(
    session_factory: async_sessionmaker[AsyncSession],
    batch_size: int = 50,
) -> int:
    """Publish pending outbox events to RabbitMQ with retry tracking."""
    published_count = 0
    async with session_factory() as session:
        result = await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.published.is_(False))
            .order_by(OutboxEvent.id.asc())
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
        events = list(result.scalars().all())
        if not events:
            return 0

        url = get_settings().rabbitmq_url
        try:
            connection = await aio_pika.connect_robust(url, timeout=2.0)
        except Exception as exc:
            logger.warning("Outbox relay could not connect to RabbitMQ: %s", exc)
            for evt in events:
                evt.retry_count += 1
            await session.commit()
            return 0

        try:
            channel = await connection.channel()
            await declare_topology(channel)
            exchange = await channel.get_exchange(EVENTS_EXCHANGE)
            for evt in events:
                try:
                    msg = Message(
                        body=json.dumps(evt.payload).encode("utf-8"),
                        content_type="application/json",
                        delivery_mode=DeliveryMode.PERSISTENT,
                    )
                    await exchange.publish(msg, routing_key=evt.routing_key)
                    evt.published = True
                    evt.published_at = datetime.now(UTC)
                    published_count += 1
                except Exception as exc:
                    logger.warning("Failed to publish outbox event %s: %s", evt.id, exc)
                    evt.retry_count += 1
            await session.commit()
        finally:
            await connection.close()

    return published_count
