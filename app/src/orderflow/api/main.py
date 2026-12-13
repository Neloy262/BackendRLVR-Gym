"""FastAPI main application entrypoint with background outbox relay."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import text

from orderflow.api import admin, orders, webhooks
from orderflow.cache import close_redis, get_redis
from orderflow.config import get_settings
from orderflow.db import dispose_engine, get_session_factory
from orderflow.mq import flush_outbox_events

logger = logging.getLogger(__name__)


async def _outbox_relay_loop(stop_event: asyncio.Event) -> None:
    settings = get_settings()
    factory = get_session_factory()
    while not stop_event.is_set():
        try:
            await flush_outbox_events(factory)
        except Exception as exc:
            logger.debug("Outbox relay iteration warning: %s", exc)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=settings.outbox_poll_interval)
        except TimeoutError:
            pass


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    stop_event = asyncio.Event()
    relay_task = asyncio.create_task(_outbox_relay_loop(stop_event))
    try:
        yield
    finally:
        stop_event.set()
        relay_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await relay_task
        await close_redis()
        await dispose_engine()


def create_app() -> FastAPI:
    application = FastAPI(
        title="OrderFlow API",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.include_router(orders.router)
    application.include_router(webhooks.router)
    application.include_router(admin.router)

    @application.get("/health")
    async def health() -> dict:
        factory = get_session_factory()
        async with factory() as session:
            await session.execute(text("SELECT 1"))
        redis_ok = await get_redis().ping()
        return {"status": "ok", "db": True, "redis": bool(redis_ok)}

    return application


app = create_app()
