"""Shared helpers and runtime context for hidden per-task graders."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import aio_pika
import httpx
import psycopg
import redis


class TcpBlipProxy:
    """Controllable async TCP proxy used to simulate genuine RabbitMQ network blips."""

    def __init__(
        self,
        listen_host: str,
        listen_port: int,
        target_host: str,
        target_port: int,
    ) -> None:
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_host = target_host
        self.target_port = target_port
        self._drop_traffic = False
        self._server: asyncio.Server | None = None
        self._active_writers: set[asyncio.StreamWriter] = set()
        self._tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client, self.listen_host, self.listen_port
        )

    async def stop(self) -> None:
        self.set_drop(True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    def set_drop(self, drop: bool) -> None:
        self._drop_traffic = drop
        if drop:
            for writer in list(self._active_writers):
                with contextlib.suppress(Exception):
                    writer.close()
            self._active_writers.clear()

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while not self._drop_traffic:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except Exception:
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    async def _handle_client(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        if self._drop_traffic:
            client_writer.close()
            return
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                self.target_host, self.target_port
            )
        except Exception:
            client_writer.close()
            return

        self._active_writers.add(client_writer)
        self._active_writers.add(upstream_writer)
        t1 = asyncio.create_task(self._pipe(client_reader, upstream_writer))
        t2 = asyncio.create_task(self._pipe(upstream_reader, client_writer))
        self._tasks.update({t1, t2})
        try:
            await asyncio.wait({t1, t2}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for t in (t1, t2):
                t.cancel()
                self._tasks.discard(t)
            for w in (client_writer, upstream_writer):
                self._active_writers.discard(w)
                with contextlib.suppress(Exception):
                    w.close()


@dataclass
class VerifierContext:
    task_id: str
    seed: int
    api_url: str
    eval_app_dir: Path
    database_url: str
    sync_database_url: str
    admin_database_url: str
    redis_url: str
    rabbitmq_url: str
    rabbitmq_mgmt_url: str
    mq_proxy: TcpBlipProxy | None = field(default=None)

    def pg_connect(self, autocommit: bool = False) -> psycopg.Connection:
        dsn = self.sync_database_url.replace("postgresql+psycopg://", "postgresql://")
        return psycopg.connect(dsn, autocommit=autocommit)

    def admin_connect(self, dbname: str = "env_active_db") -> psycopg.Connection:
        base = self.admin_database_url.replace("postgresql+psycopg://", "postgresql://")
        prefix = base.rsplit("/", 1)[0]
        return psycopg.connect(f"{prefix}/{dbname}", autocommit=True)

    def redis_client(self) -> redis.Redis:
        return redis.Redis.from_url(self.redis_url, decode_responses=True)

    def http_client(self, timeout: float = 10.0) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.api_url,
            timeout=timeout,
            trust_env=False,
        )

    def mq_queue_info(self, queue_name: str) -> dict[str, Any]:
        with httpx.Client(timeout=5.0, trust_env=False) as client:
            resp = client.get(f"{self.rabbitmq_mgmt_url}/queues/%2F/{queue_name}")
            if resp.status_code == 404:
                return {"messages": 0, "messages_ready": 0, "consumers": 0}
            resp.raise_for_status()
            return resp.json()

    def mq_queue_depth(self, queue_name: str) -> int:
        info = self.mq_queue_info(queue_name)
        return int(info.get("messages", 0))

    async def mq_queue_depth_live(self, queue_name: str) -> int:
        """Query exact real-time RabbitMQ message count via AMQP passive declare (0ms stats lag)."""
        conn = await aio_pika.connect_robust(self.rabbitmq_url, timeout=5.0)
        try:
            channel = await conn.channel()
            q = await channel.declare_queue(queue_name, passive=True)
            return int(q.declaration_result.message_count or 0)
        finally:
            await conn.close()

    def publish_mq_message(
        self,
        routing_key: str,
        payload: dict[str, Any] | str,
        exchange: str = "orderflow.events",
        headers: dict[str, Any] | None = None,
    ) -> None:
        raw_body = payload if isinstance(payload, str) else json.dumps(payload)
        body = {
            "properties": {
                "delivery_mode": 2,
                "content_type": "application/json",
                "headers": headers or {},
            },
            "routing_key": routing_key,
            "payload": raw_body,
            "payload_encoding": "string",
        }
        with httpx.Client(timeout=5.0, trust_env=False) as client:
            resp = client.post(
                f"{self.rabbitmq_mgmt_url}/exchanges/%2F/{exchange}/publish",
                json=body,
            )
            resp.raise_for_status()


async def wait_until(
    predicate: Callable[[], bool | Awaitable[bool]],
    timeout: float = 10.0,
    interval: float = 0.15,
    description: str = "condition",
) -> None:
    deadline = time.monotonic() + timeout
    last_exc: Exception | None = None
    while time.monotonic() < deadline:
        try:
            res = predicate()
            if asyncio.iscoroutine(res) or isinstance(res, Awaitable):
                res = await res
            if res:
                return
        except Exception as exc:
            last_exc = exc
        await asyncio.sleep(interval)
    detail = f" (last error: {last_exc})" if last_exc else ""
    raise AssertionError(f"Timed out after {timeout:.1f}s waiting for {description}{detail}")
