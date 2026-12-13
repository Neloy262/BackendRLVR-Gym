"""Redis pricing cache, idempotency helpers, and distributed locks."""

from __future__ import annotations

import redis.asyncio as aioredis

from orderflow.config import get_settings

_redis_client: aioredis.Redis | None = None

_RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""


def get_redis() -> aioredis.Redis:
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _redis_client


async def close_redis() -> None:
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


def price_cache_key(sku: str) -> str:
    return f"price:{sku}"


def order_lock_key(order_id: str) -> str:
    return f"lock:order:{order_id}"


async def get_cached_price(sku: str) -> int | None:
    client = get_redis()
    val = await client.get(price_cache_key(sku))
    if val is None:
        return None
    try:
        return int(val)
    except ValueError:
        return None


async def set_cached_price(sku: str, price_cents: int, ttl_seconds: int | None = None) -> None:
    settings = get_settings()
    ttl = ttl_seconds if ttl_seconds is not None else settings.price_cache_ttl_seconds
    client = get_redis()
    await client.set(price_cache_key(sku), str(price_cents), ex=ttl)


async def invalidate_cached_price(sku: str) -> None:
    client = get_redis()
    await client.delete(price_cache_key(sku))


async def acquire_order_lock(
    order_id: str, owner: str, ttl_seconds: int | None = None
) -> bool:
    settings = get_settings()
    ttl = ttl_seconds if ttl_seconds is not None else settings.order_lock_ttl_seconds
    client = get_redis()
    acquired = await client.set(order_lock_key(order_id), owner, nx=True, ex=ttl)
    return bool(acquired)


async def release_order_lock(order_id: str, owner: str) -> bool:
    client = get_redis()
    result = await client.eval(_RELEASE_LOCK_LUA, 1, order_lock_key(order_id), owner)
    return bool(result)


async def record_billing_attempt(order_id: str) -> int:
    client = get_redis()
    return int(await client.incr(f"billing:attempts:{order_id}"))
