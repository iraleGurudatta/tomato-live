"""Redis distributed lock (token-checked Lua release) and active-order set helpers."""

import logging
import secrets
from collections.abc import Generator
from contextlib import contextmanager

from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

from app.infrastructure.redis.geo import rider_active_orders_key

logger = logging.getLogger(__name__)

DISPATCH_LOCK_PREFIX = "lock:dispatch:order:"

# Release lock strictly if our token still owns it (prevents deleting another worker's lock).
_RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""


def dispatch_order_lock_key(order_id: str) -> str:
    """Return Redis distributed lock key for per-order dispatch coordination."""
    return f"{DISPATCH_LOCK_PREFIX}{order_id}"


@contextmanager
def acquire_dispatch_lock(
    redis: SyncRedis,
    order_id: str,
    *,
    ttl_seconds: int = 15,
) -> Generator[bool, None, None]:
    """Acquire a non-blocking per-order Redis NX EX lock and safely release it."""
    key = dispatch_order_lock_key(order_id)
    token = secrets.token_hex(16)
    acquired = bool(redis.set(key, token, nx=True, ex=ttl_seconds))
    try:
        yield acquired
    finally:
        if acquired:
            try:
                redis.eval(_RELEASE_LOCK_LUA, 1, key, token)
            except (RedisError, OSError):
                logger.warning("Failed to release dispatch lock", extra={"order_id": order_id})


async def add_rider_active_order_async(
    redis: AsyncRedis,
    rider_id: str,
    order_id: str,
) -> None:
    """Best-effort SADD to enable live rider location Pub/Sub fan-out for this order."""
    try:
        await redis.sadd(rider_active_orders_key(rider_id), order_id)
    except (RedisError, OSError):
        logger.warning(
            "Failed to add order to rider active_orders set",
            extra={"rider_id": rider_id, "order_id": order_id},
        )


async def remove_rider_active_order_async(
    redis: AsyncRedis,
    rider_id: str,
    order_id: str,
) -> None:
    """Best-effort SREM when an order is delivered or cancelled."""
    try:
        await redis.srem(rider_active_orders_key(rider_id), order_id)
    except (RedisError, OSError):
        logger.warning(
            "Failed to remove order from rider active_orders set",
            extra={"rider_id": rider_id, "order_id": order_id},
        )
