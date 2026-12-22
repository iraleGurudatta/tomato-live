"""Async (FastAPI) and sync (Celery) Redis client lifecycle and readiness check."""

import logging

from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

from app.core.config import Settings

logger = logging.getLogger(__name__)

_redis_client: AsyncRedis | None = None
_sync_redis_client: SyncRedis | None = None


def init_redis(settings: Settings) -> AsyncRedis:
    """Create the shared async Redis client without blocking on network I/O."""
    global _redis_client
    if _redis_client is None:
        _redis_client = AsyncRedis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
            socket_timeout=settings.redis_socket_timeout_seconds,
            socket_connect_timeout=settings.redis_socket_timeout_seconds,
            health_check_interval=30,
        )
    return _redis_client


def get_redis() -> AsyncRedis:
    """Return the initialized async Redis client."""
    if _redis_client is None:
        raise RuntimeError("Redis client has not been initialized.")
    return _redis_client


async def close_redis() -> None:
    """Gracefully close the async Redis client and connection pool."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
    _redis_client = None


async def check_redis_health() -> bool:
    """Verify Redis connectivity with a lightweight PING command."""
    if _redis_client is None:
        return False
    try:
        return bool(await _redis_client.ping())
    except (RedisError, OSError):
        logger.warning("Redis readiness check failed")
        return False


def init_sync_redis(settings: Settings) -> SyncRedis:
    """Create the shared synchronous Redis client for Celery workers and Beat tasks."""
    global _sync_redis_client
    if _sync_redis_client is None:
        _sync_redis_client = SyncRedis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
            socket_timeout=settings.redis_socket_timeout_seconds,
            socket_connect_timeout=settings.redis_socket_timeout_seconds,
            health_check_interval=30,
        )
    return _sync_redis_client


def get_sync_redis() -> SyncRedis:
    """Return the initialized synchronous Redis client."""
    if _sync_redis_client is None:
        raise RuntimeError("Synchronous Redis client has not been initialized.")
    return _sync_redis_client


def close_sync_redis() -> None:
    """Close the synchronous Redis client and connection pool."""
    global _sync_redis_client
    if _sync_redis_client is not None:
        _sync_redis_client.close()
    _sync_redis_client = None
