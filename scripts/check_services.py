"""Utility script to verify live PostgreSQL, Redis, and Celery worker connectivity."""

import asyncio
import sys

from app.core.config import get_settings
from app.database.session import (
    check_async_db_health,
    check_sync_db_health,
    close_async_db,
    close_sync_db,
    init_async_db,
)
from app.infrastructure.celery.tasks import health_ping
from app.infrastructure.redis.client import check_redis_health, close_redis, init_redis


async def _check_async_services() -> tuple[bool, bool]:
    settings = get_settings()
    init_async_db(settings)
    init_redis(settings)
    try:
        db_ok = await check_async_db_health()
        redis_ok = await check_redis_health()
        return db_ok, redis_ok
    finally:
        await close_redis()
        await close_async_db()


def main() -> int:
    settings = get_settings()

    async_db_ok, redis_ok = asyncio.run(_check_async_services())
    sync_db_ok = check_sync_db_health(settings)
    close_sync_db()

    celery_ok = False
    celery_result: object = None
    try:
        async_result = health_ping.delay()
        celery_result = async_result.get(timeout=15)
        celery_ok = isinstance(celery_result, dict) and celery_result.get("status") == "ok"
    except Exception as exc:
        celery_result = f"error: {type(exc).__name__}"

    print(f"async_postgres: {'ok' if async_db_ok else 'failed'}")
    print(f"sync_postgres:  {'ok' if sync_db_ok else 'failed'}")
    print(f"redis:          {'ok' if redis_ok else 'failed'}")
    print(f"celery_ping:    {'ok' if celery_ok else 'failed'} ({celery_result})")

    return 0 if all([async_db_ok, sync_db_ok, redis_ok, celery_ok]) else 1


if __name__ == "__main__":
    sys.exit(main())
