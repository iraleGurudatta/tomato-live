"""Integration tests requiring live PostgreSQL, Redis, and Celery worker."""

from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from httpx import AsyncClient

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


@pytest.mark.integration
async def test_live_async_database_connection() -> None:
    settings = get_settings()
    init_async_db(settings)
    try:
        assert await check_async_db_health() is True
    finally:
        await close_async_db()


@pytest.mark.integration
def test_live_sync_database_connection() -> None:
    settings = get_settings()
    try:
        assert check_sync_db_health(settings) is True
    finally:
        close_sync_db()


@pytest.mark.integration
async def test_live_redis_connection() -> None:
    settings = get_settings()
    init_redis(settings)
    try:
        assert await check_redis_health() is True
    finally:
        await close_redis()


@pytest.mark.integration
async def test_live_ready_endpoint(async_client: AsyncClient) -> None:
    response = await async_client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "dependencies": {"database": "ok", "redis": "ok"},
    }


@pytest.mark.integration
def test_live_celery_worker_executes_health_ping() -> None:
    async_result = health_ping.delay()
    payload = async_result.get(timeout=15)
    assert payload["status"] == "ok"
    assert payload["task"] == "health.ping"


@pytest.mark.integration
def test_live_alembic_empty_migration_environment() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    cfg = Config(str(repo_root / "alembic.ini"))
    # Verify Alembic can connect to PostgreSQL and inspect/apply empty revision graph.
    command.current(cfg)
    command.upgrade(cfg, "head")
