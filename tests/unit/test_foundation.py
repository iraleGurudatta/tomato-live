"""Unit tests for Tomato Live foundation (no external services required)."""

from pathlib import Path

import pytest
from alembic.config import Config
from httpx import AsyncClient
from pydantic import ValidationError

from app.core.config import Settings
from app.core.errors import AppError
from app.infrastructure.celery.celery_app import celery_app
from app.infrastructure.celery.tasks import health_ping
from app.main import create_app


def test_settings_load_defaults() -> None:
    settings = Settings(_env_file=None)
    assert settings.app_name == "Tomato Live"
    assert settings.rider_location_stale_seconds == 60
    assert settings.offer_expiry_seconds == 30
    assert settings.enable_eval_endpoints is False
    assert settings.database_url_async.startswith("postgresql+asyncpg://")
    assert settings.database_url_sync.startswith("postgresql+psycopg://")
    # SecretStr should never expose raw values in repr()
    assert "replace_with_webhook_secret" not in repr(settings.payment_webhook_secret)
    assert "replace_with_strong_random_secret" not in repr(settings.jwt_secret_key)


def test_settings_reject_invalid_database_schemes() -> None:
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            database_url_async="postgresql://user:pass@localhost:5432/db",
        )
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            database_url_sync="postgresql+asyncpg://user:pass@localhost:5432/db",
        )


async def test_health_endpoint_returns_ok(async_client: AsyncClient) -> None:
    response = await async_client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_docs_endpoint_is_accessible(async_client: AsyncClient) -> None:
    response = await async_client.get("/docs")
    assert response.status_code == 200
    assert "swagger" in response.text.lower()

    openapi = await async_client.get("/openapi.json")
    assert openapi.status_code == 200
    paths = openapi.json()["paths"]
    assert "/health" in paths
    assert "/ready" in paths
    # Verify all mandatory competition endpoints are registered
    for route in (
        "/api/orders",
        "/api/orders/{order_id}",
        "/api/orders/{order_id}/status",
        "/api/orders/{order_id}/track",
        "/api/riders/{rider_id}/location",
        "/api/riders/{rider_id}/offers",
        "/api/riders/{rider_id}/offers/{offer_id}/accept",
        "/api/payments/webhook",
        "/api/support/ask",
        "/api/eval/actors",
    ):
        assert route in paths


async def test_ready_endpoint_reports_ready_when_dependencies_ok(
    async_client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _always_ok() -> bool:
        return True

    monkeypatch.setattr("app.api.routes.health.check_async_db_health", _always_ok)
    monkeypatch.setattr("app.api.routes.health.check_redis_health", _always_ok)

    response = await async_client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "dependencies": {"database": "ok", "redis": "ok"},
    }


async def test_ready_endpoint_returns_503_when_dependency_unavailable(
    async_client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _db_down() -> bool:
        return False

    async def _redis_ok() -> bool:
        return True

    monkeypatch.setattr("app.api.routes.health.check_async_db_health", _db_down)
    monkeypatch.setattr("app.api.routes.health.check_redis_health", _redis_ok)

    response = await async_client.get("/ready")
    assert response.status_code == 503
    body = response.json()
    assert body == {
        "status": "not_ready",
        "dependencies": {"database": "unavailable", "redis": "ok"},
    }
    assert "postgresql" not in str(body).lower()
    assert "redis://" not in str(body).lower()


async def test_app_error_handler_returns_consistent_envelope(test_settings: Settings) -> None:
    app = create_app(settings=test_settings)

    @app.get("/_test/error")
    async def _raise_error() -> None:
        raise AppError("Sample failure", code="sample_error", status_code=400)

    from httpx import ASGITransport

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        response = await client.get("/_test/error")

    assert response.status_code == 400
    assert response.json() == {"error": {"code": "sample_error", "message": "Sample failure"}}


def test_celery_configuration_and_ping_task_direct() -> None:
    assert celery_app.conf.task_serializer == "json"
    assert celery_app.conf.result_serializer == "json"
    assert "json" in celery_app.conf.accept_content
    assert celery_app.conf.enable_utc is True
    assert celery_app.conf.task_acks_late is True
    assert "health.ping" in celery_app.tasks

    result = health_ping()
    assert result["status"] == "ok"
    assert result["task"] == "health.ping"
    assert "timestamp" in result


def test_alembic_config_points_to_migrations_dir() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    alembic_ini = repo_root / "alembic.ini"
    assert alembic_ini.exists()
    cfg = Config(str(alembic_ini))
    assert cfg.get_main_option("script_location") == "migrations"
