"""Shared pytest fixtures for Tomato Live foundation tests."""

from collections.abc import AsyncGenerator

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import Settings, get_settings
from app.main import create_app


@pytest.fixture
def test_settings() -> Settings:
    """Provide deterministic test settings without relying on external `.env` files."""
    get_settings.cache_clear()
    return Settings(
        app_env="test",
        log_level="WARNING",
        enable_eval_endpoints=False,
    )


@pytest.fixture
async def async_client(test_settings: Settings) -> AsyncGenerator[AsyncClient, None]:
    """Yield an HTTPX AsyncClient wired to the FastAPI app with lifespan active."""
    app = create_app(settings=test_settings)
    transport = ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client,
    ):
        yield client
