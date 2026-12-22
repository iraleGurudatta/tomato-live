"""FastAPI application factory and lifespan management."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes.auth import router as auth_router
from app.api.routes.eval import router as eval_router
from app.api.routes.health import router as health_router
from app.api.routes.orders import router as orders_router
from app.api.routes.payments import router as payments_router
from app.api.routes.riders import router as riders_router
from app.core.config import Settings, get_settings
from app.core.errors import register_exception_handlers
from app.core.logging import configure_logging
from app.database.session import close_async_db, init_async_db
from app.infrastructure.redis.client import close_redis, init_redis

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Initialize and cleanly tear down PostgreSQL and Redis clients."""
    settings: Settings = app.state.settings
    logger.info("Starting application", extra={"env": settings.app_env})
    init_async_db(settings)
    init_redis(settings)
    try:
        yield
    finally:
        logger.info("Shutting down application")
        await close_redis()
        await close_async_db()


def create_app(settings: Settings | None = None) -> FastAPI:
    """Construct the FastAPI application instance with foundation infrastructure only."""
    resolved_settings = settings or get_settings()
    configure_logging(resolved_settings.log_level)

    app = FastAPI(
        title=resolved_settings.app_name,
        version="0.1.0",
        description=(
            "Tomato Live backend (India AI Open 2026 Round 2). "
            "Stage 5 active: Auth, Eval Actors, Orders, Signed Payment Webhook, "
            "Redis GEO Locations, and Race-Safe Async Dispatch."
        ),
        debug=resolved_settings.app_debug,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings

    register_exception_handlers(app)
    app.include_router(health_router)
    app.include_router(auth_router)
    app.include_router(eval_router)
    app.include_router(orders_router)
    app.include_router(payments_router)
    app.include_router(riders_router)

    return app


app = create_app()
