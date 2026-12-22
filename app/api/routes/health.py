"""Infrastructure liveness and readiness probe endpoints."""

from typing import Literal

from fastapi import APIRouter, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.database.session import check_async_db_health
from app.infrastructure.redis.client import check_redis_health

router = APIRouter(tags=["Infrastructure"])

DependencyStatus = Literal["ok", "unavailable"]


class HealthResponse(BaseModel):
    """Response contract for process liveness."""

    status: Literal["ok"]


class DependencyHealth(BaseModel):
    """Per-dependency readiness state without exposing credentials or internals."""

    database: DependencyStatus
    redis: DependencyStatus


class ReadinessResponse(BaseModel):
    """Response contract for dependency readiness."""

    status: Literal["ready", "not_ready"]
    dependencies: DependencyHealth


@router.get(
    "/health",
    response_model=HealthResponse,
    status_code=status.HTTP_200_OK,
    summary="Application liveness check",
)
async def health_check() -> HealthResponse:
    """Confirm the FastAPI process is running."""
    return HealthResponse(status="ok")


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    responses={
        status.HTTP_200_OK: {"model": ReadinessResponse},
        status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ReadinessResponse},
    },
    summary="Application readiness check",
)
async def readiness_check() -> JSONResponse:
    """Verify PostgreSQL and Redis connectivity without exposing connection details."""
    db_ok = await check_async_db_health()
    redis_ok = await check_redis_health()

    deps = DependencyHealth(
        database="ok" if db_ok else "unavailable",
        redis="ok" if redis_ok else "unavailable",
    )

    if db_ok and redis_ok:
        payload = ReadinessResponse(status="ready", dependencies=deps)
        return JSONResponse(status_code=status.HTTP_200_OK, content=payload.model_dump())

    payload = ReadinessResponse(status="not_ready", dependencies=deps)
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content=payload.model_dump(),
    )
