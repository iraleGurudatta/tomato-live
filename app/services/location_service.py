"""Rider location ingestion and lookup logic kept 100% in Redis."""

import uuid

from fastapi import status
from redis.asyncio import Redis as AsyncRedis

from app.core.config import Settings
from app.core.errors import AppError
from app.core.security import TokenPayload
from app.infrastructure.redis.geo import get_rider_location, record_rider_location
from app.models.actor import ActorRole
from app.schemas.location import (
    RiderLocationReadResponse,
    RiderLocationUpdateRequest,
    RiderLocationUpdateResponse,
)


def authorize_rider_location_access(token: TokenPayload, rider_id: uuid.UUID) -> None:
    if token.role == ActorRole.ADMIN:
        return
    if token.role == ActorRole.RIDER:
        if token.sub != rider_id:
            raise AppError(
                "You may only access or update your own rider location.",
                code="FORBIDDEN",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        return
    raise AppError(
        "You do not have permission to perform this action.",
        code="insufficient_role",
        status_code=status.HTTP_403_FORBIDDEN,
    )


async def ingest_rider_location(
    redis: AsyncRedis,
    *,
    token: TokenPayload,
    rider_id: uuid.UUID,
    payload: RiderLocationUpdateRequest,
    settings: Settings,
) -> RiderLocationUpdateResponse:
    """Validate ownership from JWT and write GPS ping in one Redis pipeline (0 DB queries)."""
    authorize_rider_location_access(token, rider_id)
    rider_id_str = str(rider_id)
    updated_at, _active_orders = await record_rider_location(
        redis,
        rider_id=rider_id_str,
        lat=payload.lat,
        lng=payload.lng,
        speed_kmh=payload.speed_kmh,
        heading=payload.heading,
        ttl_seconds=settings.rider_location_stale_seconds,
    )
    return RiderLocationUpdateResponse(
        rider_id=rider_id_str,
        lat=payload.lat,
        lng=payload.lng,
        online=True,
        updated_at=updated_at,
    )


async def read_rider_location(
    redis: AsyncRedis,
    *,
    token: TokenPayload,
    rider_id: uuid.UUID,
) -> RiderLocationReadResponse:
    """Return a rider's last-known Redis location, online state, and age."""
    authorize_rider_location_access(token, rider_id)
    record = await get_rider_location(redis, str(rider_id))
    if record is None:
        raise AppError(
            "Rider location not found.",
            code="RIDER_LOCATION_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    return RiderLocationReadResponse(
        rider_id=record.rider_id,
        lat=record.lat,
        lng=record.lng,
        online=record.online,
        updated_at=record.updated_at,
        last_seen_seconds_ago=record.last_seen_seconds_ago,
        speed_kmh=record.speed_kmh,
        heading=record.heading,
    )
