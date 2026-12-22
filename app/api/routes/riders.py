"""Rider telemetry endpoints kept 100% on Redis (zero PostgreSQL queries per ping)."""

import uuid

from fastapi import APIRouter, status

from app.api.deps import SettingsDep, TokenPayloadDep
from app.infrastructure.redis.client import get_redis
from app.schemas.location import (
    RiderLocationReadResponse,
    RiderLocationUpdateRequest,
    RiderLocationUpdateResponse,
)
from app.services import location_service

router = APIRouter(prefix="/api/riders", tags=["Riders"])


@router.post(
    "/{rider_id}/location",
    response_model=RiderLocationUpdateResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest rider GPS location into Redis GEO and refresh heartbeat TTL",
)
async def update_rider_location(
    rider_id: uuid.UUID,
    payload: RiderLocationUpdateRequest,
    token: TokenPayloadDep,
    settings: SettingsDep,
) -> RiderLocationUpdateResponse:
    location_service.authorize_rider_location_access(token, rider_id)
    return await location_service.ingest_rider_location(
        get_redis(),
        token=token,
        rider_id=rider_id,
        payload=payload,
        settings=settings,
    )


@router.get(
    "/{rider_id}/location",
    response_model=RiderLocationReadResponse,
    status_code=status.HTTP_200_OK,
    summary="Read rider's last-known location and online status from Redis",
)
async def get_rider_location(
    rider_id: uuid.UUID,
    token: TokenPayloadDep,
) -> RiderLocationReadResponse:
    location_service.authorize_rider_location_access(token, rider_id)
    return await location_service.read_rider_location(
        get_redis(),
        token=token,
        rider_id=rider_id,
    )
