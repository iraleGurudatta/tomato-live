"""Rider telemetry and dispatch-offer endpoints."""

import uuid

from fastapi import APIRouter, status

from app.api.deps import AsyncSessionDep, SettingsDep, TokenPayloadDep
from app.infrastructure.redis.client import get_redis
from app.schemas.dispatch import OfferActionResponse, RiderOffersResponse
from app.schemas.location import (
    RiderLocationReadResponse,
    RiderLocationUpdateRequest,
    RiderLocationUpdateResponse,
)
from app.services import dispatch, location_service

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


@router.get(
    "/{rider_id}/offers",
    response_model=RiderOffersResponse,
    status_code=status.HTTP_200_OK,
    summary="List active non-expired PENDING dispatch offers for a rider",
)
async def get_rider_offers(
    rider_id: uuid.UUID,
    token: TokenPayloadDep,
    session: AsyncSessionDep,
) -> RiderOffersResponse:
    return await dispatch.list_rider_offers(
        session,
        token=token,
        rider_id=rider_id,
    )


@router.post(
    "/{rider_id}/offers/{offer_id}/accept",
    response_model=OfferActionResponse,
    status_code=status.HTTP_200_OK,
    summary="Atomically accept a dispatch offer under strict PostgreSQL lock ordering",
)
async def accept_rider_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    token: TokenPayloadDep,
    session: AsyncSessionDep,
) -> OfferActionResponse:
    dispatch.authorize_rider_offer_mutation(token, rider_id)
    return await dispatch.accept_offer(
        session,
        get_redis(),
        token=token,
        rider_id=rider_id,
        offer_id=offer_id,
    )


@router.post(
    "/{rider_id}/offers/{offer_id}/decline",
    response_model=OfferActionResponse,
    status_code=status.HTTP_200_OK,
    summary="Decline a dispatch offer and immediately trigger redispatch",
)
async def decline_rider_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    token: TokenPayloadDep,
    session: AsyncSessionDep,
) -> OfferActionResponse:
    dispatch.authorize_rider_offer_mutation(token, rider_id)
    return await dispatch.decline_offer(
        session,
        token=token,
        rider_id=rider_id,
        offer_id=offer_id,
    )
