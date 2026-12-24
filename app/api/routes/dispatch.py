"""Live dispatch telemetry endpoints (zone surge multiplier)."""

from typing import Annotated

from fastapi import APIRouter, Query, status
from pydantic import BaseModel

from app.api.deps import AsyncSessionDep, SettingsDep, TokenPayloadDep
from app.infrastructure.redis.client import get_redis
from app.services.surge import get_zone_surge_async

router = APIRouter(prefix="/api/dispatch", tags=["Dispatch"])


class SurgeZoneResponse(BaseModel):
    """Live demand/supply surge readout for a city grid cell."""

    zone_id: str
    demand: int
    supply: int
    surge_multiplier: float
    level: str
    calculated_at: str


@router.get(
    "/surge",
    response_model=SurgeZoneResponse,
    status_code=status.HTTP_200_OK,
    summary="Inspect live surge multiplier for a geographic coordinate's zone",
)
async def get_surge_for_location(
    lat: Annotated[float, Query(ge=-90.0, le=90.0)],
    lng: Annotated[float, Query(ge=-180.0, le=180.0)],
    _token: TokenPayloadDep,
    session: AsyncSessionDep,
    settings: SettingsDep,
) -> SurgeZoneResponse:
    snapshot = await get_zone_surge_async(
        session,
        get_redis(),
        lat=lat,
        lng=lng,
        settings=settings,
        use_cache=False,
    )
    return SurgeZoneResponse(**snapshot.to_dict())
