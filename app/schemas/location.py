"""Pydantic v2 request and response schemas for rider location ingestion."""

from pydantic import BaseModel, Field


class RiderLocationUpdateRequest(BaseModel):
    """High-frequency GPS telemetry ping sent by a rider (~every 5 seconds)."""

    lat: float = Field(ge=-90.0, le=90.0, allow_inf_nan=False)
    lng: float = Field(ge=-180.0, le=180.0, allow_inf_nan=False)
    speed_kmh: float | None = Field(default=None, ge=0.0, le=150.0, allow_inf_nan=False)
    heading: float | None = Field(default=None, ge=0.0, le=360.0, allow_inf_nan=False)


class RiderLocationUpdateResponse(BaseModel):
    """Response contract for POST /api/riders/{id}/location."""

    rider_id: str
    lat: float
    lng: float
    online: bool
    updated_at: str


class RiderLocationReadResponse(BaseModel):
    """Response contract for GET /api/riders/{id}/location."""

    rider_id: str
    lat: float
    lng: float
    online: bool
    updated_at: str
    last_seen_seconds_ago: float
    speed_kmh: float | None = None
    heading: float | None = None
