"""Exact competition contract schemas for POST /api/eval/actors."""

from pydantic import BaseModel, Field


class Coordinates(BaseModel):
    """Geographic center point for spawned evaluation actors."""

    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsRequest(BaseModel):
    """Request body for POST /api/eval/actors."""

    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=500)
    customers: int = Field(default=0, ge=0, le=500)
    near: Coordinates
    rider_capacity: int = Field(default=2, ge=1, le=50)


class EvalActorItem(BaseModel):
    """Spawned customer or restaurant actor token entry."""

    id: str
    token: str


class EvalRiderItem(BaseModel):
    """Spawned rider actor token entry including persisted capacity."""

    id: str
    token: str
    capacity: int


class EvalActorsResponse(BaseModel):
    """Exact response contract for POST /api/eval/actors."""

    riders: list[EvalRiderItem]
    restaurants: list[EvalActorItem]
    customers: list[EvalActorItem]
