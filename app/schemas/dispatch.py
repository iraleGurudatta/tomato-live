"""Pydantic v2 schemas matching the exact competition rider-offer contracts."""

from pydantic import BaseModel


class RiderOfferItem(BaseModel):
    """Exact offer entry required by GET /api/riders/{id}/offers."""

    offer_id: str
    order_id: str


class RiderOffersResponse(BaseModel):
    """Exact response contract for GET /api/riders/{id}/offers."""

    offers: list[RiderOfferItem]


class OfferActionResponse(BaseModel):
    """Response returned by offer accept and decline actions."""

    offer_id: str
    order_id: str
    rider_id: str
    status: str
