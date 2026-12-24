"""Pure 2-order route batching eligibility and scoring logic."""

import uuid
from dataclasses import dataclass

from app.models.order import OrderStatus
from app.services.eta import haversine_km


@dataclass(frozen=True, slots=True)
class BatchEvaluation:
    """Result when a new READY order can be safely batched onto an existing rider order."""

    partner_order_id: uuid.UUID
    pickup_distance_km: float
    detour_km: float


def evaluate_batch_candidate(
    *,
    existing_order_id: uuid.UUID,
    existing_status: str,
    existing_pickup_lat: float,
    existing_pickup_lng: float,
    existing_dropoff_lat: float,
    existing_dropoff_lng: float,
    new_pickup_lat: float,
    new_pickup_lng: float,
    new_dropoff_lat: float,
    new_dropoff_lng: float,
    max_pickup_distance_km: float,
    max_detour_km: float,
) -> BatchEvaluation | None:
    """Check whether two orders share a tight pickup and low-detour delivery corridor."""
    # Only batch while the rider has NOT yet picked up the first order.
    if existing_status != OrderStatus.READY.value:
        return None

    pickup_dist_km = haversine_km(
        existing_pickup_lat,
        existing_pickup_lng,
        new_pickup_lat,
        new_pickup_lng,
    )
    if pickup_dist_km > max_pickup_distance_km:
        return None

    direct_existing_km = haversine_km(
        existing_pickup_lat,
        existing_pickup_lng,
        existing_dropoff_lat,
        existing_dropoff_lng,
    )
    direct_new_km = haversine_km(
        new_pickup_lat,
        new_pickup_lng,
        new_dropoff_lat,
        new_dropoff_lng,
    )

    # Compare both dropoff sequences and choose the shorter total batched route.
    route_existing_then_new = haversine_km(
        new_pickup_lat,
        new_pickup_lng,
        existing_dropoff_lat,
        existing_dropoff_lng,
    ) + haversine_km(
        existing_dropoff_lat,
        existing_dropoff_lng,
        new_dropoff_lat,
        new_dropoff_lng,
    )
    route_new_then_existing = haversine_km(
        new_pickup_lat,
        new_pickup_lng,
        new_dropoff_lat,
        new_dropoff_lng,
    ) + haversine_km(
        new_dropoff_lat,
        new_dropoff_lng,
        existing_dropoff_lat,
        existing_dropoff_lng,
    )
    best_batched_km = min(route_existing_then_new, route_new_then_existing)
    longer_direct_km = max(direct_existing_km, direct_new_km)
    detour_km = max(0.0, best_batched_km - longer_direct_km)

    if detour_km > max_detour_km:
        return None

    return BatchEvaluation(
        partner_order_id=existing_order_id,
        pickup_distance_km=round(pickup_dist_km, 3),
        detour_km=round(detour_km, 3),
    )
