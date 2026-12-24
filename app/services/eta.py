"""Pure, testable Haversine + phase-aware dynamic ETA calculation."""

import math
from dataclasses import dataclass

from app.models.order import OrderStatus

EARTH_RADIUS_KM = 6371.0
CITY_ROAD_TORTUOSITY = 1.3

DEFAULT_URBAN_SPEED_KMH = 24.0
MIN_URBAN_SPEED_KMH = 12.0
MAX_URBAN_SPEED_KMH = 45.0

PREP_BUFFER_SECONDS = 600  # 10 min for PLACED / ACCEPTED
DISPATCH_BUFFER_SECONDS = 180  # 3 min for READY awaiting rider
PICKUP_HANDOFF_BUFFER_SECONDS = 120  # 2 min for READY with assigned rider


@dataclass(frozen=True, slots=True)
class ETAResult:
    """Structured ETA estimate returned by tracking SSE and AI support."""

    eta_seconds: int
    eta_minutes: float
    distance_remaining_km: float
    speed_kmh_used: float


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute great-circle distance in kilometers between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    sin_half_phi = math.sin(d_phi / 2.0)
    sin_half_lambda = math.sin(d_lambda / 2.0)
    a = sin_half_phi * sin_half_phi + math.cos(phi1) * math.cos(phi2) * (
        sin_half_lambda * sin_half_lambda
    )
    a = min(1.0, max(0.0, a))
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return EARTH_RADIUS_KM * c


def road_distance_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Estimate city road distance by applying a 1.3x tortuosity multiplier."""
    return haversine_km(lat1, lng1, lat2, lng2) * CITY_ROAD_TORTUOSITY


def clamp_urban_speed_kmh(speed_kmh: float | None) -> float:
    """Clamp live rider speed to [12.0, 45.0] km/h, defaulting to 24.0 km/h."""
    if speed_kmh is None or not math.isfinite(speed_kmh):
        return DEFAULT_URBAN_SPEED_KMH
    return max(MIN_URBAN_SPEED_KMH, min(MAX_URBAN_SPEED_KMH, speed_kmh))


def _travel_seconds(distance_km: float, speed_kmh: float) -> float:
    if distance_km <= 0.0:
        return 0.0
    return (distance_km / speed_kmh) * 3600.0


def calculate_eta(
    *,
    status: OrderStatus | str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_id: str | None = None,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    rider_speed_kmh: float | None = None,
) -> ETAResult:
    """Calculate phase-aware ETA (never negative or NaN)."""
    order_status = OrderStatus(status) if isinstance(status, str) else status
    if order_status in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
        return ETAResult(
            eta_seconds=0,
            eta_minutes=0.0,
            distance_remaining_km=0.0,
            speed_kmh_used=0.0,
        )

    speed_used = clamp_urban_speed_kmh(rider_speed_kmh)
    has_rider_coords = (
        rider_lat is not None
        and rider_lng is not None
        and math.isfinite(rider_lat)
        and math.isfinite(rider_lng)
    )

    pickup_to_dropoff_km = road_distance_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    distance_remaining_km = pickup_to_dropoff_km
    total_seconds = 0.0

    if order_status == OrderStatus.PICKED_UP:
        if has_rider_coords:
            assert rider_lat is not None and rider_lng is not None
            distance_remaining_km = road_distance_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
        total_seconds = _travel_seconds(distance_remaining_km, speed_used)
    elif order_status == OrderStatus.READY and rider_id is not None:
        rider_to_pickup_km = 0.0
        if has_rider_coords:
            assert rider_lat is not None and rider_lng is not None
            rider_to_pickup_km = road_distance_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
        distance_remaining_km = rider_to_pickup_km + pickup_to_dropoff_km
        total_seconds = (
            _travel_seconds(rider_to_pickup_km, speed_used)
            + PICKUP_HANDOFF_BUFFER_SECONDS
            + _travel_seconds(pickup_to_dropoff_km, speed_used)
        )
    elif order_status == OrderStatus.READY:
        total_seconds = DISPATCH_BUFFER_SECONDS + _travel_seconds(pickup_to_dropoff_km, speed_used)
    else:
        # PLACED or ACCEPTED
        total_seconds = PREP_BUFFER_SECONDS + _travel_seconds(pickup_to_dropoff_km, speed_used)

    if not math.isfinite(total_seconds) or total_seconds < 0.0:
        total_seconds = 0.0
    if not math.isfinite(distance_remaining_km) or distance_remaining_km < 0.0:
        distance_remaining_km = 0.0

    eta_seconds = round(total_seconds)
    return ETAResult(
        eta_seconds=eta_seconds,
        eta_minutes=round(eta_seconds / 60.0, 1),
        distance_remaining_km=round(distance_remaining_km, 2),
        speed_kmh_used=round(speed_used, 1),
    )
