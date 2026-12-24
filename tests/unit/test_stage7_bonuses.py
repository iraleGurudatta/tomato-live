"""Unit tests for Stage 7 bonus features: rate limit routing, surge math, and batching."""

import uuid

from app.core.config import Settings
from app.middleware.rate_limit import resolve_bucket_and_limit
from app.services.batching import evaluate_batch_candidate
from app.services.surge import (
    compute_surge_multiplier,
    widened_search_radius_km,
    zone_bounds,
    zone_id_for_coords,
)


def test_rate_limit_buckets_and_exemptions() -> None:
    settings = Settings(_env_file=None)
    assert resolve_bucket_and_limit("/health", settings) is None
    assert resolve_bucket_and_limit("/ready", settings) is None
    assert resolve_bucket_and_limit("/docs", settings) is None
    assert resolve_bucket_and_limit("/openapi.json", settings) is None
    assert resolve_bucket_and_limit("/api/payments/webhook", settings) is None
    assert resolve_bucket_and_limit("/api/eval/actors", settings) is None

    assert resolve_bucket_and_limit("/api/auth/login", settings) == ("auth", 30)
    assert resolve_bucket_and_limit("/api/auth/register", settings) == ("auth", 30)
    assert resolve_bucket_and_limit("/api/support/ask", settings) == ("support", 30)
    assert resolve_bucket_and_limit("/api/orders", settings) == ("default", 300)
    assert resolve_bucket_and_limit("/api/riders/123/location", settings) == ("default", 300)


def test_surge_zone_and_multiplier_thresholds() -> None:
    z1 = zone_id_for_coords(18.5204, 73.8567)
    z2 = zone_id_for_coords(18.5210, 73.8570)
    assert z1 == z2
    lat_min, lat_max, lng_min, lng_max = zone_bounds(18.5204, 73.8567)
    assert lat_min <= 18.5204 < lat_max
    assert lng_min <= 73.8567 < lng_max

    assert compute_surge_multiplier(0, 10) == (1.0, "NORMAL")
    assert compute_surge_multiplier(4, 10) == (1.0, "NORMAL")
    assert compute_surge_multiplier(8, 10) == (1.0, "NORMAL")
    assert compute_surge_multiplier(12, 10) == (1.25, "MODERATE")
    assert compute_surge_multiplier(20, 10) == (1.5, "HIGH")
    assert compute_surge_multiplier(30, 10) == (2.0, "PEAK")
    assert compute_surge_multiplier(3, 0) == (2.0, "PEAK")

    assert widened_search_radius_km(5.0, 20.0, 1.0) == 5.0
    assert widened_search_radius_km(5.0, 20.0, 1.5) == 7.5
    assert widened_search_radius_km(15.0, 20.0, 2.0) == 20.0


def test_batching_eligibility_and_detour_guard() -> None:
    partner_id = uuid.uuid4()
    pickup_lat, pickup_lng = 18.5204, 73.8567

    # Same restaurant, same corridor (~0.2 km detour) -> eligible!
    ok = evaluate_batch_candidate(
        existing_order_id=partner_id,
        existing_status="READY",
        existing_pickup_lat=pickup_lat,
        existing_pickup_lng=pickup_lng,
        existing_dropoff_lat=18.5350,
        existing_dropoff_lng=73.8567,
        new_pickup_lat=pickup_lat + 0.0005,
        new_pickup_lng=pickup_lng,
        new_dropoff_lat=18.5380,
        new_dropoff_lng=73.8570,
        max_pickup_distance_km=0.4,
        max_detour_km=1.5,
    )
    assert ok is not None
    assert ok.partner_order_id == partner_id
    assert ok.detour_km <= 1.5

    # Partner already PICKED_UP -> ineligible
    picked = evaluate_batch_candidate(
        existing_order_id=partner_id,
        existing_status="PICKED_UP",
        existing_pickup_lat=pickup_lat,
        existing_pickup_lng=pickup_lng,
        existing_dropoff_lat=18.5350,
        existing_dropoff_lng=73.8567,
        new_pickup_lat=pickup_lat,
        new_pickup_lng=pickup_lng,
        new_dropoff_lat=18.5380,
        new_dropoff_lng=73.8570,
        max_pickup_distance_km=0.4,
        max_detour_km=1.5,
    )
    assert picked is None

    # Pickup too far (> 0.4 km) -> ineligible
    far_pickup = evaluate_batch_candidate(
        existing_order_id=partner_id,
        existing_status="READY",
        existing_pickup_lat=pickup_lat,
        existing_pickup_lng=pickup_lng,
        existing_dropoff_lat=18.5350,
        existing_dropoff_lng=73.8567,
        new_pickup_lat=pickup_lat + 0.01,
        new_pickup_lng=pickup_lng,
        new_dropoff_lat=18.5380,
        new_dropoff_lng=73.8570,
        max_pickup_distance_km=0.4,
        max_detour_km=1.5,
    )
    assert far_pickup is None

    # Opposite direction (> 1.5 km detour) -> ineligible
    opposite = evaluate_batch_candidate(
        existing_order_id=partner_id,
        existing_status="READY",
        existing_pickup_lat=pickup_lat,
        existing_pickup_lng=pickup_lng,
        existing_dropoff_lat=18.5450,
        existing_dropoff_lng=73.8567,
        new_pickup_lat=pickup_lat,
        new_pickup_lng=pickup_lng,
        new_dropoff_lat=18.4950,
        new_dropoff_lng=73.8567,
        max_pickup_distance_km=0.4,
        max_detour_km=1.5,
    )
    assert opposite is None
