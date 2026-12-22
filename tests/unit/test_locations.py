"""Unit tests for Stage 4 location schemas, RBAC, GEO parsing, and Beat schedule."""

import uuid

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from app.core.config import Settings
from app.core.security import create_access_token
from app.infrastructure.celery.celery_app import celery_app
from app.infrastructure.redis.geo import _normalize_geosearch_rows
from app.main import create_app
from app.models.actor import ActorRole
from app.schemas.location import RiderLocationUpdateRequest


def test_location_schema_rejects_invalid_and_non_finite_coords() -> None:
    ok = RiderLocationUpdateRequest(lat=18.5204, lng=73.8567, speed_kmh=24.5, heading=180.0)
    assert ok.lat == 18.5204

    for bad_kwargs in (
        {"lat": 91.0, "lng": 73.8},
        {"lat": -91.0, "lng": 73.8},
        {"lat": 18.5, "lng": 181.0},
        {"lat": 18.5, "lng": -181.0},
        {"lat": float("nan"), "lng": 73.8},
        {"lat": float("inf"), "lng": 73.8},
        {"lat": 18.5, "lng": float("-inf")},
        {"lat": 18.5, "lng": 73.8, "speed_kmh": -1.0},
        {"lat": 18.5, "lng": 73.8, "speed_kmh": 151.0},
        {"lat": 18.5, "lng": 73.8, "heading": 361.0},
    ):
        with pytest.raises(ValidationError):
            RiderLocationUpdateRequest(**bad_kwargs)


def test_normalize_geosearch_rows_swaps_lng_lat() -> None:
    rows = _normalize_geosearch_rows([["rider-1", "1.25", ("73.8567", "18.5204")]])
    assert len(rows) == 1
    assert rows[0].rider_id == "rider-1"
    assert rows[0].distance_km == 1.25
    assert rows[0].lng == 73.8567
    assert rows[0].lat == 18.5204


def test_celery_beat_registers_prune_stale_riders_every_30s() -> None:
    schedule = celery_app.conf.beat_schedule
    entry = schedule.get("prune-stale-riders-every-30s")
    assert entry is not None
    assert entry["task"] == "locations.prune_stale_riders"
    assert entry["schedule"] == 30.0
    assert "locations.prune_stale_riders" in celery_app.tasks


async def test_literal_nan_json_returns_422_not_500(test_settings: Settings) -> None:
    rider_id = uuid.uuid4()
    token = create_access_token(actor_id=rider_id, role=ActorRole.RIDER, settings=test_settings)
    app = create_app(settings=test_settings)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        resp = await client.post(
            f"/api/riders/{rider_id}/location",
            content=b'{"lat": NaN, "lng": 73.8567}',
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
            },
        )
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "validation_error"


async def test_location_rbac_ownership_without_db_queries(test_settings: Settings) -> None:
    rider_a = uuid.uuid4()
    rider_b = uuid.uuid4()
    customer_id = uuid.uuid4()

    token_a = create_access_token(actor_id=rider_a, role=ActorRole.RIDER, settings=test_settings)
    token_cust = create_access_token(
        actor_id=customer_id,
        role=ActorRole.CUSTOMER,
        settings=test_settings,
    )

    # Note: no lifespan DB/Redis init needed for auth/RBAC denials!
    app = create_app(settings=test_settings)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        missing = await client.post(
            f"/api/riders/{rider_a}/location",
            json={"lat": 18.52, "lng": 73.85},
        )
        assert missing.status_code == 401

        cross_rider = await client.post(
            f"/api/riders/{rider_b}/location",
            json={"lat": 18.52, "lng": 73.85},
            headers={"Authorization": f"Bearer {token_a}"},
        )
        assert cross_rider.status_code == 403
        assert cross_rider.json()["error"]["code"] == "FORBIDDEN"

        cust_denied = await client.post(
            f"/api/riders/{rider_a}/location",
            json={"lat": 18.52, "lng": 73.85},
            headers={"Authorization": f"Bearer {token_cust}"},
        )
        assert cust_denied.status_code == 403
        assert cust_denied.json()["error"]["code"] == "insufficient_role"
