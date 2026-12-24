"""Spatial grid surge-multiplier computation with short Redis caching."""

import contextlib
import json
import math
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.infrastructure.redis.geo import (
    find_nearest_online_riders,
    find_nearest_online_riders_sync,
)
from app.models.actor import Rider
from app.models.dispatch import DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus

ZONE_DEG_SIZE = 0.02  # ~2.2 km x 2.2 km grid cell near the equator/India
SURGE_CACHE_TTL_SECONDS = 8
SURGE_CACHE_PREFIX = "surge:"


@dataclass(frozen=True, slots=True)
class SurgeSnapshot:
    """Computed demand/supply surge state for one spatial grid zone."""

    zone_id: str
    demand: int
    supply: int
    surge_multiplier: float
    level: str
    calculated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "demand": self.demand,
            "supply": self.supply,
            "surge_multiplier": self.surge_multiplier,
            "level": self.level,
            "calculated_at": self.calculated_at,
        }


def zone_id_for_coords(lat: float, lng: float) -> str:
    """Map WGS84 coordinates into a deterministic ~2.2 km spatial grid cell ID."""
    lat_bucket = math.floor(lat / ZONE_DEG_SIZE)
    lng_bucket = math.floor(lng / ZONE_DEG_SIZE)
    return f"zone:{lat_bucket}:{lng_bucket}"


def zone_bounds(lat: float, lng: float) -> tuple[float, float, float, float]:
    """Return `(lat_min, lat_max, lng_min, lng_max)` for the cell containing `(lat, lng)`."""
    lat_bucket = math.floor(lat / ZONE_DEG_SIZE)
    lng_bucket = math.floor(lng / ZONE_DEG_SIZE)
    lat_min = round(lat_bucket * ZONE_DEG_SIZE, 6)
    lat_max = round((lat_bucket + 1) * ZONE_DEG_SIZE, 6)
    lng_min = round(lng_bucket * ZONE_DEG_SIZE, 6)
    lng_max = round((lng_bucket + 1) * ZONE_DEG_SIZE, 6)
    return lat_min, lat_max, lng_min, lng_max


def compute_surge_multiplier(demand: int, supply: int) -> tuple[float, str]:
    """Compute discrete surge multiplier and human-readable level from demand/supply."""
    if demand <= 0:
        return 1.0, "NORMAL"
    if supply <= 0:
        return 2.0, "PEAK"

    ratio = demand / supply
    if ratio <= 0.8:
        return 1.0, "NORMAL"
    if ratio <= 1.5:
        return 1.25, "MODERATE"
    if ratio <= 2.5:
        return 1.5, "HIGH"
    return 2.0, "PEAK"


def widened_search_radius_km(
    base_radius_km: float,
    max_radius_km: float,
    surge_multiplier: float,
) -> float:
    """Expand initial search radius proportionally during surge, capped at max radius."""
    if surge_multiplier <= 1.0:
        return base_radius_km
    return min(max_radius_km, round(base_radius_km * min(surge_multiplier, 1.8), 3))


def _demand_statements(
    lat_min: float,
    lat_max: float,
    lng_min: float,
    lng_max: float,
    now: datetime,
) -> tuple[Any, Any]:
    unassigned_ready_stmt = (
        select(func.count())
        .select_from(Order)
        .where(
            Order.status == OrderStatus.READY.value,
            Order.rider_id.is_(None),
            Order.pickup_lat >= lat_min,
            Order.pickup_lat < lat_max,
            Order.pickup_lng >= lng_min,
            Order.pickup_lng < lng_max,
        )
    )
    active_pending_stmt = (
        select(func.count())
        .select_from(DispatchOffer)
        .join(Order, Order.id == DispatchOffer.order_id)
        .where(
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
            Order.pickup_lat >= lat_min,
            Order.pickup_lat < lat_max,
            Order.pickup_lng >= lng_min,
            Order.pickup_lng < lng_max,
        )
    )
    return unassigned_ready_stmt, active_pending_stmt


def get_zone_surge_sync(
    session: Session,
    redis: SyncRedis,
    *,
    lat: float,
    lng: float,
    settings: Settings,
    use_cache: bool = True,
) -> SurgeSnapshot:
    """Compute (or return cached) zone surge state inside Celery dispatch."""
    zone_id = zone_id_for_coords(lat, lng)
    cache_key = f"{SURGE_CACHE_PREFIX}{zone_id}"

    if use_cache:
        with contextlib.suppress(RedisError, OSError, json.JSONDecodeError, KeyError, TypeError):
            cached = redis.get(cache_key)
            if isinstance(cached, str):
                data = json.loads(cached)
                return SurgeSnapshot(**data)

    now = datetime.now(tz=UTC)
    lat_min, lat_max, lng_min, lng_max = zone_bounds(lat, lng)
    ready_stmt, pending_stmt = _demand_statements(lat_min, lat_max, lng_min, lng_max, now)
    demand = int(session.execute(ready_stmt).scalar_one()) + int(
        session.execute(pending_stmt).scalar_one()
    )

    nearby = find_nearest_online_riders_sync(
        redis,
        lat=lat,
        lng=lng,
        radius_km=settings.dispatch_initial_radius_km,
        count=200,
    )
    rider_uuids: list[uuid.UUID] = []
    for cand in nearby:
        with contextlib.suppress(ValueError):
            rider_uuids.append(uuid.UUID(cand.rider_id))

    supply = 0
    if rider_uuids:
        supply_stmt = (
            select(func.count())
            .select_from(Rider)
            .where(
                Rider.actor_id.in_(rider_uuids),
                Rider.active_order_count < Rider.capacity,
            )
        )
        supply = int(session.execute(supply_stmt).scalar_one())

    multiplier, level = compute_surge_multiplier(demand, supply)
    snapshot = SurgeSnapshot(
        zone_id=zone_id,
        demand=demand,
        supply=supply,
        surge_multiplier=multiplier,
        level=level,
        calculated_at=now.isoformat(),
    )

    if use_cache:
        with contextlib.suppress(RedisError, OSError):
            redis.set(cache_key, json.dumps(snapshot.to_dict()), ex=SURGE_CACHE_TTL_SECONDS)

    return snapshot


async def get_zone_surge_async(
    session: AsyncSession,
    redis: AsyncRedis,
    *,
    lat: float,
    lng: float,
    settings: Settings,
    use_cache: bool = True,
) -> SurgeSnapshot:
    """Compute (or return cached) zone surge state for GET /api/dispatch/surge."""
    zone_id = zone_id_for_coords(lat, lng)
    cache_key = f"{SURGE_CACHE_PREFIX}{zone_id}"

    if use_cache:
        with contextlib.suppress(RedisError, OSError, json.JSONDecodeError, KeyError, TypeError):
            cached = await redis.get(cache_key)
            if isinstance(cached, str):
                data = json.loads(cached)
                return SurgeSnapshot(**data)

    now = datetime.now(tz=UTC)
    lat_min, lat_max, lng_min, lng_max = zone_bounds(lat, lng)
    ready_stmt, pending_stmt = _demand_statements(lat_min, lat_max, lng_min, lng_max, now)
    demand = int((await session.execute(ready_stmt)).scalar_one()) + int(
        (await session.execute(pending_stmt)).scalar_one()
    )

    nearby = await find_nearest_online_riders(
        redis,
        lat=lat,
        lng=lng,
        radius_km=settings.dispatch_initial_radius_km,
        count=200,
    )
    rider_uuids: list[uuid.UUID] = []
    for cand in nearby:
        with contextlib.suppress(ValueError):
            rider_uuids.append(uuid.UUID(cand.rider_id))

    supply = 0
    if rider_uuids:
        supply_stmt = (
            select(func.count())
            .select_from(Rider)
            .where(
                Rider.actor_id.in_(rider_uuids),
                Rider.active_order_count < Rider.capacity,
            )
        )
        supply = int((await session.execute(supply_stmt)).scalar_one())

    multiplier, level = compute_surge_multiplier(demand, supply)
    snapshot = SurgeSnapshot(
        zone_id=zone_id,
        demand=demand,
        supply=supply,
        surge_multiplier=multiplier,
        level=level,
        calculated_at=now.isoformat(),
    )

    if use_cache:
        with contextlib.suppress(RedisError, OSError):
            await redis.set(cache_key, json.dumps(snapshot.to_dict()), ex=SURGE_CACHE_TTL_SECONDS)

    return snapshot
