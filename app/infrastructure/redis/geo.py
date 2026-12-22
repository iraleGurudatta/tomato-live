"""Redis GEO rider indexing, freshness heartbeats, nearest-rider search, and pruning."""

import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

from app.infrastructure.redis.pubsub import (
    publish_tracking_events_async,
    publish_tracking_events_sync,
)

logger = logging.getLogger(__name__)

# Standardized Redis keyspace (shared across Stages 4, 5, and 6)
RIDERS_GEO_KEY = "riders:geo"
RIDER_HEARTBEAT_PREFIX = "rider:heartbeat:"
RIDER_LOCATION_PREFIX = "rider:location:"
RIDER_ACTIVE_ORDERS_PREFIX = "rider:active_orders:"


def rider_heartbeat_key(rider_id: str) -> str:
    """String key with TTL = RIDER_LOCATION_STALE_SECONDS (60s)."""
    return f"{RIDER_HEARTBEAT_PREFIX}{rider_id}"


def rider_location_key(rider_id: str) -> str:
    """Hash key with TTL = RIDER_LOCATION_STALE_SECONDS * 2 (120s)."""
    return f"{RIDER_LOCATION_PREFIX}{rider_id}"


def rider_active_orders_key(rider_id: str) -> str:
    """Set of currently assigned active order IDs for a rider."""
    return f"{RIDER_ACTIVE_ORDERS_PREFIX}{rider_id}"


@dataclass(frozen=True, slots=True)
class NearbyRider:
    """Online rider candidate returned by GEOSEARCH."""

    rider_id: str
    distance_km: float
    lat: float
    lng: float


@dataclass(frozen=True, slots=True)
class RiderLocationRecord:
    """Stored rider location metadata enriched with live heartbeat state."""

    rider_id: str
    lat: float
    lng: float
    online: bool
    updated_at: str
    last_seen_seconds_ago: float
    speed_kmh: float | None = None
    heading: float | None = None


if TYPE_CHECKING:
    _RedisHashField = bytes | bytearray | memoryview[int] | str | int | float
    _RedisHashMapping = Mapping[_RedisHashField, _RedisHashField]
else:
    _RedisHashMapping = Mapping[str, str]


def _build_location_hash(
    *,
    lat: float,
    lng: float,
    speed_kmh: float | None,
    heading: float | None,
    updated_at_iso: str,
) -> _RedisHashMapping:
    return {
        "lat": str(lat),
        "lng": str(lng),
        "speed_kmh": "" if speed_kmh is None else str(speed_kmh),
        "heading": "" if heading is None else str(heading),
        "updated_at": updated_at_iso,
    }


def _build_tracking_events(
    *,
    active_order_ids: set[str],
    rider_id: str,
    lat: float,
    lng: float,
    speed_kmh: float | None,
    heading: float | None,
    updated_at_iso: str,
) -> dict[str, dict[str, Any]]:
    events: dict[str, dict[str, Any]] = {}
    for order_id in active_order_ids:
        events[order_id] = {
            "type": "rider.location",
            "order_id": order_id,
            "rider_id": rider_id,
            "lat": lat,
            "lng": lng,
            "speed_kmh": speed_kmh,
            "heading": heading,
            "updated_at": updated_at_iso,
        }
    return events


def _parse_optional_float(raw: str | None) -> float | None:
    if raw is None or raw == "":
        return None
    return float(raw)


def _parse_location_record(
    *,
    rider_id: str,
    raw_hash: dict[str, str],
    online: bool,
    now_unix: float | None = None,
) -> RiderLocationRecord | None:
    if not raw_hash:
        return None
    updated_at = raw_hash.get("updated_at", "")
    current_ts = time.time() if now_unix is None else now_unix
    try:
        updated_dt = datetime.fromisoformat(updated_at)
        age = max(0.0, round(current_ts - updated_dt.timestamp(), 2))
    except ValueError:
        age = 0.0

    return RiderLocationRecord(
        rider_id=rider_id,
        lat=float(raw_hash["lat"]),
        lng=float(raw_hash["lng"]),
        online=online,
        updated_at=updated_at,
        last_seen_seconds_ago=age,
        speed_kmh=_parse_optional_float(raw_hash.get("speed_kmh")),
        heading=_parse_optional_float(raw_hash.get("heading")),
    )


def _normalize_geosearch_rows(raw_rows: list[Any]) -> list[NearbyRider]:
    parsed: list[NearbyRider] = []
    for row in raw_rows:
        # redis-py returns [member, distance, (lng, lat)]
        rider_id = str(row[0])
        distance_km = float(row[1])
        coords = row[2]
        lng = float(coords[0])
        lat = float(coords[1])
        parsed.append(NearbyRider(rider_id=rider_id, distance_km=distance_km, lat=lat, lng=lng))
    return parsed


# ---------------------------------------------------------------------------
# Async helpers (used by FastAPI hot path)
# ---------------------------------------------------------------------------


async def record_rider_location(
    redis: AsyncRedis,
    *,
    rider_id: str,
    lat: float,
    lng: float,
    ttl_seconds: int,
    speed_kmh: float | None = None,
    heading: float | None = None,
) -> tuple[str, set[str]]:
    """Record a rider ping in ONE non-transactional Redis pipeline (zero DB I/O).

    Also fans out best-effort Pub/Sub events for any active assigned orders.
    Returns `(updated_at_iso, active_order_ids)`.
    """
    now = datetime.now(tz=UTC)
    unix_ts = int(now.timestamp())
    updated_at_iso = now.isoformat()
    hash_mapping = _build_location_hash(
        lat=lat,
        lng=lng,
        speed_kmh=speed_kmh,
        heading=heading,
        updated_at_iso=updated_at_iso,
    )

    pipe = redis.pipeline(transaction=False)
    # CRITICAL: Redis GEOADD expects (longitude, latitude, member).
    pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
    pipe.set(rider_heartbeat_key(rider_id), str(unix_ts), ex=ttl_seconds)
    pipe.hset(rider_location_key(rider_id), mapping=hash_mapping)
    pipe.expire(rider_location_key(rider_id), ttl_seconds * 2)
    pipe.smembers(rider_active_orders_key(rider_id))
    results = await pipe.execute()

    raw_orders = results[4]
    active_order_ids = {str(oid) for oid in raw_orders} if raw_orders else set()

    if active_order_ids:
        events = _build_tracking_events(
            active_order_ids=active_order_ids,
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            speed_kmh=speed_kmh,
            heading=heading,
            updated_at_iso=updated_at_iso,
        )
        await publish_tracking_events_async(redis, events)

    return updated_at_iso, active_order_ids


async def find_nearest_online_riders(
    redis: AsyncRedis,
    *,
    lat: float,
    lng: float,
    radius_km: float = 5.0,
    count: int = 20,
) -> list[NearbyRider]:
    """Query nearest riders via GEOSEARCH, verify heartbeats, and lazily prune stale members."""
    raw_rows = await redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
        withdist=True,
        withcoord=True,
    )
    candidates = _normalize_geosearch_rows(list(raw_rows))
    if not candidates:
        return []

    pipe = redis.pipeline(transaction=False)
    for candidate in candidates:
        pipe.exists(rider_heartbeat_key(candidate.rider_id))
    alive_flags = await pipe.execute()

    online_riders: list[NearbyRider] = []
    stale_ids: list[str] = []
    for candidate, alive in zip(candidates, alive_flags, strict=True):
        if alive:
            online_riders.append(candidate)
        else:
            stale_ids.append(candidate.rider_id)

    if stale_ids:
        try:
            await redis.zrem(RIDERS_GEO_KEY, *stale_ids)
        except (RedisError, OSError):
            logger.warning("Failed lazy cleanup of stale riders from GEO index")

    return online_riders


async def is_rider_online(redis: AsyncRedis, rider_id: str) -> bool:
    """Return True if the rider's heartbeat key has not expired."""
    return bool(await redis.exists(rider_heartbeat_key(rider_id)))


async def get_rider_location(redis: AsyncRedis, rider_id: str) -> RiderLocationRecord | None:
    """Fetch last-known location hash and live online state in one pipeline."""
    pipe = redis.pipeline(transaction=False)
    pipe.hgetall(rider_location_key(rider_id))
    pipe.exists(rider_heartbeat_key(rider_id))
    results = await pipe.execute()
    raw_hash: dict[str, str] = results[0]
    online = bool(results[1])
    return _parse_location_record(rider_id=rider_id, raw_hash=raw_hash, online=online)


# ---------------------------------------------------------------------------
# Sync helpers (used by Celery worker and Beat tasks)
# ---------------------------------------------------------------------------


def record_rider_location_sync(
    redis: SyncRedis,
    *,
    rider_id: str,
    lat: float,
    lng: float,
    ttl_seconds: int,
    speed_kmh: float | None = None,
    heading: float | None = None,
) -> tuple[str, set[str]]:
    """Synchronous variant of `record_rider_location` for Celery workers/scripts."""
    now = datetime.now(tz=UTC)
    unix_ts = int(now.timestamp())
    updated_at_iso = now.isoformat()
    hash_mapping = _build_location_hash(
        lat=lat,
        lng=lng,
        speed_kmh=speed_kmh,
        heading=heading,
        updated_at_iso=updated_at_iso,
    )

    pipe = redis.pipeline(transaction=False)
    pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
    pipe.set(rider_heartbeat_key(rider_id), str(unix_ts), ex=ttl_seconds)
    pipe.hset(rider_location_key(rider_id), mapping=hash_mapping)
    pipe.expire(rider_location_key(rider_id), ttl_seconds * 2)
    pipe.smembers(rider_active_orders_key(rider_id))
    results = pipe.execute()

    raw_orders = results[4]
    active_order_ids = {str(oid) for oid in raw_orders} if raw_orders else set()

    if active_order_ids:
        events = _build_tracking_events(
            active_order_ids=active_order_ids,
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            speed_kmh=speed_kmh,
            heading=heading,
            updated_at_iso=updated_at_iso,
        )
        publish_tracking_events_sync(redis, events)

    return updated_at_iso, active_order_ids


def find_nearest_online_riders_sync(
    redis: SyncRedis,
    *,
    lat: float,
    lng: float,
    radius_km: float = 5.0,
    count: int = 20,
) -> list[NearbyRider]:
    """Synchronous variant of `find_nearest_online_riders` for Celery dispatch."""
    raw_rows = redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
        withdist=True,
        withcoord=True,
    )
    candidates = _normalize_geosearch_rows(list(raw_rows))
    if not candidates:
        return []

    pipe = redis.pipeline(transaction=False)
    for candidate in candidates:
        pipe.exists(rider_heartbeat_key(candidate.rider_id))
    alive_flags = pipe.execute()

    online_riders: list[NearbyRider] = []
    stale_ids: list[str] = []
    for candidate, alive in zip(candidates, alive_flags, strict=True):
        if alive:
            online_riders.append(candidate)
        else:
            stale_ids.append(candidate.rider_id)

    if stale_ids:
        try:
            redis.zrem(RIDERS_GEO_KEY, *stale_ids)
        except (RedisError, OSError):
            logger.warning("Failed lazy cleanup of stale riders from GEO index")

    return online_riders


def is_rider_online_sync(redis: SyncRedis, rider_id: str) -> bool:
    """Synchronous heartbeat check."""
    return bool(redis.exists(rider_heartbeat_key(rider_id)))


def get_rider_location_sync(redis: SyncRedis, rider_id: str) -> RiderLocationRecord | None:
    """Synchronous last-known location lookup."""
    pipe = redis.pipeline(transaction=False)
    pipe.hgetall(rider_location_key(rider_id))
    pipe.exists(rider_heartbeat_key(rider_id))
    results = pipe.execute()
    raw_hash: dict[str, str] = results[0]
    online = bool(results[1])
    return _parse_location_record(rider_id=rider_id, raw_hash=raw_hash, online=online)


def prune_stale_riders(redis: SyncRedis, batch_size: int = 200) -> int:
    """Incrementally scan `riders:geo` via ZSCAN and ZREM members missing heartbeats."""
    cursor = 0
    pruned_total = 0

    while True:
        cursor, entries = redis.zscan(RIDERS_GEO_KEY, cursor=cursor, count=batch_size)
        if entries:
            member_ids = [str(member) for member, _score in entries]
            pipe = redis.pipeline(transaction=False)
            for rider_id in member_ids:
                pipe.exists(rider_heartbeat_key(rider_id))
            alive_flags = pipe.execute()

            stale_ids = [
                rider_id
                for rider_id, alive in zip(member_ids, alive_flags, strict=True)
                if not alive
            ]
            if stale_ids:
                pruned_total += int(redis.zrem(RIDERS_GEO_KEY, *stale_ids))

        if cursor == 0:
            break

    return pruned_total
