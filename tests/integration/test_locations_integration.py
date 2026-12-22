"""Live Docker Redis/Celery integration tests for Stage 4 location ingestion and GEO."""

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import Settings, get_settings
from app.core.security import create_access_token
from app.infrastructure.celery.tasks import prune_stale_riders_task
from app.infrastructure.redis.client import (
    close_redis,
    close_sync_redis,
    get_redis,
    init_sync_redis,
)
from app.infrastructure.redis.geo import (
    RIDERS_GEO_KEY,
    find_nearest_online_riders,
    is_rider_online,
    prune_stale_riders,
    record_rider_location,
    rider_active_orders_key,
    rider_heartbeat_key,
    rider_location_key,
)
from app.infrastructure.redis.pubsub import order_track_channel
from app.main import create_app
from app.models.actor import ActorRole


def _live_settings() -> Settings:
    get_settings.cache_clear()
    base = get_settings()
    return base.model_copy(update={"app_env": "test", "log_level": "WARNING"})


async def _cleanup_riders(rider_ids: list[str]) -> None:
    redis = get_redis()
    if not rider_ids:
        return
    pipe = redis.pipeline(transaction=False)
    pipe.zrem(RIDERS_GEO_KEY, *rider_ids)
    for rid in rider_ids:
        pipe.delete(rider_heartbeat_key(rid))
        pipe.delete(rider_location_key(rid))
        pipe.delete(rider_active_orders_key(rid))
    await pipe.execute()


@pytest.fixture
async def live_loc_ctx() -> AsyncGenerator[dict[str, Any], None]:
    settings = _live_settings()
    app = create_app(settings=settings)
    created_rider_ids: list[str] = []
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client,
    ):
        try:
            yield {"client": client, "settings": settings, "rider_ids": created_rider_ids}
        finally:
            await _cleanup_riders(created_rider_ids)
            await close_redis()


@pytest.mark.integration
async def test_location_post_get_and_admin_access(live_loc_ctx: dict[str, Any]) -> None:
    client: AsyncClient = live_loc_ctx["client"]
    settings: Settings = live_loc_ctx["settings"]
    rider_id = uuid.uuid4()
    admin_id = uuid.uuid4()
    live_loc_ctx["rider_ids"].append(str(rider_id))

    rider_token = create_access_token(actor_id=rider_id, role=ActorRole.RIDER, settings=settings)
    admin_token = create_access_token(actor_id=admin_id, role=ActorRole.ADMIN, settings=settings)

    # Unknown rider -> 404
    missing = await client.get(
        f"/api/riders/{uuid.uuid4()}/location",
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert missing.status_code == 404

    # Rider posts own location (zero DB queries — UUID doesn't even need a Postgres row!)
    post_resp = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 18.5204, "lng": 73.8567, "speed_kmh": 22.5, "heading": 90.0},
        headers={"Authorization": f"Bearer {rider_token}"},
    )
    assert post_resp.status_code == 200
    body = post_resp.json()
    assert body["rider_id"] == str(rider_id)
    assert body["lat"] == 18.5204
    assert body["lng"] == 73.8567
    assert body["online"] is True
    assert "T" in body["updated_at"]

    # Admin reads location
    get_resp = await client.get(
        f"/api/riders/{rider_id}/location",
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert get_resp.status_code == 200
    read_body = get_resp.json()
    assert read_body["online"] is True
    assert read_body["speed_kmh"] == 22.5
    assert read_body["heading"] == 90.0
    assert read_body["last_seen_seconds_ago"] >= 0.0

    # Admin can post location for rider too
    admin_post = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 18.5210, "lng": 73.8570},
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert admin_post.status_code == 200


@pytest.mark.integration
async def test_high_frequency_burst_100_concurrent_pings(live_loc_ctx: dict[str, Any]) -> None:
    client: AsyncClient = live_loc_ctx["client"]
    settings: Settings = live_loc_ctx["settings"]

    riders = [(uuid.uuid4(), None) for _ in range(10)]
    tokens = {
        rid: create_access_token(actor_id=rid, role=ActorRole.RIDER, settings=settings)
        for rid, _ in riders
    }
    live_loc_ctx["rider_ids"].extend(str(rid) for rid, _ in riders)

    tasks = []
    for i in range(100):
        rid = riders[i % len(riders)][0]
        tasks.append(
            client.post(
                f"/api/riders/{rid}/location",
                json={"lat": 18.52 + (i * 0.0001), "lng": 73.85 + (i * 0.0001)},
                headers={"Authorization": f"Bearer {tokens[rid]}"},
            )
        )

    responses = await asyncio.gather(*tasks)
    assert len(responses) == 100
    assert all(r.status_code == 200 for r in responses)

    # Every rider must be online with a valid stored location
    redis = get_redis()
    for rid, _ in riders:
        assert await is_rider_online(redis, str(rid)) is True


@pytest.mark.integration
async def test_nearest_rider_distance_sorting_and_radius_filter(
    live_loc_ctx: dict[str, Any],
) -> None:
    redis = get_redis()
    # Base restaurant point in Pune (18.5204, 73.8567)
    r_near = f"test-near-{uuid.uuid4().hex[:8]}"  # ~0.3 km away
    r_mid = f"test-mid-{uuid.uuid4().hex[:8]}"  # ~2.2 km away
    r_far = f"test-far-{uuid.uuid4().hex[:8]}"  # ~12 km away (outside 5 km radius)
    live_loc_ctx["rider_ids"].extend([r_near, r_mid, r_far])

    await record_rider_location(redis, rider_id=r_near, lat=18.5230, lng=73.8567, ttl_seconds=60)
    await record_rider_location(redis, rider_id=r_mid, lat=18.5400, lng=73.8567, ttl_seconds=60)
    await record_rider_location(redis, rider_id=r_far, lat=18.6300, lng=73.8567, ttl_seconds=60)

    results = await find_nearest_online_riders(
        redis,
        lat=18.5204,
        lng=73.8567,
        radius_km=5.0,
        count=20,
    )
    found_ids = [r.rider_id for r in results if r.rider_id in {r_near, r_mid, r_far}]
    assert found_ids == [r_near, r_mid]
    matched = [r for r in results if r.rider_id in {r_near, r_mid}]
    assert matched[0].distance_km < matched[1].distance_km


@pytest.mark.integration
async def test_offline_expiry_and_lazy_geo_cleanup(live_loc_ctx: dict[str, Any]) -> None:
    redis = get_redis()
    rid = f"test-expire-{uuid.uuid4().hex[:8]}"
    live_loc_ctx["rider_ids"].append(rid)

    await record_rider_location(redis, rider_id=rid, lat=18.5204, lng=73.8567, ttl_seconds=2)
    assert await is_rider_online(redis, rid) is True

    await asyncio.sleep(2.5)
    assert await is_rider_online(redis, rid) is False

    # Still in ZSET until lazy cleanup or Beat sweep runs
    assert await redis.zscore(RIDERS_GEO_KEY, rid) is not None

    nearby = await find_nearest_online_riders(redis, lat=18.5204, lng=73.8567, radius_km=5.0)
    assert all(r.rider_id != rid for r in nearby)
    # Lazily removed from riders:geo
    assert await redis.zscore(RIDERS_GEO_KEY, rid) is None


@pytest.mark.integration
async def test_prune_stale_riders_sync_and_celery_task(live_loc_ctx: dict[str, Any]) -> None:
    redis = get_redis()
    settings: Settings = live_loc_ctx["settings"]
    stale_id = f"test-stale-{uuid.uuid4().hex[:8]}"
    active_id = f"test-active-{uuid.uuid4().hex[:8]}"
    live_loc_ctx["rider_ids"].extend([stale_id, active_id])

    # Active rider has fresh heartbeat; stale rider is placed directly in ZSET with no heartbeat
    await record_rider_location(redis, rider_id=active_id, lat=18.5204, lng=73.8567, ttl_seconds=60)
    await redis.geoadd(RIDERS_GEO_KEY, (73.8570, 18.5210, stale_id))

    sync_redis = init_sync_redis(settings)
    try:
        pruned = prune_stale_riders(sync_redis, batch_size=50)
        assert pruned >= 1
    finally:
        close_sync_redis()

    assert await redis.zscore(RIDERS_GEO_KEY, stale_id) is None
    assert await redis.zscore(RIDERS_GEO_KEY, active_id) is not None

    # Also verify live Celery worker executes locations.prune_stale_riders
    stale_id_2 = f"test-stale-celery-{uuid.uuid4().hex[:8]}"
    live_loc_ctx["rider_ids"].append(stale_id_2)
    await redis.geoadd(RIDERS_GEO_KEY, (73.8575, 18.5215, stale_id_2))

    async_result = prune_stale_riders_task.delay(50)
    payload = async_result.get(timeout=15)
    assert payload["status"] == "ok"
    assert payload["task"] == "locations.prune_stale_riders"
    assert payload["pruned_count"] >= 1
    assert await redis.zscore(RIDERS_GEO_KEY, stale_id_2) is None


@pytest.mark.integration
async def test_active_order_location_publishes_pubsub_event(live_loc_ctx: dict[str, Any]) -> None:
    client: AsyncClient = live_loc_ctx["client"]
    settings: Settings = live_loc_ctx["settings"]
    redis = get_redis()

    rider_id = uuid.uuid4()
    order_id = str(uuid.uuid4())
    live_loc_ctx["rider_ids"].append(str(rider_id))
    token = create_access_token(actor_id=rider_id, role=ActorRole.RIDER, settings=settings)

    await redis.sadd(rider_active_orders_key(str(rider_id)), order_id)
    pubsub = redis.pubsub()
    await pubsub.subscribe(order_track_channel(order_id))
    # Drain subscribe confirmation message
    await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)

    try:
        resp = await client.post(
            f"/api/riders/{rider_id}/location",
            json={"lat": 18.525, "lng": 73.860, "speed_kmh": 30.0},
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 200

        msg = None
        for _ in range(10):
            candidate = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
            if candidate is not None and candidate.get("type") == "message":
                msg = candidate
                break

        assert msg is not None
        event = json.loads(msg["data"])
        assert event["type"] == "rider.location"
        assert event["order_id"] == order_id
        assert event["rider_id"] == str(rider_id)
        assert event["lat"] == 18.525
        assert event["lng"] == 73.860
        assert event["speed_kmh"] == 30.0
        assert "updated_at" in event
    finally:
        await pubsub.unsubscribe(order_track_channel(order_id))
        await pubsub.aclose()
