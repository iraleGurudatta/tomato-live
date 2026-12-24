"""Live Docker integration tests for Stage 7 bonus features: rate limit, surge, batching."""

import asyncio
import hashlib
import hmac
import json
import time
import uuid
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.security import create_access_token
from app.database.session import get_async_engine
from app.infrastructure.redis.client import get_redis
from app.infrastructure.redis.geo import (
    RIDERS_GEO_KEY,
    rider_active_orders_key,
    rider_heartbeat_key,
    rider_location_key,
)
from app.main import create_app
from app.models.actor import Actor, ActorRole, Restaurant, Rider
from app.models.dispatch import DispatchOffer
from app.models.order import Order, PaymentWebhookEvent


def _live_settings(**overrides: Any) -> Settings:
    get_settings.cache_clear()
    base = get_settings()
    update: dict[str, Any] = {
        "app_env": "test",
        "log_level": "WARNING",
        "enable_eval_endpoints": True,
    }
    update.update(overrides)
    return base.model_copy(update=update)


def _sign_body(raw_body: bytes, secret: str) -> str:
    ts = int(time.time())
    digest = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={digest}"


async def _create_ready_order(
    client: AsyncClient,
    settings: Settings,
    *,
    customer_token: str,
    restaurant_id: str,
    restaurant_token: str,
    dropoff_lat: float,
    dropoff_lng: float,
    total: float = 200.0,
) -> tuple[str, str]:
    order_resp = await client.post(
        "/api/orders",
        json={
            "restaurant_id": restaurant_id,
            "dropoff_lat": dropoff_lat,
            "dropoff_lng": dropoff_lng,
            "total": total,
        },
        headers={
            "Authorization": f"Bearer {customer_token}",
            "Idempotency-Key": f"s7-{uuid.uuid4().hex}",
        },
    )
    assert order_resp.status_code == 201
    order_id: str = order_resp.json()["id"]

    event_id = f"evt_s7_{uuid.uuid4().hex}"
    raw = json.dumps(
        {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total},
        }
    ).encode("utf-8")
    hook = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={
            "Content-Type": "application/json",
            "X-Signature": _sign_body(raw, settings.payment_webhook_secret.get_secret_value()),
        },
    )
    assert hook.status_code == 200

    ready_resp = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {restaurant_token}"},
    )
    assert ready_resp.status_code == 200
    return order_id, event_id


async def _poll_offer(
    client: AsyncClient,
    rider: dict[str, Any],
    order_id: str,
    *,
    timeout_s: float = 12.0,
) -> dict[str, str] | None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        resp = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        assert resp.status_code == 200
        for item in resp.json()["offers"]:
            if item["order_id"] == order_id:
                return dict(item)
        await asyncio.sleep(0.25)
    return None


@pytest.fixture
async def stage7_ctx() -> AsyncGenerator[dict[str, Any], None]:
    settings = _live_settings(
        rate_limit_enabled=True,
        rate_limit_window_seconds=60,
        rate_limit_default_max_requests=300,
        rate_limit_auth_max_requests=3,
        rate_limit_support_max_requests=30,
        surge_enabled=True,
        batching_enabled=True,
        batch_max_pickup_distance_km=0.4,
        batch_max_detour_km=1.5,
    )
    app = create_app(settings=settings)
    actor_ids: list[uuid.UUID] = []
    rider_ids: list[str] = []
    order_ids: list[uuid.UUID] = []
    event_ids: list[str] = []
    rl_keys: list[str] = []

    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client,
    ):
        try:
            yield {
                "client": client,
                "settings": settings,
                "actor_ids": actor_ids,
                "rider_ids": rider_ids,
                "order_ids": order_ids,
                "event_ids": event_ids,
                "rl_keys": rl_keys,
            }
        finally:
            redis = get_redis()
            pipe = redis.pipeline(transaction=False)
            if rider_ids:
                pipe.zrem(RIDERS_GEO_KEY, *rider_ids)
                for rid in rider_ids:
                    pipe.delete(rider_heartbeat_key(rid))
                    pipe.delete(rider_location_key(rid))
                    pipe.delete(rider_active_orders_key(rid))
            for key in rl_keys:
                pipe.delete(key)
            await pipe.execute()

            engine = get_async_engine()
            async with AsyncSession(engine) as session:
                if event_ids:
                    await session.execute(
                        delete(PaymentWebhookEvent).where(
                            PaymentWebhookEvent.event_id.in_(event_ids)
                        )
                    )
                if order_ids:
                    await session.execute(
                        delete(DispatchOffer).where(DispatchOffer.order_id.in_(order_ids))
                    )
                    await session.execute(delete(Order).where(Order.id.in_(order_ids)))
                if actor_ids:
                    await session.execute(
                        delete(DispatchOffer).where(DispatchOffer.rider_id.in_(actor_ids))
                    )
                    await session.execute(
                        delete(Order).where(
                            (Order.customer_id.in_(actor_ids))
                            | (Order.restaurant_id.in_(actor_ids))
                            | (Order.rider_id.in_(actor_ids))
                        )
                    )
                    await session.execute(delete(Actor).where(Actor.id.in_(actor_ids)))
                await session.commit()


@pytest.mark.integration
async def test_rate_limit_headers_actor_isolation_and_webhook_exemption() -> None:
    settings = _live_settings(
        rate_limit_enabled=True,
        rate_limit_window_seconds=60,
        rate_limit_default_max_requests=2,
        rate_limit_auth_max_requests=2,
    )
    app = create_app(settings=settings)
    actor1 = uuid.uuid4()
    actor2 = uuid.uuid4()
    token1 = create_access_token(actor_id=actor1, role=ActorRole.CUSTOMER, settings=settings)
    token2 = create_access_token(actor_id=actor2, role=ActorRole.CUSTOMER, settings=settings)

    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client,
    ):
        try:
            # Actor 1 gets 2 allowed requests, then 429 on 3rd
            r1 = await client.get(
                "/api/dispatch/surge",
                params={"lat": 18.52, "lng": 73.85},
                headers={"Authorization": f"Bearer {token1}"},
            )
            assert r1.status_code == 200
            assert r1.headers["x-ratelimit-limit"] == "2"
            assert r1.headers["x-ratelimit-remaining"] == "1"
            assert "x-ratelimit-reset" in r1.headers

            r2 = await client.get(
                "/api/dispatch/surge",
                params={"lat": 18.52, "lng": 73.85},
                headers={"Authorization": f"Bearer {token1}"},
            )
            assert r2.status_code == 200
            assert r2.headers["x-ratelimit-remaining"] == "0"

            r3 = await client.get(
                "/api/dispatch/surge",
                params={"lat": 18.52, "lng": 73.85},
                headers={"Authorization": f"Bearer {token1}"},
            )
            assert r3.status_code == 429
            assert "retry-after" in r3.headers
            assert r3.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"

            # Actor 2 from the SAME client IP has an independent bucket -> 200 OK
            other = await client.get(
                "/api/dispatch/surge",
                params={"lat": 18.52, "lng": 73.85},
                headers={"Authorization": f"Bearer {token2}"},
            )
            assert other.status_code == 200
            assert other.headers["x-ratelimit-remaining"] == "1"

            # /api/payments/webhook is EXEMPT (never returns 429 even under burst)
            for _ in range(5):
                wh = await client.post("/api/payments/webhook", content=b"{}")
                assert wh.status_code == 401  # fails HMAC, NOT 429!
        finally:
            redis = get_redis()
            await redis.delete(
                f"rl:default:actor:{actor1}",
                f"rl:default:actor:{actor2}",
            )


@pytest.mark.integration
async def test_live_surge_endpoint_reflects_demand_and_supply(
    stage7_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = stage7_ctx["client"]
    settings: Settings = stage7_ctx["settings"]
    base_lat, base_lng = 17.3850, 78.4867

    spawn = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": base_lat, "lng": base_lng},
            "rider_capacity": 2,
        },
    )
    assert spawn.status_code == 201
    actors = spawn.json()
    for group in (actors["riders"], actors["restaurants"], actors["customers"]):
        for item in group:
            stage7_ctx["actor_ids"].append(uuid.UUID(item["id"]))
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    stage7_ctx["rider_ids"].append(rider["id"])

    # Anchor restaurant exactly at base_lat, base_lng
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        rest_row = await session.get(Restaurant, uuid.UUID(rest["id"]))
        assert rest_row is not None
        rest_row.lat = base_lat
        rest_row.lng = base_lng
        await session.commit()

    # No demand, no supply -> 1.0 NORMAL
    s0 = await client.get(
        "/api/dispatch/surge",
        params={"lat": base_lat, "lng": base_lng},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert s0.status_code == 200
    assert s0.json()["surge_multiplier"] == 1.0
    assert s0.json()["level"] == "NORMAL"

    # Bring 1 rider online and create 2 READY orders (no accept yet) -> demand >= 2, supply = 1
    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": base_lat, "lng": base_lng},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    for idx in range(2):
        oid, eid = await _create_ready_order(
            client,
            settings,
            customer_token=cust["token"],
            restaurant_id=rest["id"],
            restaurant_token=rest["token"],
            dropoff_lat=base_lat + 0.01 * (idx + 1),
            dropoff_lng=base_lng,
        )
        stage7_ctx["order_ids"].append(uuid.UUID(oid))
        stage7_ctx["event_ids"].append(eid)

    s1 = await client.get(
        "/api/dispatch/surge",
        params={"lat": base_lat, "lng": base_lng},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert s1.status_code == 200
    assert s1.json()["demand"] >= 2
    assert s1.json()["supply"] >= 1
    assert s1.json()["surge_multiplier"] >= 1.5


@pytest.mark.integration
async def test_two_order_route_batching_and_detour_exclusion(
    stage7_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = stage7_ctx["client"]
    settings: Settings = stage7_ctx["settings"]
    base_lat, base_lng = 12.9716, 77.5946

    spawn = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": base_lat, "lng": base_lng},
            "rider_capacity": 2,
        },
    )
    assert spawn.status_code == 201
    actors = spawn.json()
    for group in (actors["riders"], actors["restaurants"], actors["customers"]):
        for item in group:
            stage7_ctx["actor_ids"].append(uuid.UUID(item["id"]))
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    stage7_ctx["rider_ids"].append(rider["id"])

    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        rest_row = await session.get(Restaurant, uuid.UUID(rest["id"]))
        assert rest_row is not None
        rest_row.lat = base_lat
        rest_row.lng = base_lng
        await session.commit()

    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": base_lat, "lng": base_lng},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Order 1: north corridor
    o1, e1 = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat + 0.015,
        dropoff_lng=base_lng,
    )
    stage7_ctx["order_ids"].append(uuid.UUID(o1))
    stage7_ctx["event_ids"].append(e1)

    off1 = await _poll_offer(client, rider, o1)
    assert off1 is not None
    acc1 = await client.post(
        f"/api/riders/{rider['id']}/offers/{off1['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc1.status_code == 200

    # Order 2: same restaurant, same north corridor -> MUST batch with Order 1!
    o2, e2 = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat + 0.018,
        dropoff_lng=base_lng + 0.001,
    )
    stage7_ctx["order_ids"].append(uuid.UUID(o2))
    stage7_ctx["event_ids"].append(e2)

    off2 = await _poll_offer(client, rider, o2)
    assert off2 is not None
    acc2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{off2['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc2.status_code == 200

    async with AsyncSession(engine) as session:
        row1 = await session.get(Order, uuid.UUID(o1))
        row2 = await session.get(Order, uuid.UUID(o2))
        offer2_row = await session.get(DispatchOffer, uuid.UUID(off2["offer_id"]))
        rider_row = await session.get(Rider, uuid.UUID(rider["id"]))
        assert row1 is not None and row2 is not None
        assert offer2_row is not None and offer2_row.is_batched_offer is True
        assert row1.batch_id is not None and row1.batch_id == row2.batch_id
        assert rider_row is not None and rider_row.active_order_count == 2

    # Order 3: same restaurant while rider is FULL (2/2) -> MUST NOT be offered to this rider
    o3, e3 = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat + 0.019,
        dropoff_lng=base_lng,
    )
    stage7_ctx["order_ids"].append(uuid.UUID(o3))
    stage7_ctx["event_ids"].append(e3)

    await asyncio.sleep(1.5)
    async with AsyncSession(engine) as session:
        o3_offers = (
            (
                await session.execute(
                    select(DispatchOffer).where(
                        DispatchOffer.order_id == uuid.UUID(o3),
                        DispatchOffer.rider_id == uuid.UUID(rider["id"]),
                    )
                )
            )
            .scalars()
            .all()
        )
        assert o3_offers == []


@pytest.mark.integration
async def test_opposite_direction_order_not_batched(
    stage7_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = stage7_ctx["client"]
    settings: Settings = stage7_ctx["settings"]
    base_lat, base_lng = 13.0827, 80.2707

    spawn = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": base_lat, "lng": base_lng},
            "rider_capacity": 2,
        },
    )
    assert spawn.status_code == 201
    actors = spawn.json()
    for group in (actors["riders"], actors["restaurants"], actors["customers"]):
        for item in group:
            stage7_ctx["actor_ids"].append(uuid.UUID(item["id"]))
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    stage7_ctx["rider_ids"].append(rider["id"])

    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        rest_row = await session.get(Restaurant, uuid.UUID(rest["id"]))
        assert rest_row is not None
        rest_row.lat = base_lat
        rest_row.lng = base_lng
        await session.commit()

    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": base_lat, "lng": base_lng},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Order 1: ~2.8 km north
    o1, e1 = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat + 0.025,
        dropoff_lng=base_lng,
    )
    stage7_ctx["order_ids"].append(uuid.UUID(o1))
    stage7_ctx["event_ids"].append(e1)
    off1 = await _poll_offer(client, rider, o1)
    assert off1 is not None
    assert (
        await client.post(
            f"/api/riders/{rider['id']}/offers/{off1['offer_id']}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).status_code == 200

    # Order 2: ~2.8 km south (opposite direction -> > 1.5 km detour, MUST NOT be batched)
    o2, e2 = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat - 0.025,
        dropoff_lng=base_lng,
    )
    stage7_ctx["order_ids"].append(uuid.UUID(o2))
    stage7_ctx["event_ids"].append(e2)
    off2 = await _poll_offer(client, rider, o2)
    assert off2 is not None

    async with AsyncSession(engine) as session:
        offer2_row = await session.get(DispatchOffer, uuid.UUID(off2["offer_id"]))
        assert offer2_row is not None
        assert offer2_row.is_batched_offer is False
        assert offer2_row.batch_partner_order_id is None
