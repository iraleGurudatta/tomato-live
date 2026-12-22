"""G1 Concurrency & Race Integration Tests (live Docker Postgres, Redis, and Celery worker)."""

import asyncio
import hashlib
import hmac
import json
import time
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.database.session import get_async_engine
from app.infrastructure.redis.client import get_redis
from app.infrastructure.redis.geo import (
    RIDERS_GEO_KEY,
    rider_active_orders_key,
    rider_heartbeat_key,
    rider_location_key,
)
from app.main import create_app
from app.models.actor import Actor, Rider
from app.models.dispatch import DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus, PaymentWebhookEvent


def _live_settings() -> Settings:
    get_settings.cache_clear()
    base = get_settings()
    return base.model_copy(
        update={
            "app_env": "test",
            "log_level": "WARNING",
            "enable_eval_endpoints": True,
        }
    )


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
    total: float = 250.0,
) -> tuple[str, str]:
    """Place, pay (via signed webhook), and mark an order READY. Returns (order_id, event_id)."""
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
            "Idempotency-Key": f"s5-{uuid.uuid4().hex}",
        },
    )
    assert order_resp.status_code == 201
    order_id: str = order_resp.json()["id"]

    event_id = f"evt_s5_{uuid.uuid4().hex}"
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
    assert ready_resp.json()["status"] == "READY"
    return order_id, event_id


async def _poll_offer_for_order(
    client: AsyncClient,
    riders: list[dict[str, Any]],
    order_id: str,
    *,
    timeout_s: float = 15.0,
) -> tuple[dict[str, Any], dict[str, str]] | None:
    """Poll GET /api/riders/{id}/offers until an offer for `order_id` appears."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for rider in riders:
            resp = await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            assert resp.status_code == 200
            for item in resp.json()["offers"]:
                if item["order_id"] == order_id:
                    return rider, item
        await asyncio.sleep(0.25)
    return None


@pytest.fixture
async def dispatch_ctx() -> AsyncGenerator[dict[str, Any], None]:
    settings = _live_settings()
    app = create_app(settings=settings)
    actor_ids: list[uuid.UUID] = []
    rider_ids: list[str] = []
    order_ids: list[uuid.UUID] = []
    event_ids: list[str] = []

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
            }
        finally:
            redis = get_redis()
            if rider_ids:
                pipe = redis.pipeline(transaction=False)
                pipe.zrem(RIDERS_GEO_KEY, *rider_ids)
                for rid in rider_ids:
                    pipe.delete(rider_heartbeat_key(rid))
                    pipe.delete(rider_location_key(rid))
                    pipe.delete(rider_active_orders_key(rid))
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


async def _spawn_cluster(
    ctx: dict[str, Any],
    *,
    riders: int,
    restaurants: int,
    customers: int,
    lat: float,
    lng: float,
    rider_capacity: int = 2,
) -> dict[str, Any]:
    client: AsyncClient = ctx["client"]
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": lat, "lng": lng},
            "rider_capacity": rider_capacity,
        },
    )
    assert resp.status_code == 201
    actors: dict[str, Any] = resp.json()
    for group in (actors["riders"], actors["restaurants"], actors["customers"]):
        for item in group:
            ctx["actor_ids"].append(uuid.UUID(item["id"]))
    for rider in actors["riders"]:
        ctx["rider_ids"].append(rider["id"])
    return actors


@pytest.mark.integration
async def test_parallel_double_accept_and_partial_unique_index(
    dispatch_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = dispatch_ctx["client"]
    settings: Settings = dispatch_ctx["settings"]
    # Isolated cluster coords
    base_lat, base_lng = 23.0225, 72.5714
    actors = await _spawn_cluster(
        dispatch_ctx,
        riders=2,
        restaurants=1,
        customers=1,
        lat=base_lat,
        lng=base_lng,
        rider_capacity=2,
    )
    rider1, rider2 = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Only rider1 online initially (guarantees offer goes to rider1)
    await client.post(
        f"/api/riders/{rider1['id']}/location",
        json={"lat": base_lat, "lng": base_lng},
        headers={"Authorization": f"Bearer {rider1['token']}"},
    )

    order_id, evt_id = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat + 0.01,
        dropoff_lng=base_lng + 0.01,
    )
    dispatch_ctx["order_ids"].append(uuid.UUID(order_id))
    dispatch_ctx["event_ids"].append(evt_id)

    matched = await _poll_offer_for_order(client, [rider1], order_id)
    assert matched is not None
    _, offer_item = matched
    offer_id = offer_item["offer_id"]

    # Partial unique index backstop: second PENDING offer for same order MUST fail
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        session.add(
            DispatchOffer(
                id=uuid.uuid4(),
                order_id=uuid.UUID(order_id),
                rider_id=uuid.UUID(rider2["id"]),
                status=OfferStatus.PENDING.value,
                attempt_number=2,
                expires_at=datetime.now(tz=UTC) + timedelta(seconds=30),
            )
        )
        with pytest.raises(IntegrityError):
            await session.flush()
        await session.rollback()

    # Fire 10 simultaneous accept requests for the SAME offer
    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider1['id']}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider1['token']}"},
            )
            for _ in range(10)
        ]
    )
    statuses = [r.status_code for r in responses]
    assert statuses.count(200) == 1
    assert statuses.count(409) == 9

    async with AsyncSession(engine) as session:
        accepted_count = (
            await session.execute(
                select(func.count())
                .select_from(DispatchOffer)
                .where(
                    DispatchOffer.order_id == uuid.UUID(order_id),
                    DispatchOffer.status == OfferStatus.ACCEPTED.value,
                )
            )
        ).scalar_one()
        assert accepted_count == 1
        order_row = await session.get(Order, uuid.UUID(order_id))
        rider_row = await session.get(Rider, uuid.UUID(rider1["id"]))
        assert order_row is not None and str(order_row.rider_id) == rider1["id"]
        assert rider_row is not None and rider_row.active_order_count == 1

    # Order is now in rider's Redis active_orders set
    redis = get_redis()
    assert await redis.sismember(rider_active_orders_key(rider1["id"]), order_id)


@pytest.mark.integration
async def test_rider_capacity_enforced_under_concurrent_accept(
    dispatch_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = dispatch_ctx["client"]
    settings: Settings = dispatch_ctx["settings"]
    base_lat, base_lng = 24.5854, 73.7125
    actors = await _spawn_cluster(
        dispatch_ctx,
        riders=1,
        restaurants=1,
        customers=1,
        lat=base_lat,
        lng=base_lng,
        rider_capacity=2,
    )
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Create 3 READY orders (keep rider offline during creation so we insert 3 direct offers)
    order_ids: list[str] = []
    for i in range(3):
        oid, eid = await _create_ready_order(
            client,
            settings,
            customer_token=cust["token"],
            restaurant_id=rest["id"],
            restaurant_token=rest["token"],
            dropoff_lat=base_lat + 0.005 * (i + 1),
            dropoff_lng=base_lng + 0.005,
        )
        order_ids.append(oid)
        dispatch_ctx["order_ids"].append(uuid.UUID(oid))
        dispatch_ctx["event_ids"].append(eid)

    offer_ids: list[str] = []
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        for oid in order_ids:
            # Remove any pending offer if sweeper raced (rider is offline so none should exist)
            await session.execute(
                delete(DispatchOffer).where(DispatchOffer.order_id == uuid.UUID(oid))
            )
            offer = DispatchOffer(
                id=uuid.uuid4(),
                order_id=uuid.UUID(oid),
                rider_id=uuid.UUID(rider["id"]),
                status=OfferStatus.PENDING.value,
                attempt_number=1,
                expires_at=datetime.now(tz=UTC) + timedelta(seconds=60),
            )
            session.add(offer)
            offer_ids.append(str(offer.id))
        await session.commit()

    # Fire 3 concurrent accept requests for a rider with capacity=2
    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{off_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for off_id in offer_ids
        ]
    )
    statuses = [r.status_code for r in responses]
    assert statuses.count(200) == 2
    assert statuses.count(409) == 1
    rejected = next(r for r in responses if r.status_code == 409)
    assert rejected.json()["error"]["code"] == "RIDER_CAPACITY_EXCEEDED"

    async with AsyncSession(engine) as session:
        rider_row = await session.get(Rider, uuid.UUID(rider["id"]))
        assert rider_row is not None and rider_row.active_order_count == 2


@pytest.mark.integration
async def test_post_timeout_accept_race_and_reassignment(
    dispatch_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = dispatch_ctx["client"]
    settings: Settings = dispatch_ctx["settings"]
    base_lat, base_lng = 26.9124, 75.7873
    actors = await _spawn_cluster(
        dispatch_ctx,
        riders=2,
        restaurants=1,
        customers=1,
        lat=base_lat,
        lng=base_lng,
        rider_capacity=2,
    )
    rider1, rider2 = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Put restaurant location explicitly known
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        from app.models.actor import Restaurant

        rest_row = await session.get(Restaurant, uuid.UUID(rest["id"]))
        assert rest_row is not None
        rest_row.lat = base_lat
        rest_row.lng = base_lng
        await session.commit()

    # rider1 is closer (0.3km), rider2 is farther (1.5km)
    await client.post(
        f"/api/riders/{rider1['id']}/location",
        json={"lat": base_lat + 0.0027, "lng": base_lng},
        headers={"Authorization": f"Bearer {rider1['token']}"},
    )
    await client.post(
        f"/api/riders/{rider2['id']}/location",
        json={"lat": base_lat + 0.0135, "lng": base_lng},
        headers={"Authorization": f"Bearer {rider2['token']}"},
    )

    order_id, evt_id = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat + 0.02,
        dropoff_lng=base_lng,
    )
    dispatch_ctx["order_ids"].append(uuid.UUID(order_id))
    dispatch_ctx["event_ids"].append(evt_id)

    matched = await _poll_offer_for_order(client, [rider1], order_id)
    assert matched is not None
    _, offer1 = matched
    offer1_id = offer1["offer_id"]

    # Force offer1 past expires_at in DB to test post-timeout accept race deterministically
    async with AsyncSession(engine) as session:
        row = await session.get(DispatchOffer, uuid.UUID(offer1_id))
        assert row is not None
        row.expires_at = datetime.now(tz=UTC) - timedelta(seconds=2)
        await session.commit()

    # Accept right after expiry -> 409 OFFER_EXPIRED & triggers redispatch to rider2
    late_accept = await client.post(
        f"/api/riders/{rider1['id']}/offers/{offer1_id}/accept",
        headers={"Authorization": f"Bearer {rider1['token']}"},
    )
    assert late_accept.status_code == 409
    assert late_accept.json()["error"]["code"] in {"OFFER_EXPIRED", "OFFER_NOT_PENDING"}

    async with AsyncSession(engine) as session:
        row_after = await session.get(DispatchOffer, uuid.UUID(offer1_id))
        assert row_after is not None and row_after.status == OfferStatus.EXPIRED.value

    # Order must automatically be re-offered to rider2
    reoffered = await _poll_offer_for_order(client, [rider2], order_id, timeout_s=15.0)
    assert reoffered is not None
    assigned_rider, offer2 = reoffered
    assert assigned_rider["id"] == rider2["id"]
    assert offer2["offer_id"] != offer1_id


@pytest.mark.integration
async def test_nearest_online_rider_selection_skips_offline(
    dispatch_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = dispatch_ctx["client"]
    settings: Settings = dispatch_ctx["settings"]
    base_lat, base_lng = 21.1458, 79.0882
    actors = await _spawn_cluster(
        dispatch_ctx,
        riders=3,
        restaurants=1,
        customers=1,
        lat=base_lat,
        lng=base_lng,
        rider_capacity=2,
    )
    r_offline, r_near_online, r_far_online = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        from app.models.actor import Restaurant

        rest_row = await session.get(Restaurant, uuid.UUID(rest["id"]))
        assert rest_row is not None
        rest_row.lat = base_lat
        rest_row.lng = base_lng
        await session.commit()

    # r_offline is closest (0.3km) in DB, but NEVER sent a location ping -> offline!
    # r_near_online at ~0.8km, r_far_online at ~2.5km
    await client.post(
        f"/api/riders/{r_near_online['id']}/location",
        json={"lat": base_lat + 0.0072, "lng": base_lng},
        headers={"Authorization": f"Bearer {r_near_online['token']}"},
    )
    await client.post(
        f"/api/riders/{r_far_online['id']}/location",
        json={"lat": base_lat + 0.0225, "lng": base_lng},
        headers={"Authorization": f"Bearer {r_far_online['token']}"},
    )

    order_id, evt_id = await _create_ready_order(
        client,
        settings,
        customer_token=cust["token"],
        restaurant_id=rest["id"],
        restaurant_token=rest["token"],
        dropoff_lat=base_lat + 0.03,
        dropoff_lng=base_lng,
    )
    dispatch_ctx["order_ids"].append(uuid.UUID(order_id))
    dispatch_ctx["event_ids"].append(evt_id)

    matched = await _poll_offer_for_order(
        client,
        [r_offline, r_near_online, r_far_online],
        order_id,
    )
    assert matched is not None
    winning_rider, offer_item = matched
    assert winning_rider["id"] == r_near_online["id"]
    assert set(offer_item.keys()) == {"offer_id", "order_id"}


@pytest.mark.integration
async def test_mini_burst_10_riders_25_ready_orders(
    dispatch_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = dispatch_ctx["client"]
    settings: Settings = dispatch_ctx["settings"]
    base_lat, base_lng = 22.5726, 88.3639
    actors = await _spawn_cluster(
        dispatch_ctx,
        riders=10,
        restaurants=1,
        customers=5,
        lat=base_lat,
        lng=base_lng,
        rider_capacity=2,
    )
    riders = actors["riders"]
    rest = actors["restaurants"][0]
    customers = actors["customers"]

    # Bring all 10 riders online near the restaurant
    await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{r['id']}/location",
                json={"lat": base_lat + (idx * 0.0005), "lng": base_lng},
                headers={"Authorization": f"Bearer {r['token']}"},
            )
            for idx, r in enumerate(riders)
        ]
    )

    # Create 25 concurrent READY orders (total fleet capacity = 20 slots -> forces queuing/retries)
    order_results = await asyncio.gather(
        *[
            _create_ready_order(
                client,
                settings,
                customer_token=customers[i % len(customers)]["token"],
                restaurant_id=rest["id"],
                restaurant_token=rest["token"],
                dropoff_lat=base_lat + 0.01,
                dropoff_lng=base_lng + 0.01,
            )
            for i in range(25)
        ]
    )
    created_orders = [oid for oid, _ in order_results]
    for oid, eid in order_results:
        dispatch_ctx["order_ids"].append(uuid.UUID(oid))
        dispatch_ctx["event_ids"].append(eid)

    delivered_orders: set[str] = set()
    engine = get_async_engine()
    deadline = time.monotonic() + 45.0

    # Accept offered orders and immediately deliver them to free capacity for queued orders
    while len(delivered_orders) < len(created_orders) and time.monotonic() < deadline:
        for rider in riders:
            offers_resp = await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            assert offers_resp.status_code == 200
            for offer in offers_resp.json()["offers"]:
                oid = offer["order_id"]
                if oid not in created_orders:
                    continue
                acc = await client.post(
                    f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
                if acc.status_code == 200:
                    p = await client.post(
                        f"/api/orders/{oid}/status",
                        json={"status": "PICKED_UP"},
                        headers={"Authorization": f"Bearer {rider['token']}"},
                    )
                    assert p.status_code == 200
                    d = await client.post(
                        f"/api/orders/{oid}/status",
                        json={"status": "DELIVERED"},
                        headers={"Authorization": f"Bearer {rider['token']}"},
                    )
                    assert d.status_code == 200
                    delivered_orders.add(oid)

        # Check invariant mid-burst: NO rider ever exceeds capacity!
        async with AsyncSession(engine) as session:
            rider_uuids = [uuid.UUID(r["id"]) for r in riders]
            rows = (
                (await session.execute(select(Rider).where(Rider.actor_id.in_(rider_uuids))))
                .scalars()
                .all()
            )
            assert all(0 <= row.active_order_count <= row.capacity for row in rows)

        if len(delivered_orders) < len(created_orders):
            await asyncio.sleep(0.35)

    assert len(delivered_orders) == 25

    # Final DB invariants: 0 double assignments, all DELIVERED, all rider counts back to 0
    async with AsyncSession(engine) as session:
        order_uuids = [uuid.UUID(oid) for oid in created_orders]
        orders = (
            (await session.execute(select(Order).where(Order.id.in_(order_uuids)))).scalars().all()
        )
        assert all(
            o.status == OrderStatus.DELIVERED.value and o.rider_id is not None for o in orders
        )

        for oid_uuid in order_uuids:
            acc_count = (
                await session.execute(
                    select(func.count())
                    .select_from(DispatchOffer)
                    .where(
                        DispatchOffer.order_id == oid_uuid,
                        DispatchOffer.status == OfferStatus.ACCEPTED.value,
                    )
                )
            ).scalar_one()
            assert acc_count == 1

        rider_uuids = [uuid.UUID(r["id"]) for r in riders]
        rider_rows = (
            (await session.execute(select(Rider).where(Rider.actor_id.in_(rider_uuids))))
            .scalars()
            .all()
        )
        assert all(row.active_order_count == 0 for row in rider_rows)
