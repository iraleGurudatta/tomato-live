"""Live Docker integration tests for Stage 6: SSE Tracking (M5) and AI Support (M7)."""

import asyncio
import hashlib
import hmac
import json
import time
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.database.session import close_async_db, get_async_engine, init_async_db
from app.infrastructure.redis.client import close_redis, get_redis, init_redis
from app.infrastructure.redis.geo import (
    RIDERS_GEO_KEY,
    rider_active_orders_key,
    rider_heartbeat_key,
    rider_location_key,
)
from app.models.actor import Actor
from app.models.dispatch import DispatchOffer, OfferStatus
from app.models.order import Order, PaymentWebhookEvent

LIVE_BASE_URL = "http://127.0.0.1:8000"


def _live_settings() -> Settings:
    get_settings.cache_clear()
    return get_settings()


def _sign_body(raw_body: bytes, secret: str) -> str:
    ts = int(time.time())
    digest = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={digest}"


async def _parse_next_sse_event(
    line_iter: Any,
    *,
    timeout_s: float = 10.0,
) -> tuple[str, dict[str, Any]]:
    event_name = "message"
    data_lines: list[str] = []

    async def _read() -> tuple[str, dict[str, Any]]:
        nonlocal event_name
        async for line in line_iter:
            if line.startswith(":"):
                continue
            if line.startswith("event:"):
                event_name = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data_lines.append(line.split(":", 1)[1].strip())
            elif line == "" and data_lines:
                payload: dict[str, Any] = json.loads("\n".join(data_lines))
                return event_name, payload
        raise AssertionError("SSE stream closed before emitting expected event")

    return await asyncio.wait_for(_read(), timeout=timeout_s)


@pytest.fixture
async def stage6_ctx() -> AsyncGenerator[dict[str, Any], None]:
    settings = _live_settings()
    init_async_db(settings)
    init_redis(settings)
    actor_ids: list[uuid.UUID] = []
    rider_ids: list[str] = []
    order_ids: list[uuid.UUID] = []
    event_ids: list[str] = []

    async with httpx.AsyncClient(base_url=LIVE_BASE_URL, timeout=15.0) as client:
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

            await close_redis()
            await close_async_db()


async def _spawn_and_place(
    ctx: dict[str, Any],
    *,
    lat: float,
    lng: float,
) -> dict[str, Any]:
    client: httpx.AsyncClient = ctx["client"]
    spawn = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 2,
            "near": {"lat": lat, "lng": lng},
            "rider_capacity": 2,
        },
    )
    assert spawn.status_code == 201
    actors = spawn.json()
    for group in (actors["riders"], actors["restaurants"], actors["customers"]):
        for item in group:
            ctx["actor_ids"].append(uuid.UUID(item["id"]))
    ctx["rider_ids"].append(actors["riders"][0]["id"])

    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    order_resp = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "dropoff_lat": lat + 0.02,
            "dropoff_lng": lng + 0.01,
            "total": 299.0,
        },
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": f"s6-{uuid.uuid4().hex}",
        },
    )
    assert order_resp.status_code == 201
    order_id: str = order_resp.json()["id"]
    ctx["order_ids"].append(uuid.UUID(order_id))
    return {"actors": actors, "order_id": order_id}


async def _pay_order(ctx: dict[str, Any], order_id: str, total: float = 299.0) -> None:
    client: httpx.AsyncClient = ctx["client"]
    settings: Settings = ctx["settings"]
    event_id = f"evt_s6_{uuid.uuid4().hex}"
    ctx["event_ids"].append(event_id)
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


@pytest.mark.integration
async def test_sse_live_tracking_end_to_end_against_docker_api(
    stage6_ctx: dict[str, Any],
) -> None:
    client: httpx.AsyncClient = stage6_ctx["client"]
    setup = await _spawn_and_place(stage6_ctx, lat=20.2961, lng=85.8245)
    actors = setup["actors"]
    order_id: str = setup["order_id"]
    cust = actors["customers"][0]
    other_cust = actors["customers"][1]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # RBAC checks: missing -> 401, other customer -> 403
    assert (await client.get(f"/api/orders/{order_id}/track")).status_code == 401
    assert (
        await client.get(
            f"/api/orders/{order_id}/track",
            headers={"Authorization": f"Bearer {other_cust['token']}"},
        )
    ).status_code == 403

    # Query-param token auth + live Pub/Sub updates (payment -> ready -> assign -> location -> end)
    received: list[tuple[str, dict[str, Any]]] = []

    async def _consume_sse() -> None:
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track",
            params={"token": cust["token"]},
        ) as stream:
            assert stream.status_code == 200
            assert "text/event-stream" in stream.headers["content-type"]
            assert stream.headers.get("x-accel-buffering") == "no"
            assert "no-cache" in stream.headers.get("cache-control", "")

            line_iter = stream.aiter_lines()
            # Event 1: snapshot (PLACED)
            received.append(await _parse_next_sse_event(line_iter))
            # Event 2: ACCEPTED (from payment webhook)
            received.append(await _parse_next_sse_event(line_iter))
            # Event 3: READY
            received.append(await _parse_next_sse_event(line_iter))
            # Event 4: rider.location or order.assigned
            received.append(await _parse_next_sse_event(line_iter))
            # Keep consuming until DELIVERED arrives
            for _ in range(8):
                evt = await _parse_next_sse_event(line_iter)
                received.append(evt)
                if evt[1].get("status") == "DELIVERED":
                    break

    consumer_task = asyncio.create_task(_consume_sse())
    await asyncio.sleep(0.5)

    # Put rider online
    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 20.2965, "lng": 85.8250, "speed_kmh": 28.0},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Pay -> ACCEPTED
    await _pay_order(stage6_ctx, order_id)
    await asyncio.sleep(0.2)

    # Mark READY -> triggers Celery dispatch
    rdy = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert rdy.status_code == 200

    # Wait for offer, accept it
    offer_id: str | None = None
    for _ in range(40):
        off_resp = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        assert off_resp.status_code == 200
        for item in off_resp.json()["offers"]:
            if item["order_id"] == order_id:
                offer_id = item["offer_id"]
                break
        if offer_id is not None:
            break
        await asyncio.sleep(0.25)
    assert offer_id is not None

    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200

    # Rider location ping publishes live rider.location event on SSE
    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 20.3050, "lng": 85.8300, "speed_kmh": 30.0},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Complete pickup + delivery
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).status_code == 200

    await asyncio.wait_for(consumer_task, timeout=15.0)

    assert received[0][0] == "snapshot"
    assert received[0][1]["status"] == "PLACED"
    assert any(evt[1]["type"] == "rider.location" for evt in received)
    assert any(evt[1]["status"] == "ACCEPTED" for evt in received)
    assert any(evt[1]["status"] == "READY" for evt in received)
    assert received[-1][1]["status"] == "DELIVERED"
    assert received[-1][1]["eta_seconds"] == 0

    # Reconnecting after DELIVERED returns snapshot and closes immediately
    async with client.stream(
        "GET",
        f"/api/orders/{order_id}/track",
        headers={"Authorization": f"Bearer {cust['token']}"},
    ) as closed_stream:
        assert closed_stream.status_code == 200
        snap_name, snap_body = await _parse_next_sse_event(closed_stream.aiter_lines())
        assert snap_name == "snapshot"
        assert snap_body["status"] == "DELIVERED"
        assert snap_body["eta_minutes"] == 0.0


@pytest.mark.integration
async def test_ai_support_grounded_classifications_and_rbac(
    stage6_ctx: dict[str, Any],
) -> None:
    client: httpx.AsyncClient = stage6_ctx["client"]
    setup = await _spawn_and_place(stage6_ctx, lat=19.9975, lng=73.7898)
    actors = setup["actors"]
    order_id: str = setup["order_id"]
    cust = actors["customers"][0]
    other_cust = actors["customers"][1]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # RBAC: other customer -> 403, rider -> 403
    assert (
        await client.post(
            "/api/support/ask",
            json={"order_id": order_id, "question": "Where is my order?"},
            headers={"Authorization": f"Bearer {other_cust['token']}"},
        )
    ).status_code == 403
    assert (
        await client.post(
            "/api/support/ask",
            json={"order_id": order_id, "question": "Where is my order?"},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).status_code == 403

    # PLACED awaiting payment -> PAYMENT_PENDING
    placed_ans = await client.post(
        "/api/support/ask",
        json={"order_id": order_id, "question": "Why hasn't my order started?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert placed_ans.status_code == 200
    pb = placed_ans.json()
    assert pb["order_status"] == "PLACED"
    assert pb["delay_reason"] == "PAYMENT_PENDING"
    assert pb["eta_minutes"] > 0
    assert len(pb["tool_calls"]) >= 4

    # Pay and move READY with an EXPIRED offer -> RIDER_OFFER_TIMEOUT
    await _pay_order(stage6_ctx, order_id)
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
    ).status_code == 200

    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        session.add(
            DispatchOffer(
                id=uuid.uuid4(),
                order_id=uuid.UUID(order_id),
                rider_id=uuid.UUID(rider["id"]),
                status=OfferStatus.EXPIRED.value,
                attempt_number=1,
                expires_at=datetime.now(tz=UTC) - timedelta(seconds=60),
                responded_at=datetime.now(tz=UTC) - timedelta(seconds=30),
            )
        )
        await session.commit()

    timeout_ans = await client.post(
        "/api/support/ask",
        json={"order_id": order_id, "question": "Why is nobody picking up my order?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert timeout_ans.status_code == 200
    tb = timeout_ans.json()
    assert tb["order_status"] == "READY"
    assert tb["delay_reason"] == "RIDER_OFFER_TIMEOUT"
    assert tb["grounded_data"]["dispatch"]["expired_count"] >= 1

    # Assign rider without Redis heartbeat -> RIDER_OFFLINE
    async with AsyncSession(engine) as session:
        order_row = await session.get(Order, uuid.UUID(order_id))
        assert order_row is not None
        order_row.rider_id = uuid.UUID(rider["id"])
        await session.commit()

    offline_ans = await client.post(
        "/api/support/ask",
        json={"order_id": order_id, "question": "Is my rider moving?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert offline_ans.status_code == 200
    ob = offline_ans.json()
    assert ob["delay_reason"] == "RIDER_OFFLINE"
    assert ob["grounded_data"]["rider"]["rider_online"] is False
