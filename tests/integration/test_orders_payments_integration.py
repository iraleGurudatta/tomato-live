"""Live Docker integration tests for Stage 3: Orders, idempotency, state machine, webhook."""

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
from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.database.session import close_async_db, get_async_engine, init_async_db
from app.main import create_app
from app.models.actor import Actor, Rider
from app.models.order import Order, OrderStatusHistory, PaymentWebhookEvent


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


def _sign_body(raw_body: bytes, secret: str, *, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    digest = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={digest}"


@pytest.fixture
async def stage3_ctx() -> AsyncGenerator[dict[str, Any], None]:
    settings = _live_settings()
    app = create_app(settings=settings)
    transport = ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=transport, base_url="http://testserver") as client,
    ):
        spawn = await client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 18.5204, "lng": 73.8567},
                "rider_capacity": 2,
            },
        )
        assert spawn.status_code == 201
        actors = spawn.json()
        actor_ids = [
            uuid.UUID(item["id"])
            for group in (actors["riders"], actors["restaurants"], actors["customers"])
            for item in group
        ]
        created_order_ids: list[uuid.UUID] = []
        created_event_ids: list[str] = []
        try:
            yield {
                "client": client,
                "settings": settings,
                "actors": actors,
                "order_ids": created_order_ids,
                "event_ids": created_event_ids,
            }
        finally:
            engine = get_async_engine()
            async with AsyncSession(engine) as session:
                if created_event_ids:
                    await session.execute(
                        delete(PaymentWebhookEvent).where(
                            PaymentWebhookEvent.event_id.in_(created_event_ids)
                        )
                    )
                if created_order_ids:
                    await session.execute(delete(Order).where(Order.id.in_(created_order_ids)))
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
async def test_order_creation_idempotency_and_concurrency(stage3_ctx: dict[str, Any]) -> None:
    client: AsyncClient = stage3_ctx["client"]
    actors = stage3_ctx["actors"]
    cust = actors["customers"][0]
    other_cust = actors["customers"][1]
    rest = actors["restaurants"][0]
    cust_headers = {"Authorization": f"Bearer {cust['token']}"}

    payload = {
        "restaurant_id": rest["id"],
        "dropoff_lat": 18.531,
        "dropoff_lng": 73.845,
        "items": [{"name": "Paneer Roll", "quantity": 2, "unit_price": 120.5}],
    }

    # Missing Idempotency-Key -> 400
    missing_key = await client.post("/api/orders", json=payload, headers=cust_headers)
    assert missing_key.status_code == 400
    assert missing_key.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

    # Concurrent duplicate creation with the same Idempotency-Key
    idem_key = f"idem-{uuid.uuid4().hex}"
    headers = {**cust_headers, "Idempotency-Key": idem_key}
    r1, r2 = await asyncio.gather(
        client.post("/api/orders", json=payload, headers=headers),
        client.post("/api/orders", json=payload, headers=headers),
    )
    assert {r1.status_code, r2.status_code} <= {200, 201}
    body1, body2 = r1.json(), r2.json()
    assert body1["id"] == body2["id"]
    assert body1["status"] == "PLACED"
    assert isinstance(body1["total"], (int, float))
    assert body1["total"] == 241.0
    order_uuid = uuid.UUID(body1["id"])
    stage3_ctx["order_ids"].append(order_uuid)

    # Confirm exactly 1 order row and 1 initial history entry in PostgreSQL
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        count = (
            await session.execute(
                select(func.count())
                .select_from(Order)
                .where(
                    Order.customer_id == uuid.UUID(cust["id"]), Order.idempotency_key == idem_key
                )
            )
        ).scalar_one()
        assert count == 1

        hist = (
            (
                await session.execute(
                    select(OrderStatusHistory).where(OrderStatusHistory.order_id == order_uuid)
                )
            )
            .scalars()
            .all()
        )
        assert len(hist) == 1
        assert hist[0].from_status is None
        assert hist[0].to_status == "PLACED"

    # Same Idempotency-Key, different payload -> 409 conflict
    conflict = await client.post(
        "/api/orders",
        json={**payload, "total": 999.0},
        headers=headers,
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"

    # GET authorization: owning customer & restaurant allowed, other customer 403
    assert (await client.get(f"/api/orders/{order_uuid}", headers=cust_headers)).status_code == 200
    assert (
        await client.get(
            f"/api/orders/{order_uuid}",
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
    ).status_code == 200
    assert (
        await client.get(
            f"/api/orders/{order_uuid}",
            headers={"Authorization": f"Bearer {other_cust['token']}"},
        )
    ).status_code == 403


@pytest.mark.integration
async def test_full_lifecycle_webhook_dispatch_and_capacity_decrement(
    stage3_ctx: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client: AsyncClient = stage3_ctx["client"]
    settings: Settings = stage3_ctx["settings"]
    actors = stage3_ctx["actors"]
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider1 = actors["riders"][0]
    rider2 = actors["riders"][1]

    enqueued_orders: list[str] = []

    def _spy_delay(order_id: str) -> None:
        enqueued_orders.append(order_id)

    monkeypatch.setattr(
        "app.services.order_service.enqueue_order_dispatch.delay",
        _spy_delay,
    )

    create_resp = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "dropoff_lat": 18.54,
            "dropoff_lng": 73.86,
            "total": 350.5,
        },
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": f"life-{uuid.uuid4().hex}",
        },
    )
    assert create_resp.status_code == 201
    order_id = create_resp.json()["id"]
    order_uuid = uuid.UUID(order_id)
    stage3_ctx["order_ids"].append(order_uuid)

    rest_headers = {"Authorization": f"Bearer {rest['token']}"}
    rider1_headers = {"Authorization": f"Bearer {rider1['token']}"}
    rider2_headers = {"Authorization": f"Bearer {rider2['token']}"}

    # PLACED -> ACCEPTED via /status is FORBIDDEN (409 PAYMENT_REQUIRED)
    no_pay = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers=rest_headers,
    )
    assert no_pay.status_code == 409
    assert no_pay.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # PLACED -> READY is illegal (409 INVALID_ORDER_TRANSITION)
    skip_ready = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers=rest_headers,
    )
    assert skip_ready.status_code == 409
    assert skip_ready.json()["error"]["code"] == "INVALID_ORDER_TRANSITION"

    secret = settings.payment_webhook_secret.get_secret_value()
    evt_id = f"evt_{uuid.uuid4().hex}"
    stage3_ctx["event_ids"].append(evt_id)
    evt_bytes = json.dumps(
        {
            "id": evt_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 350.5},
        }
    ).encode("utf-8")

    # Bad signature -> 401
    bad_sig = await client.post(
        "/api/payments/webhook",
        content=evt_bytes,
        headers={
            "Content-Type": "application/json",
            "X-Signature": _sign_body(evt_bytes, "wrong_secret"),
        },
    )
    assert bad_sig.status_code == 401

    # Expired timestamp -> 401
    stale_sig = await client.post(
        "/api/payments/webhook",
        content=evt_bytes,
        headers={
            "Content-Type": "application/json",
            "X-Signature": _sign_body(evt_bytes, secret, timestamp=int(time.time()) - 999),
        },
    )
    assert stale_sig.status_code == 401
    assert stale_sig.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_EXPIRED"

    # Amount mismatch -> 409
    mismatch_id = f"evt_badamt_{uuid.uuid4().hex}"
    stage3_ctx["event_ids"].append(mismatch_id)
    mismatch_bytes = json.dumps(
        {
            "id": mismatch_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 100.0},
        }
    ).encode("utf-8")
    mismatch_resp = await client.post(
        "/api/payments/webhook",
        content=mismatch_bytes,
        headers={
            "Content-Type": "application/json",
            "X-Signature": _sign_body(mismatch_bytes, secret),
        },
    )
    assert mismatch_resp.status_code == 409
    assert mismatch_resp.json()["error"]["code"] == "PAYMENT_AMOUNT_MISMATCH"

    # Valid payment.succeeded -> ACCEPTED
    ok_hook = await client.post(
        "/api/payments/webhook",
        content=evt_bytes,
        headers={
            "Content-Type": "application/json",
            "X-Signature": _sign_body(evt_bytes, secret),
        },
    )
    assert ok_hook.status_code == 200
    assert ok_hook.json()["status"] == "processed"
    assert ok_hook.json()["order_status"] == "ACCEPTED"

    # Duplicate webhook event -> 200 already_processed (no mutation)
    dup_hook = await client.post(
        "/api/payments/webhook",
        content=evt_bytes,
        headers={
            "Content-Type": "application/json",
            "X-Signature": _sign_body(evt_bytes, secret),
        },
    )
    assert dup_hook.status_code == 200
    assert dup_hook.json()["status"] == "already_processed"

    # ACCEPTED -> READY triggers async dispatch enqueue AFTER commit
    ready_resp = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers=rest_headers,
    )
    assert ready_resp.status_code == 200
    assert ready_resp.json()["status"] == "READY"
    assert ready_resp.json()["ready_at"] is not None
    assert enqueued_orders == [order_id]

    # READY -> PICKED_UP before rider assignment -> 409
    no_rider = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers=rider1_headers,
    )
    assert no_rider.status_code == 409
    assert no_rider.json()["error"]["code"] == "NO_RIDER_ASSIGNED"

    # Simulate Stage 5 assignment directly in DB (order.rider_id + rider.active_order_count=1)
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        order_row = await session.get(Order, order_uuid)
        rider_row = await session.get(Rider, uuid.UUID(rider1["id"]))
        assert order_row is not None and rider_row is not None
        order_row.rider_id = rider_row.actor_id
        rider_row.active_order_count = 1
        await session.commit()

    # Wrong rider cannot pick up -> 403
    wrong_rider = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers=rider2_headers,
    )
    assert wrong_rider.status_code == 403

    # Assigned rider marks PICKED_UP -> 200
    picked = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers=rider1_headers,
    )
    assert picked.status_code == 200
    assert picked.json()["status"] == "PICKED_UP"
    assert picked.json()["picked_up_at"] is not None

    # Cancel from PICKED_UP -> 409
    cancel_picked = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers=rest_headers,
    )
    assert cancel_picked.status_code == 409

    # Assigned rider marks DELIVERED -> 200 & active_order_count decremented to 0
    delivered = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers=rider1_headers,
    )
    assert delivered.status_code == 200
    assert delivered.json()["status"] == "DELIVERED"
    assert delivered.json()["delivered_at"] is not None

    async with AsyncSession(engine) as session:
        rider_after = await session.get(Rider, uuid.UUID(rider1["id"]))
        assert rider_after is not None and rider_after.active_order_count == 0
        history_count = (
            await session.execute(
                select(func.count())
                .select_from(OrderStatusHistory)
                .where(OrderStatusHistory.order_id == order_uuid)
            )
        ).scalar_one()
        # None->PLACED, PLACED->ACCEPTED, ACCEPTED->READY, READY->PICKED_UP, PICKED_UP->DELIVERED
        assert history_count == 5

    # Backwards transition from DELIVERED -> 409
    back = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PLACED"},
        headers=rest_headers,
    )
    assert back.status_code == 409


@pytest.mark.integration
async def test_cancelled_order_not_resurrected_by_late_webhook(
    stage3_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = stage3_ctx["client"]
    settings: Settings = stage3_ctx["settings"]
    actors = stage3_ctx["actors"]
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    cust_headers = {"Authorization": f"Bearer {cust['token']}"}

    create_resp = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "dropoff_lat": 18.54,
            "dropoff_lng": 73.86,
            "total": 199.0,
        },
        headers={**cust_headers, "Idempotency-Key": f"cancel-{uuid.uuid4().hex}"},
    )
    assert create_resp.status_code == 201
    order_id = create_resp.json()["id"]
    stage3_ctx["order_ids"].append(uuid.UUID(order_id))

    cancel_resp = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED", "reason": "changed mind"},
        headers=cust_headers,
    )
    assert cancel_resp.status_code == 200
    assert cancel_resp.json()["status"] == "CANCELLED"
    assert cancel_resp.json()["cancel_reason"] == "changed mind"

    # Late payment.succeeded must NOT resurrect cancelled order
    evt_id = f"evt_late_{uuid.uuid4().hex}"
    stage3_ctx["event_ids"].append(evt_id)
    raw = json.dumps(
        {
            "id": evt_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 199.0},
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
    assert hook.json()["status"] == "ignored_cancelled"
    assert hook.json()["order_status"] == "CANCELLED"

    get_resp = await client.get(f"/api/orders/{order_id}", headers=cust_headers)
    assert get_resp.status_code == 200
    assert get_resp.json()["status"] == "CANCELLED"


@pytest.mark.integration
async def test_cancel_ready_order_decrements_rider_capacity(
    stage3_ctx: dict[str, Any],
) -> None:
    client: AsyncClient = stage3_ctx["client"]
    settings: Settings = stage3_ctx["settings"]
    actors = stage3_ctx["actors"]
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]
    cust_headers = {"Authorization": f"Bearer {cust['token']}"}
    rest_headers = {"Authorization": f"Bearer {rest['token']}"}

    create_resp = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "dropoff_lat": 18.54,
            "dropoff_lng": 73.86,
            "total": 120.0,
        },
        headers={**cust_headers, "Idempotency-Key": f"rdycancel-{uuid.uuid4().hex}"},
    )
    assert create_resp.status_code == 201
    order_id = create_resp.json()["id"]
    order_uuid = uuid.UUID(order_id)
    stage3_ctx["order_ids"].append(order_uuid)

    evt_id = f"evt_rdy_{uuid.uuid4().hex}"
    stage3_ctx["event_ids"].append(evt_id)
    raw = json.dumps(
        {
            "id": evt_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 120.0},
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
        headers=rest_headers,
    )
    assert ready_resp.status_code == 200

    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        order_row = await session.get(Order, order_uuid)
        rider_row = await session.get(Rider, uuid.UUID(rider["id"]))
        assert order_row is not None and rider_row is not None
        order_row.rider_id = rider_row.actor_id
        rider_row.active_order_count = 1
        await session.commit()

    # Customer cannot cancel once READY (403)
    cust_cancel = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers=cust_headers,
    )
    assert cust_cancel.status_code == 403

    # Restaurant cancels READY order -> rider active_order_count decremented to 0
    rest_cancel = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED", "reason": "kitchen out of stock"},
        headers=rest_headers,
    )
    assert rest_cancel.status_code == 200
    assert rest_cancel.json()["status"] == "CANCELLED"

    async with AsyncSession(engine) as session:
        rider_after = await session.get(Rider, uuid.UUID(rider["id"]))
        assert rider_after is not None and rider_after.active_order_count == 0


@pytest.mark.integration
async def test_unique_constraint_exists_in_pg_catalog() -> None:
    settings = _live_settings()
    init_async_db(settings)
    try:
        engine = get_async_engine()
        async with AsyncSession(engine) as session:
            res = await session.execute(
                text(
                    "SELECT conname FROM pg_constraint "
                    "WHERE conname = 'uq_orders_customer_idempotency_key'"
                )
            )
            assert res.scalar_one_or_none() == "uq_orders_customer_idempotency_key"
    finally:
        await close_async_db()
