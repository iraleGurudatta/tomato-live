"""Unit tests for Stage 6 ETA math, delay classification, and AI support Groq loop."""

import math
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from app.core.config import Settings
from app.models.actor import Actor, ActorRole
from app.models.order import OrderStatus
from app.schemas.support import DelayReason
from app.services import support_agent, support_tools
from app.services.eta import (
    CITY_ROAD_TORTUOSITY,
    DISPATCH_BUFFER_SECONDS,
    PICKUP_HANDOFF_BUFFER_SECONDS,
    PREP_BUFFER_SECONDS,
    calculate_eta,
    clamp_urban_speed_kmh,
    haversine_km,
    road_distance_km,
)


def test_haversine_and_tortuosity() -> None:
    # Pune (18.5204, 73.8567) -> Mumbai (19.0760, 72.8777) ≈ 119 km straight line
    dist = haversine_km(18.5204, 73.8567, 19.0760, 72.8777)
    assert 117.0 <= dist <= 122.0
    assert math.isclose(
        road_distance_km(18.5204, 73.8567, 19.0760, 72.8777),
        dist * CITY_ROAD_TORTUOSITY,
        rel_tol=1e-6,
    )


def test_speed_clamping() -> None:
    assert clamp_urban_speed_kmh(None) == 24.0
    assert clamp_urban_speed_kmh(float("nan")) == 24.0
    assert clamp_urban_speed_kmh(float("inf")) == 24.0
    assert clamp_urban_speed_kmh(4.0) == 12.0
    assert clamp_urban_speed_kmh(30.0) == 30.0
    assert clamp_urban_speed_kmh(85.0) == 45.0


def test_eta_all_lifecycle_phases() -> None:
    pickup_lat, pickup_lng = 18.5204, 73.8567
    dropoff_lat, dropoff_lng = 18.5404, 73.8567  # ~2.22 km straight, ~2.89 km road
    p2d_km = road_distance_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    p2d_sec = (p2d_km / 24.0) * 3600.0

    # Terminal states -> exact zeros
    for terminal in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        res = calculate_eta(
            status=terminal,
            pickup_lat=pickup_lat,
            pickup_lng=pickup_lng,
            dropoff_lat=dropoff_lat,
            dropoff_lng=dropoff_lng,
        )
        assert res.eta_seconds == 0
        assert res.eta_minutes == 0.0
        assert res.distance_remaining_km == 0.0

    # PLACED / ACCEPTED -> 600s prep + travel
    placed = calculate_eta(
        status=OrderStatus.PLACED,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
    )
    assert abs(placed.eta_seconds - round(PREP_BUFFER_SECONDS + p2d_sec)) <= 1

    # READY unassigned -> 180s dispatch buffer + travel
    ready_unassigned = calculate_eta(
        status=OrderStatus.READY,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
    )
    assert abs(ready_unassigned.eta_seconds - round(DISPATCH_BUFFER_SECONDS + p2d_sec)) <= 1

    # READY assigned with rider coords -> (rider->pickup) + 120s + (pickup->dropoff)
    rider_lat, rider_lng = 18.5104, 73.8567
    r2p_km = road_distance_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
    r2p_sec = (r2p_km / 36.0) * 3600.0
    p2d_36_sec = (p2d_km / 36.0) * 3600.0
    ready_assigned = calculate_eta(
        status=OrderStatus.READY,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
        rider_id="r1",
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_kmh=36.0,
    )
    assert (
        abs(
            ready_assigned.eta_seconds - round(r2p_sec + PICKUP_HANDOFF_BUFFER_SECONDS + p2d_36_sec)
        )
        <= 1
    )

    # PICKED_UP uses rider->dropoff
    picked_lat, picked_lng = 18.5304, 73.8567
    r2d_km = road_distance_km(picked_lat, picked_lng, dropoff_lat, dropoff_lng)
    picked = calculate_eta(
        status=OrderStatus.PICKED_UP,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
        rider_id="r1",
        rider_lat=picked_lat,
        rider_lng=picked_lng,
        rider_speed_kmh=24.0,
    )
    assert picked.distance_remaining_km == round(r2d_km, 2)
    assert picked.eta_seconds < ready_assigned.eta_seconds

    # PICKED_UP without rider coords falls back cleanly to pickup->dropoff
    picked_fallback = calculate_eta(
        status=OrderStatus.PICKED_UP,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
        rider_id="r1",
    )
    assert picked_fallback.distance_remaining_km == round(p2d_km, 2)


def _base_snapshot(status: str, **overrides: Any) -> dict[str, Any]:
    now = datetime.now(tz=UTC)
    snap: dict[str, Any] = {
        "order_id": "ord-1",
        "customer_id": "cust-1",
        "status": status,
        "payment_status": "SUCCEEDED",
        "rider_id": None,
        "pickup_lat": 18.5204,
        "pickup_lng": 73.8567,
        "dropoff_lat": 18.5404,
        "dropoff_lng": 73.8567,
        "placed_at": now.isoformat(),
        "accepted_at": now.isoformat(),
        "ready_at": now.isoformat(),
        "assigned_at": now.isoformat(),
        "picked_up_at": now.isoformat(),
        "cancel_reason": None,
    }
    snap.update(overrides)
    return snap


def test_classify_delay_reason_all_10_cases() -> None:
    now = datetime.now(tz=UTC)
    no_offers = {"total_offers": 0, "expired_count": 0, "declined_count": 0, "accepted_count": 0}
    online = {"rider_online": True, "eta_minutes": 10.0, "distance_remaining_km": 2.0}
    offline = {"rider_online": False, "last_seen_seconds_ago": 95.0, "eta_minutes": 10.0}

    assert (
        support_tools.classify_delay_reason(
            _base_snapshot("DELIVERED"), no_offers, online, now=now
        )["reason"]
        == DelayReason.DELIVERED.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot("CANCELLED", cancel_reason="stockout"), no_offers, online, now=now
        )["reason"]
        == DelayReason.CANCELLED.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot("PLACED", payment_status="PENDING"), no_offers, online, now=now
        )["reason"]
        == DelayReason.PAYMENT_PENDING.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot("ACCEPTED", accepted_at=(now - timedelta(minutes=18)).isoformat()),
            no_offers,
            online,
            now=now,
        )["reason"]
        == DelayReason.RESTAURANT_PREP_DELAY.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot("READY"),
            {"total_offers": 1, "expired_count": 1, "declined_count": 0, "accepted_count": 0},
            online,
            now=now,
        )["reason"]
        == DelayReason.RIDER_OFFER_TIMEOUT.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot("READY", ready_at=(now - timedelta(minutes=5)).isoformat()),
            no_offers,
            online,
            now=now,
        )["reason"]
        == DelayReason.NO_RIDER_AVAILABLE.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot("PICKED_UP", rider_id="r1"), no_offers, offline, now=now
        )["reason"]
        == DelayReason.RIDER_OFFLINE.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot(
                "READY",
                rider_id="r1",
                assigned_at=(now - timedelta(minutes=12)).isoformat(),
            ),
            no_offers,
            online,
            now=now,
        )["reason"]
        == DelayReason.RIDER_PICKUP_DELAY.value
    )
    assert (
        support_tools.classify_delay_reason(
            _base_snapshot(
                "PICKED_UP",
                rider_id="r1",
                picked_up_at=(now - timedelta(minutes=25)).isoformat(),
            ),
            no_offers,
            online,
            now=now,
        )["reason"]
        == DelayReason.TRANSIT_DELAY.value
    )
    assert (
        support_tools.classify_delay_reason(_base_snapshot("ACCEPTED"), no_offers, online, now=now)[
            "reason"
        ]
        == DelayReason.ON_TIME.value
    )


async def test_groq_tool_loop_and_429_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    order_id = uuid.uuid4()
    customer = Actor(
        id=uuid.uuid4(),
        email="cust@example.com",
        password_hash="x",
        role=ActorRole.CUSTOMER.value,
        name="Cust",
        is_active=True,
    )
    snap = _base_snapshot("READY", order_id=str(order_id), customer_id=str(customer.id))
    dispatch = {"total_offers": 1, "expired_count": 1, "declined_count": 0, "accepted_count": 0}
    telemetry = {
        "rider_id": None,
        "rider_online": False,
        "last_seen_seconds_ago": None,
        "rider_location": None,
        "eta_seconds": 600,
        "eta_minutes": 10.0,
        "distance_remaining_km": 2.5,
        "speed_kmh_used": 24.0,
    }

    async def _fake_snap(_s: Any, _oid: uuid.UUID) -> dict[str, Any]:
        return snap

    async def _fake_disp(_s: Any, _oid: uuid.UUID) -> dict[str, Any]:
        return dispatch

    async def _fake_tel(_r: Any, _snap: dict[str, Any]) -> dict[str, Any]:
        return telemetry

    monkeypatch.setattr(support_tools, "get_order_snapshot", _fake_snap)
    monkeypatch.setattr(support_tools, "get_dispatch_activity", _fake_disp)
    monkeypatch.setattr(support_tools, "get_rider_telemetry", _fake_tel)

    # Case 1: Groq requests a tool call, then returns final grounded text
    call_count = 0
    captured_requests: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    class _FakeSuccessClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_FakeSuccessClient":
            return self

        async def __aexit__(self, *_args: Any) -> None:
            return None

        async def post(
            self,
            url: str,
            *,
            headers: dict[str, str],
            json: dict[str, Any],
        ) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            captured_requests.append((url, headers, json))
            body: dict[str, Any]
            if call_count == 1:
                body = {
                    "choices": [
                        {
                            "message": {
                                "role": "assistant",
                                "content": None,
                                "tool_calls": [
                                    {
                                        "id": "call_1",
                                        "type": "function",
                                        "function": {
                                            "name": "get_order_snapshot",
                                            "arguments": f'{{"order_id": "{order_id}"}}',
                                        },
                                    }
                                ],
                            }
                        }
                    ]
                }
            else:
                body = {
                    "choices": [
                        {
                            "message": {
                                "role": "assistant",
                                "content": "Your order is READY and awaiting a nearby rider.",
                            }
                        }
                    ]
                }
            return httpx.Response(200, json=body, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx, "AsyncClient", _FakeSuccessClient)
    settings_with_key = Settings(
        _env_file=None,
        llm_provider="groq",
        llm_api_key="fake_key_for_unit_test",
        llm_model="llama-3.3-70b-versatile",
    )
    resp = await support_agent.answer_support_question(
        None,  # type: ignore[arg-type]
        None,
        actor=customer,
        order_id=order_id,
        question="Where is my order?",
        settings=settings_with_key,
    )
    assert resp.order_status == "READY"
    assert resp.delay_reason == DelayReason.RIDER_OFFER_TIMEOUT
    assert resp.eta_minutes == 10.0
    assert resp.answer == "Your order is READY and awaiting a nearby rider."
    assert any(t.tool == "get_order_snapshot" for t in resp.tool_calls)
    assert captured_requests[0][0] == "https://api.groq.com/openai/v1/chat/completions"
    assert captured_requests[0][1]["Authorization"] == "Bearer fake_key_for_unit_test"
    assert captured_requests[0][2]["model"] == "llama-3.3-70b-versatile"
    assert captured_requests[1][2]["messages"][-1]["role"] == "tool"
    assert captured_requests[1][2]["messages"][-1]["tool_call_id"] == "call_1"

    # Case 2: Groq returns 429 -> zero-crash deterministic grounded fallback
    class _Fake429Client:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_Fake429Client":
            return self

        async def __aexit__(self, *_args: Any) -> None:
            return None

        async def post(self, url: str, **_kwargs: Any) -> httpx.Response:
            return httpx.Response(
                429, json={"error": "rate_limited"}, request=httpx.Request("POST", url)
            )

    monkeypatch.setattr(httpx, "AsyncClient", _Fake429Client)
    fallback = await support_agent.answer_support_question(
        None,  # type: ignore[arg-type]
        None,
        actor=customer,
        order_id=order_id,
        question="Why is it delayed?",
        settings=settings_with_key,
    )
    assert fallback.order_status == "READY"
    assert fallback.delay_reason == DelayReason.RIDER_OFFER_TIMEOUT
    assert "READY" in fallback.answer
    assert "10.0 minutes" in fallback.answer
    assert len(fallback.tool_calls) == 4

    # Case 3: Malformed JSON tool arguments do not crash the loop
    bad_args_count = 0

    class _FakeBadArgsClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_FakeBadArgsClient":
            return self

        async def __aexit__(self, *_args: Any) -> None:
            return None

        async def post(self, url: str, **_kwargs: Any) -> httpx.Response:
            nonlocal bad_args_count
            bad_args_count += 1
            if bad_args_count == 1:
                return httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": None,
                                    "tool_calls": [
                                        {
                                            "id": "call_bad",
                                            "type": "function",
                                            "function": {
                                                "name": "get_order_snapshot",
                                                "arguments": "{not-valid-json",
                                            },
                                        }
                                    ],
                                }
                            }
                        ]
                    },
                    request=httpx.Request("POST", url),
                )
            return httpx.Response(
                200,
                json={"choices": [{"message": {"role": "assistant", "content": "Grounded ok."}}]},
                request=httpx.Request("POST", url),
            )

    monkeypatch.setattr(httpx, "AsyncClient", _FakeBadArgsClient)
    bad_args_resp = await support_agent.answer_support_question(
        None,  # type: ignore[arg-type]
        None,
        actor=customer,
        order_id=order_id,
        question="Status?",
        settings=settings_with_key,
    )
    assert bad_args_resp.answer == "Grounded ok."
    assert bad_args_resp.tool_calls[0].arguments == {}
