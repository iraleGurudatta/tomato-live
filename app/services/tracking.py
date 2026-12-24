"""Live SSE order tracking backed by Redis Pub/Sub and dynamic ETA calculation."""

import contextlib
import json
import logging
import time
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from typing import Any

from fastapi import Request, status
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

from app.core.errors import AppError
from app.core.security import TokenPayload
from app.database.session import async_session_scope
from app.infrastructure.redis.geo import get_rider_location
from app.infrastructure.redis.pubsub import order_track_channel
from app.models.actor import ActorRole
from app.models.order import Order, OrderStatus
from app.repositories import order_repository
from app.services.eta import calculate_eta

logger = logging.getLogger(__name__)

TERMINAL_ORDER_STATUSES = frozenset({OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value})
SSE_KEEPALIVE_INTERVAL_SECONDS = 15.0
SSE_POLL_TIMEOUT_SECONDS = 1.0


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).isoformat()


def format_sse_event(event_name: str, data: dict[str, Any]) -> str:
    """Format a JSON dictionary as a standards-compliant SSE frame."""
    return f"event: {event_name}\ndata: {json.dumps(data)}\n\n"


def _can_track_order(token: TokenPayload, order: Order) -> bool:
    if token.role == ActorRole.ADMIN:
        return True
    if token.role == ActorRole.CUSTOMER and order.customer_id == token.sub:
        return True
    if token.role == ActorRole.RESTAURANT and order.restaurant_id == token.sub:
        return True
    return token.role == ActorRole.RIDER and order.rider_id == token.sub


async def authorize_and_load_order_snapshot(
    order_id: uuid.UUID,
    token: TokenPayload,
) -> dict[str, Any]:
    """Fetch order state from a short-lived DB session and enforce tracking RBAC."""
    async with async_session_scope() as session:
        order = await order_repository.get_order_by_id(session, order_id)
        if order is None:
            raise AppError(
                "Order not found.",
                code="ORDER_NOT_FOUND",
                status_code=status.HTTP_404_NOT_FOUND,
            )
        if not _can_track_order(token, order):
            raise AppError(
                "You do not have permission to track this order.",
                code="FORBIDDEN",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        return {
            "order_id": str(order.id),
            "status": order.status,
            "rider_id": str(order.rider_id) if order.rider_id is not None else None,
            "pickup_lat": order.pickup_lat,
            "pickup_lng": order.pickup_lng,
            "dropoff_lat": order.dropoff_lat,
            "dropoff_lng": order.dropoff_lng,
        }


async def _refresh_order_state(order_id: uuid.UUID) -> dict[str, Any] | None:
    async with async_session_scope() as session:
        order = await order_repository.get_order_by_id(session, order_id)
        if order is None:
            return None
        return {
            "status": order.status,
            "rider_id": str(order.rider_id) if order.rider_id is not None else None,
            "pickup_lat": order.pickup_lat,
            "pickup_lng": order.pickup_lng,
            "dropoff_lat": order.dropoff_lat,
            "dropoff_lng": order.dropoff_lng,
        }


def _build_tracking_payload(
    *,
    event_type: str,
    state: dict[str, Any],
    rider_lat: float | None,
    rider_lng: float | None,
    rider_speed_kmh: float | None,
    rider_online: bool,
    timestamp: str | None = None,
) -> dict[str, Any]:
    eta = calculate_eta(
        status=state["status"],
        pickup_lat=state["pickup_lat"],
        pickup_lng=state["pickup_lng"],
        dropoff_lat=state["dropoff_lat"],
        dropoff_lng=state["dropoff_lng"],
        rider_id=state["rider_id"],
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_kmh=rider_speed_kmh,
    )
    rider_location = (
        {"lat": rider_lat, "lng": rider_lng}
        if rider_lat is not None and rider_lng is not None
        else None
    )
    return {
        "type": event_type,
        "order_id": state["order_id"],
        "status": state["status"],
        "rider_id": state["rider_id"],
        "rider_location": rider_location,
        "rider_online": rider_online,
        "eta_seconds": eta.eta_seconds,
        "eta_minutes": eta.eta_minutes,
        "distance_remaining_km": eta.distance_remaining_km,
        "timestamp": timestamp or _utc_now_iso(),
    }


async def stream_order_tracking(
    *,
    request: Request,
    redis: AsyncRedis,
    order_id: uuid.UUID,
    initial_state: dict[str, Any],
) -> AsyncGenerator[str, None]:
    """Yield immediate snapshot, then push live Pub/Sub updates until terminal/disconnect."""
    state = dict(initial_state)
    rider_lat: float | None = None
    rider_lng: float | None = None
    rider_speed_kmh: float | None = None
    rider_online = False

    if state["rider_id"] is not None:
        loc = await get_rider_location(redis, state["rider_id"])
        if loc is not None:
            rider_lat = loc.lat
            rider_lng = loc.lng
            rider_speed_kmh = loc.speed_kmh
            rider_online = loc.online

    snapshot = _build_tracking_payload(
        event_type="snapshot",
        state=state,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_kmh=rider_speed_kmh,
        rider_online=rider_online,
    )
    yield format_sse_event("snapshot", snapshot)

    if state["status"] in TERMINAL_ORDER_STATUSES:
        return

    channel = order_track_channel(state["order_id"])
    pubsub = redis.pubsub()
    try:
        await pubsub.subscribe(channel)
        last_activity = time.monotonic()

        while True:
            if await request.is_disconnected():
                break

            try:
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=SSE_POLL_TIMEOUT_SECONDS,
                )
            except (RedisError, OSError):
                logger.warning("Redis Pub/Sub error in SSE stream", extra={"channel": channel})
                break

            if message is None or message.get("type") != "message":
                if time.monotonic() - last_activity >= SSE_KEEPALIVE_INTERVAL_SECONDS:
                    yield ": keepalive\n\n"
                    last_activity = time.monotonic()
                continue

            raw_data = message.get("data")
            if not isinstance(raw_data, (str, bytes)):
                continue
            try:
                event = json.loads(raw_data)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue

            event_type = str(event.get("type", "update"))
            event_ts = str(event.get("timestamp") or event.get("updated_at") or _utc_now_iso())

            if event_type == "rider.location":
                if event.get("rider_id") is not None:
                    state["rider_id"] = str(event["rider_id"])
                if event.get("lat") is not None and event.get("lng") is not None:
                    rider_lat = float(event["lat"])
                    rider_lng = float(event["lng"])
                if event.get("speed_kmh") is not None:
                    rider_speed_kmh = float(event["speed_kmh"])
                rider_online = True
            elif event_type in {"order.assigned", "order.status_changed"}:
                refreshed = await _refresh_order_state(order_id)
                if refreshed is not None:
                    state.update(refreshed)
                else:
                    if event.get("status") is not None:
                        state["status"] = str(event["status"])
                    if event.get("rider_id") is not None:
                        state["rider_id"] = str(event["rider_id"])
                if state["rider_id"] is not None:
                    loc = await get_rider_location(redis, state["rider_id"])
                    if loc is not None:
                        rider_lat = loc.lat
                        rider_lng = loc.lng
                        rider_speed_kmh = loc.speed_kmh
                        rider_online = loc.online

            update_payload = _build_tracking_payload(
                event_type=event_type,
                state=state,
                rider_lat=rider_lat,
                rider_lng=rider_lng,
                rider_speed_kmh=rider_speed_kmh,
                rider_online=rider_online,
                timestamp=event_ts,
            )
            yield format_sse_event("update", update_payload)
            last_activity = time.monotonic()

            if state["status"] in TERMINAL_ORDER_STATUSES:
                break
    finally:
        with contextlib.suppress(RedisError, OSError):
            await pubsub.unsubscribe(channel)
        with contextlib.suppress(RedisError, OSError):
            await pubsub.aclose()
