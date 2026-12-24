"""Deterministic read-only support tools backed by live PostgreSQL and Redis."""

import uuid
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis as AsyncRedis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.infrastructure.redis.geo import get_rider_location
from app.models.dispatch import DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus, OrderStatusHistory, PaymentStatus
from app.schemas.support import DelayReason
from app.services.eta import DEFAULT_URBAN_SPEED_KMH, calculate_eta, road_distance_km


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _elapsed_seconds(start_iso: str | None, now: datetime) -> float:
    if not start_iso:
        return 0.0
    try:
        start_dt = datetime.fromisoformat(start_iso)
    except ValueError:
        return 0.0
    return max(0.0, (now - start_dt).total_seconds())


async def get_order_snapshot(session: AsyncSession, order_id: uuid.UUID) -> dict[str, Any] | None:
    """Tool 1: Fetch exact DB order state, stage timestamps, and transition audit history."""
    order = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one_or_none()
    if order is None:
        return None

    history_rows = (
        (
            await session.execute(
                select(OrderStatusHistory)
                .where(OrderStatusHistory.order_id == order_id)
                .order_by(OrderStatusHistory.created_at.asc())
            )
        )
        .scalars()
        .all()
    )

    assigned_at_iso: str | None = None
    for row in history_rows:
        if row.note and row.note.startswith("rider_assigned:"):
            assigned_at_iso = _iso(row.created_at)

    return {
        "order_id": str(order.id),
        "customer_id": str(order.customer_id),
        "restaurant_id": str(order.restaurant_id),
        "rider_id": str(order.rider_id) if order.rider_id is not None else None,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": float(order.total),
        "pickup_lat": order.pickup_lat,
        "pickup_lng": order.pickup_lng,
        "dropoff_lat": order.dropoff_lat,
        "dropoff_lng": order.dropoff_lng,
        "placed_at": _iso(order.placed_at),
        "accepted_at": _iso(order.accepted_at),
        "ready_at": _iso(order.ready_at),
        "assigned_at": assigned_at_iso,
        "picked_up_at": _iso(order.picked_up_at),
        "delivered_at": _iso(order.delivered_at),
        "cancelled_at": _iso(order.cancelled_at),
        "cancel_reason": order.cancel_reason,
        "status_history": [
            {
                "from_status": row.from_status,
                "to_status": row.to_status,
                "note": row.note,
                "created_at": _iso(row.created_at),
            }
            for row in history_rows
        ],
    }


async def get_dispatch_activity(session: AsyncSession, order_id: uuid.UUID) -> dict[str, Any]:
    """Tool 2: Summarize dispatch offers sent for an order."""
    offers = (
        (
            await session.execute(
                select(DispatchOffer)
                .where(DispatchOffer.order_id == order_id)
                .order_by(DispatchOffer.created_at.asc())
            )
        )
        .scalars()
        .all()
    )

    expired_count = sum(1 for o in offers if o.status == OfferStatus.EXPIRED.value)
    declined_count = sum(1 for o in offers if o.status == OfferStatus.DECLINED.value)
    accepted_count = sum(1 for o in offers if o.status == OfferStatus.ACCEPTED.value)

    now = datetime.now(tz=UTC)
    pending_offer: dict[str, Any] | None = None
    for offer in offers:
        if offer.status == OfferStatus.PENDING.value and offer.expires_at > now:
            pending_offer = {
                "offer_id": str(offer.id),
                "rider_id": str(offer.rider_id),
                "attempt_number": offer.attempt_number,
                "expires_at": _iso(offer.expires_at),
            }
            break

    return {
        "order_id": str(order_id),
        "total_offers": len(offers),
        "expired_count": expired_count,
        "declined_count": declined_count,
        "accepted_count": accepted_count,
        "pending_offer": pending_offer,
    }


async def get_rider_telemetry(
    redis: AsyncRedis | None,
    order_snapshot: dict[str, Any],
) -> dict[str, Any]:
    """Tool 3: Fetch rider online state, last-known location, and dynamic ETA."""
    rider_id: str | None = order_snapshot["rider_id"]
    rider_online = False
    last_seen_seconds_ago: float | None = None
    rider_lat: float | None = None
    rider_lng: float | None = None
    rider_speed_kmh: float | None = None

    if rider_id is not None and redis is not None:
        record = await get_rider_location(redis, rider_id)
        if record is not None:
            rider_online = record.online
            last_seen_seconds_ago = record.last_seen_seconds_ago
            rider_lat = record.lat
            rider_lng = record.lng
            rider_speed_kmh = record.speed_kmh

    eta = calculate_eta(
        status=order_snapshot["status"],
        pickup_lat=order_snapshot["pickup_lat"],
        pickup_lng=order_snapshot["pickup_lng"],
        dropoff_lat=order_snapshot["dropoff_lat"],
        dropoff_lng=order_snapshot["dropoff_lng"],
        rider_id=rider_id,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_kmh=rider_speed_kmh,
    )

    location_payload = (
        {"lat": rider_lat, "lng": rider_lng}
        if rider_lat is not None and rider_lng is not None
        else None
    )
    return {
        "rider_id": rider_id,
        "rider_online": rider_online,
        "last_seen_seconds_ago": last_seen_seconds_ago,
        "rider_location": location_payload,
        "speed_kmh": rider_speed_kmh,
        "eta_seconds": eta.eta_seconds,
        "eta_minutes": eta.eta_minutes,
        "distance_remaining_km": eta.distance_remaining_km,
        "speed_kmh_used": eta.speed_kmh_used,
    }


def classify_delay_reason(
    order_snapshot: dict[str, Any],
    dispatch_activity: dict[str, Any],
    rider_telemetry: dict[str, Any],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Tool 4: Deterministically classify the operational delay reason from live evidence."""
    current_time = datetime.now(tz=UTC) if now is None else now
    status = order_snapshot["status"]
    payment_status = order_snapshot["payment_status"]
    rider_id = order_snapshot["rider_id"]

    if status == OrderStatus.DELIVERED.value:
        return {"reason": DelayReason.DELIVERED.value, "elapsed_seconds": 0.0}

    if status == OrderStatus.CANCELLED.value:
        return {
            "reason": DelayReason.CANCELLED.value,
            "cancel_reason": order_snapshot.get("cancel_reason"),
            "elapsed_seconds": 0.0,
        }

    if status == OrderStatus.PLACED.value:
        elapsed = _elapsed_seconds(order_snapshot.get("placed_at"), current_time)
        if elapsed > 120.0 or payment_status != PaymentStatus.SUCCEEDED.value:
            return {
                "reason": DelayReason.PAYMENT_PENDING.value,
                "elapsed_seconds": round(elapsed, 1),
                "payment_status": payment_status,
            }
        return {"reason": DelayReason.ON_TIME.value, "elapsed_seconds": round(elapsed, 1)}

    if status == OrderStatus.ACCEPTED.value:
        elapsed = _elapsed_seconds(order_snapshot.get("accepted_at"), current_time)
        if elapsed > 900.0:
            return {
                "reason": DelayReason.RESTAURANT_PREP_DELAY.value,
                "elapsed_seconds": round(elapsed, 1),
            }
        return {"reason": DelayReason.ON_TIME.value, "elapsed_seconds": round(elapsed, 1)}

    if status == OrderStatus.READY.value and rider_id is None:
        elapsed = _elapsed_seconds(order_snapshot.get("ready_at"), current_time)
        expired_or_declined = (
            dispatch_activity["expired_count"] + dispatch_activity["declined_count"]
        )
        if expired_or_declined >= 1:
            return {
                "reason": DelayReason.RIDER_OFFER_TIMEOUT.value,
                "elapsed_seconds": round(elapsed, 1),
                "expired_count": dispatch_activity["expired_count"],
                "declined_count": dispatch_activity["declined_count"],
            }
        if elapsed > 120.0 and dispatch_activity["accepted_count"] == 0:
            return {
                "reason": DelayReason.NO_RIDER_AVAILABLE.value,
                "elapsed_seconds": round(elapsed, 1),
                "total_offers": dispatch_activity["total_offers"],
            }
        return {"reason": DelayReason.ON_TIME.value, "elapsed_seconds": round(elapsed, 1)}

    if status in {OrderStatus.READY.value, OrderStatus.PICKED_UP.value} and rider_id is not None:
        if not rider_telemetry["rider_online"]:
            return {
                "reason": DelayReason.RIDER_OFFLINE.value,
                "last_seen_seconds_ago": rider_telemetry.get("last_seen_seconds_ago"),
            }

        if status == OrderStatus.READY.value:
            anchor = order_snapshot.get("assigned_at") or order_snapshot.get("ready_at")
            elapsed = _elapsed_seconds(anchor, current_time)
            if elapsed > 600.0:
                return {
                    "reason": DelayReason.RIDER_PICKUP_DELAY.value,
                    "elapsed_seconds": round(elapsed, 1),
                }
            return {"reason": DelayReason.ON_TIME.value, "elapsed_seconds": round(elapsed, 1)}

        # status == PICKED_UP
        elapsed = _elapsed_seconds(order_snapshot.get("picked_up_at"), current_time)
        base_dist_km = road_distance_km(
            order_snapshot["pickup_lat"],
            order_snapshot["pickup_lng"],
            order_snapshot["dropoff_lat"],
            order_snapshot["dropoff_lng"],
        )
        initial_eta_seconds = (base_dist_km / DEFAULT_URBAN_SPEED_KMH) * 3600.0
        sla_seconds = max(1200.0, initial_eta_seconds * 1.5)
        if elapsed > sla_seconds:
            return {
                "reason": DelayReason.TRANSIT_DELAY.value,
                "elapsed_seconds": round(elapsed, 1),
                "sla_seconds": round(sla_seconds, 1),
            }
        return {
            "reason": DelayReason.ON_TIME.value,
            "elapsed_seconds": round(elapsed, 1),
            "sla_seconds": round(sla_seconds, 1),
        }

    return {"reason": DelayReason.ON_TIME.value, "elapsed_seconds": 0.0}
