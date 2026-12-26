"""Order creation, idempotency, authorization, and strict state machine logic."""

import hashlib
import json
import logging
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from fastapi import status
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.infrastructure.celery.tasks import enqueue_order_dispatch
from app.infrastructure.redis.client import get_redis
from app.infrastructure.redis.locks import remove_rider_active_order_async
from app.infrastructure.redis.pubsub import publish_tracking_events_async
from app.models.actor import Actor, ActorRole
from app.models.order import Order, OrderStatus, PaymentStatus
from app.repositories import dispatch_repository, order_repository
from app.schemas.order import CreateOrderRequest, OrderResponse, OrderStatusUpdateRequest

logger = logging.getLogger(__name__)


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


def order_to_response(order: Order) -> OrderResponse:
    """Serialize an ORM Order record into the exact API response contract."""
    return OrderResponse(
        id=str(order.id),
        customer_id=str(order.customer_id),
        restaurant_id=str(order.restaurant_id),
        rider_id=str(order.rider_id) if order.rider_id is not None else None,
        status=OrderStatus(order.status),
        payment_status=PaymentStatus(order.payment_status),
        total=float(order.total),
        items=list(order.items),
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        placed_at=order.placed_at,
        accepted_at=order.accepted_at,
        ready_at=order.ready_at,
        picked_up_at=order.picked_up_at,
        delivered_at=order.delivered_at,
        cancelled_at=order.cancelled_at,
        cancel_reason=order.cancel_reason,
        batch_id=str(order.batch_id) if order.batch_id is not None else None,
        surge_multiplier=float(order.surge_multiplier),
    )


def compute_request_hash(
    *,
    restaurant_id: uuid.UUID,
    dropoff_lat: float,
    dropoff_lng: float,
    items: list[dict[str, Any]],
    total: Decimal,
) -> str:
    """Compute a canonical SHA-256 hash of an order creation payload."""
    canonical = {
        "restaurant_id": str(restaurant_id),
        "dropoff_lat": round(dropoff_lat, 6),
        "dropoff_lng": round(dropoff_lng, 6),
        "items": items,
        "total": f"{total:.2f}",
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _normalize_idempotency_key(raw_key: str | None) -> str:
    if raw_key is None:
        raise AppError(
            "Idempotency-Key header is required.",
            code="MISSING_IDEMPOTENCY_KEY",
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    cleaned = raw_key.strip()
    if not cleaned:
        raise AppError(
            "Idempotency-Key header must not be blank.",
            code="MISSING_IDEMPOTENCY_KEY",
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    if len(cleaned) > 255:
        raise AppError(
            "Idempotency-Key header must not exceed 255 characters.",
            code="INVALID_IDEMPOTENCY_KEY",
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    return cleaned


def _resolve_idempotent_order(existing: Order, request_hash: str) -> OrderResponse:
    if existing.request_hash != request_hash:
        raise AppError(
            "Idempotency-Key was already used with a different request payload.",
            code="IDEMPOTENCY_KEY_CONFLICT",
            status_code=status.HTTP_409_CONFLICT,
        )
    return order_to_response(existing)


async def create_order(
    session: AsyncSession,
    *,
    customer: Actor,
    payload: CreateOrderRequest,
    raw_idempotency_key: str | None,
) -> tuple[OrderResponse, bool]:
    """Create a new order or replay an existing idempotent order.

    Returns `(OrderResponse, created)` where `created` is True on first insert.
    """
    idempotency_key = _normalize_idempotency_key(raw_idempotency_key)
    customer_id = customer.id
    total = payload.resolved_total()
    items = payload.serialized_items()
    request_hash = compute_request_hash(
        restaurant_id=payload.restaurant_id,
        dropoff_lat=payload.dropoff_lat,
        dropoff_lng=payload.dropoff_lng,
        items=items,
        total=total,
    )

    existing = await order_repository.get_order_by_idempotency_key(
        session,
        customer_id,
        idempotency_key,
    )
    if existing is not None:
        return _resolve_idempotent_order(existing, request_hash), False

    restaurant = await order_repository.get_restaurant_by_actor_id(session, payload.restaurant_id)
    if restaurant is None:
        raise AppError(
            "Restaurant not found.",
            code="RESTAURANT_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    now = _utc_now()
    order = Order(
        id=uuid.uuid4(),
        customer_id=customer_id,
        restaurant_id=restaurant.actor_id,
        rider_id=None,
        status=OrderStatus.PLACED.value,
        total=total,
        items=items,
        payment_status=PaymentStatus.PENDING.value,
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        dropoff_lat=payload.dropoff_lat,
        dropoff_lng=payload.dropoff_lng,
        idempotency_key=idempotency_key,
        request_hash=request_hash,
        placed_at=now,
    )

    try:
        session.add(order)
        await session.flush()
        order_repository.add_status_history(
            session,
            order_id=order.id,
            from_status=None,
            to_status=OrderStatus.PLACED.value,
            changed_by_actor_id=customer_id,
            note="order_placed",
        )
        await session.commit()
        await session.refresh(order)
        return order_to_response(order), True
    except IntegrityError:
        await session.rollback()
        raced = await order_repository.get_order_by_idempotency_key(
            session,
            customer_id,
            idempotency_key,
        )
        if raced is not None:
            return _resolve_idempotent_order(raced, request_hash), False
        raise


def _can_view_order(actor: Actor, order: Order) -> bool:
    if actor.role == ActorRole.ADMIN.value:
        return True
    if actor.role == ActorRole.CUSTOMER.value and order.customer_id == actor.id:
        return True
    if actor.role == ActorRole.RESTAURANT.value and order.restaurant_id == actor.id:
        return True
    return actor.role == ActorRole.RIDER.value and order.rider_id == actor.id


async def get_order_for_actor(
    session: AsyncSession,
    *,
    order_id: uuid.UUID,
    actor: Actor,
) -> OrderResponse:
    """Return an order if the authenticated actor is authorized to view it."""
    order = await order_repository.get_order_by_id(session, order_id)
    if order is None:
        raise AppError(
            "Order not found.",
            code="ORDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    if not _can_view_order(actor, order):
        raise AppError(
            "You do not have permission to view this order.",
            code="FORBIDDEN",
            status_code=status.HTTP_403_FORBIDDEN,
        )
    return order_to_response(order)


async def _decrement_rider_active_orders(session: AsyncSession, rider_id: uuid.UUID) -> None:
    rider = await order_repository.get_rider_for_update(session, rider_id)
    if rider is not None and rider.active_order_count > 0:
        rider.active_order_count -= 1


def _is_owning_restaurant_or_admin(actor: Actor, order: Order) -> bool:
    return actor.role == ActorRole.ADMIN.value or (
        actor.role == ActorRole.RESTAURANT.value and actor.id == order.restaurant_id
    )


def _is_assigned_rider_or_admin(actor: Actor, order: Order) -> bool:
    return actor.role == ActorRole.ADMIN.value or (
        actor.role == ActorRole.RIDER.value
        and order.rider_id is not None
        and actor.id == order.rider_id
    )


def _is_owning_customer(actor: Actor, order: Order) -> bool:
    return actor.role == ActorRole.CUSTOMER.value and actor.id == order.customer_id


async def update_order_status(
    session: AsyncSession,
    *,
    order_id: uuid.UUID,
    actor: Actor,
    payload: OrderStatusUpdateRequest,
) -> OrderResponse:
    """Apply a row-locked, role-checked transition on the order state machine."""
    order = await order_repository.get_order_by_id_for_update(session, order_id)
    if order is None:
        raise AppError(
            "Order not found.",
            code="ORDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    current = OrderStatus(order.status)
    target = payload.status
    now = _utc_now()
    should_enqueue_dispatch = False

    if current == OrderStatus.PLACED and target == OrderStatus.ACCEPTED:
        raise AppError(
            "Orders may only move to ACCEPTED via a verified payment.succeeded webhook.",
            code="PAYMENT_REQUIRED",
            status_code=status.HTTP_409_CONFLICT,
        )

    if target == OrderStatus.CANCELLED:
        if current in {OrderStatus.PICKED_UP, OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
            raise AppError(
                f"Cannot cancel order in status {current.value}.",
                code="INVALID_ORDER_TRANSITION",
                status_code=status.HTTP_409_CONFLICT,
            )
        if current in {OrderStatus.PLACED, OrderStatus.ACCEPTED}:
            allowed = _is_owning_customer(actor, order) or _is_owning_restaurant_or_admin(
                actor, order
            )
            if not allowed:
                raise AppError(
                    "You do not have permission to cancel this order.",
                    code="FORBIDDEN",
                    status_code=status.HTTP_403_FORBIDDEN,
                )
        elif current == OrderStatus.READY:
            if not _is_owning_restaurant_or_admin(actor, order):
                raise AppError(
                    "Only the owning restaurant or admin may cancel a READY order.",
                    code="FORBIDDEN",
                    status_code=status.HTTP_403_FORBIDDEN,
                )
            # Lock order (already held) -> riders -> dispatch_offers
            if order.rider_id is not None:
                await _decrement_rider_active_orders(session, order.rider_id)
            await dispatch_repository.cancel_pending_offers_for_order(
                session,
                order_id=order.id,
                now=now,
            )

        order.status = OrderStatus.CANCELLED.value
        order.cancelled_at = now
        order.cancel_reason = payload.reason

    elif current == OrderStatus.ACCEPTED and target == OrderStatus.READY:
        if not _is_owning_restaurant_or_admin(actor, order):
            raise AppError(
                "Only the owning restaurant or admin may mark an order READY.",
                code="FORBIDDEN",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        order.status = OrderStatus.READY.value
        order.ready_at = now
        should_enqueue_dispatch = True

    elif current == OrderStatus.READY and target == OrderStatus.PICKED_UP:
        if order.rider_id is None:
            raise AppError(
                "Cannot mark order PICKED_UP before a rider is assigned.",
                code="NO_RIDER_ASSIGNED",
                status_code=status.HTTP_409_CONFLICT,
            )
        if not _is_assigned_rider_or_admin(actor, order):
            raise AppError(
                "Only the assigned rider or admin may mark an order PICKED_UP.",
                code="FORBIDDEN",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        order.status = OrderStatus.PICKED_UP.value
        order.picked_up_at = now

    elif current == OrderStatus.PICKED_UP and target == OrderStatus.DELIVERED:
        if order.rider_id is None:
            raise AppError(
                "Cannot mark order DELIVERED without an assigned rider.",
                code="NO_RIDER_ASSIGNED",
                status_code=status.HTTP_409_CONFLICT,
            )
        if not _is_assigned_rider_or_admin(actor, order):
            raise AppError(
                "Only the assigned rider or admin may mark an order DELIVERED.",
                code="FORBIDDEN",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        await _decrement_rider_active_orders(session, order.rider_id)
        order.status = OrderStatus.DELIVERED.value
        order.delivered_at = now

    else:
        raise AppError(
            f"Illegal order status transition from {current.value} to {target.value}.",
            code="INVALID_ORDER_TRANSITION",
            status_code=status.HTTP_409_CONFLICT,
        )

    order_repository.add_status_history(
        session,
        order_id=order.id,
        from_status=current.value,
        to_status=target.value,
        changed_by_actor_id=actor.id,
        note=payload.reason,
    )

    order_id_str = str(order.id)
    assigned_rider_id_str = str(order.rider_id) if order.rider_id is not None else None
    new_status_str = target.value

    await session.commit()
    await session.refresh(order)

    # Best-effort post-commit Redis cleanup & tracking Pub/Sub notification
    if new_status_str in {
        OrderStatus.PICKED_UP.value,
        OrderStatus.DELIVERED.value,
        OrderStatus.CANCELLED.value,
        OrderStatus.READY.value,
    }:
        try:
            redis = get_redis()
            if assigned_rider_id_str is not None and new_status_str in {
                OrderStatus.DELIVERED.value,
                OrderStatus.CANCELLED.value,
            }:
                await remove_rider_active_order_async(redis, assigned_rider_id_str, order_id_str)
            await publish_tracking_events_async(
                redis,
                {
                    order_id_str: {
                        "type": "order.status_changed",
                        "order_id": order_id_str,
                        "rider_id": assigned_rider_id_str,
                        "status": new_status_str,
                        "timestamp": now.isoformat(),
                    }
                },
            )
        except RuntimeError:
            logger.debug("Redis client not initialized; skipping post-commit tracking event")

    # Enqueue dispatch asynchronously strictly AFTER the DB transaction commits.
    if should_enqueue_dispatch:
        try:
            enqueue_order_dispatch.delay(order_id_str)
        except Exception:
            logger.exception(
                "Failed to enqueue async dispatch task after READY commit",
                extra={"order_id": order_id_str},
            )

    return order_to_response(order)
