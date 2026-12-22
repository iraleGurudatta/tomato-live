"""Race-safe async dispatch engine (Celery sync) and offer API services (FastAPI async).

Strict global PostgreSQL lock order across ALL code paths to prevent deadlocks:
    orders -> riders -> dispatch_offers
"""

import logging
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import status
from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis
from sqlalchemy import and_, exists, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.core.errors import AppError
from app.core.security import TokenPayload
from app.database.session import sync_session_scope
from app.infrastructure.redis.geo import NearbyRider, find_nearest_online_riders_sync
from app.infrastructure.redis.locks import (
    acquire_dispatch_lock,
    add_rider_active_order_async,
)
from app.infrastructure.redis.pubsub import publish_tracking_events_async
from app.models.actor import ActorRole, Rider
from app.models.dispatch import DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus
from app.repositories import dispatch_repository, order_repository
from app.schemas.dispatch import OfferActionResponse, RiderOfferItem, RiderOffersResponse

logger = logging.getLogger(__name__)

_RETRY_NO_RIDER_COUNTDOWN_SECONDS = 3
_GEO_CANDIDATE_COUNT = 50


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


def _radius_steps(initial_km: float, max_km: float) -> list[float]:
    if initial_km >= max_km:
        return [initial_km]
    steps: list[float] = []
    current = initial_km
    while current < max_km:
        steps.append(round(current, 3))
        current *= 2.0
    steps.append(round(max_km, 3))
    return steps


def _safe_enqueue_dispatch(order_id: str, *, countdown: int | None = None) -> None:
    from app.infrastructure.celery.tasks import enqueue_order_dispatch

    try:
        if countdown is not None:
            enqueue_order_dispatch.apply_async(args=[order_id], countdown=countdown)
        else:
            enqueue_order_dispatch.delay(order_id)
    except Exception:
        logger.exception("Failed to enqueue dispatch.enqueue_order", extra={"order_id": order_id})


def _safe_schedule_offer_timeout(offer_id: str, *, countdown: int) -> None:
    from app.infrastructure.celery.tasks import handle_offer_timeout

    try:
        handle_offer_timeout.apply_async(args=[offer_id], countdown=countdown)
    except Exception:
        logger.exception(
            "Failed to schedule dispatch.handle_offer_timeout (Beat sweeper will recover)",
            extra={"offer_id": offer_id},
        )


def _active_pending_offer_count_sync(
    session: Session,
    *,
    rider_id: uuid.UUID,
    now: datetime,
) -> int:
    stmt = (
        select(func.count())
        .select_from(DispatchOffer)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
        )
    )
    return int(session.execute(stmt).scalar_one())


def _try_create_offer_for_candidates(
    session: Session,
    *,
    order_id: uuid.UUID,
    candidates: list[NearbyRider],
    attempt_number: int,
    expires_at: datetime,
    now: datetime,
) -> DispatchOffer | None:
    """Iterate candidates nearest-first, lock with SKIP LOCKED, and create a PENDING offer."""
    for candidate in candidates:
        try:
            candidate_uuid = uuid.UUID(candidate.rider_id)
        except ValueError:
            continue

        rider_row = session.execute(
            select(Rider).where(Rider.actor_id == candidate_uuid).with_for_update(skip_locked=True)
        ).scalar_one_or_none()
        if rider_row is None:
            # Busy rider locked by another worker/accept — fall through to next candidate.
            continue

        pending_count = _active_pending_offer_count_sync(
            session,
            rider_id=candidate_uuid,
            now=now,
        )
        if rider_row.active_order_count + pending_count >= rider_row.capacity:
            continue

        offer = DispatchOffer(
            id=uuid.uuid4(),
            order_id=order_id,
            rider_id=candidate_uuid,
            status=OfferStatus.PENDING.value,
            attempt_number=attempt_number,
            distance_km=round(candidate.distance_km, 3),
            expires_at=expires_at,
            created_at=now,
        )
        session.add(offer)
        session.flush()
        return offer

    return None


# ---------------------------------------------------------------------------
# Sync Celery worker / Beat engine
# ---------------------------------------------------------------------------


def dispatch_order_sync(
    order_id_str: str,
    *,
    redis_client: SyncRedis,
    settings: Settings,
) -> dict[str, Any]:
    """Attempt to dispatch one READY order under Redis lock + PG row locks."""
    try:
        order_uuid = uuid.UUID(order_id_str)
    except ValueError:
        return {"status": "invalid_order_id", "order_id": order_id_str}

    with acquire_dispatch_lock(redis_client, order_id_str, ttl_seconds=15) as acquired:
        if not acquired:
            return {"status": "locked_by_other_worker", "order_id": order_id_str}

        created_offer_id: str | None = None
        created_rider_id: str | None = None
        should_retry_later = False

        try:
            with sync_session_scope(settings) as session:
                now = _utc_now()
                # Lock order row FIRST (strict lock order: orders -> riders -> dispatch_offers)
                order = session.execute(
                    select(Order).where(Order.id == order_uuid).with_for_update()
                ).scalar_one_or_none()
                if order is None:
                    return {"status": "order_not_found", "order_id": order_id_str}
                if order.status != OrderStatus.READY.value:
                    return {
                        "status": "order_not_ready",
                        "order_id": order_id_str,
                        "order_status": order.status,
                    }
                if order.rider_id is not None:
                    return {
                        "status": "already_assigned",
                        "order_id": order_id_str,
                        "rider_id": str(order.rider_id),
                    }

                # Check/expire any existing PENDING offers for this order
                pending_offers = list(
                    session.execute(
                        select(DispatchOffer)
                        .where(
                            DispatchOffer.order_id == order_uuid,
                            DispatchOffer.status == OfferStatus.PENDING.value,
                        )
                        .with_for_update()
                    )
                    .scalars()
                    .all()
                )
                active_pending = False
                for existing_offer in pending_offers:
                    if existing_offer.expires_at > now:
                        active_pending = True
                    else:
                        existing_offer.status = OfferStatus.EXPIRED.value
                        existing_offer.responded_at = now
                if active_pending:
                    return {"status": "offer_already_pending", "order_id": order_id_str}
                session.flush()

                # Gather prior attempts & previously tried riders for this order
                prior_offers = list(
                    session.execute(
                        select(
                            DispatchOffer.rider_id,
                            DispatchOffer.status,
                            DispatchOffer.attempt_number,
                        ).where(DispatchOffer.order_id == order_uuid)
                    ).all()
                )
                max_attempt = max((row[2] for row in prior_offers), default=0)
                tried_rider_ids = {
                    str(row[0])
                    for row in prior_offers
                    if row[1] in {OfferStatus.DECLINED.value, OfferStatus.EXPIRED.value}
                }

                pickup_lat = order.pickup_lat
                pickup_lng = order.pickup_lng
                expires_at = now + timedelta(seconds=settings.offer_expiry_seconds)
                radii = _radius_steps(
                    settings.dispatch_initial_radius_km,
                    settings.dispatch_max_radius_km,
                )

                offer: DispatchOffer | None = None
                all_seen_candidates: dict[str, NearbyRider] = {}

                # Pass 1: expand radius looking for untried eligible online riders
                for radius_km in radii:
                    nearby = find_nearest_online_riders_sync(
                        redis_client,
                        lat=pickup_lat,
                        lng=pickup_lng,
                        radius_km=radius_km,
                        count=_GEO_CANDIDATE_COUNT,
                    )
                    for cand in nearby:
                        all_seen_candidates[cand.rider_id] = cand
                    untried = [c for c in nearby if c.rider_id not in tried_rider_ids]
                    if untried:
                        offer = _try_create_offer_for_candidates(
                            session,
                            order_id=order_uuid,
                            candidates=untried,
                            attempt_number=max_attempt + 1,
                            expires_at=expires_at,
                            now=now,
                        )
                        if offer is not None:
                            break

                # Pass 2: if every online rider was already tried, allow a fresh round
                if offer is None and tried_rider_ids and all_seen_candidates:
                    fallback_candidates = sorted(
                        all_seen_candidates.values(),
                        key=lambda c: c.distance_km,
                    )
                    offer = _try_create_offer_for_candidates(
                        session,
                        order_id=order_uuid,
                        candidates=fallback_candidates,
                        attempt_number=max_attempt + 1,
                        expires_at=expires_at,
                        now=now,
                    )

                if offer is not None:
                    created_offer_id = str(offer.id)
                    created_rider_id = str(offer.rider_id)
                else:
                    should_retry_later = True
        except IntegrityError:
            # Partial unique index `uq_dispatch_offers_one_pending_per_order` backstop hit.
            return {"status": "concurrent_offer_exists", "order_id": order_id_str}

        if created_offer_id is not None:
            _safe_schedule_offer_timeout(
                created_offer_id,
                countdown=settings.offer_expiry_seconds,
            )
            return {
                "status": "offer_created",
                "order_id": order_id_str,
                "offer_id": created_offer_id,
                "rider_id": created_rider_id,
            }

        if should_retry_later:
            _safe_enqueue_dispatch(order_id_str, countdown=_RETRY_NO_RIDER_COUNTDOWN_SECONDS)
            return {"status": "no_eligible_rider_retry_scheduled", "order_id": order_id_str}

        return {"status": "noop", "order_id": order_id_str}


def handle_offer_timeout_sync(offer_id_str: str, *, settings: Settings) -> dict[str, Any]:
    """Expire a timed-out PENDING offer and trigger redispatch to the next rider."""
    try:
        offer_uuid = uuid.UUID(offer_id_str)
    except ValueError:
        return {"status": "invalid_offer_id", "offer_id": offer_id_str}

    order_id_to_redispatch: str | None = None

    with sync_session_scope(settings) as session:
        # Read immutable order_id first so we lock `orders` BEFORE `dispatch_offers`.
        order_id_ref = session.execute(
            select(DispatchOffer.order_id).where(DispatchOffer.id == offer_uuid)
        ).scalar_one_or_none()
        if order_id_ref is None:
            return {"status": "offer_not_found", "offer_id": offer_id_str}

        order = session.execute(
            select(Order).where(Order.id == order_id_ref).with_for_update()
        ).scalar_one_or_none()
        offer = session.execute(
            select(DispatchOffer).where(DispatchOffer.id == offer_uuid).with_for_update()
        ).scalar_one_or_none()

        if order is None or offer is None:
            return {"status": "not_found", "offer_id": offer_id_str}

        if (
            offer.status != OfferStatus.PENDING.value
            or order.rider_id is not None
            or order.status != OrderStatus.READY.value
        ):
            return {"status": "noop", "offer_id": offer_id_str, "offer_status": offer.status}

        now = _utc_now()
        if now < offer.expires_at:
            return {"status": "not_yet_expired", "offer_id": offer_id_str}

        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = now
        order_id_to_redispatch = str(order.id)

    _safe_enqueue_dispatch(order_id_to_redispatch)
    return {
        "status": "expired_and_redispatched",
        "offer_id": offer_id_str,
        "order_id": order_id_to_redispatch,
    }


def sweep_offers_and_unassigned_sync(*, settings: Settings) -> dict[str, int]:
    """Beat fallback sweeper expiring stale offers and re-enqueueing stranded READY orders."""
    now = _utc_now()
    expired_offer_ids: list[str] = []
    stranded_order_ids: list[str] = []

    with sync_session_scope(settings) as session:
        expired_rows = (
            session.execute(
                select(DispatchOffer.id).where(
                    DispatchOffer.status == OfferStatus.PENDING.value,
                    DispatchOffer.expires_at <= now,
                )
            )
            .scalars()
            .all()
        )
        expired_offer_ids = [str(oid) for oid in expired_rows]

        active_pending_exists = exists().where(
            and_(
                DispatchOffer.order_id == Order.id,
                DispatchOffer.status == OfferStatus.PENDING.value,
                DispatchOffer.expires_at > now,
            )
        )
        stranded_rows = (
            session.execute(
                select(Order.id).where(
                    Order.status == OrderStatus.READY.value,
                    Order.rider_id.is_(None),
                    ~active_pending_exists,
                )
            )
            .scalars()
            .all()
        )
        stranded_order_ids = [str(oid) for oid in stranded_rows]

    expired_count = 0
    for offer_id in expired_offer_ids:
        result = handle_offer_timeout_sync(offer_id, settings=settings)
        if result.get("status") == "expired_and_redispatched":
            expired_count += 1

    requeued_count = 0
    for order_id in stranded_order_ids:
        _safe_enqueue_dispatch(order_id)
        requeued_count += 1

    return {
        "expired_offers": expired_count,
        "requeued_orders": requeued_count,
    }


# ---------------------------------------------------------------------------
# Async FastAPI offer endpoints
# ---------------------------------------------------------------------------


def authorize_rider_offer_access(token: TokenPayload, rider_id: uuid.UUID) -> None:
    """Allow rider access to own offers, or admin for read/inspection routes."""
    if token.role == ActorRole.ADMIN:
        return
    if token.role == ActorRole.RIDER:
        if token.sub != rider_id:
            raise AppError(
                "You may only access your own rider offers.",
                code="FORBIDDEN",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        return
    raise AppError(
        "You do not have permission to perform this action.",
        code="insufficient_role",
        status_code=status.HTTP_403_FORBIDDEN,
    )


def authorize_rider_offer_mutation(token: TokenPayload, rider_id: uuid.UUID) -> None:
    """Only the owning rider may accept or decline an offer."""
    if token.role != ActorRole.RIDER or token.sub != rider_id:
        raise AppError(
            "Only the targeted rider may accept or decline this offer.",
            code="FORBIDDEN",
            status_code=status.HTTP_403_FORBIDDEN,
        )


async def list_rider_offers(
    session: AsyncSession,
    *,
    token: TokenPayload,
    rider_id: uuid.UUID,
) -> RiderOffersResponse:
    """Return active non-expired PENDING offers matching the exact competition contract."""
    authorize_rider_offer_access(token, rider_id)
    now = _utc_now()
    offers = await dispatch_repository.list_pending_offers_for_rider(
        session,
        rider_id=rider_id,
        now=now,
    )
    return RiderOffersResponse(
        offers=[
            RiderOfferItem(offer_id=str(offer.id), order_id=str(offer.order_id)) for offer in offers
        ]
    )


async def accept_offer(
    session: AsyncSession,
    redis: AsyncRedis,
    *,
    token: TokenPayload,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
) -> OfferActionResponse:
    """Atomically accept an offer with strict lock order: orders -> riders -> dispatch_offers."""
    authorize_rider_offer_mutation(token, rider_id)

    # Read immutable reference fields first (404 / 403 before acquiring locks).
    offer_ref = await dispatch_repository.get_offer_by_id(session, offer_id)
    if offer_ref is None:
        raise AppError(
            "Offer not found.",
            code="OFFER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    if offer_ref.rider_id != rider_id:
        raise AppError(
            "You do not have permission to accept this offer.",
            code="FORBIDDEN",
            status_code=status.HTTP_403_FORBIDDEN,
        )
    order_uuid = offer_ref.order_id

    # STRICT LOCK ORDER: 1. orders -> 2. riders -> 3. dispatch_offers
    order = await order_repository.get_order_by_id_for_update(session, order_uuid)
    if order is None:
        raise AppError(
            "Order not found.",
            code="ORDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    rider = await order_repository.get_rider_for_update(session, rider_id)
    if rider is None:
        raise AppError(
            "Rider profile not found.",
            code="RIDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    offer = await dispatch_repository.get_offer_for_update(session, offer_id)
    if offer is None:
        raise AppError(
            "Offer not found.",
            code="OFFER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    now = _utc_now()
    order_id_str = str(order_uuid)
    rider_id_str = str(rider_id)
    offer_id_str = str(offer_id)

    if offer.status == OfferStatus.PENDING.value and now > offer.expires_at:
        # Post-timeout accept race: expire offer, commit, redispatch to next rider, return 409.
        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = now
        await session.commit()
        _safe_enqueue_dispatch(order_id_str)
        raise AppError(
            "Dispatch offer has expired.",
            code="OFFER_EXPIRED",
            status_code=status.HTTP_409_CONFLICT,
        )

    if offer.status != OfferStatus.PENDING.value:
        raise AppError(
            f"Offer is no longer pending (current status: {offer.status}).",
            code="OFFER_NOT_PENDING",
            status_code=status.HTTP_409_CONFLICT,
        )

    if order.rider_id is not None:
        raise AppError(
            "Order has already been assigned to another rider.",
            code="ORDER_ALREADY_ASSIGNED",
            status_code=status.HTTP_409_CONFLICT,
        )

    if order.status != OrderStatus.READY.value:
        raise AppError(
            f"Order is not ready for rider assignment (status: {order.status}).",
            code="ORDER_NOT_READY",
            status_code=status.HTTP_409_CONFLICT,
        )

    if rider.active_order_count >= rider.capacity:
        raise AppError(
            "Rider has reached maximum concurrent order capacity.",
            code="RIDER_CAPACITY_EXCEEDED",
            status_code=status.HTTP_409_CONFLICT,
        )

    offer.status = OfferStatus.ACCEPTED.value
    offer.responded_at = now
    order.rider_id = rider.actor_id
    rider.active_order_count += 1
    order_repository.add_status_history(
        session,
        order_id=order.id,
        from_status=order.status,
        to_status=order.status,
        changed_by_actor_id=rider.actor_id,
        note=f"rider_assigned:{rider_id_str}",
    )

    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise AppError(
            "Order has already been assigned to another rider.",
            code="ORDER_ALREADY_ASSIGNED",
            status_code=status.HTTP_409_CONFLICT,
        ) from exc

    # Post-commit best-effort Redis sync for live location Pub/Sub & SSE tracking
    await add_rider_active_order_async(redis, rider_id_str, order_id_str)
    await publish_tracking_events_async(
        redis,
        {
            order_id_str: {
                "type": "order.assigned",
                "order_id": order_id_str,
                "rider_id": rider_id_str,
                "status": OrderStatus.READY.value,
                "timestamp": now.isoformat(),
            }
        },
    )

    return OfferActionResponse(
        offer_id=offer_id_str,
        order_id=order_id_str,
        rider_id=rider_id_str,
        status=OfferStatus.ACCEPTED.value,
    )


async def decline_offer(
    session: AsyncSession,
    *,
    token: TokenPayload,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
) -> OfferActionResponse:
    """Decline a PENDING offer and immediately enqueue redispatch to the next rider."""
    authorize_rider_offer_mutation(token, rider_id)

    offer_ref = await dispatch_repository.get_offer_by_id(session, offer_id)
    if offer_ref is None:
        raise AppError(
            "Offer not found.",
            code="OFFER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    if offer_ref.rider_id != rider_id:
        raise AppError(
            "You do not have permission to decline this offer.",
            code="FORBIDDEN",
            status_code=status.HTTP_403_FORBIDDEN,
        )
    order_uuid = offer_ref.order_id

    # Strict lock order: orders -> dispatch_offers
    order = await order_repository.get_order_by_id_for_update(session, order_uuid)
    if order is None:
        raise AppError(
            "Order not found.",
            code="ORDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    offer = await dispatch_repository.get_offer_for_update(session, offer_id)
    if offer is None:
        raise AppError(
            "Offer not found.",
            code="OFFER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    now = _utc_now()
    order_id_str = str(order_uuid)
    rider_id_str = str(rider_id)
    offer_id_str = str(offer_id)

    if offer.status != OfferStatus.PENDING.value:
        raise AppError(
            f"Offer is no longer pending (current status: {offer.status}).",
            code="OFFER_NOT_PENDING",
            status_code=status.HTTP_409_CONFLICT,
        )

    if now > offer.expires_at:
        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = now
        await session.commit()
        _safe_enqueue_dispatch(order_id_str)
        raise AppError(
            "Dispatch offer has expired.",
            code="OFFER_EXPIRED",
            status_code=status.HTTP_409_CONFLICT,
        )

    offer.status = OfferStatus.DECLINED.value
    offer.responded_at = now
    await session.commit()

    _safe_enqueue_dispatch(order_id_str)

    return OfferActionResponse(
        offer_id=offer_id_str,
        order_id=order_id_str,
        rider_id=rider_id_str,
        status=OfferStatus.DECLINED.value,
    )
