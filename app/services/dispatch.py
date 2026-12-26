"""Race-safe async dispatch engine with surge-aware scoring and 2-order route batching.

Strict global PostgreSQL lock order across ALL code paths to prevent deadlocks:
    orders (sorted by UUID when locking >1) -> riders -> dispatch_offers
"""

import contextlib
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
from app.services.batching import BatchEvaluation, evaluate_batch_candidate
from app.services.surge import get_zone_surge_sync, widened_search_radius_km

logger = logging.getLogger(__name__)

_GEO_CANDIDATE_COUNT = 50
_BATCH_SCORE_BONUS = 100.0
_BATCH_DETOUR_PENALTY_PER_KM = 0.25
_SURGE_SPARE_CAPACITY_BONUS = 0.15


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


def _rank_candidates(
    session: Session,
    *,
    order: Order,
    candidates: list[NearbyRider],
    surge_multiplier: float,
    settings: Settings,
    now: datetime,
) -> list[tuple[float, NearbyRider, BatchEvaluation | None]]:
    """Score online riders combining distance, surge spare capacity, and 2-order batch bonus."""
    if not candidates:
        return []

    cand_uuids: list[uuid.UUID] = []
    for cand in candidates:
        with contextlib.suppress(ValueError):
            cand_uuids.append(uuid.UUID(cand.rider_id))
    if not cand_uuids:
        return []

    rider_rows = {
        row.actor_id: row
        for row in session.execute(select(Rider).where(Rider.actor_id.in_(cand_uuids)))
        .scalars()
        .all()
    }

    pending_counts = {
        row[0]: int(row[1])
        for row in session.execute(
            select(DispatchOffer.rider_id, func.count())
            .where(
                DispatchOffer.rider_id.in_(cand_uuids),
                DispatchOffer.status == OfferStatus.PENDING.value,
                DispatchOffer.expires_at > now,
            )
            .group_by(DispatchOffer.rider_id)
        ).all()
    }

    active_orders_by_rider: dict[uuid.UUID, list[Order]] = {}
    if settings.batching_enabled:
        batch_rider_ids = [
            rid
            for rid, r_row in rider_rows.items()
            if r_row.active_order_count == 1
            and r_row.capacity >= 2
            and pending_counts.get(rid, 0) == 0
        ]
        if batch_rider_ids:
            existing_orders = (
                session.execute(
                    select(Order).where(
                        Order.rider_id.in_(batch_rider_ids),
                        Order.status == OrderStatus.READY.value,
                    )
                )
                .scalars()
                .all()
            )
            for ex_order in existing_orders:
                if ex_order.rider_id is not None:
                    active_orders_by_rider.setdefault(ex_order.rider_id, []).append(ex_order)

    ranked: list[tuple[float, NearbyRider, BatchEvaluation | None]] = []
    for cand in candidates:
        try:
            rid = uuid.UUID(cand.rider_id)
        except ValueError:
            continue
        r_row = rider_rows.get(rid)
        if r_row is None:
            continue
        pending = pending_counts.get(rid, 0)
        spare = r_row.capacity - r_row.active_order_count - pending
        if spare <= 0:
            continue

        score = cand.distance_km
        if surge_multiplier > 1.0:
            score -= spare * _SURGE_SPARE_CAPACITY_BONUS

        batch_eval: BatchEvaluation | None = None
        if settings.batching_enabled and r_row.active_order_count == 1 and pending == 0:
            for partner in active_orders_by_rider.get(rid, []):
                if partner.id == order.id:
                    continue
                candidate_eval = evaluate_batch_candidate(
                    existing_order_id=partner.id,
                    existing_status=partner.status,
                    existing_pickup_lat=partner.pickup_lat,
                    existing_pickup_lng=partner.pickup_lng,
                    existing_dropoff_lat=partner.dropoff_lat,
                    existing_dropoff_lng=partner.dropoff_lng,
                    new_pickup_lat=order.pickup_lat,
                    new_pickup_lng=order.pickup_lng,
                    new_dropoff_lat=order.dropoff_lat,
                    new_dropoff_lng=order.dropoff_lng,
                    max_pickup_distance_km=settings.batch_max_pickup_distance_km,
                    max_detour_km=settings.batch_max_detour_km,
                )
                if candidate_eval is not None and (
                    batch_eval is None or candidate_eval.detour_km < batch_eval.detour_km
                ):
                    batch_eval = candidate_eval

            if batch_eval is not None:
                score -= _BATCH_SCORE_BONUS
                score += batch_eval.detour_km * _BATCH_DETOUR_PENALTY_PER_KM

        ranked.append((score, cand, batch_eval))

    ranked.sort(key=lambda item: (item[0], item[1].distance_km))
    return ranked


def _try_create_offer_for_candidates(
    session: Session,
    *,
    order: Order,
    candidates: list[NearbyRider],
    attempt_number: int,
    expires_at: datetime,
    surge_multiplier: float,
    settings: Settings,
    now: datetime,
) -> DispatchOffer | None:
    """Rank candidates (batch/surge aware), lock with SKIP LOCKED, and create PENDING offer."""
    ranked = _rank_candidates(
        session,
        order=order,
        candidates=candidates,
        surge_multiplier=surge_multiplier,
        settings=settings,
        now=now,
    )
    for _score, candidate, batch_eval in ranked:
        try:
            candidate_uuid = uuid.UUID(candidate.rider_id)
        except ValueError:
            continue

        rider_row = session.execute(
            select(Rider)
            .where(Rider.actor_id == candidate_uuid)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        ).scalar_one_or_none()
        if rider_row is None:
            continue

        pending_count = _active_pending_offer_count_sync(
            session,
            rider_id=candidate_uuid,
            now=now,
        )
        if rider_row.active_order_count + pending_count >= rider_row.capacity:
            continue

        is_batched = False
        partner_order_id: uuid.UUID | None = None
        if batch_eval is not None:
            partner_state = session.execute(
                select(Order.status, Order.rider_id).where(Order.id == batch_eval.partner_order_id)
            ).one_or_none()
            if (
                partner_state is not None
                and partner_state[0] == OrderStatus.READY.value
                and partner_state[1] == candidate_uuid
            ):
                is_batched = True
                partner_order_id = batch_eval.partner_order_id

        offer = DispatchOffer(
            id=uuid.uuid4(),
            order_id=order.id,
            rider_id=candidate_uuid,
            status=OfferStatus.PENDING.value,
            attempt_number=attempt_number,
            distance_km=round(candidate.distance_km, 3),
            is_batched_offer=is_batched,
            batch_partner_order_id=partner_order_id,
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
        created_is_batched = False
        surge_multiplier = 1.0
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

                initial_radius_km = settings.dispatch_initial_radius_km
                if settings.surge_enabled:
                    surge = get_zone_surge_sync(
                        session,
                        redis_client,
                        lat=pickup_lat,
                        lng=pickup_lng,
                        settings=settings,
                    )
                    surge_multiplier = surge.surge_multiplier
                    order.surge_multiplier = surge_multiplier
                    initial_radius_km = widened_search_radius_km(
                        settings.dispatch_initial_radius_km,
                        settings.dispatch_max_radius_km,
                        surge_multiplier,
                    )

                radii = _radius_steps(initial_radius_km, settings.dispatch_max_radius_km)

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
                            order=order,
                            candidates=untried,
                            attempt_number=max_attempt + 1,
                            expires_at=expires_at,
                            surge_multiplier=surge_multiplier,
                            settings=settings,
                            now=now,
                        )
                        if offer is not None:
                            break

                # Pass 2: allow fresh round once every online rider was tried
                if offer is None and tried_rider_ids and all_seen_candidates:
                    fallback_candidates = sorted(
                        all_seen_candidates.values(),
                        key=lambda c: c.distance_km,
                    )
                    offer = _try_create_offer_for_candidates(
                        session,
                        order=order,
                        candidates=fallback_candidates,
                        attempt_number=max_attempt + 1,
                        expires_at=expires_at,
                        surge_multiplier=surge_multiplier,
                        settings=settings,
                        now=now,
                    )

                if offer is not None:
                    created_offer_id = str(offer.id)
                    created_rider_id = str(offer.rider_id)
                    created_is_batched = offer.is_batched_offer
                else:
                    should_retry_later = True
        except IntegrityError:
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
                "is_batched_offer": created_is_batched,
                "surge_multiplier": surge_multiplier,
            }

        if should_retry_later:
            # The 5s Beat sweeper is the only retry path; no self-rescheduling.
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
    partner_order_uuid = offer_ref.batch_partner_order_id if offer_ref.is_batched_offer else None

    # STRICT LOCK ORDER: 1. orders (sorted by UUID to prevent AB-BA deadlocks)
    locked_orders: dict[uuid.UUID, Order] = {}
    order_uuids_to_lock = sorted(
        {order_uuid, partner_order_uuid} if partner_order_uuid is not None else {order_uuid}
    )
    for oid in order_uuids_to_lock:
        locked = await order_repository.get_order_by_id_for_update(session, oid)
        if locked is not None:
            locked_orders[oid] = locked

    order = locked_orders.get(order_uuid)
    if order is None:
        raise AppError(
            "Order not found.",
            code="ORDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    # 2. riders
    rider = await order_repository.get_rider_for_update(session, rider_id)
    if rider is None:
        raise AppError(
            "Rider profile not found.",
            code="RIDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    # 3. dispatch_offers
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

    # Assign shared batch_id if batched offer partner is still active with this rider
    if partner_order_uuid is not None:
        partner_order = locked_orders.get(partner_order_uuid)
        if partner_order is not None and partner_order.rider_id == rider.actor_id:
            shared_batch_id = partner_order.batch_id or uuid.uuid4()
            partner_order.batch_id = shared_batch_id
            order.batch_id = shared_batch_id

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
