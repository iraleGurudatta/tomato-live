"""Async SQLAlchemy repository helpers for rider dispatch offers."""

import uuid
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.dispatch import DispatchOffer, OfferStatus


async def list_pending_offers_for_rider(
    session: AsyncSession,
    *,
    rider_id: uuid.UUID,
    now: datetime,
) -> list[DispatchOffer]:
    """Return active, non-expired PENDING offers for a rider ordered oldest-first."""
    stmt = (
        select(DispatchOffer)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
        )
        .order_by(DispatchOffer.created_at.asc())
    )
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def get_offer_by_id(
    session: AsyncSession,
    offer_id: uuid.UUID,
) -> DispatchOffer | None:
    """Fetch a dispatch offer without locking (used to read immutable order_id/rider_id)."""
    stmt = select(DispatchOffer).where(DispatchOffer.id == offer_id)
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_offer_for_update(
    session: AsyncSession,
    offer_id: uuid.UUID,
) -> DispatchOffer | None:
    """Fetch and row-lock a dispatch offer (`SELECT ... FOR UPDATE`)."""
    stmt = (
        select(DispatchOffer)
        .where(DispatchOffer.id == offer_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def cancel_pending_offers_for_order(
    session: AsyncSession,
    *,
    order_id: uuid.UUID,
    now: datetime,
) -> int:
    """Row-lock and cancel any PENDING offers for an order (call after locking order)."""
    stmt = (
        select(DispatchOffer)
        .where(
            DispatchOffer.order_id == order_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
        )
        .with_for_update()
    )
    result = await session.execute(stmt)
    offers = list(result.scalars().all())
    for offer in offers:
        offer.status = OfferStatus.CANCELLED.value
        offer.responded_at = now
    return len(offers)
