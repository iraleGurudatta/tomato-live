"""Async SQLAlchemy repository for orders, history, and webhook event deduplication."""

import uuid
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.actor import Restaurant, Rider
from app.models.order import Order, OrderStatusHistory, PaymentWebhookEvent


async def get_restaurant_by_actor_id(
    session: AsyncSession,
    restaurant_id: uuid.UUID,
) -> Restaurant | None:
    """Fetch a restaurant profile by its unified actor UUID."""
    stmt = select(Restaurant).where(Restaurant.actor_id == restaurant_id)
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_order_by_id(session: AsyncSession, order_id: uuid.UUID) -> Order | None:
    """Fetch an order without locking."""
    stmt = select(Order).where(Order.id == order_id)
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_order_by_id_for_update(
    session: AsyncSession,
    order_id: uuid.UUID,
) -> Order | None:
    """Fetch and row-lock an order (`SELECT ... FOR UPDATE`)."""
    stmt = (
        select(Order)
        .where(Order.id == order_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_order_by_idempotency_key(
    session: AsyncSession,
    customer_id: uuid.UUID,
    idempotency_key: str,
) -> Order | None:
    """Lookup an existing order for a `(customer_id, idempotency_key)` pair."""
    stmt = select(Order).where(
        Order.customer_id == customer_id,
        Order.idempotency_key == idempotency_key,
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_rider_for_update(
    session: AsyncSession,
    rider_id: uuid.UUID,
) -> Rider | None:
    """Fetch and row-lock a rider profile (`SELECT ... FOR UPDATE`)."""
    stmt = (
        select(Rider)
        .where(Rider.actor_id == rider_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def insert_webhook_event_if_new(
    session: AsyncSession,
    *,
    event_id: str,
    event_type: str,
    order_id: uuid.UUID | None,
    amount: Decimal | None,
    signature_timestamp: int,
) -> bool:
    """Atomically claim a webhook event_id using ON CONFLICT DO NOTHING.

    Returns True when newly inserted, False when already processed.
    """
    stmt = (
        pg_insert(PaymentWebhookEvent)
        .values(
            event_id=event_id,
            event_type=event_type,
            order_id=order_id,
            amount=amount,
            signature_timestamp=signature_timestamp,
        )
        .on_conflict_do_nothing(index_elements=["event_id"])
        .returning(PaymentWebhookEvent.event_id)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none() is not None


def add_status_history(
    session: AsyncSession,
    *,
    order_id: uuid.UUID,
    from_status: str | None,
    to_status: str,
    changed_by_actor_id: uuid.UUID | None,
    note: str | None = None,
) -> OrderStatusHistory:
    """Queue an append-only status history record in the current transaction."""
    entry = OrderStatusHistory(
        order_id=order_id,
        from_status=from_status,
        to_status=to_status,
        changed_by_actor_id=changed_by_actor_id,
        note=note,
    )
    session.add(entry)
    return entry
