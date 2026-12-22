"""Async SQLAlchemy repository for actors and role profiles."""

import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.actor import Actor, Restaurant, Rider


async def get_actor_by_email(session: AsyncSession, email: str) -> Actor | None:
    """Fetch an actor by normalized email address."""
    stmt = select(Actor).where(Actor.email == email)
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_actor_by_id(session: AsyncSession, actor_id: uuid.UUID) -> Actor | None:
    """Fetch an actor by primary UUID."""
    stmt = select(Actor).where(Actor.id == actor_id)
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def save_actor_with_profile(
    session: AsyncSession,
    actor: Actor,
    *,
    restaurant: Restaurant | None = None,
    rider: Rider | None = None,
) -> Actor:
    """Persist an actor and its optional 1:1 role profile in a single transaction."""
    session.add(actor)
    await session.flush()
    if restaurant is not None:
        session.add(restaurant)
    if rider is not None:
        session.add(rider)
    await session.commit()
    await session.refresh(actor)
    return actor


async def bulk_save_eval_actors(
    session: AsyncSession,
    actors: list[Actor],
    restaurants: list[Restaurant],
    riders: list[Rider],
) -> None:
    """Insert a batch of evaluation actors and profiles atomically."""
    session.add_all(actors)
    await session.flush()
    if restaurants:
        session.add_all(restaurants)
    if riders:
        session.add_all(riders)
    await session.commit()
