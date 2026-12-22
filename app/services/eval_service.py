"""Synthetic actor spawning service for the gated evaluation hook."""

import math
import random
import secrets
import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.security import create_access_token, hash_password
from app.models.actor import Actor, ActorRole, Restaurant, Rider
from app.repositories import actor_repository
from app.schemas.eval import (
    EvalActorItem,
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderItem,
)

_METERS_PER_DEGREE_LAT = 111_320.0
_MIN_JITTER_METERS = 100.0
_MAX_JITTER_METERS = 1_500.0


def _jitter_coordinates(lat: float, lng: float, rng: random.Random) -> tuple[float, float]:
    """Offset coordinates randomly by ~0.1-1.5 km while staying within valid WGS84 bounds."""
    distance_m = rng.uniform(_MIN_JITTER_METERS, _MAX_JITTER_METERS)
    bearing_rad = rng.uniform(0.0, 2.0 * math.pi)

    delta_lat = (distance_m * math.cos(bearing_rad)) / _METERS_PER_DEGREE_LAT
    meters_per_deg_lng = _METERS_PER_DEGREE_LAT * max(math.cos(math.radians(lat)), 0.01)
    delta_lng = (distance_m * math.sin(bearing_rad)) / meters_per_deg_lng

    jittered_lat = max(-90.0, min(90.0, round(lat + delta_lat, 6)))
    jittered_lng = max(-180.0, min(180.0, round(lng + delta_lng, 6)))
    return jittered_lat, jittered_lng


async def spawn_eval_actors(
    session: AsyncSession,
    payload: EvalActorsRequest,
    settings: Settings,
) -> EvalActorsResponse:
    """Create evaluation riders, restaurants, and customers atomically and issue JWTs."""
    # Hash one strong random password per batch so spawning 300+ actors stays sub-second.
    shared_password_hash = hash_password(secrets.token_urlsafe(32))
    batch_tag = uuid.uuid4().hex[:8]
    rng = random.Random()

    actors: list[Actor] = []
    restaurants: list[Restaurant] = []
    riders: list[Rider] = []

    rider_items: list[EvalRiderItem] = []
    restaurant_items: list[EvalActorItem] = []
    customer_items: list[EvalActorItem] = []

    for idx in range(payload.riders):
        actor_id = uuid.uuid4()
        lat, lng = _jitter_coordinates(payload.near.lat, payload.near.lng, rng)
        actors.append(
            Actor(
                id=actor_id,
                email=f"eval.rider.{batch_tag}.{idx}.{actor_id.hex[:6]}@tomato.local",
                password_hash=shared_password_hash,
                role=ActorRole.RIDER.value,
                name=f"Eval Rider {idx + 1}",
                is_active=True,
            )
        )
        riders.append(
            Rider(
                actor_id=actor_id,
                capacity=payload.rider_capacity,
                active_order_count=0,
                last_lat=lat,
                last_lng=lng,
                is_online=False,
            )
        )
        token = create_access_token(actor_id=actor_id, role=ActorRole.RIDER, settings=settings)
        rider_items.append(
            EvalRiderItem(id=str(actor_id), token=token, capacity=payload.rider_capacity)
        )

    for idx in range(payload.restaurants):
        actor_id = uuid.uuid4()
        lat, lng = _jitter_coordinates(payload.near.lat, payload.near.lng, rng)
        name = f"Eval Restaurant {idx + 1}"
        actors.append(
            Actor(
                id=actor_id,
                email=f"eval.restaurant.{batch_tag}.{idx}.{actor_id.hex[:6]}@tomato.local",
                password_hash=shared_password_hash,
                role=ActorRole.RESTAURANT.value,
                name=name,
                is_active=True,
            )
        )
        restaurants.append(
            Restaurant(
                actor_id=actor_id,
                name=name,
                lat=lat,
                lng=lng,
            )
        )
        token = create_access_token(
            actor_id=actor_id,
            role=ActorRole.RESTAURANT,
            settings=settings,
        )
        restaurant_items.append(EvalActorItem(id=str(actor_id), token=token))

    for idx in range(payload.customers):
        actor_id = uuid.uuid4()
        actors.append(
            Actor(
                id=actor_id,
                email=f"eval.customer.{batch_tag}.{idx}.{actor_id.hex[:6]}@tomato.local",
                password_hash=shared_password_hash,
                role=ActorRole.CUSTOMER.value,
                name=f"Eval Customer {idx + 1}",
                is_active=True,
            )
        )
        token = create_access_token(actor_id=actor_id, role=ActorRole.CUSTOMER, settings=settings)
        customer_items.append(EvalActorItem(id=str(actor_id), token=token))

    if actors:
        await actor_repository.bulk_save_eval_actors(session, actors, restaurants, riders)

    return EvalActorsResponse(
        riders=rider_items,
        restaurants=restaurant_items,
        customers=customer_items,
    )
