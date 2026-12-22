"""Authentication and actor registration business logic."""

from fastapi import status
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.errors import AppError
from app.core.security import create_access_token, hash_password, verify_password
from app.models.actor import Actor, ActorRole, Restaurant, Rider
from app.repositories import actor_repository
from app.schemas.auth import (
    ActorProfile,
    AuthResponse,
    LoginRequest,
    RegisterRequest,
    RestaurantProfileResponse,
    RiderProfileResponse,
)


def actor_to_profile(actor: Actor) -> ActorProfile:
    """Serialize an ORM Actor (plus optional role profile) to its public API contract."""
    restaurant_data: RestaurantProfileResponse | None = None
    if actor.restaurant_profile is not None:
        restaurant_data = RestaurantProfileResponse(
            id=str(actor.restaurant_profile.actor_id),
            name=actor.restaurant_profile.name,
            lat=actor.restaurant_profile.lat,
            lng=actor.restaurant_profile.lng,
        )

    rider_data: RiderProfileResponse | None = None
    if actor.rider_profile is not None:
        rider_data = RiderProfileResponse(
            id=str(actor.rider_profile.actor_id),
            capacity=actor.rider_profile.capacity,
            active_order_count=actor.rider_profile.active_order_count,
            last_lat=actor.rider_profile.last_lat,
            last_lng=actor.rider_profile.last_lng,
            is_online=actor.rider_profile.is_online,
        )

    return ActorProfile(
        id=str(actor.id),
        email=actor.email,
        role=ActorRole(actor.role),
        name=actor.name,
        is_active=actor.is_active,
        restaurant=restaurant_data,
        rider=rider_data,
    )


async def register_actor(
    session: AsyncSession,
    payload: RegisterRequest,
    settings: Settings,
) -> AuthResponse:
    """Register a customer, restaurant, or rider actor and issue a JWT."""
    if payload.role == ActorRole.ADMIN:
        raise AppError(
            "Self-registration as admin is forbidden.",
            code="forbidden_role",
            status_code=status.HTTP_403_FORBIDDEN,
        )

    if payload.role == ActorRole.RESTAURANT and (payload.lat is None or payload.lng is None):
        raise AppError(
            "Restaurant registration requires 'lat' and 'lng' coordinates.",
            code="validation_error",
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        )

    existing = await actor_repository.get_actor_by_email(session, payload.email)
    if existing is not None:
        raise AppError(
            "An actor with this email already exists.",
            code="email_already_registered",
            status_code=status.HTTP_409_CONFLICT,
        )

    actor = Actor(
        email=payload.email,
        password_hash=hash_password(payload.password),
        role=payload.role.value,
        name=payload.name,
        is_active=True,
    )

    restaurant: Restaurant | None = None
    rider: Rider | None = None

    if payload.role == ActorRole.RESTAURANT:
        assert payload.lat is not None and payload.lng is not None
        restaurant = Restaurant(
            actor=actor,
            name=payload.name,
            lat=payload.lat,
            lng=payload.lng,
        )
    elif payload.role == ActorRole.RIDER:
        rider = Rider(
            actor=actor,
            capacity=payload.capacity,
            active_order_count=0,
            is_online=False,
        )

    try:
        saved = await actor_repository.save_actor_with_profile(
            session,
            actor,
            restaurant=restaurant,
            rider=rider,
        )
    except IntegrityError as exc:
        await session.rollback()
        raise AppError(
            "An actor with this email already exists.",
            code="email_already_registered",
            status_code=status.HTTP_409_CONFLICT,
        ) from exc

    token = create_access_token(actor_id=saved.id, role=ActorRole(saved.role), settings=settings)
    return AuthResponse(access_token=token, actor=actor_to_profile(saved))


async def login_actor(
    session: AsyncSession,
    payload: LoginRequest,
    settings: Settings,
) -> AuthResponse:
    """Authenticate an actor with email/password and issue a JWT."""
    actor = await actor_repository.get_actor_by_email(session, payload.email)
    if actor is None or not verify_password(payload.password, actor.password_hash):
        raise AppError(
            "Invalid email or password.",
            code="invalid_credentials",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    if not actor.is_active:
        raise AppError(
            "Actor account is inactive.",
            code="inactive_actor",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    token = create_access_token(actor_id=actor.id, role=ActorRole(actor.role), settings=settings)
    return AuthResponse(access_token=token, actor=actor_to_profile(actor))
