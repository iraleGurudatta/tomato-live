"""Authentication endpoints: register, login, and current actor profile."""

from fastapi import APIRouter, status

from app.api.deps import AsyncSessionDep, CurrentActorDep, SettingsDep
from app.schemas.auth import ActorProfile, AuthResponse, LoginRequest, RegisterRequest
from app.services import auth_service

router = APIRouter(prefix="/api/auth", tags=["Auth"])


@router.post(
    "/register",
    response_model=AuthResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register a customer, restaurant, or rider actor",
)
async def register(
    payload: RegisterRequest,
    session: AsyncSessionDep,
    settings: SettingsDep,
) -> AuthResponse:
    return await auth_service.register_actor(session, payload, settings)


@router.post(
    "/login",
    response_model=AuthResponse,
    status_code=status.HTTP_200_OK,
    summary="Authenticate with email and password",
)
async def login(
    payload: LoginRequest,
    session: AsyncSessionDep,
    settings: SettingsDep,
) -> AuthResponse:
    return await auth_service.login_actor(session, payload, settings)


@router.get(
    "/me",
    response_model=ActorProfile,
    status_code=status.HTTP_200_OK,
    summary="Get the currently authenticated actor profile",
)
async def get_me(actor: CurrentActorDep) -> ActorProfile:
    return auth_service.actor_to_profile(actor)
