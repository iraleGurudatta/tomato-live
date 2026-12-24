"""Reusable FastAPI dependencies for settings, JWT authentication, and RBAC."""

from collections.abc import Awaitable, Callable
from typing import Annotated

from fastapi import Depends, Query, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.errors import AppError
from app.core.security import TokenPayload, decode_access_token
from app.database.session import get_async_session
from app.models.actor import Actor, ActorRole
from app.repositories import actor_repository

# auto_error=False ensures missing headers return our uniform 401 JSON envelope.
_bearer_scheme = HTTPBearer(auto_error=False)


def get_app_settings(request: Request) -> Settings:
    """Return the Settings instance bound to the current FastAPI app."""
    settings: Settings = request.app.state.settings
    return settings


SettingsDep = Annotated[Settings, Depends(get_app_settings)]
AsyncSessionDep = Annotated[AsyncSession, Depends(get_async_session)]
BearerCredentialsDep = Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer_scheme)]


async def get_token_payload(
    credentials: BearerCredentialsDep,
    settings: SettingsDep,
) -> TokenPayload:
    """Verify Bearer JWT cryptographically with ZERO database queries (hot-path safe)."""
    if credentials is None or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise AppError(
            "Authentication credentials were not provided.",
            code="missing_token",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )
    return decode_access_token(credentials.credentials, settings)


TokenPayloadDep = Annotated[TokenPayload, Depends(get_token_payload)]


async def get_sse_token_payload(
    credentials: BearerCredentialsDep,
    settings: SettingsDep,
    token: Annotated[str | None, Query()] = None,
) -> TokenPayload:
    """Authenticate SSE clients via Authorization Bearer header or `?token=` query param."""
    if (
        credentials is not None
        and credentials.scheme.lower() == "bearer"
        and credentials.credentials
    ):
        return decode_access_token(credentials.credentials, settings)
    if token and token.strip():
        return decode_access_token(token.strip(), settings)
    raise AppError(
        "Authentication credentials were not provided.",
        code="missing_token",
        status_code=status.HTTP_401_UNAUTHORIZED,
    )


SseTokenPayloadDep = Annotated[TokenPayload, Depends(get_sse_token_payload)]


async def get_current_actor(
    token_payload: TokenPayloadDep,
    session: AsyncSessionDep,
) -> Actor:
    """Authenticate the caller via Bearer JWT and load their active Actor record."""
    actor = await actor_repository.get_actor_by_id(session, token_payload.sub)
    if actor is None or not actor.is_active:
        raise AppError(
            "Authenticated actor was not found or is inactive.",
            code="invalid_token",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    # Guard against stale/mismatched role claims if a role changes after issuance.
    if actor.role != token_payload.role.value:
        raise AppError(
            "Access token role claim is no longer valid.",
            code="invalid_token",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    return actor


CurrentActorDep = Annotated[Actor, Depends(get_current_actor)]


def require_roles(*allowed_roles: ActorRole) -> Callable[[Actor], Awaitable[Actor]]:
    """Build a FastAPI dependency enforcing that the caller holds one of `allowed_roles`."""
    allowed_values = {role.value for role in allowed_roles}

    async def _role_guard(actor: CurrentActorDep) -> Actor:
        if actor.role not in allowed_values:
            raise AppError(
                "You do not have permission to perform this action.",
                code="insufficient_role",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        return actor

    return _role_guard
