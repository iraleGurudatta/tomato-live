"""Password hashing (bcrypt) and JWT creation/verification utilities."""

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import bcrypt
import jwt
from fastapi import status

from app.core.config import Settings
from app.core.errors import AppError
from app.models.actor import ActorRole

MAX_BCRYPT_BYTES = 72


@dataclass(frozen=True, slots=True)
class TokenPayload:
    """Validated JWT claims for an authenticated actor."""

    sub: uuid.UUID
    role: ActorRole
    iat: int
    exp: int


def hash_password(plain_password: str) -> str:
    """Hash a plaintext password using bcrypt with a fresh random salt."""
    password_bytes = plain_password.encode("utf-8")
    if len(password_bytes) > MAX_BCRYPT_BYTES:
        raise ValueError(f"Password must not exceed {MAX_BCRYPT_BYTES} UTF-8 bytes.")
    return bcrypt.hashpw(password_bytes, bcrypt.gensalt()).decode("utf-8")


def verify_password(plain_password: str, password_hash: str) -> bool:
    """Verify a plaintext password against a stored bcrypt hash."""
    password_bytes = plain_password.encode("utf-8")
    if len(password_bytes) > MAX_BCRYPT_BYTES:
        return False
    return bcrypt.checkpw(password_bytes, password_hash.encode("utf-8"))


def create_access_token(
    *,
    actor_id: uuid.UUID,
    role: ActorRole,
    settings: Settings,
    expires_delta: timedelta | None = None,
) -> str:
    """Issue a signed JWT carrying sub, role, iat, and exp claims."""
    now = datetime.now(tz=UTC)
    lifetime = (
        expires_delta
        if expires_delta is not None
        else timedelta(minutes=settings.jwt_access_token_expire_minutes)
    )
    iat = int(now.timestamp())
    exp = int((now + lifetime).timestamp())
    claims = {
        "sub": str(actor_id),
        "role": role.value,
        "iat": iat,
        "exp": exp,
    }
    return jwt.encode(
        claims,
        settings.jwt_secret_key.get_secret_value(),
        algorithm=settings.jwt_algorithm,
    )


def decode_access_token(token: str, settings: Settings) -> TokenPayload:
    """Decode and strictly validate a JWT access token."""
    try:
        raw_claims = jwt.decode(
            token,
            settings.jwt_secret_key.get_secret_value(),
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "iat", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AppError(
            "Access token has expired.",
            code="token_expired",
            status_code=status.HTTP_401_UNAUTHORIZED,
        ) from exc
    except jwt.PyJWTError as exc:
        raise AppError(
            "Invalid access token.",
            code="invalid_token",
            status_code=status.HTTP_401_UNAUTHORIZED,
        ) from exc

    try:
        sub_uuid = uuid.UUID(str(raw_claims["sub"]))
        role_enum = ActorRole(str(raw_claims["role"]))
        iat = int(raw_claims["iat"])
        exp = int(raw_claims["exp"])
    except (ValueError, KeyError, TypeError) as exc:
        raise AppError(
            "Malformed access token claims.",
            code="invalid_token",
            status_code=status.HTTP_401_UNAUTHORIZED,
        ) from exc

    return TokenPayload(sub=sub_uuid, role=role_enum, iat=iat, exp=exp)
