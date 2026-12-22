"""Request and response schemas for authentication and actor profiles."""

import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from app.core.security import MAX_BCRYPT_BYTES
from app.models.actor import ActorRole

_EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def _normalize_and_validate_email(value: str) -> str:
    cleaned = value.strip().lower()
    if len(cleaned) > 255 or not _EMAIL_REGEX.match(cleaned):
        raise ValueError("Invalid email address format.")
    return cleaned


class RestaurantProfileResponse(BaseModel):
    """Restaurant profile summary keyed by unified actor ID."""

    id: str
    name: str
    lat: float
    lng: float


class RiderProfileResponse(BaseModel):
    """Rider profile summary keyed by unified actor ID."""

    id: str
    capacity: int
    active_order_count: int
    last_lat: float | None = None
    last_lng: float | None = None
    is_online: bool


class ActorProfile(BaseModel):
    """Public actor summary returned by auth endpoints."""

    id: str
    email: str
    role: ActorRole
    name: str
    is_active: bool
    restaurant: RestaurantProfileResponse | None = None
    rider: RiderProfileResponse | None = None


class RegisterRequest(BaseModel):
    """Registration payload for customer, restaurant, or rider actors."""

    email: str
    password: str = Field(min_length=8, max_length=128)
    name: str = Field(min_length=1, max_length=255)
    role: ActorRole = ActorRole.CUSTOMER
    # Optional role-specific profile fields
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    capacity: int = Field(default=2, ge=1, le=50)

    @field_validator("email")
    @classmethod
    def validate_email(cls, value: str) -> str:
        return _normalize_and_validate_email(value)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Name must not be blank.")
        return cleaned

    @field_validator("password")
    @classmethod
    def validate_password_byte_length(cls, value: str) -> str:
        if len(value.encode("utf-8")) > MAX_BCRYPT_BYTES:
            raise ValueError(f"Password must not exceed {MAX_BCRYPT_BYTES} UTF-8 bytes.")
        return value


class LoginRequest(BaseModel):
    """Email/password authentication payload."""

    email: str
    password: str = Field(min_length=1, max_length=128)

    @field_validator("email")
    @classmethod
    def validate_email(cls, value: str) -> str:
        return _normalize_and_validate_email(value)


class AuthResponse(BaseModel):
    """Response contract returned on register and login."""

    access_token: str
    token_type: Literal["bearer"] = "bearer"
    actor: ActorProfile
