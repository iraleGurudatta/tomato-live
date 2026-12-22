"""Actor, Restaurant, and Rider ORM models."""

import enum
import uuid
from datetime import UTC, datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    func,
    true,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database.base import Base


class ActorRole(enum.StrEnum):
    """Supported authorization roles for Tomato Live actors."""

    CUSTOMER = "customer"
    RESTAURANT = "restaurant"
    RIDER = "rider"
    ADMIN = "admin"


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


class Actor(Base):
    """Unified actor identity shared across customers, restaurants, riders, and admins."""

    __tablename__ = "actors"
    __table_args__ = (
        CheckConstraint(
            "role IN ('customer', 'restaurant', 'rider', 'admin')",
            name="valid_role",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    email: Mapped[str] = mapped_column(
        String(255),
        unique=True,
        index=True,
        nullable=False,
    )
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    is_active: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=true(),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
        onupdate=_utc_now,
        server_default=func.now(),
    )

    restaurant_profile: Mapped["Restaurant | None"] = relationship(
        back_populates="actor",
        uselist=False,
        cascade="all, delete-orphan",
        lazy="selectin",
    )
    rider_profile: Mapped["Rider | None"] = relationship(
        back_populates="actor",
        uselist=False,
        cascade="all, delete-orphan",
        lazy="selectin",
    )


class Restaurant(Base):
    """1:1 restaurant profile keyed directly by its actor UUID."""

    __tablename__ = "restaurants"
    __table_args__ = (
        CheckConstraint("lat >= -90 AND lat <= 90", name="valid_lat"),
        CheckConstraint("lng >= -180 AND lng <= 180", name="valid_lng"),
    )

    actor_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("actors.id", ondelete="CASCADE"),
        primary_key=True,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    lat: Mapped[float] = mapped_column(Float, nullable=False)
    lng: Mapped[float] = mapped_column(Float, nullable=False)

    actor: Mapped[Actor] = relationship(back_populates="restaurant_profile")


class Rider(Base):
    """1:1 rider profile keyed directly by its actor UUID with capacity invariants."""

    __tablename__ = "riders"
    __table_args__ = (
        CheckConstraint("capacity >= 1", name="capacity_positive"),
        CheckConstraint("active_order_count >= 0", name="active_order_count_non_negative"),
        CheckConstraint("active_order_count <= capacity", name="active_order_count_lte_capacity"),
        CheckConstraint(
            "last_lat IS NULL OR (last_lat >= -90 AND last_lat <= 90)",
            name="valid_last_lat",
        ),
        CheckConstraint(
            "last_lng IS NULL OR (last_lng >= -180 AND last_lng <= 180)",
            name="valid_last_lng",
        ),
    )

    actor_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("actors.id", ondelete="CASCADE"),
        primary_key=True,
    )
    capacity: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=2,
        server_default="2",
    )
    active_order_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
    )
    last_lat: Mapped[float | None] = mapped_column(Float, nullable=True)
    last_lng: Mapped[float | None] = mapped_column(Float, nullable=True)
    is_online: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default="false",
    )

    actor: Mapped[Actor] = relationship(back_populates="rider_profile")
