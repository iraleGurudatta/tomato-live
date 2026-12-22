"""Create actors, restaurants, and riders tables.

Revision ID: 0001_create_actors_tables
Revises:
Create Date: 2026-12-22
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0001_create_actors_tables"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "actors",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("email", sa.String(length=255), nullable=False),
        sa.Column("password_hash", sa.String(length=255), nullable=False),
        sa.Column("role", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.true(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "role IN ('customer', 'restaurant', 'rider', 'admin')",
            name=op.f("ck_actors_valid_role"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_actors")),
    )
    op.create_index(op.f("ix_actors_email"), "actors", ["email"], unique=True)

    op.create_table(
        "restaurants",
        sa.Column("actor_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("lat", sa.Float(), nullable=False),
        sa.Column("lng", sa.Float(), nullable=False),
        sa.CheckConstraint("lat >= -90 AND lat <= 90", name=op.f("ck_restaurants_valid_lat")),
        sa.CheckConstraint("lng >= -180 AND lng <= 180", name=op.f("ck_restaurants_valid_lng")),
        sa.ForeignKeyConstraint(
            ["actor_id"],
            ["actors.id"],
            name=op.f("fk_restaurants_actor_id_actors"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("actor_id", name=op.f("pk_restaurants")),
    )

    op.create_table(
        "riders",
        sa.Column("actor_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("capacity", sa.Integer(), server_default="2", nullable=False),
        sa.Column("active_order_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("last_lat", sa.Float(), nullable=True),
        sa.Column("last_lng", sa.Float(), nullable=True),
        sa.Column("is_online", sa.Boolean(), server_default="false", nullable=False),
        sa.CheckConstraint("capacity >= 1", name=op.f("ck_riders_capacity_positive")),
        sa.CheckConstraint(
            "active_order_count >= 0",
            name=op.f("ck_riders_active_order_count_non_negative"),
        ),
        sa.CheckConstraint(
            "active_order_count <= capacity",
            name=op.f("ck_riders_active_order_count_lte_capacity"),
        ),
        sa.CheckConstraint(
            "last_lat IS NULL OR (last_lat >= -90 AND last_lat <= 90)",
            name=op.f("ck_riders_valid_last_lat"),
        ),
        sa.CheckConstraint(
            "last_lng IS NULL OR (last_lng >= -180 AND last_lng <= 180)",
            name=op.f("ck_riders_valid_last_lng"),
        ),
        sa.ForeignKeyConstraint(
            ["actor_id"],
            ["actors.id"],
            name=op.f("fk_riders_actor_id_actors"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("actor_id", name=op.f("pk_riders")),
    )


def downgrade() -> None:
    op.drop_table("riders")
    op.drop_table("restaurants")
    op.drop_index(op.f("ix_actors_email"), table_name="actors")
    op.drop_table("actors")
