"""Create dispatch_offers table with partial unique indexes.

Revision ID: 0003_create_dispatch_offers
Revises: 0002_create_orders_and_webhooks
Create Date: 2026-12-22
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0003_create_dispatch_offers"
down_revision: str | Sequence[str] | None = "0002_create_orders_and_webhooks"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "dispatch_offers",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("rider_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("status", sa.String(length=32), server_default="PENDING", nullable=False),
        sa.Column("attempt_number", sa.Integer(), server_default="1", nullable=False),
        sa.Column("distance_km", sa.Float(), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("responded_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('PENDING', 'ACCEPTED', 'DECLINED', 'EXPIRED', 'CANCELLED')",
            name=op.f("ck_dispatch_offers_valid_status"),
        ),
        sa.CheckConstraint(
            "attempt_number >= 1",
            name=op.f("ck_dispatch_offers_attempt_number_positive"),
        ),
        sa.CheckConstraint(
            "distance_km IS NULL OR distance_km >= 0",
            name=op.f("ck_dispatch_offers_distance_km_non_negative"),
        ),
        sa.ForeignKeyConstraint(
            ["order_id"],
            ["orders.id"],
            name=op.f("fk_dispatch_offers_order_id_orders"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["rider_id"],
            ["actors.id"],
            name=op.f("fk_dispatch_offers_rider_id_actors"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_dispatch_offers")),
    )
    op.create_index(
        op.f("ix_dispatch_offers_order_id"),
        "dispatch_offers",
        ["order_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_dispatch_offers_rider_id"),
        "dispatch_offers",
        ["rider_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_dispatch_offers_expires_at"),
        "dispatch_offers",
        ["expires_at"],
        unique=False,
    )
    op.create_index(
        "ix_dispatch_offers_rider_status_expires",
        "dispatch_offers",
        ["rider_id", "status", "expires_at"],
        unique=False,
    )
    op.create_index(
        "uq_dispatch_offers_one_pending_per_order",
        "dispatch_offers",
        ["order_id"],
        unique=True,
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_index(
        "uq_dispatch_offers_one_accepted_per_order",
        "dispatch_offers",
        ["order_id"],
        unique=True,
        postgresql_where=sa.text("status = 'ACCEPTED'"),
    )


def downgrade() -> None:
    op.drop_index("uq_dispatch_offers_one_accepted_per_order", table_name="dispatch_offers")
    op.drop_index("uq_dispatch_offers_one_pending_per_order", table_name="dispatch_offers")
    op.drop_index("ix_dispatch_offers_rider_status_expires", table_name="dispatch_offers")
    op.drop_index(op.f("ix_dispatch_offers_expires_at"), table_name="dispatch_offers")
    op.drop_index(op.f("ix_dispatch_offers_rider_id"), table_name="dispatch_offers")
    op.drop_index(op.f("ix_dispatch_offers_order_id"), table_name="dispatch_offers")
    op.drop_table("dispatch_offers")
