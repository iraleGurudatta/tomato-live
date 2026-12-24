"""Add surge_multiplier and batching columns to orders and dispatch_offers.

Revision ID: 0004_surge_and_batching
Revises: 0003_create_dispatch_offers
Create Date: 2026-12-24
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0004_surge_and_batching"
down_revision: str | Sequence[str] | None = "0003_create_dispatch_offers"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "orders",
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "orders",
        sa.Column("surge_multiplier", sa.Float(), server_default="1.0", nullable=False),
    )
    op.create_index(op.f("ix_orders_batch_id"), "orders", ["batch_id"], unique=False)

    op.add_column(
        "dispatch_offers",
        sa.Column(
            "is_batched_offer",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
    )
    op.add_column(
        "dispatch_offers",
        sa.Column("batch_partner_order_id", postgresql.UUID(as_uuid=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("dispatch_offers", "batch_partner_order_id")
    op.drop_column("dispatch_offers", "is_batched_offer")
    op.drop_index(op.f("ix_orders_batch_id"), table_name="orders")
    op.drop_column("orders", "surge_multiplier")
    op.drop_column("orders", "batch_id")
