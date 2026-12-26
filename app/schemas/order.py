"""Pydantic v2 request and response schemas for orders."""

import uuid
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.models.order import OrderStatus, PaymentStatus


def _quantize_money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


class OrderItemInput(BaseModel):
    """Flexible order line-item contract supporting priced or unpriced items."""

    model_config = ConfigDict(extra="allow")

    name: str = ""
    quantity: int = Field(default=1, ge=1)
    qty: int | None = Field(default=None, ge=1)
    unit_price: Decimal | None = Field(default=None, gt=0)
    price: Decimal | None = Field(default=None, gt=0)

    def resolved_quantity(self) -> int:
        return self.qty if self.qty is not None else self.quantity

    def resolved_unit_price(self) -> Decimal | None:
        return self.unit_price if self.unit_price is not None else self.price


class CreateOrderRequest(BaseModel):
    """Request body for POST /api/orders."""

    model_config = ConfigDict(extra="ignore")

    restaurant_id: uuid.UUID
    dropoff_lat: float = Field(ge=-90, le=90)
    dropoff_lng: float = Field(ge=-180, le=180)
    items: list[OrderItemInput] = Field(default_factory=list)
    total: Decimal | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def validate_total_or_priced_items(self) -> "CreateOrderRequest":
        if self.total is not None:
            if _quantize_money(self.total) <= Decimal("0.00"):
                raise ValueError("total must be greater than zero.")
            return self

        if not self.items:
            raise ValueError("Provide either a positive 'total' or priced 'items'.")

        computed = Decimal("0.00")
        for item in self.items:
            unit_price = item.resolved_unit_price()
            if unit_price is None:
                raise ValueError(
                    "Each item must include 'unit_price' or 'price' when 'total' is omitted."
                )
            computed += unit_price * item.resolved_quantity()

        if _quantize_money(computed) <= Decimal("0.00"):
            raise ValueError("Computed order total must be greater than zero.")
        return self

    def resolved_total(self) -> Decimal:
        """Return quantized Decimal order total (> 0)."""
        if self.total is not None:
            return _quantize_money(self.total)
        computed = Decimal("0.00")
        for item in self.items:
            unit_price = item.resolved_unit_price()
            assert unit_price is not None
            computed += unit_price * item.resolved_quantity()
        return _quantize_money(computed)

    def serialized_items(self) -> list[dict[str, Any]]:
        """Serialize items deterministically as JSON-safe dicts."""
        return [item.model_dump(mode="json", exclude_none=True) for item in self.items]


class OrderStatusUpdateRequest(BaseModel):
    """Request body for POST /api/orders/{id}/status."""

    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)


class OrderResponse(BaseModel):
    """Public order contract preserving numeric total and string UUIDs."""

    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None
    status: OrderStatus
    payment_status: PaymentStatus
    total: float
    items: list[dict[str, Any]]
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: float
    dropoff_lng: float
    placed_at: datetime
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    cancel_reason: str | None = None
    batch_id: str | None = None
    surge_multiplier: float = 1.0
