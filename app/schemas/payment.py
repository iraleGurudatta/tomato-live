"""Pydantic v2 request and response schemas for signed payment webhooks."""

import uuid
from decimal import Decimal

from pydantic import BaseModel, Field


class PaymentWebhookData(BaseModel):
    """Payment webhook event data payload."""

    order_id: uuid.UUID
    amount: Decimal = Field(gt=0)


class PaymentWebhookEventPayload(BaseModel):
    """Incoming signed payment webhook event body."""

    id: str = Field(min_length=1, max_length=255)
    type: str = Field(min_length=1, max_length=128)
    data: PaymentWebhookData


class PaymentWebhookResponse(BaseModel):
    """Response returned by POST /api/payments/webhook."""

    status: str
    event_id: str
    order_id: str | None = None
    order_status: str | None = None
