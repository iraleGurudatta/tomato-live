"""Pydantic v2 schemas for tool-grounded AI support and delay classification."""

import enum
import uuid
from typing import Any

from pydantic import BaseModel, Field, field_validator


class DelayReason(enum.StrEnum):
    """Deterministic operational delay classifications for live orders."""

    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"
    PAYMENT_PENDING = "PAYMENT_PENDING"
    RESTAURANT_PREP_DELAY = "RESTAURANT_PREP_DELAY"
    RIDER_OFFER_TIMEOUT = "RIDER_OFFER_TIMEOUT"
    NO_RIDER_AVAILABLE = "NO_RIDER_AVAILABLE"
    RIDER_OFFLINE = "RIDER_OFFLINE"
    RIDER_PICKUP_DELAY = "RIDER_PICKUP_DELAY"
    TRANSIT_DELAY = "TRANSIT_DELAY"
    ON_TIME = "ON_TIME"


class SupportAskRequest(BaseModel):
    """Request payload for POST /api/support/ask."""

    order_id: uuid.UUID
    question: str = Field(min_length=1, max_length=1000)

    @field_validator("question")
    @classmethod
    def validate_non_blank_question(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("question must not be blank.")
        return cleaned


class SupportToolCallTrace(BaseModel):
    """Audit record of a single backend tool invoked during support answering."""

    tool: str
    status: str = "ok"
    arguments: dict[str, Any] = Field(default_factory=dict)
    result_summary: str = ""


class SupportAskResponse(BaseModel):
    """Authoritative, tool-grounded response for POST /api/support/ask."""

    order_id: str
    answer: str
    order_status: str
    delay_reason: DelayReason
    eta_minutes: float
    tool_calls: list[SupportToolCallTrace]
    grounded_data: dict[str, Any]
