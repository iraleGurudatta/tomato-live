"""HMAC-SHA256 payment webhook verification and idempotent event processing."""

import contextlib
import hashlib
import hmac
import json
import re
import time
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from fastapi import status
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.errors import AppError
from app.infrastructure.redis.client import get_redis
from app.infrastructure.redis.pubsub import publish_tracking_events_async
from app.models.order import OrderStatus, PaymentStatus
from app.repositories import order_repository
from app.schemas.payment import PaymentWebhookEventPayload, PaymentWebhookResponse

_HEX_64_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def _quantize_money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def parse_signature_header(header: str | None) -> tuple[int, str]:
    """Strictly parse `X-Signature: t=<unix_seconds>,v1=<hex_digest>`."""
    if not header:
        raise AppError(
            "Missing X-Signature header.",
            code="INVALID_WEBHOOK_SIGNATURE",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    parsed: dict[str, str] = {}
    parts = [part.strip() for part in header.split(",")]
    for part in parts:
        if "=" not in part:
            raise AppError(
                "Malformed X-Signature header.",
                code="INVALID_WEBHOOK_SIGNATURE",
                status_code=status.HTTP_401_UNAUTHORIZED,
            )
        key, value = part.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key or not value or key in parsed:
            raise AppError(
                "Malformed X-Signature header.",
                code="INVALID_WEBHOOK_SIGNATURE",
                status_code=status.HTTP_401_UNAUTHORIZED,
            )
        parsed[key] = value

    raw_ts = parsed.get("t")
    raw_sig = parsed.get("v1")
    if raw_ts is None or raw_sig is None or not _HEX_64_RE.match(raw_sig):
        raise AppError(
            "X-Signature header must include integer 't' and 64-hex 'v1'.",
            code="INVALID_WEBHOOK_SIGNATURE",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    try:
        timestamp = int(raw_ts)
    except ValueError as exc:
        raise AppError(
            "X-Signature timestamp 't' must be an integer.",
            code="INVALID_WEBHOOK_SIGNATURE",
            status_code=status.HTTP_401_UNAUTHORIZED,
        ) from exc

    return timestamp, raw_sig.lower()


def verify_webhook_signature(
    *,
    signature_header: str | None,
    raw_body: bytes,
    settings: Settings,
    now_unix: int | None = None,
) -> int:
    """Validate signature format, replay window, and HMAC-SHA256 digest."""
    timestamp, provided_sig = parse_signature_header(signature_header)
    current_unix = int(time.time()) if now_unix is None else now_unix

    if abs(current_unix - timestamp) > settings.payment_webhook_tolerance_seconds:
        raise AppError(
            "Webhook signature timestamp is outside the allowed tolerance window.",
            code="WEBHOOK_TIMESTAMP_EXPIRED",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    secret = settings.payment_webhook_secret.get_secret_value().encode("utf-8")
    signed_payload = f"{timestamp}.".encode() + raw_body
    expected_sig = hmac.new(secret, signed_payload, hashlib.sha256).hexdigest()

    if not hmac.compare_digest(expected_sig, provided_sig):
        raise AppError(
            "Invalid webhook signature.",
            code="INVALID_WEBHOOK_SIGNATURE",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    return timestamp


async def process_payment_webhook(
    session: AsyncSession,
    *,
    raw_body: bytes,
    signature_header: str | None,
    settings: Settings,
) -> PaymentWebhookResponse:
    """Authenticate, deduplicate, and atomically apply a payment webhook event."""
    signature_timestamp = verify_webhook_signature(
        signature_header=signature_header,
        raw_body=raw_body,
        settings=settings,
    )

    try:
        raw_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookEventPayload.model_validate(raw_json)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        raise AppError(
            "Invalid payment webhook JSON payload.",
            code="validation_error",
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        ) from exc

    amount_dec = _quantize_money(payload.data.amount)

    # Lock & verify order existence BEFORE inserting webhook event (avoids FK Violation -> 500)
    # and keeps global lock order consistent (orders -> riders -> dispatch_offers).
    order = await order_repository.get_order_by_id_for_update(session, payload.data.order_id)
    if order is None:
        raise AppError(
            "Order referenced by payment webhook was not found.",
            code="ORDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    inserted = await order_repository.insert_webhook_event_if_new(
        session,
        event_id=payload.id,
        event_type=payload.type,
        order_id=payload.data.order_id,
        amount=amount_dec,
        signature_timestamp=signature_timestamp,
    )
    if not inserted:
        await session.commit()
        return PaymentWebhookResponse(
            status="already_processed",
            event_id=payload.id,
            order_id=str(payload.data.order_id),
        )

    current_status = OrderStatus(order.status)
    result_status = "ignored"

    if payload.type == "payment.succeeded":
        if current_status == OrderStatus.CANCELLED:
            # Never resurrect a cancelled order; persist event so replays stay no-op.
            result_status = "ignored_cancelled"
        elif current_status != OrderStatus.PLACED:
            result_status = "already_accepted"
        elif amount_dec != _quantize_money(order.total):
            await session.rollback()
            raise AppError(
                "Payment amount does not match order total.",
                code="PAYMENT_AMOUNT_MISMATCH",
                status_code=status.HTTP_409_CONFLICT,
            )
        else:
            order.payment_status = PaymentStatus.SUCCEEDED.value
            order.status = OrderStatus.ACCEPTED.value
            order.accepted_at = datetime.now(tz=UTC)
            order_repository.add_status_history(
                session,
                order_id=order.id,
                from_status=OrderStatus.PLACED.value,
                to_status=OrderStatus.ACCEPTED.value,
                changed_by_actor_id=None,
                note=f"payment_webhook:{payload.id}",
            )
            result_status = "processed"

    elif payload.type == "payment.failed" and current_status == OrderStatus.PLACED:
        order.payment_status = PaymentStatus.FAILED.value
        order_repository.add_status_history(
            session,
            order_id=order.id,
            from_status=OrderStatus.PLACED.value,
            to_status=OrderStatus.PLACED.value,
            changed_by_actor_id=None,
            note=f"payment_failed:{payload.id}",
        )
        result_status = "payment_failed"

    order_id_str = str(order.id)
    final_status_str = order.status
    await session.commit()

    if result_status == "processed":
        with contextlib.suppress(RuntimeError):
            await publish_tracking_events_async(
                get_redis(),
                {
                    order_id_str: {
                        "type": "order.status_changed",
                        "order_id": order_id_str,
                        "rider_id": None,
                        "status": final_status_str,
                        "timestamp": datetime.now(tz=UTC).isoformat(),
                    }
                },
            )

    return PaymentWebhookResponse(
        status=result_status,
        event_id=payload.id,
        order_id=order_id_str,
        order_status=final_status_str,
    )
