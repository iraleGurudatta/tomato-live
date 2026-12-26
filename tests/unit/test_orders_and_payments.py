"""Unit tests for Stage 3 order schemas, hashing, webhook signatures, and dispatch stub."""

import hashlib
import hmac
import time
import uuid
from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.core.config import Settings
from app.core.errors import AppError
from app.infrastructure.celery.celery_app import celery_app
from app.schemas.order import CreateOrderRequest
from app.services.order_service import _normalize_idempotency_key, compute_request_hash
from app.services.payment_service import parse_signature_header, verify_webhook_signature


def _sign(body: bytes, secret: str, ts: int) -> str:
    digest = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={digest}"


def test_create_order_request_computes_total_from_priced_items() -> None:
    req = CreateOrderRequest(
        restaurant_id=uuid.uuid4(),
        dropoff_lat=18.53,
        dropoff_lng=73.85,
        items=[
            {"name": "Biryani", "quantity": 2, "unit_price": 199.50},
            {"name": "Raita", "qty": 1, "price": 45},
        ],
    )
    assert req.resolved_total() == Decimal("444.00")


def test_create_order_request_accepts_explicit_total_with_unpriced_items() -> None:
    req = CreateOrderRequest(
        restaurant_id=uuid.uuid4(),
        dropoff_lat=18.53,
        dropoff_lng=73.85,
        items=[{"name": "Thali", "qty": 1}],
        total=Decimal("250"),
    )
    assert req.resolved_total() == Decimal("250.00")


def test_create_order_request_validation_failures() -> None:
    rest_id = uuid.uuid4()
    with pytest.raises(ValidationError):
        CreateOrderRequest(restaurant_id=rest_id, dropoff_lat=18.5, dropoff_lng=73.8)
    with pytest.raises(ValidationError):
        CreateOrderRequest(
            restaurant_id=rest_id,
            dropoff_lat=18.5,
            dropoff_lng=73.8,
            items=[{"name": "Mystery"}],
        )
    with pytest.raises(ValidationError):
        CreateOrderRequest(
            restaurant_id=rest_id,
            dropoff_lat=95.0,
            dropoff_lng=73.8,
            total=Decimal("100"),
        )


def test_canonical_request_hash_is_deterministic_and_sensitive() -> None:
    rest_id = uuid.uuid4()
    h1 = compute_request_hash(
        restaurant_id=rest_id,
        dropoff_lat=18.5204123,
        dropoff_lng=73.8567123,
        items=[{"name": "Tea", "qty": 1}],
        total=Decimal("50.00"),
    )
    h2 = compute_request_hash(
        restaurant_id=rest_id,
        dropoff_lat=18.5204123,
        dropoff_lng=73.8567123,
        items=[{"qty": 1, "name": "Tea"}],
        total=Decimal("50.00"),
    )
    h3 = compute_request_hash(
        restaurant_id=rest_id,
        dropoff_lat=18.5204123,
        dropoff_lng=73.8567123,
        items=[{"qty": 2, "name": "Tea"}],
        total=Decimal("50.00"),
    )
    assert h1 == h2
    assert h1 != h3


def test_idempotency_key_normalization() -> None:
    assert _normalize_idempotency_key("  key-123  ") == "key-123"
    with pytest.raises(AppError) as missing:
        _normalize_idempotency_key(None)
    assert missing.value.status_code == 400
    assert missing.value.code == "MISSING_IDEMPOTENCY_KEY"

    with pytest.raises(AppError) as blank:
        _normalize_idempotency_key("   ")
    assert blank.value.status_code == 400

    with pytest.raises(AppError) as too_long:
        _normalize_idempotency_key("x" * 256)
    assert too_long.value.status_code == 400


def test_parse_signature_header_variants() -> None:
    sig = "a" * 64
    assert parse_signature_header(f"t=1700000000,v1={sig}") == (1700000000, sig)
    assert parse_signature_header(f"t=1700000000, v1={sig.upper()}") == (1700000000, sig)

    for bad in (
        None,
        "",
        "invalid",
        f"t=abc,v1={sig}",
        "t=1700000000,v1=short",
        f"t=1700000000,t=1700000001,v1={sig}",
        "v1=" + sig,
    ):
        with pytest.raises(AppError) as exc:
            parse_signature_header(bad)
        assert exc.value.status_code == 401
        assert exc.value.code == "INVALID_WEBHOOK_SIGNATURE"


def test_verify_webhook_signature_valid_tampered_and_expired() -> None:
    settings = Settings(
        _env_file=None,
        payment_webhook_secret="unit_test_secret_value",
        payment_webhook_tolerance_seconds=300,
    )
    now = int(time.time())
    body = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"1","amount":100}}'
    header = _sign(body, "unit_test_secret_value", now)

    assert (
        verify_webhook_signature(
            signature_header=header,
            raw_body=body,
            settings=settings,
            now_unix=now,
        )
        == now
    )

    # Tampered raw body (even single whitespace change) must fail HMAC check
    with pytest.raises(AppError) as tampered:
        verify_webhook_signature(
            signature_header=header,
            raw_body=body + b" ",
            settings=settings,
            now_unix=now,
        )
    assert tampered.value.status_code == 401
    assert tampered.value.code == "INVALID_WEBHOOK_SIGNATURE"

    # Expired timestamp (> 300s skew) must fail replay check
    stale_ts = now - 301
    stale_header = _sign(body, "unit_test_secret_value", stale_ts)
    with pytest.raises(AppError) as expired:
        verify_webhook_signature(
            signature_header=stale_header,
            raw_body=body,
            settings=settings,
            now_unix=now,
        )
    assert expired.value.status_code == 401
    assert expired.value.code == "WEBHOOK_TIMESTAMP_EXPIRED"

    # Far-future timestamp (> 300s skew) must fail replay check
    future_ts = now + 301
    future_header = _sign(body, "unit_test_secret_value", future_ts)
    with pytest.raises(AppError) as future_exc:
        verify_webhook_signature(
            signature_header=future_header,
            raw_body=body,
            settings=settings,
            now_unix=now,
        )
    assert future_exc.value.status_code == 401
    assert future_exc.value.code == "WEBHOOK_TIMESTAMP_EXPIRED"


def test_dispatch_tasks_and_beat_sweeper_registered() -> None:
    assert "dispatch.enqueue_order" in celery_app.tasks
    assert "dispatch.handle_offer_timeout" in celery_app.tasks
    assert "dispatch.sweep_offers_and_unassigned" in celery_app.tasks
    sweep = celery_app.conf.beat_schedule.get("sweep-offers-and-unassigned-every-5s")
    assert sweep is not None
    assert sweep["task"] == "dispatch.sweep_offers_and_unassigned"
    assert sweep["schedule"] == 5.0


def test_sanitize_json_value_handles_decimal_and_non_finite() -> None:
    from app.core.errors import _sanitize_json_value

    raw = {
        "ctx": {"gt": Decimal("0")},
        "items": [float("nan"), float("inf"), Decimal("12.34"), ("a", Decimal("1"))],
    }
    sanitized = _sanitize_json_value(raw)
    assert sanitized["ctx"]["gt"] == "0"
    assert sanitized["items"] == ["nan", "inf", "12.34", ["a", "1"]]


async def test_webhook_unknown_order_returns_404_before_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json

    from app.repositories import order_repository
    from app.services.payment_service import process_payment_webhook

    insert_called = False

    async def _fake_get_order(_session: object, _order_id: uuid.UUID) -> None:
        return None

    async def _fake_insert(*_args: object, **_kwargs: object) -> bool:
        nonlocal insert_called
        insert_called = True
        return True

    monkeypatch.setattr(order_repository, "get_order_by_id_for_update", _fake_get_order)
    monkeypatch.setattr(order_repository, "insert_webhook_event_if_new", _fake_insert)

    settings = Settings(
        _env_file=None,
        payment_webhook_secret="unit_test_secret_value",
        payment_webhook_tolerance_seconds=300,
    )
    body = json.dumps(
        {
            "id": "evt_missing_order",
            "type": "payment.succeeded",
            "data": {"order_id": str(uuid.uuid4()), "amount": 100.0},
        }
    ).encode("utf-8")
    sig = _sign(body, "unit_test_secret_value", int(time.time()))

    with pytest.raises(AppError) as exc:
        await process_payment_webhook(
            None,  # type: ignore[arg-type]
            raw_body=body,
            signature_header=sig,
            settings=settings,
        )
    assert exc.value.status_code == 404
    assert exc.value.code == "ORDER_NOT_FOUND"
    assert insert_called is False


def test_order_to_response_includes_batch_and_surge() -> None:
    from datetime import UTC, datetime

    from app.models.order import Order, OrderStatus, PaymentStatus
    from app.services.order_service import order_to_response

    batch_uuid = uuid.uuid4()
    order = Order(
        id=uuid.uuid4(),
        customer_id=uuid.uuid4(),
        restaurant_id=uuid.uuid4(),
        rider_id=uuid.uuid4(),
        status=OrderStatus.READY.value,
        payment_status=PaymentStatus.SUCCEEDED.value,
        total=Decimal("250.00"),
        items=[],
        pickup_lat=18.52,
        pickup_lng=73.85,
        dropoff_lat=18.53,
        dropoff_lng=73.86,
        idempotency_key="k1",
        request_hash="h1",
        batch_id=batch_uuid,
        surge_multiplier=1.5,
        placed_at=datetime.now(tz=UTC),
    )
    resp = order_to_response(order)
    assert resp.batch_id == str(batch_uuid)
    assert resp.surge_multiplier == 1.5
