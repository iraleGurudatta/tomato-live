"""Unit tests for Stage 2 security, schemas, RBAC guards, and eval hook gating."""

import random
import uuid
from datetime import timedelta
from typing import Annotated

import jwt
import pytest
from fastapi import Depends
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from app.api.deps import get_current_actor, require_roles
from app.core.config import Settings
from app.core.errors import AppError
from app.core.security import (
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
)
from app.database.session import get_async_session
from app.main import create_app
from app.models.actor import Actor, ActorRole
from app.schemas.auth import RegisterRequest
from app.schemas.eval import EvalActorsRequest
from app.services.eval_service import _jitter_coordinates


def test_password_hashing_and_verification() -> None:
    hashed = hash_password("StrongPass!123")
    assert hashed != "StrongPass!123"
    assert hashed.startswith("$2")
    assert verify_password("StrongPass!123", hashed) is True
    assert verify_password("WrongPass!123", hashed) is False
    assert verify_password("a" * 80, hashed) is False


def test_password_hashing_rejects_over_72_utf8_bytes() -> None:
    with pytest.raises(ValueError, match="72 UTF-8 bytes"):
        hash_password("a" * 73)


def test_jwt_roundtrip_and_claims(test_settings: Settings) -> None:
    actor_id = uuid.uuid4()
    token = create_access_token(actor_id=actor_id, role=ActorRole.RIDER, settings=test_settings)
    payload = decode_access_token(token, test_settings)

    assert payload.sub == actor_id
    assert payload.role == ActorRole.RIDER
    assert payload.exp > payload.iat


def test_jwt_rejects_expired_and_tampered_tokens(test_settings: Settings) -> None:
    actor_id = uuid.uuid4()
    expired = create_access_token(
        actor_id=actor_id,
        role=ActorRole.CUSTOMER,
        settings=test_settings,
        expires_delta=timedelta(seconds=-10),
    )
    with pytest.raises(AppError) as expired_exc:
        decode_access_token(expired, test_settings)
    assert expired_exc.value.status_code == 401
    assert expired_exc.value.code == "token_expired"

    with pytest.raises(AppError) as invalid_exc:
        decode_access_token("not.a.valid.jwt", test_settings)
    assert invalid_exc.value.status_code == 401
    assert invalid_exc.value.code == "invalid_token"

    wrong_secret = jwt.encode(
        {"sub": str(actor_id), "role": "customer", "iat": 1, "exp": 9999999999},
        "completely_different_secret_key_for_testing",
        algorithm=test_settings.jwt_algorithm,
    )
    with pytest.raises(AppError) as wrong_sig_exc:
        decode_access_token(wrong_secret, test_settings)
    assert wrong_sig_exc.value.status_code == 401


def test_register_schema_allows_admin_for_explicit_403_and_validates_email() -> None:
    req = RegisterRequest(
        email="  Admin@Example.COM ",
        password="ValidPassword1!",
        name="Admin Candidate",
        role=ActorRole.ADMIN,
    )
    assert req.email == "admin@example.com"
    assert req.role == ActorRole.ADMIN

    with pytest.raises(ValidationError):
        RegisterRequest(email="not-an-email", password="ValidPassword1!", name="Test")


def test_eval_actors_schema_defaults_and_bounds() -> None:
    req = EvalActorsRequest(
        riders=100,
        restaurants=10,
        customers=200,
        near={"lat": 19.076, "lng": 72.8777},
    )
    assert req.rider_capacity == 2

    with pytest.raises(ValidationError):
        EvalActorsRequest(
            riders=501,
            near={"lat": 19.076, "lng": 72.8777},
        )

    with pytest.raises(ValidationError):
        EvalActorsRequest(
            riders=1,
            near={"lat": 19.076, "lng": 72.8777},
            rider_capacity=0,
        )


def test_coordinate_jitter_stays_bounded() -> None:
    rng = random.Random(42)
    base_lat, base_lng = 18.5204, 73.8567
    for _ in range(25):
        j_lat, j_lng = _jitter_coordinates(base_lat, base_lng, rng)
        assert -90.0 <= j_lat <= 90.0
        assert -180.0 <= j_lng <= 180.0
        assert (j_lat, j_lng) != (base_lat, base_lng)
        assert abs(j_lat - base_lat) < 0.02
        assert abs(j_lng - base_lng) < 0.02


async def test_eval_endpoint_returns_404_when_disabled(test_settings: Settings) -> None:
    assert test_settings.enable_eval_endpoints is False
    app = create_app(settings=test_settings)

    async def _fake_session() -> object:
        return None

    app.dependency_overrides[get_async_session] = _fake_session
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 18.5204, "lng": 73.8567},
                "rider_capacity": 2,
            },
        )
    assert response.status_code == 404
    body = response.json()
    assert body["error"]["code"] == "not_found"


async def test_missing_and_malformed_bearer_return_401_envelope(test_settings: Settings) -> None:
    app = create_app(settings=test_settings)

    async def _fake_session() -> object:
        return None

    app.dependency_overrides[get_async_session] = _fake_session
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        missing = await client.get("/api/auth/me")
        assert missing.status_code == 401
        assert missing.json()["error"]["code"] == "missing_token"

        bad = await client.get("/api/auth/me", headers={"Authorization": "Bearer bad.token.here"})
        assert bad.status_code == 401
        assert bad.json()["error"]["code"] == "invalid_token"


async def test_require_roles_enforces_403_and_allows_matching_role(
    test_settings: Settings,
) -> None:
    app = create_app(settings=test_settings)

    rider_actor = Actor(
        id=uuid.uuid4(),
        email="rider@example.com",
        password_hash="x",
        role=ActorRole.RIDER.value,
        name="Rider One",
        is_active=True,
    )

    async def _override_actor() -> Actor:
        return rider_actor

    @app.get("/_test/restaurant-only")
    async def _restaurant_only(
        actor: Annotated[Actor, Depends(require_roles(ActorRole.RESTAURANT))],
    ) -> dict[str, str]:
        return {"id": str(actor.id)}

    @app.get("/_test/rider-allowed")
    async def _rider_allowed(
        actor: Annotated[Actor, Depends(require_roles(ActorRole.RIDER, ActorRole.ADMIN))],
    ) -> dict[str, str]:
        return {"id": str(actor.id)}

    app.dependency_overrides[get_current_actor] = _override_actor
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        denied = await client.get("/_test/restaurant-only")
        assert denied.status_code == 403
        assert denied.json()["error"]["code"] == "insufficient_role"

        allowed = await client.get("/_test/rider-allowed")
        assert allowed.status_code == 200
        assert allowed.json() == {"id": str(rider_actor.id)}
