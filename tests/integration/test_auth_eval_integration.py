"""Live Docker integration tests for Stage 2: Auth, RBAC, eval hook, and DB constraints."""

import uuid
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Annotated

import pytest
from fastapi import Depends
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import require_roles
from app.core.config import Settings, get_settings
from app.core.security import create_access_token, decode_access_token
from app.database.session import close_async_db, get_async_engine, init_async_db
from app.main import create_app
from app.models.actor import Actor, ActorRole, Rider


def _live_settings(*, enable_eval_endpoints: bool = True) -> Settings:
    get_settings.cache_clear()
    base = get_settings()
    return base.model_copy(
        update={
            "app_env": "test",
            "log_level": "WARNING",
            "enable_eval_endpoints": enable_eval_endpoints,
        }
    )


@pytest.fixture
async def live_app_client() -> AsyncGenerator[tuple[AsyncClient, Settings], None]:
    settings = _live_settings(enable_eval_endpoints=True)
    app = create_app(settings=settings)

    @app.get("/_test/admin-only")
    async def _admin_only(
        actor: Annotated[Actor, Depends(require_roles(ActorRole.ADMIN))],
    ) -> dict[str, str]:
        return {"id": str(actor.id)}

    transport = ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=transport, base_url="http://testserver") as client,
    ):
        yield client, settings


@pytest.mark.integration
async def test_register_login_me_and_error_cases(
    live_app_client: tuple[AsyncClient, Settings],
) -> None:
    client, settings = live_app_client
    suffix = uuid.uuid4().hex[:8]
    customer_email = f"cust.{suffix}@tomato.test"
    restaurant_email = f"rest.{suffix}@tomato.test"
    rider_email = f"rider.{suffix}@tomato.test"
    password = "SecurePassword!123"

    # Reject admin self-registration with 403
    admin_resp = await client.post(
        "/api/auth/register",
        json={
            "email": f"admin.{suffix}@tomato.test",
            "password": password,
            "name": "Sneaky Admin",
            "role": "admin",
        },
    )
    assert admin_resp.status_code == 403
    assert admin_resp.json()["error"]["code"] == "forbidden_role"

    # Restaurant registration requires coordinates (422)
    bad_rest = await client.post(
        "/api/auth/register",
        json={
            "email": restaurant_email,
            "password": password,
            "name": "No Coords Kitchen",
            "role": "restaurant",
        },
    )
    assert bad_rest.status_code == 422
    assert bad_rest.json()["error"]["code"] == "validation_error"

    # Register customer
    reg_cust = await client.post(
        "/api/auth/register",
        json={
            "email": customer_email,
            "password": password,
            "name": "Asha Customer",
            "role": "customer",
        },
    )
    assert reg_cust.status_code == 201
    cust_body = reg_cust.json()
    assert cust_body["token_type"] == "bearer"
    assert cust_body["actor"]["role"] == "customer"
    cust_id = cust_body["actor"]["id"]
    cust_token = cust_body["access_token"]

    # Duplicate email -> 409
    dup_resp = await client.post(
        "/api/auth/register",
        json={
            "email": customer_email,
            "password": password,
            "name": "Duplicate Asha",
            "role": "customer",
        },
    )
    assert dup_resp.status_code == 409
    assert dup_resp.json()["error"]["code"] == "email_already_registered"

    # Invalid password -> 401
    bad_login = await client.post(
        "/api/auth/login",
        json={"email": customer_email, "password": "WrongPassword!"},
    )
    assert bad_login.status_code == 401
    assert bad_login.json()["error"]["code"] == "invalid_credentials"

    # Valid login -> 200
    good_login = await client.post(
        "/api/auth/login",
        json={"email": customer_email, "password": password},
    )
    assert good_login.status_code == 200
    assert good_login.json()["actor"]["id"] == cust_id

    # /api/auth/me with valid token
    me_resp = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {cust_token}"})
    assert me_resp.status_code == 200
    assert me_resp.json()["id"] == cust_id
    assert me_resp.json()["email"] == customer_email

    # Role guard: customer calling admin-only route -> 403
    forbidden = await client.get(
        "/_test/admin-only",
        headers={"Authorization": f"Bearer {cust_token}"},
    )
    assert forbidden.status_code == 403
    assert forbidden.json()["error"]["code"] == "insufficient_role"

    # Expired token -> 401
    expired_token = create_access_token(
        actor_id=uuid.UUID(cust_id),
        role=ActorRole.CUSTOMER,
        settings=settings,
        expires_delta=timedelta(seconds=-5),
    )
    expired_resp = await client.get(
        "/api/auth/me",
        headers={"Authorization": f"Bearer {expired_token}"},
    )
    assert expired_resp.status_code == 401
    assert expired_resp.json()["error"]["code"] == "token_expired"

    # Missing token -> 401
    missing_resp = await client.get("/api/auth/me")
    assert missing_resp.status_code == 401
    assert missing_resp.json()["error"]["code"] == "missing_token"

    # Register restaurant and rider (verify unified actor ID)
    reg_rest = await client.post(
        "/api/auth/register",
        json={
            "email": restaurant_email,
            "password": password,
            "name": "Spice Route",
            "role": "restaurant",
            "lat": 18.5204,
            "lng": 73.8567,
        },
    )
    assert reg_rest.status_code == 201
    rest_actor = reg_rest.json()["actor"]
    assert rest_actor["restaurant"]["id"] == rest_actor["id"]

    reg_rider = await client.post(
        "/api/auth/register",
        json={
            "email": rider_email,
            "password": password,
            "name": "Rohan Rider",
            "role": "rider",
            "capacity": 3,
        },
    )
    assert reg_rider.status_code == 201
    rider_actor = reg_rider.json()["actor"]
    assert rider_actor["rider"]["id"] == rider_actor["id"]
    assert rider_actor["rider"]["capacity"] == 3

    # Clean up test actors
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        for email in (customer_email, restaurant_email, rider_email):
            row = (await session.execute(select(Actor).where(Actor.email == email))).scalar_one()
            await session.delete(row)
        await session.commit()


@pytest.mark.integration
async def test_eval_actors_contract_and_persistence(
    live_app_client: tuple[AsyncClient, Settings],
) -> None:
    client, settings = live_app_client
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 5,
            "restaurants": 2,
            "customers": 5,
            "near": {"lat": 18.5204, "lng": 73.8567},
            "rider_capacity": 3,
        },
    )
    assert resp.status_code == 201
    body = resp.json()
    assert set(body.keys()) == {"riders", "restaurants", "customers"}
    assert len(body["riders"]) == 5
    assert len(body["restaurants"]) == 2
    assert len(body["customers"]) == 5

    spawned_ids: list[uuid.UUID] = []

    for rider in body["riders"]:
        assert set(rider.keys()) == {"id", "token", "capacity"}
        assert rider["capacity"] == 3
        claims = decode_access_token(rider["token"], settings)
        assert str(claims.sub) == rider["id"]
        assert claims.role == ActorRole.RIDER
        spawned_ids.append(claims.sub)

    for rest in body["restaurants"]:
        assert set(rest.keys()) == {"id", "token"}
        claims = decode_access_token(rest["token"], settings)
        assert str(claims.sub) == rest["id"]
        assert claims.role == ActorRole.RESTAURANT
        spawned_ids.append(claims.sub)

    for cust in body["customers"]:
        assert set(cust.keys()) == {"id", "token"}
        claims = decode_access_token(cust["token"], settings)
        assert str(claims.sub) == cust["id"]
        assert claims.role == ActorRole.CUSTOMER
        spawned_ids.append(claims.sub)

    # Confirm rider capacity persisted in PostgreSQL and clean up
    engine = get_async_engine()
    async with AsyncSession(engine) as session:
        rider_uuid = uuid.UUID(body["riders"][0]["id"])
        rider_row = (
            await session.execute(select(Rider).where(Rider.actor_id == rider_uuid))
        ).scalar_one()
        assert rider_row.capacity == 3
        assert rider_row.active_order_count == 0
        assert rider_row.last_lat is not None
        assert rider_row.last_lng is not None

        for actor_id in spawned_ids:
            actor = await session.get(Actor, actor_id)
            if actor is not None:
                await session.delete(actor)
        await session.commit()


@pytest.mark.integration
async def test_eval_actors_returns_404_when_flag_disabled() -> None:
    settings = _live_settings(enable_eval_endpoints=False)
    app = create_app(settings=settings)
    transport = ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=transport, base_url="http://testserver") as client,
    ):
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 18.5204, "lng": 73.8567},
                "rider_capacity": 2,
            },
        )
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "not_found"


@pytest.mark.integration
async def test_rider_capacity_check_constraint_enforced() -> None:
    settings = _live_settings()
    init_async_db(settings)
    actor_id = uuid.uuid4()
    try:
        engine = get_async_engine()
        async with AsyncSession(engine) as session:
            session.add(
                Actor(
                    id=actor_id,
                    email=f"constraint.{actor_id.hex[:8]}@tomato.test",
                    password_hash="placeholder_hash",
                    role=ActorRole.RIDER.value,
                    name="Constraint Rider",
                    is_active=True,
                )
            )
            await session.flush()
            session.add(
                Rider(
                    actor_id=actor_id,
                    capacity=2,
                    active_order_count=3,
                )
            )
            with pytest.raises(IntegrityError):
                await session.flush()
            await session.rollback()

            # Sanity-check constraint name exists in PostgreSQL catalog
            res = await session.execute(
                text(
                    "SELECT conname FROM pg_constraint "
                    "WHERE conname = 'ck_riders_active_order_count_lte_capacity'"
                )
            )
            assert res.scalar_one_or_none() == "ck_riders_active_order_count_lte_capacity"
    finally:
        await close_async_db()
