"""Unit tests for Stage 5 dispatch helpers, offer contracts, and RBAC."""

import uuid

from httpx import ASGITransport, AsyncClient

from app.core.config import Settings
from app.core.security import create_access_token
from app.database.session import get_async_session
from app.main import create_app
from app.models.actor import ActorRole
from app.schemas.dispatch import RiderOfferItem, RiderOffersResponse
from app.services.dispatch import _radius_steps


def test_radius_steps_expansion() -> None:
    assert _radius_steps(5.0, 20.0) == [5.0, 10.0, 20.0]
    assert _radius_steps(5.0, 12.0) == [5.0, 10.0, 12.0]
    assert _radius_steps(10.0, 10.0) == [10.0]
    assert _radius_steps(15.0, 5.0) == [15.0]


def test_rider_offers_response_exact_contract() -> None:
    resp = RiderOffersResponse(offers=[RiderOfferItem(offer_id="offer_123", order_id="order_123")])
    assert resp.model_dump() == {"offers": [{"offer_id": "offer_123", "order_id": "order_123"}]}


async def test_offer_endpoint_rbac_guards(test_settings: Settings) -> None:
    rider_a = uuid.uuid4()
    rider_b = uuid.uuid4()
    offer_id = uuid.uuid4()
    admin_id = uuid.uuid4()
    customer_id = uuid.uuid4()

    token_a = create_access_token(actor_id=rider_a, role=ActorRole.RIDER, settings=test_settings)
    token_admin = create_access_token(
        actor_id=admin_id,
        role=ActorRole.ADMIN,
        settings=test_settings,
    )
    token_cust = create_access_token(
        actor_id=customer_id,
        role=ActorRole.CUSTOMER,
        settings=test_settings,
    )

    app = create_app(settings=test_settings)

    async def _fake_session() -> object:
        return None

    app.dependency_overrides[get_async_session] = _fake_session

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # Missing token -> 401
        assert (await client.get(f"/api/riders/{rider_a}/offers")).status_code == 401

        # Cross-rider read -> 403
        cross_read = await client.get(
            f"/api/riders/{rider_b}/offers",
            headers={"Authorization": f"Bearer {token_a}"},
        )
        assert cross_read.status_code == 403

        # Customer read -> 403
        cust_read = await client.get(
            f"/api/riders/{rider_a}/offers",
            headers={"Authorization": f"Bearer {token_cust}"},
        )
        assert cust_read.status_code == 403

        # Cross-rider accept -> 403
        cross_accept = await client.post(
            f"/api/riders/{rider_b}/offers/{offer_id}/accept",
            headers={"Authorization": f"Bearer {token_a}"},
        )
        assert cross_accept.status_code == 403

        # Admin cannot accept on behalf of a rider -> 403
        admin_accept = await client.post(
            f"/api/riders/{rider_a}/offers/{offer_id}/accept",
            headers={"Authorization": f"Bearer {token_admin}"},
        )
        assert admin_accept.status_code == 403

        # Cross-rider decline -> 403
        cross_decline = await client.post(
            f"/api/riders/{rider_b}/offers/{offer_id}/decline",
            headers={"Authorization": f"Bearer {token_a}"},
        )
        assert cross_decline.status_code == 403
