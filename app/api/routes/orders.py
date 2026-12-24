"""Order creation, retrieval, and strict state-machine transition routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Request, Response, status
from fastapi.responses import StreamingResponse

from app.api.deps import AsyncSessionDep, CurrentActorDep, SseTokenPayloadDep, require_roles
from app.infrastructure.redis.client import get_redis
from app.models.actor import Actor, ActorRole
from app.schemas.order import CreateOrderRequest, OrderResponse, OrderStatusUpdateRequest
from app.services import order_service, tracking

router = APIRouter(prefix="/api/orders", tags=["Orders"])

CustomerActorDep = Annotated[Actor, Depends(require_roles(ActorRole.CUSTOMER))]


@router.post(
    "",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        status.HTTP_200_OK: {"model": OrderResponse, "description": "Idempotent replay"},
    },
    summary="Create a new order (customer only, requires Idempotency-Key)",
)
async def create_order(
    payload: CreateOrderRequest,
    response: Response,
    customer: CustomerActorDep,
    session: AsyncSessionDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> OrderResponse:
    order, created = await order_service.create_order(
        session,
        customer=customer,
        payload=payload,
        raw_idempotency_key=idempotency_key,
    )
    if not created:
        response.status_code = status.HTTP_200_OK
    return order


@router.get(
    "/{order_id}",
    response_model=OrderResponse,
    status_code=status.HTTP_200_OK,
    summary="Fetch order details (owning customer/restaurant, assigned rider, or admin)",
)
async def get_order(
    order_id: uuid.UUID,
    actor: CurrentActorDep,
    session: AsyncSessionDep,
) -> OrderResponse:
    return await order_service.get_order_for_actor(
        session,
        order_id=order_id,
        actor=actor,
    )


@router.post(
    "/{order_id}/status",
    response_model=OrderResponse,
    status_code=status.HTTP_200_OK,
    summary="Transition order status under row-level locking and strict state machine rules",
)
async def update_order_status(
    order_id: uuid.UUID,
    payload: OrderStatusUpdateRequest,
    actor: CurrentActorDep,
    session: AsyncSessionDep,
) -> OrderResponse:
    return await order_service.update_order_status(
        session,
        order_id=order_id,
        actor=actor,
        payload=payload,
    )


@router.get(
    "/{order_id}/track",
    status_code=status.HTTP_200_OK,
    summary="Stream live order status, rider location, and dynamic ETA over SSE",
)
async def track_order(
    order_id: uuid.UUID,
    request: Request,
    token: SseTokenPayloadDep,
) -> StreamingResponse:
    initial_state = await tracking.authorize_and_load_order_snapshot(order_id, token)
    return StreamingResponse(
        tracking.stream_order_tracking(
            request=request,
            redis=get_redis(),
            order_id=order_id,
            initial_state=initial_state,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
