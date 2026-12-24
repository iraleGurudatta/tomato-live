"""Tool-grounded AI support endpoint (customers query own orders; admins query any)."""

from typing import Annotated

from fastapi import APIRouter, Depends, status

from app.api.deps import AsyncSessionDep, SettingsDep, require_roles
from app.infrastructure.redis.client import get_redis
from app.models.actor import Actor, ActorRole
from app.schemas.support import SupportAskRequest, SupportAskResponse
from app.services import support_agent

router = APIRouter(prefix="/api/support", tags=["Support"])

SupportCallerDep = Annotated[
    Actor,
    Depends(require_roles(ActorRole.CUSTOMER, ActorRole.ADMIN)),
]


@router.post(
    "/ask",
    response_model=SupportAskResponse,
    status_code=status.HTTP_200_OK,
    summary="Answer customer order question using live Postgres/Redis tools and grounded fallback",
)
async def ask_support(
    payload: SupportAskRequest,
    actor: SupportCallerDep,
    session: AsyncSessionDep,
    settings: SettingsDep,
) -> SupportAskResponse:
    try:
        redis = get_redis()
    except RuntimeError:
        redis = None
    return await support_agent.answer_support_question(
        session,
        redis,
        actor=actor,
        order_id=payload.order_id,
        question=payload.question,
        settings=settings,
    )
