"""Feature-flagged evaluation actor spawning endpoint."""

from fastapi import APIRouter, status

from app.api.deps import AsyncSessionDep, SettingsDep
from app.core.errors import AppError
from app.schemas.eval import EvalActorsRequest, EvalActorsResponse
from app.services import eval_service

router = APIRouter(prefix="/api/eval", tags=["Evaluation"])


@router.post(
    "/actors",
    response_model=EvalActorsResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Spawn evaluation riders, restaurants, and customers (gated by ENABLE_EVAL_ENDPOINTS)",
)
async def create_eval_actors(
    payload: EvalActorsRequest,
    session: AsyncSessionDep,
    settings: SettingsDep,
) -> EvalActorsResponse:
    if not settings.enable_eval_endpoints:
        raise AppError(
            "Evaluation endpoints are disabled.",
            code="not_found",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    return await eval_service.spawn_eval_actors(session, payload, settings)
