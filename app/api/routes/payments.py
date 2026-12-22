"""Signed payment webhook endpoint (no JWT; authenticated via HMAC-SHA256)."""

from typing import Annotated

from fastapi import APIRouter, Header, Request, status

from app.api.deps import AsyncSessionDep, SettingsDep
from app.schemas.payment import PaymentWebhookResponse
from app.services import payment_service

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    status_code=status.HTTP_200_OK,
    summary="Process signed payment webhook events idempotently",
)
async def payment_webhook(
    request: Request,
    session: AsyncSessionDep,
    settings: SettingsDep,
    x_signature: Annotated[str | None, Header(alias="X-Signature")] = None,
) -> PaymentWebhookResponse:
    # Read exact raw request body bytes BEFORE JSON parsing for HMAC verification.
    raw_body = await request.body()
    return await payment_service.process_payment_webhook(
        session,
        raw_body=raw_body,
        signature_header=x_signature,
        settings=settings,
    )
