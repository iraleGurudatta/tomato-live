"""Tool-grounded Gemini AI Support agent with deterministic zero-crash fallback."""

import logging
import uuid
from typing import Any

import httpx
from fastapi import status
from redis.asyncio import Redis as AsyncRedis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.errors import AppError
from app.models.actor import Actor, ActorRole
from app.models.order import OrderStatus
from app.schemas.support import DelayReason, SupportAskResponse, SupportToolCallTrace
from app.services import support_tools

logger = logging.getLogger(__name__)

_MAX_TOOL_ROUNDS = 4
_GEMINI_SYSTEM_INSTRUCTION = (
    "You are Tomato Live's order support assistant. "
    "NEVER guess, assume, or invent any order status, ETA, delay cause, or rider location. "
    "ALWAYS call the provided backend tools and base your concise answer strictly on tool outputs."
)

_GEMINI_TOOL_DECLARATIONS: list[dict[str, Any]] = [
    {
        "name": "get_order_snapshot",
        "description": "Retrieve authoritative database order status, timestamps, and history.",
        "parameters": {
            "type": "OBJECT",
            "properties": {"order_id": {"type": "STRING"}},
            "required": ["order_id"],
        },
    },
    {
        "name": "get_dispatch_activity",
        "description": "Retrieve dispatch offer counts (total, expired, declined, active pending).",
        "parameters": {
            "type": "OBJECT",
            "properties": {"order_id": {"type": "STRING"}},
            "required": ["order_id"],
        },
    },
    {
        "name": "get_rider_telemetry",
        "description": "Retrieve assigned rider online status, coordinates, and dynamic ETA.",
        "parameters": {
            "type": "OBJECT",
            "properties": {"order_id": {"type": "STRING"}},
            "required": ["order_id"],
        },
    },
    {
        "name": "classify_delay_reason",
        "description": "Classify the operational delay reason from live evidence.",
        "parameters": {
            "type": "OBJECT",
            "properties": {"order_id": {"type": "STRING"}},
            "required": ["order_id"],
        },
    },
]


def _authorize_support_order(actor: Actor, order_snapshot: dict[str, Any]) -> None:
    if actor.role == ActorRole.ADMIN.value:
        return
    if actor.role == ActorRole.CUSTOMER.value and order_snapshot["customer_id"] == str(actor.id):
        return
    raise AppError(
        "You do not have permission to ask support about this order.",
        code="FORBIDDEN",
        status_code=status.HTTP_403_FORBIDDEN,
    )


def synthesize_grounded_answer(
    *,
    order_snapshot: dict[str, Any],
    dispatch_activity: dict[str, Any],
    rider_telemetry: dict[str, Any],
    delay_classification: dict[str, Any],
) -> str:
    """Build a crisp, factual, strictly grounded fallback response from tool outputs."""
    order_id = order_snapshot["order_id"]
    order_status = order_snapshot["status"]
    reason = DelayReason(delay_classification["reason"])
    eta_minutes = rider_telemetry["eta_minutes"]
    distance_km = rider_telemetry["distance_remaining_km"]

    if reason == DelayReason.DELIVERED:
        return f"Order {order_id} has been delivered."
    if reason == DelayReason.CANCELLED:
        cancel_note = order_snapshot.get("cancel_reason")
        suffix = f" Reason: {cancel_note}." if cancel_note else ""
        return f"Order {order_id} is cancelled.{suffix}"
    if reason == DelayReason.PAYMENT_PENDING:
        return (
            f"Order {order_id} is currently {order_status} awaiting payment confirmation "
            f"(payment status: {order_snapshot['payment_status']}). "
            f"Estimated delivery after confirmation is {eta_minutes} minutes."
        )
    if reason == DelayReason.RESTAURANT_PREP_DELAY:
        return (
            f"Order {order_id} is currently {order_status}. "
            "The restaurant is taking longer than usual to prepare your order. "
            f"Current estimated arrival is {eta_minutes} minutes."
        )
    if reason == DelayReason.RIDER_OFFER_TIMEOUT:
        return (
            f"Order {order_id} is READY for pickup and is being re-offered to a nearby rider "
            f"after {dispatch_activity['expired_count']} expired and "
            f"{dispatch_activity['declined_count']} declined offer(s). "
            f"Current ETA is {eta_minutes} minutes."
        )
    if reason == DelayReason.NO_RIDER_AVAILABLE:
        return (
            f"Order {order_id} is READY, and no rider has accepted yet due to high demand. "
            f"Our dispatcher is continuing to search nearby riders. ETA is {eta_minutes} minutes."
        )
    if reason == DelayReason.RIDER_OFFLINE:
        return (
            f"Order {order_id} is {order_status} with an assigned rider whose live GPS signal "
            f"is currently offline. Last estimated ETA is {eta_minutes} minutes "
            f"({distance_km} km remaining)."
        )
    if reason == DelayReason.RIDER_PICKUP_DELAY:
        return (
            f"Order {order_id} is READY and assigned to a rider, who is delayed reaching "
            f"the restaurant for pickup. Current ETA is {eta_minutes} minutes."
        )
    if reason == DelayReason.TRANSIT_DELAY:
        return (
            f"Order {order_id} has been picked up and is experiencing a transit delay "
            f"({distance_km} km remaining). Updated ETA is {eta_minutes} minutes."
        )

    # ON_TIME
    if order_status == OrderStatus.PICKED_UP.value:
        return (
            f"Order {order_id} is on the way ({distance_km} km remaining) and on time. "
            f"Estimated arrival is {eta_minutes} minutes."
        )
    return (
        f"Order {order_id} is currently {order_status} and on track. "
        f"Estimated arrival is {eta_minutes} minutes."
    )


async def _run_gemini_tool_loop(
    *,
    question: str,
    order_id: str,
    tool_outputs: dict[str, dict[str, Any]],
    executed_traces: list[SupportToolCallTrace],
    settings: Settings,
) -> str | None:
    """Invoke Gemini GenerateContent API with function calling (max 4 rounds)."""
    api_key = settings.llm_api_key.get_secret_value().strip()
    if not api_key or settings.llm_provider.lower() != "gemini":
        return None

    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{settings.llm_model}:generateContent"
    )
    contents: list[dict[str, Any]] = [
        {
            "role": "user",
            "parts": [{"text": f"Order ID: {order_id}\nCustomer question: {question}"}],
        }
    ]
    body_base: dict[str, Any] = {
        "systemInstruction": {"parts": [{"text": _GEMINI_SYSTEM_INSTRUCTION}]},
        "tools": [{"functionDeclarations": _GEMINI_TOOL_DECLARATIONS}],
    }

    async with httpx.AsyncClient(timeout=settings.llm_timeout_seconds) as client:
        for _ in range(_MAX_TOOL_ROUNDS):
            resp = await client.post(
                url,
                params={"key": api_key},
                json={**body_base, "contents": contents},
            )
            resp.raise_for_status()
            data = resp.json()
            candidates = data.get("candidates") or []
            if not candidates:
                return None

            content = candidates[0].get("content") or {}
            parts = content.get("parts") or []
            function_calls = [p["functionCall"] for p in parts if "functionCall" in p]

            if not function_calls:
                text_parts = [str(p["text"]).strip() for p in parts if "text" in p]
                combined = " ".join(tp for tp in text_parts if tp)
                return combined or None

            contents.append({"role": "model", "parts": parts})
            response_parts: list[dict[str, Any]] = []
            for call in function_calls:
                tool_name = str(call.get("name", ""))
                tool_args = dict(call.get("args") or {})
                result = tool_outputs.get(tool_name)
                if result is None:
                    result = {"error": f"Unknown tool: {tool_name}"}
                    executed_traces.append(
                        SupportToolCallTrace(
                            tool=tool_name,
                            status="error",
                            arguments=tool_args,
                            result_summary="unknown tool",
                        )
                    )
                else:
                    executed_traces.append(
                        SupportToolCallTrace(
                            tool=tool_name,
                            status="ok",
                            arguments=tool_args,
                            result_summary=f"executed for {order_id}",
                        )
                    )
                response_parts.append(
                    {
                        "functionResponse": {
                            "name": tool_name,
                            "response": {"result": result},
                        }
                    }
                )
            contents.append({"role": "user", "parts": response_parts})

    return None


async def answer_support_question(
    session: AsyncSession,
    redis: AsyncRedis | None,
    *,
    actor: Actor,
    order_id: uuid.UUID,
    question: str,
    settings: Settings,
) -> SupportAskResponse:
    """Gather authoritative live tool data, optionally invoke Gemini, and return grounded JSON."""
    order_snapshot = await support_tools.get_order_snapshot(session, order_id)
    if order_snapshot is None:
        raise AppError(
            "Order not found.",
            code="ORDER_NOT_FOUND",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    _authorize_support_order(actor, order_snapshot)

    dispatch_activity = await support_tools.get_dispatch_activity(session, order_id)
    rider_telemetry = await support_tools.get_rider_telemetry(redis, order_snapshot)
    delay_classification = support_tools.classify_delay_reason(
        order_snapshot,
        dispatch_activity,
        rider_telemetry,
    )

    order_id_str = str(order_id)
    tool_outputs: dict[str, dict[str, Any]] = {
        "get_order_snapshot": order_snapshot,
        "get_dispatch_activity": dispatch_activity,
        "get_rider_telemetry": rider_telemetry,
        "classify_delay_reason": delay_classification,
    }

    traces: list[SupportToolCallTrace] = []
    answer: str | None = None

    if settings.llm_api_key.get_secret_value().strip():
        try:
            answer = await _run_gemini_tool_loop(
                question=question,
                order_id=order_id_str,
                tool_outputs=tool_outputs,
                executed_traces=traces,
                settings=settings,
            )
        except Exception as exc:
            logger.warning(
                "LLM support call failed; falling back to deterministic grounded synthesis",
                extra={"order_id": order_id_str, "error_type": type(exc).__name__},
            )
            answer = None

    if not traces:
        traces = [
            SupportToolCallTrace(
                tool="get_order_snapshot",
                status="ok",
                arguments={"order_id": order_id_str},
                result_summary=f"status={order_snapshot['status']}",
            ),
            SupportToolCallTrace(
                tool="get_dispatch_activity",
                status="ok",
                arguments={"order_id": order_id_str},
                result_summary=f"total_offers={dispatch_activity['total_offers']}",
            ),
            SupportToolCallTrace(
                tool="get_rider_telemetry",
                status="ok",
                arguments={"order_id": order_id_str},
                result_summary=(
                    f"rider_online={rider_telemetry['rider_online']}, "
                    f"eta_minutes={rider_telemetry['eta_minutes']}"
                ),
            ),
            SupportToolCallTrace(
                tool="classify_delay_reason",
                status="ok",
                arguments={"order_id": order_id_str},
                result_summary=f"reason={delay_classification['reason']}",
            ),
        ]

    if not answer:
        answer = synthesize_grounded_answer(
            order_snapshot=order_snapshot,
            dispatch_activity=dispatch_activity,
            rider_telemetry=rider_telemetry,
            delay_classification=delay_classification,
        )

    # Critical guardrail: structured fields ALWAYS come from live tool outputs, never LLM text.
    return SupportAskResponse(
        order_id=order_id_str,
        answer=answer,
        order_status=order_snapshot["status"],
        delay_reason=DelayReason(delay_classification["reason"]),
        eta_minutes=float(rider_telemetry["eta_minutes"]),
        tool_calls=traces,
        grounded_data={
            "order": order_snapshot,
            "dispatch": dispatch_activity,
            "rider": rider_telemetry,
            "delay": delay_classification,
        },
    )
