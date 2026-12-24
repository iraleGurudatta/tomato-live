"""Redis atomic sliding-window rate-limiting middleware."""

import contextlib
import logging
import secrets
import time
from collections.abc import Awaitable, Callable

from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError
from starlette.middleware.base import BaseHTTPMiddleware

from app.core.config import Settings
from app.core.errors import AppError
from app.core.security import decode_access_token
from app.infrastructure.redis.client import get_redis

logger = logging.getLogger(__name__)

# Atomic sliding-window check + insert + TTL refresh in a single Redis round-trip.
# Returns: {allowed (0|1), remaining, reset_unix_seconds, retry_after_seconds}
SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_us = tonumber(ARGV[1])
local window_us = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call("ZREMRANGEBYSCORE", key, 0, now_us - window_us)
local count = redis.call("ZCARD", key)
if count >= limit then
    local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
    local retry_ms = 1000
    if oldest[2] then
        local reset_us = tonumber(oldest[2]) + window_us
        retry_ms = math.max(1000, math.ceil((reset_us - now_us) / 1000))
    end
    local reset_unix = math.ceil((now_us + retry_ms * 1000) / 1000000)
    return {0, 0, reset_unix, math.ceil(retry_ms / 1000)}
end

redis.call("ZADD", key, now_us, member)
redis.call("PEXPIRE", key, math.ceil(window_us / 1000))
local remaining = limit - count - 1
local reset_unix = math.ceil((now_us + window_us) / 1000000)
return {1, remaining, reset_unix, 0}
"""

_EXEMPT_EXACT_PATHS = frozenset(
    {
        "/health",
        "/ready",
        "/docs",
        "/redoc",
        "/openapi.json",
        "/api/payments/webhook",
    }
)
_AUTH_BUCKET_PATHS = frozenset({"/api/auth/login", "/api/auth/register"})
_SUPPORT_BUCKET_PATHS = frozenset({"/api/support/ask"})


def resolve_bucket_and_limit(path: str, settings: Settings) -> tuple[str, int] | None:
    """Return `(bucket_name, max_requests)` for a request path, or `None` if exempt."""
    if not path.startswith("/api/") or path in _EXEMPT_EXACT_PATHS:
        return None
    if path.startswith("/api/eval/"):
        return None
    if path in _AUTH_BUCKET_PATHS:
        return "auth", settings.rate_limit_auth_max_requests
    if path in _SUPPORT_BUCKET_PATHS:
        return "support", settings.rate_limit_support_max_requests
    return "default", settings.rate_limit_default_max_requests


def resolve_rate_limit_identity(request: Request, settings: Settings) -> str:
    """Prefer verified JWT actor UUID so eval harness riders get independent buckets."""
    auth_header = request.headers.get("authorization", "")
    if auth_header.lower().startswith("bearer "):
        raw_token = auth_header[7:].strip()
        if raw_token:
            with contextlib.suppress(AppError):
                claims = decode_access_token(raw_token, settings)
                return f"actor:{claims.sub}"

    forwarded_for = request.headers.get("x-forwarded-for", "")
    if forwarded_for:
        first_hop = forwarded_for.split(",", 1)[0].strip()
        if first_hop:
            return f"ip:{first_hop}"

    client_host = request.client.host if request.client is not None else "unknown"
    return f"ip:{client_host}"


class SlidingWindowRateLimitMiddleware(BaseHTTPMiddleware):
    """Per-actor / per-IP atomic Redis sliding-window rate limiter."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        settings: Settings = request.app.state.settings
        if not settings.rate_limit_enabled:
            return await call_next(request)

        bucket_info = resolve_bucket_and_limit(request.url.path, settings)
        if bucket_info is None:
            return await call_next(request)

        bucket_name, limit = bucket_info
        identity = resolve_rate_limit_identity(request, settings)
        redis_key = f"rl:{bucket_name}:{identity}"
        window_us = settings.rate_limit_window_seconds * 1_000_000
        now_us = time.time_ns() // 1_000
        member = f"{now_us}:{secrets.token_hex(4)}"

        try:
            redis = get_redis()
            raw_res = await redis.eval(
                SLIDING_WINDOW_LUA,
                1,
                redis_key,
                str(now_us),
                str(window_us),
                str(limit),
                member,
            )
            allowed = int(raw_res[0]) == 1
            remaining = max(0, int(raw_res[1]))
            reset_unix = int(raw_res[2])
            retry_after = max(1, int(raw_res[3]))
        except (RuntimeError, RedisError, OSError, ValueError, TypeError, IndexError):
            logger.warning("Rate limiter Redis unavailable; failing open", extra={"key": redis_key})
            return await call_next(request)

        rate_headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(reset_unix),
        }

        if not allowed:
            rate_headers["Retry-After"] = str(retry_after)
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "error": {
                        "code": "RATE_LIMIT_EXCEEDED",
                        "message": "Rate limit exceeded. Please retry later.",
                        "details": {"retry_after_seconds": retry_after},
                    }
                },
                headers=rate_headers,
            )

        response = await call_next(request)
        for header_name, header_val in rate_headers.items():
            response.headers[header_name] = header_val
        return response
