"""Environment-based application configuration using Pydantic Settings."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed runtime settings loaded from environment variables and optional `.env` file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Application
    app_name: str = "Tomato Live"
    app_env: Literal["local", "test", "staging", "production"] = "local"
    app_debug: bool = False
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)

    # PostgreSQL connection URLs (no real credentials committed)
    database_url_async: str = Field(
        default="postgresql+asyncpg://tomato_live:change_me_local_only@localhost:5432/tomato_live",
        description="Async SQLAlchemy DSN for FastAPI (asyncpg driver).",
    )
    database_url_sync: str = Field(
        default="postgresql+psycopg://tomato_live:change_me_local_only@localhost:5432/tomato_live",
        description="Sync SQLAlchemy DSN for Celery workers and Alembic (psycopg driver).",
    )
    db_pool_size: int = Field(default=10, ge=1, le=100)
    db_max_overflow: int = Field(default=20, ge=0, le=200)
    db_echo: bool = False

    # Redis
    redis_url: str = "redis://localhost:6379/0"
    redis_socket_timeout_seconds: float = Field(default=2.0, gt=0)

    # Celery
    celery_broker_url: str = "redis://localhost:6379/1"
    celery_result_backend: str = "redis://localhost:6379/2"
    celery_timezone: str = "UTC"
    celery_task_default_retry_delay: int = Field(default=5, ge=0)
    celery_task_max_retries: int = Field(default=3, ge=0)

    # Competition feature flags & webhook secret placeholder
    enable_eval_endpoints: bool = False
    payment_webhook_secret: SecretStr = Field(
        default=SecretStr("replace_with_webhook_secret"),
        description="HMAC-SHA256 signing secret for payment webhooks.",
    )
    payment_webhook_tolerance_seconds: int = Field(
        default=300,
        ge=1,
        description="Maximum allowed absolute skew (seconds) for webhook replay protection.",
    )

    # JWT configuration placeholders (auth not implemented in foundation stage)
    jwt_secret_key: SecretStr = Field(
        default=SecretStr("replace_with_strong_random_secret"),
        description="Secret key placeholder for future JWT authentication.",
    )
    jwt_algorithm: str = "HS256"
    jwt_access_token_expire_minutes: int = Field(default=60, ge=1)

    # Domain timing & dispatch thresholds preserved for upcoming modules
    rider_location_stale_seconds: int = Field(default=60, ge=1)
    offer_expiry_seconds: int = Field(default=30, ge=1)
    dispatch_initial_radius_km: float = Field(default=5.0, gt=0)
    dispatch_max_radius_km: float = Field(default=20.0, gt=0)

    # Optional LLM configuration for AI Support (Groq OpenAI-compatible API; never hardcode keys)
    llm_provider: str = "groq"
    llm_api_key: SecretStr = Field(
        default=SecretStr(""),
        description="Optional LLM API key; empty falls back to deterministic grounded synthesis.",
    )
    llm_model: str = "llama-3.3-70b-versatile"
    llm_timeout_seconds: float = Field(default=8.0, gt=0)

    # Bonus Stage 7: Redis atomic sliding-window rate limiting
    rate_limit_enabled: bool = True
    rate_limit_window_seconds: int = Field(default=60, ge=1)
    rate_limit_default_max_requests: int = Field(default=300, ge=1)
    rate_limit_auth_max_requests: int = Field(default=30, ge=1)
    rate_limit_support_max_requests: int = Field(default=30, ge=1)

    # Bonus Stage 7: Surge-aware dispatch & 2-order route batching
    surge_enabled: bool = True
    batching_enabled: bool = True
    batch_max_pickup_distance_km: float = Field(default=0.4, ge=0)
    batch_max_detour_km: float = Field(default=1.5, ge=0)

    @field_validator("database_url_async")
    @classmethod
    def validate_async_dsn(cls, value: str) -> str:
        if not value.startswith("postgresql+asyncpg://"):
            raise ValueError("DATABASE_URL_ASYNC must use the 'postgresql+asyncpg://' scheme.")
        return value

    @field_validator("database_url_sync")
    @classmethod
    def validate_sync_dsn(cls, value: str) -> str:
        if not value.startswith("postgresql+psycopg://"):
            raise ValueError("DATABASE_URL_SYNC must use the 'postgresql+psycopg://' scheme.")
        return value


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance for the current process."""
    return Settings()
