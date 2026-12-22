"""Minimal infrastructure Celery tasks (no business or dispatch logic yet)."""

from datetime import UTC, datetime

from app.infrastructure.celery.celery_app import celery_app


@celery_app.task(name="health.ping")
def health_ping() -> dict[str, str]:
    """Minimal task proving the Celery worker can consume and execute JSON tasks."""
    return {
        "status": "ok",
        "task": "health.ping",
        "timestamp": datetime.now(tz=UTC).isoformat(),
    }
