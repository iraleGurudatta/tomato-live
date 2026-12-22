"""Infrastructure and stub Celery tasks."""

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


@celery_app.task(name="dispatch.enqueue_order")
def enqueue_order_dispatch(order_id: str) -> dict[str, str]:
    """Stub dispatch task queued after an order transitions ACCEPTED -> READY.

    Actual Redis GEO matching and rider offer creation will be implemented in Stage 4/5.
    """
    return {
        "status": "queued_stub",
        "task": "dispatch.enqueue_order",
        "order_id": order_id,
        "timestamp": datetime.now(tz=UTC).isoformat(),
    }
