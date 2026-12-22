"""Infrastructure, periodic cleanup, and stub Celery tasks."""

import logging
from datetime import UTC, datetime
from typing import Any

from app.core.config import get_settings
from app.infrastructure.celery.celery_app import celery_app
from app.infrastructure.redis.client import init_sync_redis
from app.infrastructure.redis.geo import prune_stale_riders

logger = logging.getLogger(__name__)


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

    Actual Redis GEO matching and rider offer creation will be implemented in Stage 5.
    """
    return {
        "status": "queued_stub",
        "task": "dispatch.enqueue_order",
        "order_id": order_id,
        "timestamp": datetime.now(tz=UTC).isoformat(),
    }


@celery_app.task(name="locations.prune_stale_riders")
def prune_stale_riders_task(batch_size: int = 200) -> dict[str, Any]:
    """Periodic Celery Beat task removing offline riders from the Redis GEO index."""
    settings = get_settings()
    redis_client = init_sync_redis(settings)
    pruned_count = prune_stale_riders(redis_client, batch_size=batch_size)
    logger.info(
        "Pruned stale riders from GEO index",
        extra={"pruned_count": pruned_count, "batch_size": batch_size},
    )
    return {
        "status": "ok",
        "task": "locations.prune_stale_riders",
        "pruned_count": pruned_count,
        "timestamp": datetime.now(tz=UTC).isoformat(),
    }
