"""Infrastructure, periodic cleanup, and async dispatch Celery tasks."""

import logging
from datetime import UTC, datetime
from typing import Any

from app.core.config import get_settings
from app.infrastructure.celery.celery_app import celery_app
from app.infrastructure.redis.client import init_sync_redis
from app.infrastructure.redis.geo import prune_stale_riders
from app.services import dispatch as dispatch_service

logger = logging.getLogger(__name__)


@celery_app.task(name="health.ping", ignore_result=False)
def health_ping() -> dict[str, str]:
    """Minimal task proving the Celery worker can consume and execute JSON tasks."""
    return {
        "status": "ok",
        "task": "health.ping",
        "timestamp": datetime.now(tz=UTC).isoformat(),
    }


@celery_app.task(name="dispatch.enqueue_order")
def enqueue_order_dispatch(order_id: str) -> dict[str, Any]:
    """Asynchronously match a READY order to the nearest eligible online rider."""
    settings = get_settings()
    redis_client = init_sync_redis(settings)
    result = dispatch_service.dispatch_order_sync(
        order_id,
        redis_client=redis_client,
        settings=settings,
    )
    logger.info("Processed dispatch.enqueue_order", extra=result)
    return result


@celery_app.task(name="dispatch.handle_offer_timeout")
def handle_offer_timeout(offer_id: str) -> dict[str, Any]:
    """Expire a timed-out PENDING offer and trigger redispatch to the next rider."""
    settings = get_settings()
    result = dispatch_service.handle_offer_timeout_sync(offer_id, settings=settings)
    logger.info("Processed dispatch.handle_offer_timeout", extra=result)
    return result


@celery_app.task(name="dispatch.sweep_offers_and_unassigned")
def sweep_offers_and_unassigned() -> dict[str, Any]:
    """Periodic 5s Beat fallback sweeper for expired offers and stranded READY orders."""
    settings = get_settings()
    result = dispatch_service.sweep_offers_and_unassigned_sync(settings=settings)
    if result["expired_offers"] or result["requeued_orders"]:
        logger.info("Dispatch sweeper recovered work", extra=result)
    return {
        "status": "ok",
        "task": "dispatch.sweep_offers_and_unassigned",
        **result,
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
