"""Redis Pub/Sub helpers for real-time order tracking fan-out."""

import json
import logging
from typing import Any

from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

ORDER_TRACK_CHANNEL_PREFIX = "track:order:"


def order_track_channel(order_id: str) -> str:
    """Return the Redis Pub/Sub channel name for a specific order."""
    return f"{ORDER_TRACK_CHANNEL_PREFIX}{order_id}"


async def publish_tracking_events_async(
    redis: AsyncRedis,
    events_by_order: dict[str, dict[str, Any]],
) -> None:
    """Best-effort pipelined async publish of tracking events to `track:order:{order_id}`."""
    if not events_by_order:
        return
    try:
        pipe = redis.pipeline(transaction=False)
        for order_id, event in events_by_order.items():
            pipe.publish(order_track_channel(order_id), json.dumps(event))
        await pipe.execute()
    except (RedisError, OSError):
        logger.warning(
            "Failed to publish async tracking events",
            extra={"order_count": len(events_by_order)},
        )


def publish_tracking_events_sync(
    redis: SyncRedis,
    events_by_order: dict[str, dict[str, Any]],
) -> None:
    """Best-effort pipelined sync publish of tracking events to `track:order:{order_id}`."""
    if not events_by_order:
        return
    try:
        pipe = redis.pipeline(transaction=False)
        for order_id, event in events_by_order.items():
            pipe.publish(order_track_channel(order_id), json.dumps(event))
        pipe.execute()
    except (RedisError, OSError):
        logger.warning(
            "Failed to publish sync tracking events",
            extra={"order_count": len(events_by_order)},
        )
