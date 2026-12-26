"""Celery application configuration for Tomato Live background workers."""

from celery import Celery
from celery.signals import worker_process_shutdown

from app.core.config import get_settings
from app.database.session import close_sync_db
from app.infrastructure.redis.client import close_sync_redis


def create_celery_app() -> Celery:
    """Build and configure the Celery application from environment settings."""
    settings = get_settings()

    celery_app = Celery(
        "tomato_live",
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
    )

    celery_app.conf.update(
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        timezone=settings.celery_timezone,
        enable_utc=True,
        task_track_started=False,
        task_ignore_result=True,
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        broker_connection_retry_on_startup=True,
        task_default_retry_delay=settings.celery_task_default_retry_delay,
        task_annotations={
            "*": {"max_retries": settings.celery_task_max_retries},
        },
        result_expires=3600,
        beat_schedule={
            "prune-stale-riders-every-30s": {
                "task": "locations.prune_stale_riders",
                "schedule": 30.0,
            },
            "sweep-offers-and-unassigned-every-5s": {
                "task": "dispatch.sweep_offers_and_unassigned",
                "schedule": 5.0,
            },
        },
    )

    celery_app.autodiscover_tasks(["app.infrastructure.celery"])
    return celery_app


@worker_process_shutdown.connect
def _dispose_worker_resources(**_kwargs: object) -> None:
    """Ensure any synchronous SQLAlchemy/Redis pools opened by a worker close cleanly."""
    close_sync_db()
    close_sync_redis()


celery_app = create_celery_app()
