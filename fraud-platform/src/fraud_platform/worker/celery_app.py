"""Celery application factory (Phase 6).

Broker/backend are config-driven; tests and the inline dev mode run
without any broker at all. Delivery semantics are deliberately
AT-LEAST-ONCE (task_acks_late=True): a worker that dies mid-task gets
the message redelivered, and the pipeline is idempotent (duplicate
messages are skipped). We never claim exactly-once delivery.
"""

from __future__ import annotations

from celery import Celery

from ..common.config import Settings, get_settings


def create_celery_app(settings: Settings | None = None) -> Celery:
    settings = settings or get_settings()
    app = Celery(
        "fraud_platform",
        broker=settings.broker_url,
        backend=settings.result_backend,
    )
    app.conf.update(
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        task_default_queue=settings.task_default_queue,
        # at-least-once: ack AFTER execution so a crash mid-task
        # redelivers; the pipeline deduplicates on transaction status.
        task_acks_late=True,
        worker_prefetch_multiplier=1,
        broker_connection_retry_on_startup=True,
        # graceful shutdown: finish in-flight tasks, don't pick new ones
        worker_max_tasks_per_child=200,
    )
    return app


def worker_health(settings: Settings | None = None) -> dict:
    """Bounded health snapshot for probes (no secrets, no URLs)."""
    settings = settings or get_settings()
    return {
        "ok": True,
        "mode": settings.worker_mode,
        "queue": settings.task_default_queue,
    }
