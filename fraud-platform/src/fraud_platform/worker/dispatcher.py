"""Transactional-outbox dispatcher (Phase 6).

Claims PENDING rows with SELECT ... FOR UPDATE SKIP LOCKED so
multiple dispatchers can run concurrently without double-claiming,
publishes each row, then marks it DISPATCHED in the same transaction.

AT-LEAST-ONCE: a row is DISPATCHED once its message is handed to the
broker — a task that later fails is retried/dead-lettered by the
worker layer, never silently dropped. Publishing failures leave the
row PENDING with attempts+1 for the next cycle; rows exceeding
dispatch_max_attempts are parked as FAILED with an audit event.

The `publisher` is injectable: the Celery mode sends an async task;
the inline mode (dev / tests / no-Redis fallback) calls the pipeline
function directly through the same claim path.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from ..common.config import Settings, get_settings
from ..common.logging import classify_error, log_event
from ..models.entities import AuditEvent, OutboxMessage


@dataclass
class DispatchStats:
    claimed: int = 0
    dispatched: int = 0
    publish_failures: int = 0
    dead_lettered: int = 0


def dispatch_pending_outbox(
    session_factory: sessionmaker,
    publisher,
    *,
    batch_size: int | None = None,
    max_attempts: int | None = None,
    settings: Settings | None = None,
) -> DispatchStats:
    settings = settings or get_settings()
    batch_size = batch_size or settings.dispatch_batch_size
    max_attempts = max_attempts or settings.dispatch_max_attempts
    stats = DispatchStats()

    session = session_factory()
    try:
        rows = (
            session.execute(
                select(OutboxMessage)
                .where(OutboxMessage.status == "PENDING")
                .with_for_update(skip_locked=True)
                .order_by(OutboxMessage.created_at)
                .limit(batch_size)
            )
            .scalars()
            .all()
        )
        stats.claimed = len(rows)

        for row in rows:
            row.attempts += 1
            if row.attempts > max_attempts:
                # Dead-letter in the data: FAILED + audit event. Never
                # silently dropped.
                row.status = "FAILED"
                stats.dead_lettered += 1
                session.add(
                    AuditEvent(
                        entity_type="outbox",
                        entity_id=row.aggregate_id,
                        action="outbox.dead_lettered",
                        actor="dispatcher",
                        details={
                            "transaction_id": row.payload.get("transaction_id"),
                            "event_type": row.event_type,
                            "attempts": row.attempts,
                        },
                    )
                )
                log_event(
                    "outbox_dead_lettered",
                    status="error",
                    transaction_id=row.payload.get("transaction_id"),
                    attempts=row.attempts,
                )
                continue

            try:
                publisher(row)
            except Exception as exc:
                stats.publish_failures += 1
                log_event(
                    "outbox_publish_failed",
                    status="error",
                    error=classify_error(exc),
                    attempts=row.attempts,
                )
                continue

            row.status = "DISPATCHED"
            row.dispatched_at = datetime.now(timezone.utc)
            stats.dispatched += 1

        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()

    if stats.claimed:
        log_event(
            "outbox_dispatch_cycle",
            status="ok",
            claimed=stats.claimed,
            dispatched=stats.dispatched,
            publish_failures=stats.publish_failures,
            dead_lettered=stats.dead_lettered,
        )
    return stats


def process_pending(
    session_factory: sessionmaker,
    *,
    settings: Settings | None = None,
) -> DispatchStats:
    """Inline mode (FRAUD_WORKER_MODE=inline): no broker. Claim PENDING
    rows through the same SKIP LOCKED path and run the pipeline directly
    in-process — dev, tests and the no-Redis fallback all use this."""
    from .tasks import run_transaction_pipeline

    def publisher(row: OutboxMessage) -> None:
        run_transaction_pipeline(row.payload["transaction_id"], session_factory)

    return dispatch_pending_outbox(session_factory, publisher, settings=settings)


def make_celery_publisher(celery_app=None):
    """Celery-mode publisher: send the transaction id as a task."""
    if celery_app is None:
        from .celery_app import create_celery_app

        celery_app = create_celery_app()

    def publisher(row: OutboxMessage) -> None:
        celery_app.send_task(
            "fraud.process_transaction",
            kwargs={"transaction_id": row.payload["transaction_id"]},
            queue=celery_app.conf.task_default_queue,
        )

    return publisher
