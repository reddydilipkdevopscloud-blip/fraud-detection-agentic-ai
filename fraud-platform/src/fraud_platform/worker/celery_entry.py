"""Celery entrypoint (Phase 10): app instance, tasks, beat schedule.

Production invocation (docker-compose / Kubernetes):

    celery -A fraud_platform.worker.celery_entry worker --concurrency=2
    celery -A fraud_platform.worker.celery_entry beat

Importing this module builds the Celery app from environment settings
WITHOUT connecting anywhere (Celery connects lazily), so unit tests can
import it safely without a broker.

Tasks:
  fraud.process_transaction — one outbox-published transaction: the
      Phase 6 pipeline (score → decide → route). At-least-once +
      idempotent; after the retry budget the failure is dead-lettered
      (audit event; the transaction stays RECEIVED for re-drive).
  fraud.dispatch_outbox    — beat-driven (5s): claims PENDING outbox
      rows (SKIP LOCKED) and publishes fraud.process_transaction.
  fraud.process_investigations — beat-driven (15s): runs the Phase 7
      LangGraph workflow for PENDING investigations up to the human
      interrupt. Uses the REAL LLM + RAG retriever + PG checkpointer
      (settings-driven; degrades fail-safe — never auto-clears).
"""

from __future__ import annotations

from ..common.config import get_settings
from ..observability.celery_metrics import setup_celery_metrics
from .celery_app import create_celery_app

settings = get_settings()
app = create_celery_app(settings)

# U7.2: task/worker Prometheus telemetry (fraud_celery_*). Import-safe
# without a broker; the metrics HTTP server and inspect loop start
# ONLY inside a real worker process (worker_init signal).
setup_celery_metrics(app)

_engine = None
_session_factory = None


def _sessions():
    """One engine + session factory per worker process (lazy)."""
    global _engine, _session_factory
    if _session_factory is None:
        from ..common.db import build_engine, build_session_factory

        _engine = build_engine(settings)
        _session_factory = build_session_factory(_engine)
    return _session_factory


@app.task(
    name="fraud.process_transaction",
    bind=True,
    max_retries=None,  # set below from settings
)
def process_transaction(self, transaction_id: str) -> dict:
    from ..common.logging import classify_error
    from .tasks import dead_letter, run_transaction_pipeline

    max_retries = settings.task_max_retries
    try:
        return run_transaction_pipeline(transaction_id, _sessions())
    except Exception as exc:
        if self.request.retries >= max_retries:
            # Retry budget exhausted: dead-letter in the data, ack the
            # message (the transaction stays RECEIVED for a re-drive).
            reason = classify_error(exc)
            dead_letter(transaction_id, reason, _sessions())
            return {
                "transaction_id": transaction_id,
                "outcome": "dead_lettered",
                "reason": reason,
            }
        raise self.retry(exc=exc, countdown=5) from exc


@app.task(name="fraud.dispatch_outbox")
def dispatch_outbox() -> dict:
    from .dispatcher import dispatch_pending_outbox, make_celery_publisher

    stats = dispatch_pending_outbox(
        _sessions(), make_celery_publisher(app), settings=settings
    )
    return {
        "claimed": stats.claimed,
        "dispatched": stats.dispatched,
        "publish_failures": stats.publish_failures,
        "dead_lettered": stats.dead_lettered,
    }


@app.task(name="fraud.process_investigations")
def process_investigations() -> dict:
    from ..investigation import process_pending_investigations

    stats = process_pending_investigations(_sessions(), settings=settings)
    return {
        "claimed": stats.claimed,
        "reported": stats.reported,
        "failed": stats.failed,
    }


app.conf.timezone = "UTC"
app.conf.beat_schedule = {
    "fraud-dispatch-outbox": {
        "task": "fraud.dispatch_outbox",
        "schedule": 5.0,
        "options": {"expires": 20},
    },
    "fraud-process-investigations": {
        "task": "fraud.process_investigations",
        "schedule": 15.0,
        "options": {"expires": 60},
    },
}
