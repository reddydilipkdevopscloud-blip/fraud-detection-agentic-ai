"""Celery worker Prometheus instrumentation (U7.2).

Full task/worker telemetry for the fraud-platform worker process —
queue depth alone (the pre-existing fraud_celery_queue_depth gauge on
the API) is NOT worker observability. Metrics live on their own
CELERY_REGISTRY so this module is importable anywhere (tests, the API)
without registering anything on the API's registry; the WORKER exposes
them through observability.worker_metrics (worker_init signal).

Signal-based (exact, per execution):
  fraud_celery_tasks_total{task,status}      started/succeeded/failed/retried
  fraud_celery_task_duration_seconds{task}   success durations
  fraud_celery_active_tasks{task}            prerun/postrum delta (livesum)
  fraud_celery_worker_heartbeats_total        worker_heartbeat signal
  fraud_celery_worker_starts_total            worker_ready signal

Inspect-based (best-effort, 30s loop, started only in a real worker):
  fraud_celery_workers_reachable    1/0 (0 also when no worker answers)
  fraud_celery_workers_online       count from inspect().stats()
  fraud_celery_reserved_tasks       prefetched-but-not-executing; set to
                                    NaN when inspect is unavailable — an
                                    HONEST 'unavailable', never a fake 0.

Cardinality hygiene: task labels come from the fixed task catalogue
(fraud.process_transaction, fraud.dispatch_outbox,
fraud.process_investigations); states are bounded Celery enums.
"""

from __future__ import annotations

import threading
import time
from typing import Any

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

CELERY_REGISTRY = CollectorRegistry()

TASKS = Counter(
    "fraud_celery_tasks_total",
    "Celery task lifecycle events, by task and status",
    labelnames=("task", "status"),  # started|succeeded|failed|retried
    registry=CELERY_REGISTRY,
)
TASK_DURATION = Histogram(
    "fraud_celery_task_duration_seconds",
    "Task execution seconds (successes only), by task",
    labelnames=("task",),
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0, 300.0),
    registry=CELERY_REGISTRY,
)
ACTIVE = Gauge(
    "fraud_celery_active_tasks",
    "Currently executing tasks (prerun/postrum signal delta), by task",
    labelnames=("task",),
    multiprocess_mode="livesum",
    registry=CELERY_REGISTRY,
)
RESERVED = Gauge(
    "fraud_celery_reserved_tasks",
    "Reserved (prefetched, not yet executing) tasks via periodic worker "
    "inspect(); NaN = inspect unavailable (no reachable worker/broker)",
    multiprocess_mode="livesum",
    registry=CELERY_REGISTRY,
)
WORKERS_REACHABLE = Gauge(
    "fraud_celery_workers_reachable",
    "1 = the worker inspect() probe succeeded, 0 = unreachable",
    registry=CELERY_REGISTRY,
)
WORKERS_ONLINE = Gauge(
    "fraud_celery_workers_online",
    "Workers responding to inspect() (hostname count from stats())",
    registry=CELERY_REGISTRY,
)
HEARTBEATS = Counter(
    "fraud_celery_worker_heartbeats_total",
    "Worker heartbeat events (one per worker per heartbeat interval)",
    registry=CELERY_REGISTRY,
)
WORKER_STARTS = Counter(
    "fraud_celery_worker_starts_total",
    "Worker process starts (worker_ready signal)",
    registry=CELERY_REGISTRY,
)

INSPECT_INTERVAL_SECONDS = 30.0
_inspect_thread_started = threading.Event()
_setup_done = False


# ---- signal handlers (plain functions → unit-testable without Celery) ------


def handle_task_prerun(task: Any = None, **_: Any) -> None:
    """task_prerun: count the start and raise the active gauge."""
    if task is None:
        return
    TASKS.labels(task=task.name, status="started").inc()
    ACTIVE.labels(task=task.name).inc()


def handle_task_postrun(task: Any = None, state: str | None = None, **_: Any) -> None:
    """task_postrun: terminal state per attempt (SUCCESS / FAILURE /
    RETRY), lower the active gauge, observe success duration."""
    if task is None:
        return
    name = task.name
    # Map the raw celery state onto the documented bounded enum
    # (started|succeeded|failed|retried) — never free-form text labels;
    # unknown states fold into a lowercased state string, still bounded
    # by the celery runtime's own state vocabulary.
    status = {
        "SUCCESS": "succeeded",
        "FAILURE": "failed",
        "RETRY": "retried",
    }.get(state or "", (state or "unknown").lower())
    TASKS.labels(task=name, status=status).inc()
    try:
        ACTIVE.labels(task=name).dec()
    except Exception:  # never fail the postrun path on instrumentation
        pass
    started = getattr(getattr(task, "request", None), "time_start", None)
    if status == "success" and started:
        try:
            TASK_DURATION.labels(task=name).observe(time.time() - started)
        except Exception:
            pass


def handle_worker_ready(**_: Any) -> None:
    WORKER_STARTS.inc()


def handle_worker_heartbeat(**_: Any) -> None:
    HEARTBEATS.inc()


# ---- inspect-based gauges (started only inside a real worker) --------------


def _inspect_once(app: Any) -> None:
    """One inspect probe; every failure is an HONEST metric (0 / NaN),
    never a silent skip."""
    try:
        insp = app.control.inspect(timeout=5)
        stats = insp.stats()
        if not stats:
            raise RuntimeError("no worker responded to inspect")
        WORKERS_REACHABLE.set(1)
        WORKERS_ONLINE.set(len(stats))
        reserved = insp.reserved() or {}
        RESERVED.set(sum(len(v) for v in reserved.values()))
    except Exception:
        WORKERS_REACHABLE.set(0)
        RESERVED.set(float("nan"))


def _inspect_loop(app: Any, interval: float) -> None:
    while True:
        _inspect_once(app)
        time.sleep(interval)


def start_inspect_thread(app: Any) -> None:
    """Start the inspect loop once (idempotent)."""
    if _inspect_thread_started.is_set():
        return
    _inspect_thread_started.set()
    threading.Thread(
        target=_inspect_loop,
        args=(app, INSPECT_INTERVAL_SECONDS),
        daemon=True,
        name="fraud-celery-inspect",
    ).start()


def setup_celery_metrics(app: Any) -> None:
    """Connect Celery signals (idempotent — worker and beat both import
    celery_entry). Importing this module (tests, API, beat) is
    brokerless-safe: the metrics HTTP server and inspect gauges start
    ONLY inside a real worker process (worker_init signal)."""
    global _setup_done
    if _setup_done:
        return
    _setup_done = True

    from celery import signals

    signals.task_prerun.connect(handle_task_prerun)
    signals.task_postrun.connect(handle_task_postrun)
    signals.worker_ready.connect(handle_worker_ready)
    # The worker heartbeat signal is `heartbeat_sent` (dispatched by
    # celery.worker.heartbeat every beat) — there is no `worker_heartbeat`
    # attribute on celery.signals (verified against celery 5.7.0).
    signals.heartbeat_sent.connect(handle_worker_heartbeat)

    def _on_worker_init(**_: Any) -> None:
        from .worker_metrics import start_worker_metrics_server

        start_worker_metrics_server()
        start_inspect_thread(app)

    # weak=False is REQUIRED here: _on_worker_init is a local closure, and
    # celery's default weak-reference registration lets it be garbage-
    # collected as soon as this function returns — worker_init then
    # dispatches to nothing and the worker metrics server on :9808 never
    # starts (U8-P3 root cause). The module-level handlers above are
    # immune: this module holds strong references to them for the life of
    # the process.
    signals.worker_init.connect(_on_worker_init, weak=False)


def render_celery_metrics() -> bytes:
    """Exposition for CELERY_REGISTRY (tests; the worker serves this via
    observability.worker_metrics)."""
    return generate_latest(CELERY_REGISTRY)
