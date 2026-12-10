"""Worker metrics HTTP server (U7.2).

Serves ONE endpoint, GET /metrics, from the Celery worker PARENT
process (started via the celery worker_init signal, i.e. before children
fork — so scrape data is aggregated, not per-child):

  * multiprocess mode (PROMETHEUS_MULTIPROC_DIR set — the prefork stack:
    children write mmap files, the server aggregates them with a
    MultiprocessCollector): ONE registry covering every child's
    counters/gauges/histograms written to the shared directory;
  * single-process mode (e.g. --pool=solo, tests): the three in-process
    registries — CELERY_REGISTRY (task metrics), KAFKA_REGISTRY (live
    client metrics from kafka/metrics.py, finally scraped) and
    AGENT_REGISTRY (workflow metrics).

Port: FRAUD_WORKER_METRICS_PORT, default 9808 (service-internal; the
prometheus job 'fraud-workers' scrapes worker:9808 inside the compose
network — no host port, nothing can clash with the HA environment).
"""

from __future__ import annotations

import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from prometheus_client import CollectorRegistry, generate_latest

from ..kafka.metrics import KAFKA_REGISTRY
from .agent_metrics import AGENT_REGISTRY
from .celery_metrics import CELERY_REGISTRY

DEFAULT_PORT = 9808

_server_started = False


def exposition_registries() -> list[CollectorRegistry]:
    """Registries to serve, honoring multiprocess mode when configured."""
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        # Lazy import: only multiprocess mode needs it, so a plain
        # non-multiproc import (tests, --pool=solo) never touches it.
        # The class name is MultiProcessCollector (capital P) — the
        # prometheus_client pin is >=0.21, where that is the only name.
        from prometheus_client.multiprocess import MultiProcessCollector

        registry = CollectorRegistry()
        registry.register(MultiProcessCollector(registry))
        return [registry]
    return [CELERY_REGISTRY, KAFKA_REGISTRY, AGENT_REGISTRY]


def render_worker_metrics() -> bytes:
    """Concatenated Prometheus exposition for every registry in scope
    (no metric-name overlaps: fraud_celery_* / fraud_kafka_* /
    fraud_agent_* are disjoint namespaces)."""
    parts = [generate_latest(r) for r in exposition_registries()]
    return b"\n".join(part for part in parts if part)


class _MetricsHandler(BaseHTTPRequestHandler):
    """Minimal read-only handler: GET /metrics only, nothing else."""

    def do_GET(self) -> None:  # noqa: N802 — stdlib API name
        if self.path.split("?")[0].rstrip("/") not in ("/metrics", ""):
            self.send_error(404)
            return
        body = render_worker_metrics()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except BrokenPipeError:
            pass  # scraper hung up; nothing to clean up

    def log_message(self, *_: Any) -> None:  # silence per-scrape logging
        pass


def start_worker_metrics_server(
    port: int | None = None,
) -> ThreadingHTTPServer | None:
    """Start the metrics HTTP server once (idempotent). Only ever called
    from the celery worker_init signal — a plain import starts nothing."""
    global _server_started
    if _server_started:
        return None
    multiproc_dir = os.environ.get("PROMETHEUS_MULTIPROC_DIR")
    if multiproc_dir:
        # Children fork AFTER worker_init (which calls this): the shared
        # dir must exist before any child's first metric write.
        os.makedirs(multiproc_dir, exist_ok=True)
    port = port or int(os.environ.get("FRAUD_WORKER_METRICS_PORT", str(DEFAULT_PORT)))
    server = ThreadingHTTPServer(("0.0.0.0", port), _MetricsHandler)
    threading.Thread(
        target=server.serve_forever,
        daemon=True,
        name="fraud-worker-metrics",
    ).start()
    _server_started = True
    return server
