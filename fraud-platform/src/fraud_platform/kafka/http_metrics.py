"""Minimal HTTP exposure for live Kafka producer/consumer processes.

The producer and consumer entrypoints run as their own processes (not
the FastAPI app), so they expose their Prometheus metrics themselves:
GET /metrics renders the KAFKA_REGISTRY exposition (render_kafka_metrics)
and GET /healthz answers 200 while the process is alive. Nothing else is
served; request logging is silenced to keep stdout for structured logs.

The server runs as a daemon thread owned by the CLI process — on SIGINT/
SIGTERM the entrypoint stops the workload first and then shuts this down
(metrics rendered until the last moment, never a partial scrape state).
"""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .metrics import render_kafka_metrics

_METRICS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


class _MetricsHandler(BaseHTTPRequestHandler):
    """GET /metrics | /healthz — read-only, no request body handling."""

    def do_GET(self) -> None:  # noqa: N802 — http.server API
        if self.path == "/metrics":
            body = render_kafka_metrics().encode("utf-8")
            self._respond(200, _METRICS_CONTENT_TYPE, body)
        elif self.path in ("/healthz", "/health"):
            self._respond(200, "text/plain; charset=utf-8", b"ok\n")
        else:
            self._respond(404, "text/plain; charset=utf-8", b"not found\n")

    def _respond(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        # Silence default request logging (stdout carries structured logs).
        return


def start_metrics_server(port: int) -> ThreadingHTTPServer | None:
    """Start the metrics/health endpoint on a daemon thread.

    Returns the server (caller calls .shutdown() on graceful stop), or
    None when port <= 0 (endpoint disabled).
    """
    if port <= 0:
        return None
    server = ThreadingHTTPServer(("0.0.0.0", port), _MetricsHandler)
    server.daemon_threads = True
    thread = threading.Thread(
        target=server.serve_forever,
        name=f"kafka-metrics-http-{port}",
        daemon=True,
    )
    thread.start()
    return server
