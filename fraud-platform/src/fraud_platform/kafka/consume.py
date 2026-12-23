"""Kafka consumer entrypoint (U7.2 Phase B).

Independently executable:

    python -m fraud_platform.kafka.consume

Reads fraud.transactions.raw and delivers every valid event to the
EXISTING pipeline via POST /v1/transactions (runtime.build_consumer ->
KafkaTransactionConsumer + HttpApiTransactionSink): outbox -> dispatcher
-> Redis/Celery -> scoring -> decision -> LangGraph -> HITL -> PostgreSQL
audit. NO fraud logic is reimplemented here.

Wiring (all from Settings / env — FRAUD_KAFKA_ENABLED must be true for
THIS process only; the platform default stays false):
  * source     — runtime.build_source (manual commits, at-least-once)
  * publisher  — runtime.build_publisher (DLQ + validated events)
  * sink       — runtime.build_http_sink -> http://fraud-platform-api
  * audit      — EventAudit on the platform PostgreSQL (kafka_events)

Credentials: the API key comes from FRAUD_API_KEYS (secret-backed env,
never argv — arguments would leak into process listings). The DB URL
comes from FRAUD_DATABASE_URL the same way.

Signal handling: SIGINT/SIGTERM set the stop event; the consumer drains
the current poll batch, flushes its publisher, prints a JSON summary and
exits 0 (or 1 when it stopped degraded after durable-audit failures).
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import threading

from ..common.config import Settings
from ..common.db import build_engine, build_session_factory
from ..common.logging import configure_logging, log_event
from .http_metrics import start_metrics_server
from .metrics import KafkaMetrics
from .runtime import (
    KafkaDisabledError,
    build_consumer,
    build_http_sink,
    build_publisher,
    build_source,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fraud_platform.kafka.consume",
        description="Consume fraud.transactions.raw into the existing pipeline",
    )
    parser.add_argument(
        "--api-url",
        default="http://fraud-platform-api",
        help="Base URL of the fraud API (Service DNS name in-cluster, port 80)",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=9810,
        help="Prometheus /metrics + /healthz HTTP port (0 disables the endpoint)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = Settings()  # FRAUD_KAFKA_* / FRAUD_API_KEYS / FRAUD_DATABASE_URL
    configure_logging(settings.log_level)

    if not settings.api_keys:
        print("error: FRAUD_API_KEYS is required (secret-backed env, never argv)", file=sys.stderr)
        return 2

    try:
        publisher = build_publisher(settings)  # DLQ + validated events
        source = build_source(settings)  # manual commits, at-least-once
        sink = build_http_sink(settings, args.api_url, settings.api_keys[0])
    except KafkaDisabledError as exc:
        print(f"kafka disabled: {exc}", file=sys.stderr)
        return 2

    try:
        engine = build_engine(settings)
    except Exception as exc:  # noqa: BLE001 — startup wiring failure, bounded reason
        print(f"error: database engine unavailable: {type(exc).__name__}", file=sys.stderr)
        return 2
    session_factory = build_session_factory(engine)

    metrics = KafkaMetrics()
    server = start_metrics_server(args.metrics_port)

    consumer = build_consumer(
        settings,
        source=source,
        publisher=publisher,
        sink=sink,
        session_factory=session_factory,
        metrics=metrics,
    )

    stop_event = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop_event.set())

    log_event(
        "kafka_consume_started",
        status="ok",
        group_id=settings.kafka_group_id,
        topic="fraud.transactions.raw",
        api_url=args.api_url,
        batch_size=settings.kafka_batch_size,
        bootstrap_servers=settings.kafka_bootstrap_servers,
    )
    try:
        stats = consumer.run(stop_event)
    finally:
        if server is not None:
            server.shutdown()
        source.close()
        engine.dispose()

    print(json.dumps(stats.summary(), indent=2))
    degraded = stats.audit_failures >= settings.kafka_max_audit_failures
    return 1 if degraded else 0


if __name__ == "__main__":
    raise SystemExit(main())
