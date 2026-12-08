"""Kafka observability (bounded labels, never ids).

Producer and consumer processes are separate from the API, so these
live on their own CollectorRegistry (`KAFKA_REGISTRY`) — whoever runs
the process can expose `render_kafka_metrics()` the same way the API
exposes /metrics. The API process additionally derives DB pull-time
Kafka gauges from the kafka_events audit table (see api/metrics.py);
this module is for the LIVE producer/consumer processes.

Cardinality hygiene (same rule as the API metrics):
  * topic labels come from the FIXED topic catalogue (6 values);
  * outcome labels are bounded enums (ingested | duplicate | dlq);
  * reasons are CLASSIFIED into a small fixed set — raw reasons,
    transaction ids and request ids are NEVER metric labels. Use the
    structured `event_id`-correlated logs (log_event) for drill-down.
"""

from __future__ import annotations

import time
from typing import Optional

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

KAFKA_REGISTRY = CollectorRegistry()

# --- producer ------------------------------------------------------------
PRODUCER_ATTEMPTED = Counter(
    "fraud_kafka_producer_messages_total",
    "Messages the producer attempted to publish, by phase",
    labelnames=("phase",),  # attempted | published | failed
    registry=KAFKA_REGISTRY,
)
PRODUCER_FAILURES = Counter(
    "fraud_kafka_producer_failures_total",
    "Publish/flush failures, by bounded reason class",
    labelnames=("reason",),  # validation | transport
    registry=KAFKA_REGISTRY,
)
PRODUCER_BATCH_LATENCY = Histogram(
    "fraud_kafka_producer_batch_seconds",
    "Time to publish+flush one batch",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
    registry=KAFKA_REGISTRY,
)
PRODUCER_CURSOR = Gauge(
    "fraud_kafka_producer_cursor_index",
    "Last durably checkpointed source index (resume point)",
    registry=KAFKA_REGISTRY,
)
PRODUCER_LAST_SUCCESS = Gauge(
    "fraud_kafka_producer_last_success_unixtime",
    "Unix time of the last confirmed (flushed) publish",
    registry=KAFKA_REGISTRY,
)

# --- consumer ------------------------------------------------------------
CONSUMER_RECEIVED = Counter(
    "fraud_kafka_consumer_messages_total",
    "Messages received from the raw topic",
    registry=KAFKA_REGISTRY,
)
CONSUMER_OUTCOMES = Counter(
    "fraud_kafka_consumer_outcomes_total",
    "Message outcomes, by bounded outcome",
    labelnames=("outcome",),  # ingested | duplicate | invalid | dlq | retried
    registry=KAFKA_REGISTRY,
)
CONSUMER_LATENCY = Histogram(
    "fraud_kafka_consumer_processing_seconds",
    "Per-message handling time (validate -> durable outcome)",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
    registry=KAFKA_REGISTRY,
)
CONSUMER_LAST_COMMITTED_OFFSET = Gauge(
    "fraud_kafka_consumer_last_committed_offset",
    "Highest Kafka offset committed after a durable outcome",
    labelnames=("topic", "partition"),
    registry=KAFKA_REGISTRY,
)
CONSUMER_LAST_SUCCESS = Gauge(
    "fraud_kafka_consumer_last_success_unixtime",
    "Unix time of the last durably-confirmed message",
    registry=KAFKA_REGISTRY,
)

# --- reliability ---------------------------------------------------------
KAFKA_AUDIT_WRITE_FAILURES = Counter(
    "fraud_kafka_audit_write_failures_total",
    "Durable kafka_events write failures (offset stays uncommitted)",
    registry=KAFKA_REGISTRY,
)
KAFKA_DLQ_REPLAYS = Counter(
    "fraud_kafka_dlq_replays_total",
    "DLQ events re-published by the controlled replay utility",
    labelnames=("phase",),  # dry_run | replayed
    registry=KAFKA_REGISTRY,
)
KAFKA_BRIDGE_EVENTS = Counter(
    "fraud_kafka_bridge_events_total",
    "Platform events streamed DB -> Kafka, by topic",
    labelnames=("topic",),
    registry=KAFKA_REGISTRY,
)

#: Bounded reason classes for metric labels (free text stays in logs).
REASON_CLASSES = ("validation", "transport")


def classify_reason(reason: str) -> str:
    """Fold a bounded reason string into a fixed metric label."""
    text = str(reason).lower()
    if "invalid" in text or "schema" in text or "validation" in text:
        return "validation"
    return "transport"


class KafkaMetrics:
    """Injectable recorder for producer/consumer/bridge/replay code.

    All label values are bounded by construction (topic catalogue,
    outcome enums, reason classes). `None` (the default everywhere)
    is a no-op: the platform runs unchanged when Kafka is disabled or
    a process chooses not to expose metrics.
    """

    def __init__(self, registry: Optional[CollectorRegistry] = None) -> None:
        # Tests may pass a throwaway registry; the module-level metrics
        # above are the default process-wide singletons.
        del registry  # singletons only — keeps the injection surface simple

    # -- producer ----------------------------------------------------
    def publish_attempted(self, topic: str) -> None:
        PRODUCER_ATTEMPTED.labels(phase="attempted").inc()

    def publish_published(self, topic: str) -> None:
        PRODUCER_ATTEMPTED.labels(phase="published").inc()
        PRODUCER_LAST_SUCCESS.set(time.time())

    def publish_failed(self, topic: str, reason_class: str) -> None:
        PRODUCER_ATTEMPTED.labels(phase="failed").inc()
        PRODUCER_FAILURES.labels(reason=reason_class).inc()

    def batch_latency(self, seconds: float) -> None:
        PRODUCER_BATCH_LATENCY.observe(max(float(seconds), 0.0))

    def flush_failed(self) -> None:
        PRODUCER_FAILURES.labels(reason="transport").inc()

    def cursor_progress(self, next_index: int) -> None:
        PRODUCER_CURSOR.set(float(next_index))

    # -- consumer ----------------------------------------------------
    def message_received(self) -> None:
        CONSUMER_RECEIVED.inc()

    def message_outcome(self, outcome: str, *, topic: str = "") -> None:
        if outcome not in ("ingested", "duplicate", "invalid", "dlq", "retried"):
            outcome = "dlq"  # bounded fallback; details live in logs
        CONSUMER_OUTCOMES.labels(outcome=outcome).inc()
        if outcome in ("ingested", "duplicate"):
            CONSUMER_LAST_SUCCESS.set(time.time())

    def processing_latency(self, seconds: float) -> None:
        CONSUMER_LATENCY.observe(max(float(seconds), 0.0))

    def offset_committed(self, topic: str, partition: int, offset: int) -> None:
        CONSUMER_LAST_COMMITTED_OFFSET.labels(topic=topic, partition=str(partition)).set(
            float(offset)
        )

    def audit_write_failed(self) -> None:
        KAFKA_AUDIT_WRITE_FAILURES.inc()

    # -- bridge / replay ----------------------------------------------
    def bridge_event(self, topic: str) -> None:
        KAFKA_BRIDGE_EVENTS.labels(topic=topic).inc()

    def dlq_replay(self, *, dry_run: bool) -> None:
        KAFKA_DLQ_REPLAYS.labels(phase="dry_run" if dry_run else "replayed").inc()


def render_kafka_metrics() -> str:
    """Prometheus exposition text for the KAFKA_REGISTRY."""
    return generate_latest(KAFKA_REGISTRY).decode("utf-8")
