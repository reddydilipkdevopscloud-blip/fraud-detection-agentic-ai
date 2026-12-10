"""Prometheus metrics for the API process (Phase 11).

Exposition lives on GET /metrics (Prometheus text format) — the
endpoint configured in deploy/prometheus/prometheus.yml and the
Grafana dashboards in deploy/grafana.

Cardinality hygiene: the HTTP labels use ROUTE TEMPLATES
  (e.g. /v1/transactions/{transaction_id}), never raw paths, so an
  attacker cannot inflate the series count by spamming unique ids.

Worker-side counters (outbox cycles, pipeline outcomes) live in the
  worker process which Prometheus does not scrape here; the API exposes
  what a fraud-operations dashboard actually needs: traffic, ingestion,
  human decisions, and the live review-queue depth gauge."""

from __future__ import annotations

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

REGISTRY = CollectorRegistry()

HTTP_REQUESTS = Counter(
    "fraud_http_requests_total",
    "HTTP requests processed, by method/route template/status",
    labelnames=("method", "route", "status"),
    registry=REGISTRY,
)
HTTP_LATENCY = Histogram(
    "fraud_http_request_duration_seconds",
    "HTTP request latency in seconds, by route template",
    labelnames=("method", "route"),
    registry=REGISTRY,
)
TRANSACTIONS_INGESTED = Counter(
    "fraud_transactions_ingested_total",
    "Transactions newly accepted by POST /v1/transactions",
    registry=REGISTRY,
)
REVIEW_DECISIONS = Counter(
    "fraud_review_decisions_total",
    "Final human decisions recorded (humans retain final authority)",
    labelnames=("decision",),
    registry=REGISTRY,
)
INVESTIGATIONS_AWAITING = Gauge(
    "fraud_investigations_awaiting_review",
    "Investigations currently awaiting a human decision",
    registry=REGISTRY,
)

# ---------------------------------------------------------------------------
# Pull-time operations gauges (final remediation pass).
#
# Honest naming, two clearly separated SOURCES:
#   * DB-derived gauges are labeled as such and refreshed at scrape
#     time — they describe persisted state, not live process counters.
#   * fraud_celery_queue_depth is the REAL Redis LLEN of the Celery
#     queue — never a database review count wearing a queue name. It
#     is absent when the broker is not Redis or cannot be reached
#     (a scrape must never fail because a dependency is down).
# ---------------------------------------------------------------------------
MODEL_LATENCY_MS = Gauge(
    "fraud_model_latency_ms_avg",
    "Avg model scoring latency (ms) over the last 100 successful "
    "predictions (DB pull-time gauge)",
    registry=REGISTRY,
)
PREDICTIONS_BY_LABEL = Gauge(
    "fraud_model_predictions",
    "Predictions recorded, by fraud label (DB pull-time gauge)",
    labelnames=("label",),
    registry=REGISTRY,
)
SCORING_ERRORS = Gauge(
    "fraud_model_scoring_errors",
    "Scoring attempts that failed (status=error, DB pull-time gauge)",
    registry=REGISTRY,
)
PREDICTIONS_PENDING = Gauge(
    "fraud_model_predictions_pending",
    "Inference requests durably recorded but never finalized "
    "(status=pending, DB pull-time gauge) — in-flight or interrupted "
    "serving attempts left visible by the audit lifecycle",
    registry=REGISTRY,
)
INVESTIGATIONS_COMPLETED = Gauge(
    "fraud_investigations_completed",
    "Investigations completed by a human decision (DB pull-time gauge)",
    registry=REGISTRY,
)
INVESTIGATION_DURATION = Gauge(
    "fraud_investigation_duration_seconds_avg",
    "Avg seconds from investigation creation to human decision "
    "(DB pull-time gauge)",
    registry=REGISTRY,
)
REVIEW_TURNAROUND = Gauge(
    "fraud_review_turnaround_seconds_avg",
    "Avg seconds from report-ready (audit: investigation.reported) "
    "to human decision (DB pull-time gauge)",
    registry=REGISTRY,
)
QUEUE_DEPTH = Gauge(
    "fraud_celery_queue_depth",
    "Pending tasks in the Celery queue, measured LIVE as Redis LLEN "
    "(absent when the broker is not Redis/unreachable — never a DB count)",
    labelnames=("queue",),
    registry=REGISTRY,
)
BROKER_REACHABLE = Gauge(
    "fraud_broker_reachable",
    "1 when the Redis broker answered a ping at the last scrape",
    labelnames=("broker",),
    registry=REGISTRY,
)
# Read-replica health (HA initiative). Labels are the CONFIGURED
# replica endpoints (host:port) — bounded by operator config, never
# free text. Absent when no read replicas are configured.
REDIS_REPLICA_REACHABLE = Gauge(
    "fraud_redis_replica_reachable",
    "1 when a configured Redis read replica answered a ping (safe read; "
    "primary/broker health stays in fraud_broker_reachable)",
    labelnames=("replica",),
    registry=REGISTRY,
)

# Worker/outbox observability (C3). All pull-time DB gauges; labels
# are BOUNDED status enums only (never transaction ids — cardinality
# and hygiene by construction).
OUTBOX_MESSAGES = Gauge(
    "fraud_outbox_messages",
    "Transactional-outbox rows, by status (DB pull-time gauge)",
    labelnames=("status",),
    registry=REGISTRY,
)
OUTBOX_RETRYING = Gauge(
    "fraud_outbox_retrying",
    "Outbox rows PENDING with attempts > 0 — failed dispatches "
    "awaiting the next relay pass (DB pull-time gauge)",
    registry=REGISTRY,
)
DEAD_LETTER_EVENTS = Gauge(
    "fraud_dead_letter_events",
    "Outbox events dead-lettered (audit: outbox.dead_lettered) — "
    "terminal dispatch failures (DB pull-time gauge)",
    registry=REGISTRY,
)
TRANSACTIONS_BY_STATUS = Gauge(
    "fraud_transactions_by_status",
    "Transactions, by decision status (DB pull-time gauge)",
    labelnames=("status",),
    registry=REGISTRY,
)

# Kafka event-streaming observability (additive). All pull-time DB
# gauges over the kafka_events CONSUMER-AUDIT table; labels are
# bounded enums (outcome) and fixed topic names — never transaction
# or event ids. The gauges stay ABSENT when the table does not exist
# (Kafka disabled or migration 0003 not applied) — a scrape never
# fails because an optional feature is off.
KAFKA_EVENTS = Gauge(
    "fraud_kafka_events",
    "Consumed Kafka events, by outcome (DB pull-time gauge)",
    labelnames=("outcome",),
    registry=REGISTRY,
)
KAFKA_EVENTS_BY_TOPIC = Gauge(
    "fraud_kafka_events_by_topic",
    "Consumed Kafka events, by platform topic (DB pull-time gauge)",
    labelnames=("topic",),
    registry=REGISTRY,
)
KAFKA_REDELIVERIES = Gauge(
    "fraud_kafka_redelivery_attempts",
    "Consumed events that needed more than one delivery attempt "
    "(DB pull-time gauge)",
    registry=REGISTRY,
)
KAFKA_LAST_CONSUMED = Gauge(
    "fraud_kafka_last_consumed_unixtime",
    "Unix time of the newest kafka_events row (DB pull-time gauge)",
    registry=REGISTRY,
)

CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"


def _update_awaiting_gauge(session_factory) -> None:
    """Best-effort pull-time gauge: metrics must never fail a scrape."""
    try:
        from sqlalchemy import func, select

        from ..models.entities import Investigation

        session = session_factory()
        try:
            count = (
                session.execute(
                    select(func.count())
                    .select_from(Investigation)
                    .where(Investigation.status == "AWAITING_REVIEW")
                )
                .scalar_one()
            )
            INVESTIGATIONS_AWAITING.set(count)
        finally:
            session.close()
    except Exception:  # noqa: BLE001 — degraded scrape > failed scrape
        pass


def _update_prediction_gauges(session_factory) -> None:
    """Model latency + prediction distribution + scoring errors (DB)."""
    try:
        from sqlalchemy import case, func, select

        from ..models.entities import ModelPrediction

        session = session_factory()
        try:
            # Avg latency over the 100 most recent successful predictions
            # (subquery: ORDER BY/LIMIT must apply BEFORE the aggregate)
            recent = (
                select(ModelPrediction.latency_ms)
                .where(ModelPrediction.status == "ok")
                .order_by(ModelPrediction.created_at.desc())
                .limit(100)
                .subquery()
            )
            latency = session.execute(
                select(func.avg(recent.c.latency_ms))
            ).scalar_one_or_none()
            if latency is not None:
                MODEL_LATENCY_MS.set(float(latency))

            label_expr = case(
                (ModelPrediction.label == 0, "0"),
                (ModelPrediction.label == 1, "1"),
                else_="unlabeled",
            )
            rows = session.execute(
                select(func.count(), label_expr).group_by(label_expr)
            ).all()
            for total, label in rows:
                PREDICTIONS_BY_LABEL.labels(label=label).set(float(total))

            errors = (
                session.execute(
                    select(func.count())
                    .select_from(ModelPrediction)
                    .where(ModelPrediction.status == "error")
                )
                .scalar_one()
            )
            SCORING_ERRORS.set(float(errors))

            # Audit lifecycle: requests recorded but never finalized —
            # in-flight right now, or interrupted by a crash (kept as
            # visible evidence, never silently dropped).
            pending = (
                session.execute(
                    select(func.count())
                    .select_from(ModelPrediction)
                    .where(ModelPrediction.status == "pending")
                )
                .scalar_one()
            )
            PREDICTIONS_PENDING.set(float(pending))
        finally:
            session.close()
    except Exception:  # noqa: BLE001
        pass


def _update_duration_gauges(session_factory) -> None:
    """Investigation duration + human approval turnaround (DB).

    Duration: investigation.created_at -> Decision.decided_at.
    Turnaround: audit 'investigation.reported' -> Decision.decided_at
    (how long a report waited for its human).
    """
    try:
        from sqlalchemy import func, select

        from ..models.entities import AuditEvent, Decision, Investigation

        session = session_factory()
        try:
            duration = session.execute(
                select(
                    func.avg(
                        func.extract(
                            "epoch",
                            Decision.decided_at - Investigation.created_at,
                        )
                    )
                )
                .select_from(Decision)
                .join(Investigation, Investigation.id == Decision.investigation_id)
            ).scalar_one_or_none()
            if duration is not None:
                INVESTIGATION_DURATION.set(float(duration))

            reported = (
                AuditEvent.__table__
                .alias()
            )  # reported-at lookup keyed by investigation
            turnaround = session.execute(
                select(
                    func.avg(
                        func.extract(
                            "epoch",
                            Decision.decided_at - reported.c.created_at,
                        )
                    )
                )
                .select_from(Decision)
                .join(
                    reported,
                    reported.c.entity_id == Decision.investigation_id,
                )
                .where(reported.c.action == "investigation.reported")
            ).scalar_one_or_none()
            if turnaround is not None:
                REVIEW_TURNAROUND.set(float(turnaround))

            completed = (
                session.execute(
                    select(func.count())
                    .select_from(Investigation)
                    .where(Investigation.status == "COMPLETED")
                )
                .scalar_one()
            )
            INVESTIGATIONS_COMPLETED.set(float(completed))
        finally:
            session.close()
    except Exception:  # noqa: BLE001
        pass


def _update_queue_gauges(broker_url: str | None, queue_name: str | None) -> None:
    """REAL Celery queue depth via Redis LLEN + broker reachability.

    Non-Redis brokers, missing redis-py or an unreachable broker leave
    the gauges absent — the scrape still succeeds. This is deliberately
    NOT the investigations-awaiting-review count (that DB gauge keeps
    its own honest name).
    """
    if not broker_url or not broker_url.startswith("redis://"):
        return
    try:
        import redis  # provided by the celery[redis] extra

        client = redis.Redis.from_url(
            broker_url, socket_connect_timeout=1, socket_timeout=1
        )
        depth = client.llen(queue_name or "celery")
        QUEUE_DEPTH.labels(queue=queue_name or "celery").set(float(depth))
        BROKER_REACHABLE.labels(broker="redis").set(1.0)
    except Exception:  # noqa: BLE001 — absent metric, never failed scrape
        try:
            BROKER_REACHABLE.labels(broker="redis").set(0.0)
        except Exception:  # noqa: BLE001
            pass


def _replica_label(url: str) -> str:
    """Bounded metric label for a configured replica: host:port only
    (never credentials or query strings — URLs come from operator
    config, but the label stays minimal either way)."""
    try:
        from urllib.parse import urlparse

        parsed = urlparse(url)
        host = parsed.hostname or "unknown"
        port = parsed.port or 6379
        return f"{host}:{port}"
    except Exception:  # noqa: BLE001 — label must never raise
        return "unknown"


def _update_replica_gauges(read_urls) -> None:
    """Per-replica PING (a SAFE read on a read-only replica).

    Unset/empty keeps the series absent — the platform is unchanged
    when no read replicas are configured. Each probe is best-effort:
    a down replica sets its label to 0, it never fails the scrape."""
    if not read_urls:
        return
    try:
        import redis  # provided by the celery[redis] extra

        for url in read_urls[:8]:  # bounded probe fan-out per scrape
            label = _replica_label(url)
            try:
                client = redis.Redis.from_url(
                    url, socket_connect_timeout=1, socket_timeout=1
                )
                client.ping()
                REDIS_REPLICA_REACHABLE.labels(replica=label).set(1.0)
            except Exception:  # noqa: BLE001 — down replica != failed scrape
                try:
                    REDIS_REPLICA_REACHABLE.labels(replica=label).set(0.0)
                except Exception:  # noqa: BLE001
                    pass
    except ImportError:
        return


def _update_worker_gauges(session_factory) -> None:
    """Outbox/worker state (C3): statuses are bounded enums; a scrape
    never fails because the database is down (best-effort, like every
    pull-time gauge)."""
    try:
        from sqlalchemy import func, select

        from ..models.entities import AuditEvent, OutboxMessage, TransactionRecord

        session = session_factory()
        try:
            # Outbox rows grouped by status — bounded domain
            # (PENDING | DISPATCHED | FAILED).
            for status, count in session.execute(
                select(OutboxMessage.status, func.count())
                .where(OutboxMessage.status.isnot(None))
                .group_by(OutboxMessage.status)
            ).all():
                OUTBOX_MESSAGES.labels(status=status).set(float(count))

            # Rows that failed at least once and still await dispatch.
            retrying = (
                session.execute(
                    select(func.count()).select_from(OutboxMessage).where(
                        OutboxMessage.status == "PENDING",
                        OutboxMessage.attempts > 0,
                    )
                ).scalar_one()
                or 0
            )
            OUTBOX_RETRYING.set(float(retrying))

            # Terminal dead-letter events (audit trail is the event log).
            dead = (
                session.execute(
                    select(func.count()).select_from(AuditEvent).where(
                        AuditEvent.action == "outbox.dead_lettered"
                    )
                ).scalar_one()
                or 0
            )
            DEAD_LETTER_EVENTS.set(float(dead))

            # Transactions grouped by decision status — bounded domain
            # (RECEIVED | AUTO_CLEARED | APPROVED | DECLINED | ESCALATED).
            for status, count in session.execute(
                select(TransactionRecord.status, func.count())
                .where(TransactionRecord.status.isnot(None))
                .group_by(TransactionRecord.status)
            ).all():
                TRANSACTIONS_BY_STATUS.labels(status=status).set(float(count))
        finally:
            session.close()
    except Exception:
        # A DB outage degrades these gauges, never the scrape itself.
        pass


def _update_kafka_gauges(session_factory) -> None:
    """Kafka consumer-audit state from kafka_events (additive table;
    absent when Kafka was never enabled — the gauges then stay
    unexposed, like every other optional pull-time gauge)."""
    try:
        from sqlalchemy import func, select

        from ..kafka.audit import KafkaEventRecord

        session = session_factory()
        try:
            # outcome is a bounded enum: ingested | duplicate | dlq
            for outcome, count in session.execute(
                select(KafkaEventRecord.outcome, func.count())
                .where(KafkaEventRecord.outcome.isnot(None))
                .group_by(KafkaEventRecord.outcome)
            ).all():
                KAFKA_EVENTS.labels(outcome=outcome).set(float(count))

            # topic is the fixed catalogue domain (consumer writes
            # fraud.transactions.raw only)
            for topic, count in session.execute(
                select(KafkaEventRecord.topic, func.count())
                .where(KafkaEventRecord.topic.isnot(None))
                .group_by(KafkaEventRecord.topic)
            ).all():
                KAFKA_EVENTS_BY_TOPIC.labels(topic=topic).set(float(count))

            redeliveries = (
                session.execute(
                    select(func.count())
                    .select_from(KafkaEventRecord)
                    .where(KafkaEventRecord.attempts > 1)
                ).scalar_one()
                or 0
            )
            KAFKA_REDELIVERIES.set(float(redeliveries))

            newest = session.execute(
                select(func.max(KafkaEventRecord.created_at))
            ).scalar_one_or_none()
            if newest is not None:
                KAFKA_LAST_CONSUMED.set(float(newest.timestamp()))
        finally:
            session.close()
    except Exception:  # noqa: BLE001 — absent metric, never failed scrape
        pass


def render_metrics(
    session_factory=None,
    broker_url: str | None = None,
    queue_name: str | None = None,
    redis_read_urls: list | None = None,
) -> str:
    """Refresh pull-time gauges and render the exposition text."""
    if session_factory is not None:
        _update_awaiting_gauge(session_factory)
        _update_prediction_gauges(session_factory)
        _update_duration_gauges(session_factory)
        _update_worker_gauges(session_factory)
        _update_kafka_gauges(session_factory)
    _update_queue_gauges(broker_url, queue_name)
    _update_replica_gauges(redis_read_urls)
    # U7.2: agent workflow metrics from the API process (the human
    # resume path: fraud_agent_review_resumes_total, workflow_outcomes,
    # llm/rag activity when the API process runs agent code). Separate
    # registry (fraud_agent_* namespace only) appended to the same
    # scrape; dashboards aggregate across the fraud-api/fraud-workers jobs.
    from ..observability.agent_metrics import render_agent_metrics

    return generate_latest(REGISTRY).decode("utf-8") + "\n" + render_agent_metrics().decode("utf-8")
