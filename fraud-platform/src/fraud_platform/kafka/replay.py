"""Controlled DLQ inspection + replay utilities.

DLQ events are inspected from the DURABLE kafka_events index
(outcome='dlq' rows: reason, attempts, broker coordinates, lineage).
The original event payloads are deliberately NOT duplicated there —
the transactions/predictions tables remain the only audit of record —
so replay re-publishes ORIGINAL event envelopes supplied by the
operator (exported from the producing system, or re-derived from the
PaySim source whose deterministic transaction ids make re-publish
safe). Every replay is:

  * bounded (limit) — never an auto-replay of the whole DLQ;
  * previewable (dry_run lists exactly what would be re-published);
  * idempotent downstream — a fresh event_id per replay attempt, with
    the SAME transaction_id, so the existing API's unique constraint
    turns any double-delivery into a duplicate 200, never a double
    ingest.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from ..common.logging import log_event
from .events import RAW, EventValidationError, validate_event
from .metrics import KafkaMetrics
from .topics import RAW as RAW_TOPIC  # noqa: F401 — re-exported for callers
from .transport import EventPublisher

_REPLAY_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "fraud-platform/kafka-replay")


def replay_event_id(original_event_id: str, attempt: int) -> str:
    """Deterministic fresh id per (original event, replay attempt) —
    the SAME replay command retried twice is idempotent; a later,
    different attempt gets a new id (the DLQ row for the original
    stays untouched)."""
    return str(
        uuid.uuid5(_REPLAY_NAMESPACE, f"{original_event_id}:{int(attempt)}")
    )


def list_dlq_events(
    session_factory,
    *,
    limit: int = 50,
    reason: Optional[str] = None,
    since: Optional[datetime] = None,
) -> list[dict]:
    """Bounded inspection of dead-lettered events (kafka_events,
    outcome='dlq'), newest first. `reason` matches the bounded
    dlq_reason exactly; `since` filters on consumed-at."""
    from sqlalchemy import select

    from .audit import KafkaEventRecord

    if limit <= 0:
        raise ValueError("limit must be positive")
    session = session_factory()
    try:
        stmt = (
            select(KafkaEventRecord)
            .where(KafkaEventRecord.outcome == "dlq")
            .order_by(KafkaEventRecord.created_at.desc())
            .limit(limit)
        )
        if reason:
            stmt = stmt.where(KafkaEventRecord.dlq_reason == reason)
        if since is not None:
            stmt = stmt.where(KafkaEventRecord.created_at >= since)
        rows = session.execute(stmt).scalars().all()
        return [
            {
                "event_id": row.event_id,
                "transaction_id": row.transaction_id,
                "source_dataset": row.source_dataset,
                "reason": row.dlq_reason,
                "attempts": row.attempts,
                "topic": row.topic,
                "partition": row.topic_partition,
                "offset": row.kafka_offset,
                "consumed_at": row.created_at.isoformat()
                if row.created_at
                else None,
            }
            for row in rows
        ]
    finally:
        session.close()


def replay_events(
    publisher: EventPublisher,
    events: list[dict | bytes | str],
    *,
    attempt: int = 1,
    dry_run: bool = False,
    metrics: Optional[KafkaMetrics] = None,
    log=log_event,
) -> dict:
    """Re-publish ORIGINAL raw-event envelopes to fraud.transactions.raw.

    Each event is re-validated first (a replay must never bypass the
    schema contract); invalid envelopes are rejected and listed, never
    published. Returns {validated, rejected, published} counts. NEVER
    call with an unbounded list — replay is controlled by design."""
    validated: list[tuple[str, str, dict]] = []
    rejected: list[str] = []
    for raw in events:
        try:
            event = validate_event(raw, expected_type=RAW)
        except EventValidationError as exc:
            rejected.append(exc.reason)
            continue
        original_id = str(event["event_id"])
        validated.append(
            (replay_event_id(original_id, attempt), event["data"]["transaction_id"], event)
        )

    if dry_run:
        if metrics is not None:
            metrics.dlq_replay(dry_run=True)
        log(
            "kafka_dlq_replay_dry_run",
            status="ok",
            validated=len(validated),
            rejected=len(rejected),
        )
        return {
            "validated": len(validated),
            "rejected": len(rejected),
            "published": 0,
        }

    published = 0
    for new_event_id, transaction_id, event in validated:
        replayed = dict(event)
        replayed["event_id"] = new_event_id
        publisher.publish(RAW, transaction_id, replayed)
        published += 1
        if metrics is not None:
            metrics.dlq_replay(dry_run=False)
    publisher.flush()  # confirm before reporting success
    log(
        "kafka_dlq_replay_complete",
        status="ok",
        validated=len(validated),
        rejected=len(rejected),
        published=published,
    )
    return {
        "validated": len(validated),
        "rejected": len(rejected),
        "published": published,
    }
