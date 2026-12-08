"""Platform event bridge: EXISTING DB tables -> Kafka topics.

Streams what the existing pipeline has ALREADY durably recorded — no
second audit system, no new fraud logic — onto the analytics topics:

  model_predictions (finalized ok|error)
      -> fraud.predictions.completed
  investigations (entering HITL review)
      -> fraud.investigations.triggered
  decisions (actual human decisions)
      -> fraud.decisions.completed

Reliability / idempotency:
  * Deterministic event ids (uuid5 of topic+entity id+row version): a
    re-bridge of the same row publishes the SAME event id — downstream
    dedup (event_id / transaction_id) absorbs replays.
  * A JSON state file keeps a per-topic watermark. The watermark
    advances ONLY after publisher.flush() confirms the batch
    (at-least-once, like the producer cursor).
  * First run starts from NOW (start_from_now) — no accidental full
    history replay; operators can opt into history explicitly.
  * Bounded batches (batch_size); a poll never streams unbounded data.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from ..common.logging import log_event
from .events import EventValidationError, build_event
from .metrics import KafkaMetrics
from .topics import DECISIONS, INVESTIGATIONS, PREDICTIONS
from .transport import EventPublisher

_BRIDGE_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "fraud-platform/kafka-bridge")

#: Bridge topics (fixed; also the bounded metric label domain).
BRIDGE_TOPICS = (PREDICTIONS, INVESTIGATIONS, DECISIONS)


def _iso(value: Optional[datetime]) -> Optional[str]:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat()


def _parse_ts(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed


def _deterministic_event_id(topic: str, entity_id, version: str) -> str:
    return str(uuid.uuid5(_BRIDGE_NAMESPACE, f"{topic}:{entity_id}:{version}"))


class PlatformEventBridge:
    """Polls the existing tables and streams new rows to Kafka."""

    def __init__(
        self,
        session_factory,
        publisher: EventPublisher,
        *,
        state_path: str | Path | None = None,
        batch_size: int = 100,
        start_from_now: bool = True,
        metrics: Optional[KafkaMetrics] = None,
        log=log_event,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._session_factory = session_factory
        self._publisher = publisher
        self._state_path = Path(state_path) if state_path else None
        self._batch_size = batch_size
        self._start_from_now = start_from_now
        self._metrics = metrics
        self._log = log

    def poll(self, *, dry_run: bool = False) -> dict[str, int]:
        """One bounded pass: publish new rows per topic, flush, advance
        watermarks. dry_run lists (and counts) without publishing."""
        state = self._load_state()
        counts = {topic: 0 for topic in BRIDGE_TOPICS}
        for topic in BRIDGE_TOPICS:
            watermark = state.get("watermarks", {}).get(topic)
            rows = self._fetch_rows(topic, _parse_ts(watermark))
            for payload, entity_id, version, row_ts in rows:
                try:
                    event = build_event(
                        topic,
                        "platform-event-bridge",
                        payload,
                        event_id=_deterministic_event_id(topic, str(entity_id), version),
                    )
                except EventValidationError as exc:
                    # One malformed row must never stall the topic.
                    self._log(
                        "kafka_bridge_invalid_payload",
                        status="error",
                        topic=topic,
                        reason=exc.reason,
                    )
                    continue
                if dry_run:
                    counts[topic] += 1
                    continue
                self._publisher.publish(topic, payload["transaction_id"], event)
                counts[topic] += 1
                if self._metrics is not None:
                    self._metrics.bridge_event(topic)
                if row_ts is not None:
                    watermark = row_ts
            if not dry_run and counts[topic]:
                state.setdefault("watermarks", {})[topic] = watermark
        if dry_run:
            self._log("kafka_bridge_dry_run", status="ok", **counts)
            return counts
        self._publisher.flush()  # confirm delivery BEFORE persisting state
        self._write_state(state)
        self._log("kafka_bridge_poll_complete", status="ok", **counts)
        return counts

    # --- row fetchers (EXISTING tables; read-only) ----------------------

    def _fetch_rows(self, topic: str, watermark: Optional[datetime]):
        """Yield (payload, entity_id, version, watermark_ts) tuples for
        rows strictly NEWER than the watermark (SQL-side filter, so a
        bounded batch always contains the NEWEST eligible rows),
        oldest first."""
        from sqlalchemy import select

        from ..models.entities import (
            Decision,
            Investigation,
            ModelPrediction,
            TransactionRecord,
        )

        session = self._session_factory()
        try:
            if topic == PREDICTIONS:
                stmt = (
                    select(
                        ModelPrediction,
                        TransactionRecord.transaction_id,
                    )
                    .join(
                        TransactionRecord,
                        TransactionRecord.id == ModelPrediction.transaction_id,
                    )
                    .where(ModelPrediction.status.in_(("ok", "error")))
                )
                if watermark is not None:
                    stmt = stmt.where(ModelPrediction.updated_at > watermark)
                stmt = stmt.order_by(ModelPrediction.updated_at.asc()).limit(
                    self._batch_size
                )
                rows = []
                for prediction, transaction_id in session.execute(stmt).all():
                    rows.append(
                        (
                            {
                                "transaction_id": transaction_id,
                                "provider": prediction.provider or "unknown",
                                "label": (
                                    int(prediction.label)
                                    if prediction.label is not None
                                    else None
                                ),
                                "probability": prediction.probability,
                                "model_name": prediction.model_name,
                                "model_version": prediction.model_version,
                                "latency_ms": prediction.latency_ms,
                            },
                            prediction.id,
                            _iso(prediction.updated_at) or "",
                            _iso(prediction.updated_at),
                        )
                    )
                return rows

            if topic == INVESTIGATIONS:
                stmt = (
                    select(Investigation, TransactionRecord.transaction_id)
                    .join(
                        TransactionRecord, TransactionRecord.id == Investigation.transaction_id
                    )
                    .where(Investigation.requires_human_review.is_(True))
                )
                if watermark is not None:
                    stmt = stmt.where(Investigation.created_at > watermark)
                stmt = stmt.order_by(Investigation.created_at.asc()).limit(
                    self._batch_size
                )
                rows = []
                for investigation, transaction_id in session.execute(stmt).all():
                    rows.append(
                        (
                            {
                                "transaction_id": transaction_id,
                                "thread_id": investigation.thread_id,
                                "status": investigation.status or "PENDING",
                                "requires_human_review": True,
                            },
                            investigation.id,
                            _iso(investigation.created_at) or "",
                            _iso(investigation.created_at),
                        )
                    )
                return rows

            if topic == DECISIONS:
                stmt = (
                    select(Decision, TransactionRecord.transaction_id)
                    .join(
                        TransactionRecord, TransactionRecord.id == Decision.transaction_id
                    )
                    .where(Decision.decided_at.isnot(None))
                )
                if watermark is not None:
                    stmt = stmt.where(Decision.decided_at > watermark)
                stmt = stmt.order_by(Decision.decided_at.asc()).limit(self._batch_size)
                rows = []
                for decision, transaction_id in session.execute(stmt).all():
                    rows.append(
                        (
                            {
                                "transaction_id": transaction_id,
                                "decision": decision.decision,
                                "reviewer": decision.reviewer or "reviewer-client",
                            },
                            decision.id,
                            _iso(decision.decided_at) or "",
                            _iso(decision.decided_at),
                        )
                    )
                return rows

            raise ValueError(f"unsupported bridge topic: {topic}")
        finally:
            session.close()

    # --- watermark state -------------------------------------------------

    def _load_state(self) -> dict:
        if self._state_path is None or not self._state_path.exists():
            if self._start_from_now:
                return {
                    "watermarks": {
                        topic: datetime.now(timezone.utc).isoformat()
                        for topic in BRIDGE_TOPICS
                    }
                }
            return {"watermarks": {}}
        try:
            state = json.loads(self._state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self._log(
                "kafka_bridge_state_unreadable", status="warn", path=str(self._state_path)
            )
            return {"watermarks": {}}
        if not isinstance(state, dict):
            return {"watermarks": {}}
        return state

    def _write_state(self, state: dict) -> None:
        if self._state_path is None:
            return
        state["updated_at"] = datetime.now(timezone.utc).isoformat()
        try:
            self._state_path.write_text(json.dumps(state), encoding="utf-8")
        except OSError:
            self._log(
                "kafka_bridge_state_unwritable", status="warn", path=str(self._state_path)
            )
