"""Kafka transaction consumer (Phase 4): Kafka -> EXISTING pipeline.

The consumer re-implements NO fraud logic. It reads
fraud.transactions.raw, validates and deduplicates events, and hands
each valid transaction to the EXISTING ingestion entry point over the
same HTTP contract an external banking client uses:

    Kafka -> validate -> dedupe -> POST /v1/transactions
        -> (existing outbox -> dispatcher -> Redis/Celery -> scoring
           via the existing Model Serving provider -> decision ->
           LangGraph investigation -> HITL -> PostgreSQL audit)

Reliability contract (at-least-once, idempotent downstream):
* Offsets commit only AFTER the event is ingested (2xx) or
  dead-lettered — a crash in between causes redelivery, which the
  transaction_id unique constraint turns into a 200-duplicate.
* Invalid events and non-retryable (4xx) failures go to
  fraud.transactions.dlq immediately; retry-exhausted events too. A
  poison pill never blocks the partition.
* Transient failures (network, 5xx) retry with exponential backoff up
  to max_retries.
* Duplicate event_ids (broker redelivery) are skipped and committed.
* A failing DURABLE audit write leaves the offset uncommitted — the
  event is redelivered, and the consumer stops after
  max_audit_failures consecutive failures (never silent, never a
  hot loop).
"""

from __future__ import annotations

import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Protocol

import httpx

from ..common.logging import log_event
from .audit import EventAudit, KafkaAuditError
from .events import (
    REQUEST_FIELDS,
    EventValidationError,
    build_event,
    validate_event,
)
from .metrics import KafkaMetrics
from .topics import DLQ, RAW, VALIDATED
from .transport import (
    EventPublisher,
    EventSource,
    ReceivedMessage,
    TransportError,
)


@dataclass(frozen=True)
class SinkResult:
    status_code: int  # 0 = transport error (retryable)
    duplicate: bool = False
    error: str | None = None


class TransactionSink(Protocol):
    def deliver(self, request: dict) -> SinkResult: ...


class HttpApiTransactionSink:
    """Delivers events to the EXISTING POST /v1/transactions endpoint
    (X-API-Key auth, idempotent). One attempt per call; the consumer
    owns the retry policy. 4xx => non-retryable, 5xx/transport error =>
    retryable. `transport` is injectable for tests (httpx ASGITransport
    runs the real app in-process)."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout_seconds: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not api_key:
            raise ValueError("api_key is required")
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            headers={"X-API-Key": api_key, "Content-Type": "application/json"},
            timeout=timeout_seconds,
            transport=transport,
        )

    def deliver(self, request: dict) -> SinkResult:
        try:
            response = self._http.post("/v1/transactions", json=request)
        except httpx.HTTPError as exc:
            return SinkResult(status_code=0, error=type(exc).__name__)
        duplicate = False
        if response.status_code == 200:
            try:
                duplicate = bool(response.json().get("duplicate", False))
            except ValueError:
                duplicate = False
        error = None if response.status_code < 400 else f"http_{response.status_code}"
        return SinkResult(status_code=response.status_code, duplicate=duplicate, error=error)


@dataclass
class ConsumerStats:
    started_at: datetime
    consumed: int = 0
    ingested: int = 0
    duplicates: int = 0
    invalid: int = 0
    dlq: int = 0
    retries: int = 0
    audit_failures: int = 0
    finished_at: datetime | None = None

    def summary(self) -> dict:
        return {
            "consumed": self.consumed,
            "ingested": self.ingested,
            "duplicates": self.duplicates,
            "invalid": self.invalid,
            "dlq": self.dlq,
            "retries": self.retries,
            "audit_failures": self.audit_failures,
        }


class KafkaTransactionConsumer:
    """Consumes fraud.transactions.raw into the existing platform."""

    def __init__(
        self,
        source: EventSource,
        publisher: EventPublisher,
        *,
        sink: TransactionSink,
        audit: EventAudit | None = None,
        group_id: str = "fraud-transaction-consumer",
        batch_size: int = 100,
        poll_timeout_seconds: float = 1.0,
        max_retries: int = 3,
        backoff_base_seconds: float = 0.2,
        idle_sleep_seconds: float = 0.05,
        max_audit_failures: int = 5,
        metrics: KafkaMetrics | None = None,
        log=log_event,
        sleep=time.sleep,
        monotonic=time.monotonic,
    ) -> None:
        self._source = source
        self._publisher = publisher
        self._sink = sink
        self._audit = audit
        self._group_id = group_id
        self._batch_size = batch_size
        self._poll_timeout_seconds = poll_timeout_seconds
        self._max_retries = max_retries
        self._backoff_base = backoff_base_seconds
        self._idle_sleep = idle_sleep_seconds
        self._max_audit_failures = max_audit_failures
        self._metrics = metrics
        self._log = log
        self._sleep = sleep
        self._monotonic = monotonic
        self._stats = ConsumerStats(started_at=datetime.now(timezone.utc))

    @property
    def stats(self) -> ConsumerStats:
        return self._stats

    def run(self, stop_event: threading.Event | None = None) -> ConsumerStats:
        """Poll/handle loop until stopped. With stop pre-set, drains
        everything already available and exits (test/batch mode).

        The returned (and `.stats`) counters describe THIS run only —
        run() resets them at entry, so a reused consumer instance
        reports its own outcomes, never those of earlier runs."""
        self._stats = ConsumerStats(started_at=datetime.now(timezone.utc))
        while True:
            messages = self._safe_poll()
            if messages:
                for message in messages:
                    started = self._monotonic()
                    self._handle(message)
                    if self._metrics is not None:
                        self._metrics.processing_latency(
                            self._monotonic() - started
                        )
                    if self._stats.audit_failures >= self._max_audit_failures:
                        break
                if stop_event is not None and stop_event.is_set():
                    break
                continue
            if stop_event is not None and stop_event.is_set():
                break
            if self._stats.audit_failures >= self._max_audit_failures:
                break
            self._sleep(self._idle_sleep)

        self._flush_publisher()
        self._stats.finished_at = datetime.now(timezone.utc)
        self._log("kafka_consumer_stopped", status="ok", **self._stats.summary())
        return self._stats

    def _safe_poll(self) -> list[ReceivedMessage]:
        try:
            return self._source.poll(
                RAW,
                self._group_id,
                max_records=self._batch_size,
                timeout_seconds=self._poll_timeout_seconds,
            )
        except TransportError as exc:
            self._log("kafka_consumer_poll_failed", status="error", reason=str(exc))
            return []

    def _handle(self, message: ReceivedMessage) -> None:
        self._stats.consumed += 1
        if self._metrics is not None:
            self._metrics.message_received()
        try:
            event = validate_event(message.value, expected_type=RAW)
        except EventValidationError as exc:
            self._stats.invalid += 1
            if self._metrics is not None:
                self._metrics.message_outcome("invalid")
            self._log("kafka_consumer_invalid_event", status="warn", reason=exc.reason)
            self._dead_letter(
                message,
                event_id=f"unparsed-{message.topic}-{message.partition}-{message.offset}",
                payload={},
                occurred_at=None,
                reason=exc.reason,
                attempts=0,
            )
            return

        event_id = event["event_id"]
        payload = event["data"]
        if self._audit is not None and self._audit.event_seen(event_id):
            # broker redelivery of an already-audited event: skip + commit
            self._stats.duplicates += 1
            if self._metrics is not None:
                self._metrics.message_outcome("duplicate")
            self._commit(message)
            return

        request = {field: payload[field] for field in REQUEST_FIELDS}
        result: SinkResult | None = None
        attempts = 0
        for attempt in range(self._max_retries + 1):
            attempts = attempt + 1
            result = self._sink.deliver(request)
            if result.status_code in (200, 201):
                break
            if 0 < result.status_code < 500:
                self._dead_letter(
                    message,
                    event_id=event_id,
                    payload=payload,
                    occurred_at=event["occurred_at"],
                    reason=f"sink_rejected_{result.status_code}",
                    attempts=attempts,
                )
                return
            # count only ACTUAL retries (attempts after the first),
            # and only when one is coming: the final failed attempt is
            # "exhausted", not "retried"
            if attempt < self._max_retries:
                self._stats.retries += 1
                if self._metrics is not None:
                    self._metrics.message_outcome("retried")
                self._sleep(self._backoff_base * (2**attempt))

        if result is None or result.status_code not in (200, 201):
            self._dead_letter(
                message,
                event_id=event_id,
                payload=payload,
                occurred_at=event["occurred_at"],
                reason="retries_exhausted",
                attempts=attempts,
            )
            return

        outcome = "duplicate" if result.duplicate else "ingested"
        if outcome == "duplicate":
            self._stats.duplicates += 1
        else:
            self._stats.ingested += 1
        if self._metrics is not None:
            self._metrics.message_outcome(outcome)
        if not self._record_audit(
            event_id, payload, event["occurred_at"], message, outcome=outcome, attempts=attempts
        ):
            return  # durable audit failed — offset stays uncommitted
        self._publish_validated(payload["transaction_id"], outcome, result.status_code)
        self._commit(message)

    def _dead_letter(
        self,
        message: ReceivedMessage,
        *,
        event_id: str,
        payload: dict,
        occurred_at: str | None,
        reason: str,
        attempts: int,
    ) -> None:
        """Route an event to the DLQ topic (malformed, non-retryable or
        retry-exhausted). The DLQ publish itself is best-effort — its
        DURABLE evidence is the kafka_events audit row — but the offset
        is committed either way: a poison pill never blocks the
        partition."""
        self._stats.dlq += 1
        if self._metrics is not None:
            self._metrics.message_outcome("dlq")
        transaction_id = payload.get("transaction_id") if isinstance(payload, dict) else None
        try:
            dlq_event = build_event(
                DLQ,
                "fraud-kafka-consumer",
                {
                    "original_topic": RAW,
                    "original_event_id": event_id,
                    "reason": reason,
                    "attempts": attempts,
                },
            )
        except EventValidationError:
            dlq_event = None
        if dlq_event is not None:
            try:
                self._publisher.publish(DLQ, transaction_id or event_id or "-", dlq_event)
            except Exception as exc:  # noqa: BLE001 — audit row below is the durable record
                self._log(
                    "kafka_consumer_dlq_publish_failed",
                    status="error",
                    reason=type(exc).__name__,
                )
        if not self._record_audit(
            event_id,
            payload,
            occurred_at,
            message,
            outcome="dlq",
            attempts=attempts,
            dlq_reason=reason,
        ):
            return  # durable audit failed — offset stays uncommitted
        self._commit(message)

    def _record_audit(
        self,
        event_id: str,
        payload: dict,
        occurred_at: str | None,
        message: ReceivedMessage,
        *,
        outcome: str,
        attempts: int,
        dlq_reason: str | None = None,
    ) -> bool:
        """Write the durable kafka_events row; False leaves the offset
        uncommitted so the event is redelivered (never silent)."""
        if self._audit is None:
            return True
        produced_at = None
        if occurred_at:
            try:
                produced_at = datetime.fromisoformat(occurred_at)
            except ValueError:
                produced_at = None
        try:
            self._audit.record_event(
                event_id=event_id,
                topic=RAW,
                transaction_id=(
                    payload.get("transaction_id") if isinstance(payload, dict) else None
                ),
                source_dataset=(
                    payload.get("source_dataset") if isinstance(payload, dict) else None
                ),
                outcome=outcome,
                dlq_reason=dlq_reason,
                attempts=attempts,
                topic_partition=message.partition,
                kafka_offset=message.offset,
                produced_at=produced_at,
            )
            return True
        except KafkaAuditError as exc:
            self._stats.audit_failures += 1
            if self._metrics is not None:
                self._metrics.audit_write_failed()
            self._log("kafka_consumer_audit_failed", status="error", reason=str(exc))
            return False

    def _publish_validated(self, transaction_id: str, outcome: str, status_code: int) -> None:
        """Best-effort validated-topic publish: the durable record is
        the PostgreSQL audit row + the ingested transaction; a
        validated-topic failure is logged but never blocks progress."""
        try:
            self._publisher.publish(
                VALIDATED,
                transaction_id,
                build_event(
                    VALIDATED,
                    "fraud-kafka-consumer",
                    {
                        "transaction_id": transaction_id,
                        "outcome": outcome,
                        "status_code": status_code,
                    },
                ),
            )
        except Exception as exc:  # noqa: BLE001 — best-effort side channel
            self._log(
                "kafka_consumer_validated_publish_failed",
                status="warn",
                reason=type(exc).__name__,
            )

    def _commit(self, message: ReceivedMessage) -> None:
        self._source.commit(message, self._group_id)
        if self._metrics is not None:
            self._metrics.offset_committed(
                message.topic, message.partition, message.offset
            )

    def _flush_publisher(self) -> None:
        try:
            self._publisher.flush()
        except Exception as exc:  # noqa: BLE001 — best-effort shutdown flush
            # Bounded, log-safe reason: a flush failure must never crash
            # the shutdown path (durable state is the audit rows).
            self._log(
                "kafka_consumer_flush_failed",
                status="error",
                reason=type(exc).__name__,
            )


def run_with_signals(consumer: KafkaTransactionConsumer):
    """Run the consumer until SIGINT/SIGTERM, then shut down
    gracefully: finish the in-flight message, flush the publisher,
    return the stats."""
    stop_event = threading.Event()

    def _stop(signum, frame) -> None:
        del signum, frame  # handler signature only
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _stop)
        except ValueError:
            pass  # not on the main thread (tests) — skip
    return consumer.run(stop_event)
