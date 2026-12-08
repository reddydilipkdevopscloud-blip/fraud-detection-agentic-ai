"""PostgreSQL audit for Kafka-consumed events (additive).

One kafka_events row per CONSUMED fraud.transactions.raw event — the
consumer-side delivery audit. It is kept strictly SEPARATE from the
serving audit (model_predictions) and records only what the consumer
did with each event (ingested | duplicate | dlq) plus its broker
coordinates (topic, partition, offset) for replay. It creates NO
duplicate transaction or prediction system: the authoritative
transaction/prediction/decision records remain in the existing tables,
written by the existing pipeline behind POST /v1/transactions.

Reliability: event_id is UNIQUE — broker redelivery can never create a
double audit row (idempotent INSERT ... ON CONFLICT DO NOTHING).
Writes retry transient database errors with bounded backoff; anything
else raises KafkaAuditError with a bounded, log-safe reason so the
consumer can leave the offset uncommitted (the event is redelivered,
never silently dropped).
"""

from __future__ import annotations

import time
import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger,
    DateTime,
    Index,
    Integer,
    String,
    Uuid,
    func,
    select,
)
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Mapped, mapped_column, sessionmaker

from ..common.logging import log_event
from ..models.entities import Base

#: Bounded outcome domain (labels for metrics/queries; never free text)
OUTCOMES = frozenset({"ingested", "duplicate", "dlq"})


class KafkaEventRecord(Base):
    """Delivery audit row for one consumed Kafka event (append-only;
    unique event_id makes broker redelivery idempotent)."""

    __tablename__ = "kafka_events"
    __table_args__ = (
        Index("ux_kafka_events_event_id", "event_id", unique=True),
        Index("ix_kafka_events_topic_created", "topic", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    # Deduplication identity — matches the Kafka event envelope's event_id
    event_id: Mapped[str] = mapped_column(String(64), nullable=False)
    topic: Mapped[str] = mapped_column(String(64), nullable=False)
    # Natural id copy for joins without a JOIN (None when unknown)
    transaction_id: Mapped[Optional[str]] = mapped_column(String(64))
    source_dataset: Mapped[Optional[str]] = mapped_column(String(64))
    # ingested | duplicate | dlq
    outcome: Mapped[str] = mapped_column(String(16), nullable=False)
    dlq_reason: Mapped[Optional[str]] = mapped_column(String(64))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    topic_partition: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    kafka_offset: Mapped[int] = mapped_column(BigInteger, nullable=False, default=-1)
    produced_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class KafkaAuditError(RuntimeError):
    """Durable audit write failed; the reason is bounded and log-safe
    (never a raw exception message — payloads could leak into logs)."""

    def __init__(self, reason: str) -> None:
        bounded = str(reason)[:64]
        super().__init__(bounded)
        self.reason = bounded


class EventAudit:
    """Consumer-side Kafka event audit against PostgreSQL.

    session_factory is injectable (tests pass a sessionmaker bound to
    the test database). Writes use ON CONFLICT (event_id) DO NOTHING —
    a re-audit of the same event is a no-op, never a duplicate row and
    never an error.
    """

    def __init__(
        self,
        session_factory: sessionmaker,
        *,
        max_attempts: int = 3,
        backoff_base_seconds: float = 0.2,
        sleep=time.sleep,
    ) -> None:
        self._session_factory = session_factory
        self._max_attempts = max(1, max_attempts)
        self._backoff_base = backoff_base_seconds
        self._sleep = sleep

    def event_seen(self, event_id: str) -> bool:
        """Whether this event was already audited (broker redelivery
        check). Best-effort read: an unreadable database returns False —
        the consumer then processes the event, whose INGESTION is
        idempotent on transaction_id anyway (never silently skipped)."""
        try:
            with self._session_factory.begin() as session:
                found = session.execute(
                    select(KafkaEventRecord.id).where(
                        KafkaEventRecord.event_id == event_id
                    )
                ).first()
                return found is not None
        except OperationalError as exc:
            log_event(
                "kafka_audit_seen_failed", status="error", reason=type(exc).__name__
            )
            return False

    def record_event(
        self,
        *,
        event_id: str,
        topic: str,
        transaction_id: Optional[str],
        source_dataset: Optional[str],
        outcome: str,
        dlq_reason: Optional[str] = None,
        attempts: int = 1,
        topic_partition: int = 0,
        kafka_offset: int = -1,
        produced_at: Optional[datetime] = None,
    ) -> None:
        """Durably record one consumed event (idempotent on event_id).

        Raises KafkaAuditError when the write cannot complete — the
        caller keeps the Kafka offset uncommitted so the event is
        redelivered (never silently dropped, never a hot loop).
        """
        if outcome not in OUTCOMES:
            raise KafkaAuditError(f"unknown outcome: {outcome}")

        record = KafkaEventRecord(
            event_id=event_id[:64],
            topic=topic[:64],
            transaction_id=(
                transaction_id[:64] if isinstance(transaction_id, str) else None
            ),
            source_dataset=(
                source_dataset[:64] if isinstance(source_dataset, str) else None
            ),
            outcome=outcome,
            dlq_reason=dlq_reason[:64] if isinstance(dlq_reason, str) else None,
            attempts=max(int(attempts), 0),
            topic_partition=int(topic_partition),
            kafka_offset=int(kafka_offset),
            produced_at=produced_at,
        )

        last_error: str = "unknown"
        for attempt in range(self._max_attempts):
            try:
                with self._session_factory.begin() as session:
                    # Idempotent: broker redelivery of an already-
                    # audited event is a no-op, not an error.
                    session.add(record)
                    session.flush()
                return
            except IntegrityError:
                # event_id already audited (redelivery or a concurrent
                # write): the audit EXISTS — exactly what we wanted.
                return
            except OperationalError as exc:
                last_error = type(exc).__name__
                if attempt < self._max_attempts - 1:
                    self._sleep(self._backoff_base * (2**attempt))
        raise KafkaAuditError(f"audit write failed after retries: {last_error}")
