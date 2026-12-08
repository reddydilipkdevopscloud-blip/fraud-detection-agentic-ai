"""SQLAlchemy 2.0 ORM entities for the fraud platform.

PostgreSQL-targeted (JSONB, native uuid, timestamptz) — runs identically
against local Docker PostgreSQL and Databricks Lakebase PostgreSQL
(wire-compatible Postgres 18).

Money/balance columns use double precision to match the PaySim dataset
and the fraud model's float feature contract (15-field serving schema).
Status/enum-like columns are length-bounded strings validated at the
application layer (Pydantic) to keep migrations simple and reversible.

Lifecycle (later phases update these):
  transactions.status     RECEIVED -> (decision engine, Phase 5) AUTO_CLEARED
                          | UNDER_REVIEW | INVESTIGATING -> DECIDED
  outbox_messages        PENDING rows accumulate until the Redis/Celery
                          relay arrives (Phase 6)
  investigations/decisions populated by the LangGraph workflow (Phase 7)
  audit_events           append-only audit trail (every state change)
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class TransactionRecord(Base):
    """One ingested banking transaction (PaySim contract, 7 raw fields)."""

    __tablename__ = "transactions"
    __table_args__ = (
        Index("ux_transactions_transaction_id", "transaction_id", unique=True),
        Index("ix_transactions_status", "status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    # Natural idempotency key supplied by the producer (simulator/API client)
    transaction_id: Mapped[str] = mapped_column(String(64), nullable=False)
    step: Mapped[int] = mapped_column(BigInteger, nullable=False)
    type: Mapped[str] = mapped_column(String(16), nullable=False)
    amount: Mapped[float] = mapped_column(Float, nullable=False)
    oldbalance_org: Mapped[float] = mapped_column(Float, nullable=False)
    newbalance_orig: Mapped[float] = mapped_column(Float, nullable=False)
    oldbalance_dest: Mapped[float] = mapped_column(Float, nullable=False)
    newbalance_dest: Mapped[float] = mapped_column(Float, nullable=False)
    name_orig: Mapped[Optional[str]] = mapped_column(String(64))
    name_dest: Mapped[Optional[str]] = mapped_column(String(64))
    # The exact validated request payload, kept for replay/audit
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="RECEIVED")
    # Populated by the model-integration phase (Phase 4/5)
    fraud_probability: Mapped[Optional[float]] = mapped_column(Float)
    risk_band: Mapped[Optional[str]] = mapped_column(String(16))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class OutboxMessage(Base):
    """Transactional-outbox row, inserted in the SAME database
    transaction as the transaction record (guaranteed atomicity).
    Dispatched to Redis/Celery by the relay in Phase 6."""

    __tablename__ = "outbox_messages"
    __table_args__ = (Index("ix_outbox_status_created", "status", "created_at"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    aggregate_type: Mapped[str] = mapped_column(String(32), nullable=False, default="transaction")
    aggregate_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("transactions.id", ondelete="CASCADE"), nullable=False
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    # PENDING -> DISPATCHED (Phase 6) | FAILED
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="PENDING")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    dispatched_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))


class Investigation(Base):
    """One investigation run for one transaction (LangGraph, Phase 7)."""

    __tablename__ = "investigations"
    __table_args__ = (
        Index("ux_investigations_transaction", "transaction_id", unique=True),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    transaction_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("transactions.id", ondelete="CASCADE"), nullable=False
    )
    # LangGraph thread id (durable checkpointing)
    thread_id: Mapped[Optional[str]] = mapped_column(String(64))
    # PENDING | RUNNING | AWAITING_REVIEW | COMPLETED | FAILED
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    report: Mapped[Optional[dict]] = mapped_column(JSONB)
    # CLEAR | INVESTIGATE | ESCALATE (advisory; human decision authoritative)
    recommended_action: Mapped[Optional[str]] = mapped_column(String(16))
    requires_human_review: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True
    )
    # ok | missing | parse_error (prediction availability)
    prediction_status: Mapped[Optional[str]] = mapped_column(String(16))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class Decision(Base):
    """The final human decision for one investigation (one per
    investigation — enforced by a unique constraint; duplicates get 409)."""

    __tablename__ = "decisions"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    investigation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("investigations.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    transaction_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("transactions.id", ondelete="CASCADE"), nullable=False
    )
    # APPROVE | DECLINE | ESCALATE
    decision: Mapped[str] = mapped_column(String(16), nullable=False)
    reviewer: Mapped[str] = mapped_column(String(255), nullable=False)
    comments: Mapped[Optional[str]] = mapped_column(Text)
    # Serving-audit lifecycle (additive migration 0004): the
    # authoritative TRANSACTION status transition this decision caused
    # (e.g. UNDER_REVIEW -> DECLINED). The investigation-level
    # transition (AWAITING_REVIEW -> COMPLETED) is in the paired
    # investigation.decided audit event.
    previous_status: Mapped[Optional[str]] = mapped_column(String(32))
    new_status: Mapped[Optional[str]] = mapped_column(String(32))
    decided_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class AuditEvent(Base):
    """Append-only audit trail entry (never updated, never deleted)."""

    __tablename__ = "audit_events"
    __table_args__ = (
        Index("ix_audit_entity", "entity_type", "entity_id", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    entity_type: Mapped[str] = mapped_column(String(32), nullable=False)
    entity_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    actor: Mapped[str] = mapped_column(String(255), nullable=False)
    details: Mapped[Optional[dict]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class ModelPrediction(Base):
    """One fraud-model scoring attempt for a transaction (Phase 4).

    Multiple rows per transaction are allowed (re-scores, provider
    switches); the newest is authoritative. provider is 'serving' or
    'mock' — mock results are always traceable as such; 'error' rows
    record scoring failures with a bounded reason label.

    Serving-audit lifecycle: the inference REQUEST is durably recorded
    (status='pending') BEFORE the provider call; the outcome — 'ok' or
    'error' — is attached to the SAME row after the response. A crash
    mid-scoring leaves the pending row as visible evidence of the
    interrupted request (a re-drive then creates a new attempt row;
    the interrupted one is kept as history). request_id identifies the
    serving request; serving_endpoint/source_dataset record where it
    was routed (NULL for the mock provider / plain API flow — never
    fabricated). request_timestamp/response_timestamp bound the call.
    """

    __tablename__ = "model_predictions"
    __table_args__ = (
        Index("ix_model_predictions_transaction", "transaction_id", "created_at"),
        Index("ix_model_predictions_request_id", "request_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    transaction_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("transactions.id", ondelete="CASCADE"), nullable=False
    )
    # Natural id copy for log/debug joins without a JOIN
    transaction_ref: Mapped[str] = mapped_column(String(64), nullable=False)
    label: Mapped[Optional[int]] = mapped_column(Integer)
    probability: Mapped[Optional[float]] = mapped_column(Float)
    model_name: Mapped[Optional[str]] = mapped_column(String(128))
    model_version: Mapped[Optional[str]] = mapped_column(String(32))
    provider: Mapped[str] = mapped_column(String(16), nullable=False)
    # Full 15-field feature vector actually sent to the model
    features: Mapped[dict] = mapped_column(JSONB, nullable=False)
    latency_ms: Mapped[Optional[float]] = mapped_column(Float)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="ok")
    error_class: Mapped[Optional[str]] = mapped_column(String(64))
    # Serving-audit fields (additive migration 0004; NULL on rows
    # recorded before the pending-lifecycle change)
    request_id: Mapped[Optional[str]] = mapped_column(String(64))
    source_dataset: Mapped[Optional[str]] = mapped_column(String(64))
    serving_endpoint: Mapped[Optional[str]] = mapped_column(String(128))
    request_timestamp: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    response_timestamp: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )
