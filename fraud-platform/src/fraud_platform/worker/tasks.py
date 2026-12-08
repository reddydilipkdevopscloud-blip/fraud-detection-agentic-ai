"""Worker pipeline: score + decide + route one ingested transaction.

IDEMPOTENCY CONTRACT (at-least-once delivery):
  A message can be delivered twice (broker redelivery, dispatcher
  retry, manual re-drive). The pipeline decides ONCE: if the
  transaction has left RECEIVED status, the duplicate run is a no-op
  and is logged as such — never re-decided, never duplicated.

ROUTING after the decision engine:
  AUTO_CLEAR  -> done (no investigation)
  INVESTIGATE -> investigations row (PENDING) for the LangGraph phase
  HOLD        -> investigations row (PENDING) too — held transactions
                 still need a human look

The Celery task wrapper adds retry + dead-letter handling for
transient infrastructure failures (DB down). After the retry budget
is exhausted the failure is recorded as an audit event; the
transaction stays RECEIVED so a re-drive can process it later.
"""

from __future__ import annotations

import uuid

from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from ..common.config import get_settings
from ..common.logging import log_event
from ..decision import RiskPolicy, score_and_decide
from ..models.entities import AuditEvent, Investigation, TransactionRecord
from ..scoring import get_provider


def run_transaction_pipeline(
    transaction_id: str,
    session_factory: sessionmaker,
    *,
    provider=None,
    policy=None,
):
    """Process one transaction id. Returns a bounded outcome dict."""
    settings = get_settings()
    provider = provider or get_provider(settings)
    policy = policy or RiskPolicy.from_settings(settings)

    session = session_factory()
    try:
        record = session.execute(
            select(TransactionRecord).where(
                TransactionRecord.transaction_id == transaction_id
            )
        ).scalar_one_or_none()
        if record is None:
            # Message for a row that never landed (or was purged) —
            # record and move on; retrying cannot fix it.
            log_event("worker_missing_transaction", status="error", transaction_id=transaction_id)
            return {"transaction_id": transaction_id, "outcome": "missing"}

        if record.status != "RECEIVED":
            # Duplicate-job protection: first run already decided.
            log_event(
                "worker_duplicate_skipped",
                status="ok",
                transaction_id=transaction_id,
                record_status=record.status,
            )
            return {
                "transaction_id": transaction_id,
                "outcome": "already_processed",
                "status": record.status,
            }

        decision, status = score_and_decide(session, record, provider, policy)
        if decision.action in ("INVESTIGATE", "HOLD"):
            _ensure_investigation(session, record)
        session.commit()
        log_event(
            "worker_processed",
            status="ok",
            transaction_id=transaction_id,
            action=decision.action,
            new_status=status,
        )
        return {
            "transaction_id": transaction_id,
            "outcome": decision.action,
            "status": status,
        }
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def _ensure_investigation(session, record: TransactionRecord) -> Investigation:
    """Create the investigation placeholder exactly once (unique
    constraint on transaction_id backs the in-check check)."""
    existing = session.execute(
        select(Investigation).where(Investigation.transaction_id == record.id)
    ).scalar_one_or_none()
    if existing is not None:
        return existing

    investigation = Investigation(
        transaction_id=record.id,
        thread_id=f"inv-{record.id.hex}",
        status="PENDING",
        requires_human_review=True,
        prediction_status="ok" if record.fraud_probability is not None else "missing",
    )
    session.add(investigation)
    session.flush()  # assign investigation.id for the audit event
    session.add(
        AuditEvent(
            entity_type="investigation",
            entity_id=investigation.id,
            action="investigation.created",
            actor="worker",
            details={
                "transaction_id": record.transaction_id,
                "reason": "decision_requires_review",
            },
        )
    )
    return investigation


def dead_letter(transaction_id: str, reason: str, session_factory: sessionmaker) -> None:
    """Record a permanently failed processing attempt (bounded reason).
    The transaction stays RECEIVED so a manual re-drive can retry it."""
    session = session_factory()
    try:
        record = session.execute(
            select(TransactionRecord).where(
                TransactionRecord.transaction_id == transaction_id
            )
        ).scalar_one_or_none()
        session.add(
            AuditEvent(
                entity_type="transaction",
                entity_id=record.id if record else uuid_nil(),
                action="worker.dead_letter",
                actor="worker",
                details={
                    "transaction_id": transaction_id,
                    "reason": reason[:64],
                },
            )
        )
        session.commit()
    finally:
        session.close()
    log_event("worker_dead_letter", status="error", transaction_id=transaction_id, reason=reason[:64])


def uuid_nil() -> uuid.UUID:
    """RFC 4122 nil UUID — the entity_id placeholder for dead-letter
    audit events about records that never landed (a random uuid4 here
    fabricated entity ids that match nothing in the database)."""
    return uuid.UUID(int=0)
