"""Decision service: score a stored transaction, decide, persist.

One call = one state transition:
  provider.score(payload)  ->  ScoringResult | ScoringError
  decide(score, policy)    ->  Decision (fail-closed)
  persist                 ->  model_predictions row + transaction
                             status/risk_band/probability + audit event

Commit is the CALLER's responsibility (worker/Phase 6 owns the
transaction, same pattern as the outbox writer).

Status mapping (transactions.status):
  AUTO_CLEAR  -> AUTO_CLEARED  (simulated auto-approval; low risk only)
  INVESTIGATE -> UNDER_REVIEW  (queued for LangGraph investigation)
  HOLD        -> ON_HOLD       (high risk / scoring failure — escalated,
                               never silently approved)
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from ..common.logging import log_event
from ..models.entities import AuditEvent, TransactionRecord
from ..scoring.base import ModelProvider, ScoringError
from ..scoring.store import (
    finalize_failed_score,
    finalize_prediction,
    save_pending_score,
)
from .engine import AUTO_CLEAR, INVESTIGATE, Decision, decide
from .policy import RiskPolicy

_ACTION_STATUS = {
    AUTO_CLEAR: "AUTO_CLEARED",
    INVESTIGATE: "UNDER_REVIEW",
    # HOLD and every failure path both land on ON_HOLD (fail-closed)
    "HOLD": "ON_HOLD",
}


def score_and_decide(
    session: Session,
    record: TransactionRecord,
    provider: ModelProvider,
    policy: RiskPolicy,
) -> tuple[Decision, str]:
    """Score, decide and persist. Returns (decision, new_status).

    Serving-audit lifecycle: the inference REQUEST is durably recorded
    (status='pending' — request_id, endpoint, timestamps, features) and
    COMMITTED before the provider is called, so a crash mid-scoring
    leaves visible evidence instead of a silent gap. The outcome
    ('ok' | 'error') is attached to that SAME row after the response;
    a later LangGraph/worker failure can never erase the inference
    record, and the decision can never be recorded without one.
    """
    scoring_error: str | None = None
    score = None
    pending = save_pending_score(
        session,
        record,
        # Defensive getattr: injected test/outage providers may lack
        # the attribute; the audit write must never crash on it.
        provider_name=getattr(provider, "name", None) or "unknown",
        serving_endpoint=getattr(provider, "endpoint_name", None),
        source_dataset=record.payload.get("source_dataset"),
    )
    # Durable request record BEFORE the call — if this commit fails, the
    # exception propagates (never silent) and the transaction stays
    # RECEIVED for a re-drive.
    session.commit()
    try:
        score = provider.score(record.payload)
        finalize_prediction(pending, score)
        if score.probability is not None:
            record.fraud_probability = score.probability
    except ScoringError as exc:
        scoring_error = exc.reason
        finalize_failed_score(pending, exc.reason)

    decision = decide(score, policy, scoring_error=scoring_error)
    status = _ACTION_STATUS[decision.action]
    _apply(session, record, decision, status)
    log_event(
        "decision_recorded",
        status="ok",
        transaction_id=record.transaction_id,
        action=decision.action,
        risk_band=decision.risk_band,
        reason=decision.reason,
        policy_version=decision.policy_version,
    )
    return decision, status


def _apply(
    session: Session,
    record: TransactionRecord,
    decision: Decision,
    status: str,
) -> None:
    """Update the transaction row + append an audit event."""
    record.status = status
    record.risk_band = decision.risk_band
    session.add(
        AuditEvent(
            entity_type="transaction",
            entity_id=record.id,
            action="decision.recorded",
            actor="decision-engine",
            details={
                "transaction_id": record.transaction_id,
                "action": decision.action,
                "risk_band": decision.risk_band,
                "reason": decision.reason,
                "policy_version": decision.policy_version,
            },
        )
    )
