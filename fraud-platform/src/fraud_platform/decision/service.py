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
from ..scoring import save_prediction
from ..scoring.base import ModelProvider, ScoringError
from ..scoring.store import save_failed_score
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
    """Score, decide and persist. Returns (decision, new_status)."""
    scoring_error: str | None = None
    score = None
    try:
        score = provider.score(record.payload)
        save_prediction(session, record, score)
    except ScoringError as exc:
        scoring_error = exc.reason
        save_failed_score(session, record, exc.reason)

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
