"""Reviewer API (Phase 9) — the human side of the HITL loop.

Serves the investigation queue, case detail (report + evidence +
recommendation + audit trail), and the DECISION endpoint that resumes
the interrupted LangGraph workflow with a human's APPROVE / DECLINE /
ESCALATE choice. The AI recommendation is advisory; the recorded
Decision row is always the human's.

All routes are fail-closed behind reviewer key authentication (FRAUD_REVIEWER_API_KEYS) — see C1 security hardening. Ingestion routes use a separate key set.
Outcome→status mapping: decided 200 · duplicate/not_awaiting_review 409
· invalid_decision/missing_reviewer 400 · unknown id 404.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import select

from ...investigation import (
    APPROVE,
    DECLINE,
    ESCALATE,
    resume_investigation,
)
from ...models.entities import (
    AuditEvent,
    Decision,
    Investigation,
    TransactionRecord,
)
from ..auth import require_reviewer_key

router = APIRouter(
    prefix="/v1/reviews",
    tags=["reviews"],
    dependencies=[Depends(require_reviewer_key)],
)


class ReviewDecisionRequest(BaseModel):
    decision: str = Field(min_length=1, max_length=16)
    # Legacy compatibility field — ACCEPTED but IGNORED: the recorded
    # reviewer/audit actor is the identity AUTHENTICATED from
    # FRAUD_REVIEWER_API_KEYS, never request input.
    reviewer: str = Field(default="", max_length=255)
    comments: str = Field(default="", max_length=2000)


def _get_investigation(request: Request, investigation_id: str) -> Investigation:
    """Fetch by UUID or 404."""
    try:
        import uuid

        pk = uuid.UUID(investigation_id)
    except (ValueError, AttributeError, TypeError):
        raise HTTPException(status_code=404, detail="Unknown investigation id.") from None

    session = request.app.state.session_factory()
    try:
        row = session.get(Investigation, pk)
    finally:
        session.close()
    if row is None:
        raise HTTPException(status_code=404, detail="Unknown investigation id.")
    return row


@router.get("")
def review_queue(request: Request):
    """Investigations awaiting a human decision (oldest first)."""
    session = request.app.state.session_factory()
    try:
        rows = (
            session.execute(
                select(Investigation, TransactionRecord)
                .join(
                    TransactionRecord,
                    Investigation.transaction_id == TransactionRecord.id,
                )
                .where(Investigation.status == "AWAITING_REVIEW")
                .order_by(Investigation.created_at)
                .limit(200)
            )
            .all()
        )
        return {
            "queue": [
                {
                    "investigation_id": str(inv.id),
                    "transaction_id": tx.transaction_id,
                    "transaction_type": tx.type,
                    "amount": tx.amount,
                    "risk_band": tx.risk_band,
                    "fraud_probability": tx.fraud_probability,
                    "recommended_action": inv.recommended_action,
                    "requires_human_review": inv.requires_human_review,
                    "created_at": inv.created_at.isoformat()
                    if inv.created_at
                    else None,
                }
                for inv, tx in rows
            ]
        }
    finally:
        session.close()


@router.get("/history")
def decision_history(request: Request):
    """Completed human decisions (newest first, bounded)."""
    session = request.app.state.session_factory()
    try:
        rows = (
            session.execute(
                select(Decision, Investigation, TransactionRecord)
                .join(
                    Investigation,
                    Decision.investigation_id == Investigation.id,
                )
                .join(
                    TransactionRecord,
                    Investigation.transaction_id == TransactionRecord.id,
                )
                .order_by(Decision.decided_at.desc())
                .limit(200)
            )
            .all()
        )
        return {
            "history": [
                {
                    "investigation_id": str(inv.id),
                    "transaction_id": tx.transaction_id,
                    "decision": dec.decision,
                    "reviewer": dec.reviewer,
                    "comments": dec.comments,
                    "ai_recommended": inv.recommended_action,
                    "decided_at": dec.decided_at.isoformat()
                    if dec.decided_at
                    else None,
                }
                for dec, inv, tx in rows
            ]
        }
    finally:
        session.close()


@router.get("/{investigation_id}")
def review_detail(request: Request, investigation_id: str):
    """Full case file: report, evidence, prediction, decision, audit."""
    inv = _get_investigation(request, investigation_id)
    session = request.app.state.session_factory()
    try:
        tx = session.get(TransactionRecord, inv.transaction_id)
        decision = session.execute(
            select(Decision).where(Decision.investigation_id == inv.id)
        ).scalar_one_or_none()
        audit = (
            session.execute(
                select(AuditEvent)
                .where(AuditEvent.entity_id == inv.id)
                .order_by(AuditEvent.created_at)
            )
            .scalars()
            .all()
        )
        return {
            "investigation_id": str(inv.id),
            "thread_id": inv.thread_id,
            "status": inv.status,
            "recommended_action": inv.recommended_action,
            "requires_human_review": inv.requires_human_review,
            "prediction_status": inv.prediction_status,
            "report": inv.report,
            "transaction": {
                "transaction_id": tx.transaction_id,
                "step": tx.step,
                "type": tx.type,
                "amount": tx.amount,
                "oldbalanceOrg": tx.oldbalance_org,
                "newbalanceOrig": tx.newbalance_orig,
                "oldbalanceDest": tx.oldbalance_dest,
                "newbalanceDest": tx.newbalance_dest,
                "status": tx.status,
                "risk_band": tx.risk_band,
                "fraud_probability": tx.fraud_probability,
            }
            if tx
            else None,
            "decision": {
                "decision": decision.decision,
                "reviewer": decision.reviewer,
                "comments": decision.comments,
                "decided_at": decision.decided_at.isoformat()
                if decision.decided_at
                else None,
            }
            if decision
            else None,
            "audit_trail": [
                {
                    "action": ev.action,
                    "actor": ev.actor,
                    "created_at": ev.created_at.isoformat()
                    if ev.created_at
                    else None,
                    "details": ev.details,
                }
                for ev in audit
            ],
            "valid_decisions": sorted([APPROVE, DECLINE, ESCALATE]),
        }
    finally:
        session.close()


@router.post("/{investigation_id}/decision")
def submit_decision(
    request: Request,
    investigation_id: str,
    body: ReviewDecisionRequest,
    reviewer_id: str = Depends(require_reviewer_key),
):
    """Record a HUMAN decision and resume the workflow from its
    checkpoint. The reviewer identity comes EXCLUSIVELY from the
    authenticated reviewer key (body.reviewer is ignored — legacy).
    Duplicate decisions are rejected with 409 (the first decision
    stands — enforced in service + UNIQUE constraint)."""
    inv = _get_investigation(request, investigation_id)

    checkpointer = getattr(request.app.state, "review_checkpointer", None)
    try:
        outcome = resume_investigation(
            request.app.state.session_factory,
            thread_id=inv.thread_id,
            decision=body.decision,
            reviewer=reviewer_id,
            comments=body.comments,
            checkpointer=checkpointer,
            settings=request.app.state.settings,
        )
    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail="Decision processing failed; the case was NOT decided.",
        ) from exc

    status = {
        "decided": 200,
        "duplicate": 409,
        "not_awaiting_review": 409,
        "invalid_decision": 400,
        "missing_reviewer": 400,
        "unknown_thread": 404,
    }.get(outcome.get("outcome", ""), 500)

    if status != 200:
        raise HTTPException(status_code=status, detail=outcome)

    from ..metrics import REVIEW_DECISIONS

    REVIEW_DECISIONS.labels(decision=outcome.get("decision", "unknown")).inc()
    return outcome
