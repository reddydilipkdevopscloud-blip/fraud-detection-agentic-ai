"""Investigation workflow service (Phase 7) — DB bridge.

process_pending_investigations: claims PENDING investigations rows
(FOR UPDATE SKIP LOCKED), loads the transaction + latest model
prediction from PostgreSQL, runs the LangGraph workflow up to the
human_approval interrupt, and persists the validated report
(AWAITING_REVIEW). AT-LEAST-ONCE semantics: the claim + status guard
make re-processing a row a no-op.

resume_investigation: a human decision (APPROVE / DECLINE / ESCALATE —
Decision-table contract, humans only) resumes the interrupted workflow
from its checkpoint and records the final Decision row. Duplicate
decisions are rejected (pre-check + UNIQUE(investigation_id) backing).
The AI recommendation is ADVISORY ONLY — the human decision is
authoritative and final.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from ..common.config import Settings, get_settings
from ..common.logging import log_event
from ..models.entities import (
    AuditEvent,
    Decision,
    Investigation,
    ModelPrediction,
    TransactionRecord,
)
from ..observability import agent_metrics
from .graph import build_checkpointer, build_workflow, close_checkpointer, invoke_config
from .nodes import VALID_DECISIONS

_DECISION_STATUS = {
    "APPROVE": "APPROVED",
    "DECLINE": "DECLINED",
    "ESCALATE": "ESCALATED",
}


def _cleanup_thread_checkpoints(session_factory: sessionmaker, thread_id: str) -> None:
    """Best-effort removal of a COMPLETED thread's langgraph checkpoint
    rows.

    The decision is final (duplicate protection makes a second resume
    impossible), so the thread's checkpoints are dead weight — without
    this, every decided investigation leaks ~20 rows into the checkpoint
    tables forever. Guarded with to_regclass so memory-backend
    deployments and fresh databases no-op safely; a cleanup failure is
    logged and never fails the already-committed decision.
    """
    from sqlalchemy import text

    try:
        with session_factory.begin() as session:
            for table in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
                exists = session.execute(
                    text("SELECT to_regclass(:t) IS NOT NULL"),
                    {"t": f"public.{table}"},
                ).scalar_one()
                if exists:
                    session.execute(
                        text(f"DELETE FROM {table} WHERE thread_id = :tid"),  # noqa: S608
                        {"tid": thread_id},
                    )
    except Exception as exc:  # never endangers the committed decision
        log_event(
            "investigation_checkpoint_cleanup",
            status="error",
            error=type(exc).__name__,
        )


@dataclass
class InvestigationStats:
    claimed: int = 0
    reported: int = 0
    failed: int = 0


def _tx_dict(record: TransactionRecord) -> dict:
    """7 raw PaySim fields from the canonical columns (payload is the
    audit copy; columns are the source of truth)."""
    return {
        "step": record.step,
        "type": record.type,
        "amount": record.amount,
        "oldbalanceOrg": record.oldbalance_org,
        "newbalanceOrig": record.newbalance_orig,
        "oldbalanceDest": record.oldbalance_dest,
        "newbalanceDest": record.newbalance_dest,
    }


def _prediction_dict(session, transaction_pk) -> tuple:
    """Latest OK prediction for the transaction, or (None, 'missing')."""
    row = session.execute(
        select(ModelPrediction)
        .where(
            ModelPrediction.transaction_id == transaction_pk,
            ModelPrediction.status == "ok",
        )
        .order_by(ModelPrediction.created_at.desc())
        .limit(1)
    ).scalar_one_or_none()
    if row is None:
        return None, "missing"
    return (
        {
            "label": row.label,
            "score": row.probability,
            "model_name": row.model_name,
            "model_version": row.model_version,
            "provider": row.provider,
        },
        "ok",
    )


def process_pending_investigations(
    session_factory: sessionmaker,
    *,
    llm_factory=None,
    retriever=None,
    checkpointer=None,
    settings: Settings | None = None,
    batch_size: int = 10,
) -> InvestigationStats:
    """Claim PENDING investigations and run the workflow to the human
    interrupt. Persists one validated report per row."""
    settings = settings or get_settings()
    owned_checkpointer = checkpointer is None  # we build it → we close it
    checkpointer = checkpointer or build_checkpointer(settings)
    workflow = build_workflow(
        llm_factory=llm_factory, retriever=retriever, checkpointer=checkpointer
    )
    stats = InvestigationStats()

    session = session_factory()
    try:
        rows = (
            session.execute(
                select(Investigation)
                .where(Investigation.status == "PENDING")
                .with_for_update(skip_locked=True)
                .order_by(Investigation.created_at)
                .limit(batch_size)
            )
            .scalars()
            .all()
        )
        stats.claimed = len(rows)

        for row in rows:
            record = session.get(TransactionRecord, row.transaction_id)
            if record is None:
                row.status = "FAILED"
                stats.failed += 1
                agent_metrics.EXECUTIONS.labels(status="failed").inc()
                log_event(
                    "investigation_missing_transaction",
                    status="error",
                    investigation_id=str(row.id),
                )
                continue

            row.status = "RUNNING"
            prediction, prediction_status = _prediction_dict(session, record.id)

            try:
                initial = {
                    "investigation_id": str(row.id),
                    "thread_id": row.thread_id,
                    "transaction_id": record.transaction_id,
                    "transaction_reference": record.transaction_id,
                    "transaction": _tx_dict(record),
                    "model_prediction": prediction or {},
                    "prediction_status": prediction_status,
                }
                # Runs to the human_approval interrupt and returns there.
                agent_metrics.EXECUTIONS.labels(status="started").inc()
                started = time.perf_counter()
                state = workflow.invoke(initial, config=invoke_config(row.thread_id, settings))
                report = state.get("investigation_report") or {}
                if not report:
                    raise RuntimeError("workflow produced no report")
                agent_metrics.WORKFLOW_DURATION.observe(time.perf_counter() - started)

                row.status = "AWAITING_REVIEW"
                row.report = report
                row.recommended_action = report.get("recommended_action")
                row.requires_human_review = bool(report.get("requires_human_review", True))
                row.prediction_status = report.get("prediction_status", "ok")
                session.add(
                    AuditEvent(
                        entity_type="investigation",
                        entity_id=row.id,
                        action="investigation.reported",
                        actor="investigation-workflow",
                        details={
                            "transaction_id": record.transaction_id,
                            "investigation_id": str(row.id),
                            "recommended_action": report.get("recommended_action"),
                            "degraded": bool(report.get("degraded")),
                        },
                    )
                )
                session.commit()
                stats.reported += 1
                agent_metrics.EXECUTIONS.labels(status="reported").inc()
                log_event(
                    "investigation_reported",
                    status="ok",
                    transaction_id=record.transaction_id,
                    recommended_action=report.get("recommended_action"),
                )
            except Exception as exc:
                session.rollback()
                # Re-fetch the row (rollback expired it) and park it.
                row = session.get(Investigation, row.id)
                record = session.get(TransactionRecord, row.transaction_id)
                row.status = "FAILED"
                session.add(
                    AuditEvent(
                        entity_type="investigation",
                        entity_id=row.id,
                        action="investigation.failed",
                        actor="investigation-workflow",
                        details={
                            "transaction_id": (record.transaction_id if record else None),
                            "reason": type(exc).__name__,
                        },
                    )
                )
                session.commit()
                stats.failed += 1
                agent_metrics.EXECUTIONS.labels(status="failed").inc()
                log_event(
                    "investigation_failed",
                    status="error",
                    error=type(exc).__name__,
                )
    finally:
        session.close()
        if owned_checkpointer:
            # Checkpoints are already durable in PostgreSQL; the beat
            # tick re-opens a fresh connection for the next batch —
            # otherwise every 15s batch leaks one psycopg connection.
            close_checkpointer(checkpointer)
    if stats.claimed:
        log_event(
            "investigation_batch",
            status="ok",
            claimed=stats.claimed,
            reported=stats.reported,
            failed=stats.failed,
        )
    return stats


def resume_investigation(
    session_factory: sessionmaker,
    *,
    thread_id: str,
    decision: str,
    reviewer: str,
    comments: str = "",
    llm_factory=None,
    retriever=None,
    checkpointer=None,
    settings: Settings | None = None,
) -> dict:
    """Resume an AWAITING_REVIEW investigation with a HUMAN decision.

    Returns a bounded outcome dict:
      decided / duplicate / invalid_decision / missing_reviewer /
      unknown_thread / not_awaiting_review
    The human decision is authoritative; the AI recommendation is
    advisory only and never auto-decides."""
    if decision not in VALID_DECISIONS:
        agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="invalid_decision").inc()
        return {"outcome": "invalid_decision", "decision": decision}
    if not reviewer or not reviewer.strip():
        agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="missing_reviewer").inc()
        return {"outcome": "missing_reviewer"}

    settings = settings or get_settings()

    owned_checkpointer = False  # flipped True only when we build one
    session = session_factory()
    try:
        row = session.execute(
            select(Investigation).where(Investigation.thread_id == thread_id)
        ).scalar_one_or_none()
        if row is None:
            agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="unknown_thread").inc()
            return {"outcome": "unknown_thread", "thread_id": thread_id}

        # Duplicate final-decision protection (UNIQUE constraint backs it).
        existing = session.execute(
            select(Decision).where(Decision.investigation_id == row.id)
        ).scalar_one_or_none()
        if existing is not None or row.status == "COMPLETED":
            agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="duplicate").inc()
            return {
                "outcome": "duplicate",
                "decision": existing.decision if existing else None,
            }
        if row.status != "AWAITING_REVIEW":
            agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="not_awaiting_review").inc()
            return {"outcome": "not_awaiting_review", "status": row.status}

        record = session.get(TransactionRecord, row.transaction_id)

        owned_checkpointer = checkpointer is None  # we build it → we close it
        checkpointer = checkpointer or build_checkpointer(settings)
        workflow = build_workflow(
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=checkpointer,
        )
        from langgraph.types import Command

        agent_metrics.REVIEW_RESUMES.labels(decision=decision).inc()
        state = workflow.invoke(
            Command(resume={"decision": decision, "comments": comments}),
            config=invoke_config(thread_id, settings),
        )
        if state.get("human_decision") != decision:
            # The interrupt re-prompted (should not happen after validation).
            agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="invalid_decision").inc()
            return {"outcome": "invalid_decision", "decision": decision}

        # Serving-audit lifecycle: capture the authoritative status
        # transition BEFORE mutating either row, so the Decision row
        # and its audit event record previous -> new on both entities.
        previous_investigation_status = row.status  # AWAITING_REVIEW
        previous_transaction_status = record.status if record is not None else None
        new_transaction_status = _DECISION_STATUS[decision]

        session.add(
            Decision(
                investigation_id=row.id,
                transaction_id=row.transaction_id,
                decision=decision,
                reviewer=reviewer.strip(),
                comments=comments[:2000] if comments else "",
                decided_at=datetime.now(timezone.utc),
                previous_status=previous_transaction_status,
                new_status=new_transaction_status,
            )
        )
        row.status = "COMPLETED"
        if record is not None:
            record.status = new_transaction_status
        session.add(
            AuditEvent(
                entity_type="investigation",
                entity_id=row.id,
                action="investigation.decided",
                actor=reviewer.strip(),
                details={
                    "transaction_id": (record.transaction_id if record is not None else None),
                    "investigation_id": str(row.id),
                    "decision": decision,
                    "recommended_action": row.recommended_action,
                    "previous_status": previous_investigation_status,
                    "new_status": "COMPLETED",
                },
            )
        )
        session.commit()
        # The decision is committed and final: the thread can never be
        # resumed again, so its checkpoints are cleaned up best-effort
        # AFTER the commit — a cleanup failure can never endanger it.
        _cleanup_thread_checkpoints(session_factory, thread_id)
        log_event(
            "investigation_decided",
            status="ok",
            transaction_id=(record.transaction_id if record is not None else None),
            decision=decision,
            reviewer=reviewer.strip(),
        )
        agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="decided").inc()
        return {
            "outcome": "decided",
            "decision": decision,
            "transaction_status": _DECISION_STATUS[decision],
        }
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
        if owned_checkpointer:
            # Per-request build → per-request close (the API path when
            # no checkpointer was injected). FastAPI sync endpoints run
            # in a threadpool: a SHARED checkpointer connection would
            # not be thread-safe, so the API deliberately builds a
            # fresh connection per decision and closes it here.
            # Checkpoints live in PostgreSQL — resume never loses state.
            close_checkpointer(checkpointer)
