"""LangGraph node functions for the investigation workflow (Phase 7).

Adapted from the proven fraud_agent/investigation/nodes.py. Every node
returns a partial state update. External calls (LLM, Vector Search) go
through injected dependencies so unit tests run fully mocked and never
contact live Databricks endpoints.

SAFETY: the human_approval node PAUSES execution via langgraph
interrupt(); the transaction is never auto-decided. APPROVE / DECLINE /
ESCALATE come only from a human resume — matching the Decision table
contract (human decisions only)."""

from __future__ import annotations

import time
from typing import Any, Callable, Dict, Optional, Tuple

from pydantic import ValidationError

from ..common.logging import log_event
from ..observability import agent_metrics
from .patterns import (
    analyze_transaction,
    build_rag_query,
    identify_risk_indicators,
)
from .reasoning import (
    build_correlation_prompt,
    build_investigation_report,
    invoke_structured,
)
from .schemas import (
    CorrelationResult,
    InvestigationReport,
    ModelPrediction,
    TransactionDetails,
)

APPROVE, DECLINE, ESCALATE = "APPROVE", "DECLINE", "ESCALATE"
VALID_DECISIONS = {APPROVE, DECLINE, ESCALATE}

# RAG chunk text truncated in the review payload for readability
REVIEW_CHUNK_PREVIEW_CHARS = 800


def _normalize_prediction(raw: Any) -> Tuple[Optional[dict], Optional[str]]:
    """Accept dicts (from model_predictions) or ModelPrediction; returns
    (normalized_dict, error_or_None). Never invents a label."""
    if isinstance(raw, ModelPrediction):
        return raw.model_dump(), None
    if isinstance(raw, dict):
        try:
            pred = ModelPrediction.model_validate(raw)
        except ValidationError:
            return None, "model_prediction failed validation"
        return pred.model_dump(), None
    if raw is None:
        return None, "model_prediction is missing"
    return None, "model_prediction has unsupported type"


# ---------------------------------------------------------------------
# Node 1 — validate inputs and derive deterministic transaction context
# ---------------------------------------------------------------------


def transaction_context_analysis(state: dict) -> dict:
    investigation_id = state.get("investigation_id") or "unknown"
    errors = []
    context: Dict[str, Any] = {}
    tx = None

    try:
        tx = TransactionDetails.model_validate(state.get("transaction") or {})
    except ValidationError as exc:
        fields = sorted({str(err["loc"][0]) for err in exc.errors() if err.get("loc")})
        errors.append(
            "invalid or missing transaction fields: "
            + (", ".join(fields) if fields else "unspecified")
        )

    prediction, prediction_error = _normalize_prediction(state.get("model_prediction"))
    if prediction_error and (state.get("prediction_status") or "") != "missing":
        # A missing prediction is a legitimate degraded mode (row recorded
        # it); anything else malformed is a validation error.
        errors.append(prediction_error)

    if tx is not None:
        context = analyze_transaction(tx)

    if errors:
        log_event("investigation_started", status="error", error="invalid_input")
        return {
            "investigation_id": investigation_id,
            "transaction_context": context,
            "model_prediction": prediction or {},
            "validation_error": "; ".join(errors),
            "retrieval_status": "skipped",
        }

    log_event("investigation_started", status="ok", investigation_id=investigation_id)
    return {
        "investigation_id": investigation_id,
        "transaction_context": context,
        "model_prediction": prediction or {},
        "validation_error": "",
    }


# ---------------------------------------------------------------------
# Node 2 — deterministic red-flag rules (no LLM, no fabrication)
# ---------------------------------------------------------------------


def suspicious_pattern_identification(state: dict) -> dict:
    if state.get("validation_error"):
        return {}  # routed around by the conditional edge; defensive
    tx = TransactionDetails.model_validate(state["transaction"])
    context = state.get("transaction_context", {})
    indicators = [i.model_dump() for i in identify_risk_indicators(tx, context)]
    rag_query = build_rag_query(tx, context, indicators)
    log_event(
        "investigation_patterns_identified",
        status="ok",
        investigation_id=state.get("investigation_id", "unknown"),
        count=len(indicators),
    )
    return {"risk_indicators": indicators, "rag_query": rag_query}


# ---------------------------------------------------------------------
# Node 3 — evidence retrieval (Vector Search; Phase 8 wires the client)
# ---------------------------------------------------------------------


def rag_evidence_retrieval(state: dict, retriever: Callable[[str], dict]) -> dict:
    if state.get("validation_error"):
        agent_metrics.RAG_RETRIEVALS.labels(status="skipped").inc()
        log_event("investigation_rag_retrieval", status="skipped")
        return {"retrieval_status": "skipped", "rag_documents": []}

    query = state.get("rag_query") or "fraud investigation red flags"
    started = time.perf_counter()
    try:
        result = retriever(query)
        documents = result.get("documents", []) if isinstance(result, dict) else list(result)
        sources = result.get("sources") if isinstance(result, dict) else None
        if sources is None:
            sources = sorted({d.get("source", "") for d in documents if isinstance(d, dict)})
        status = "success" if documents else "empty"
        elapsed = time.perf_counter() - started
        agent_metrics.RAG_RETRIEVALS.labels(status=status).inc()
        agent_metrics.RAG_DURATION.observe(elapsed)
        agent_metrics.TOOL_INVOCATIONS.labels(tool="rag_retrieval", status=status).inc()
        agent_metrics.TOOL_DURATION.labels(tool="rag_retrieval").observe(elapsed)
        agent_metrics.RAG_DOCUMENTS.inc(len(documents))
        log_event("investigation_rag_retrieval", status=status)
        return {
            "retrieval_status": status,
            "rag_documents": documents,
            "sources": sources,
        }
    except Exception as exc:
        elapsed = time.perf_counter() - started
        agent_metrics.RAG_RETRIEVALS.labels(status="error").inc()
        agent_metrics.RAG_DURATION.observe(elapsed)
        agent_metrics.TOOL_INVOCATIONS.labels(tool="rag_retrieval", status="error").inc()
        agent_metrics.TOOL_DURATION.labels(tool="rag_retrieval").observe(elapsed)
        agent_metrics.ERRORS.labels(kind="rag").inc()
        log_event(
            "investigation_rag_retrieval",
            status="error",
            error=type(exc).__name__,
        )
        return {
            "retrieval_status": "error",
            "rag_documents": [],
            "sources": [],
        }


# ---------------------------------------------------------------------
# Node 4 — correlate prediction + indicators + evidence (Llama 3.3 70B)
# ---------------------------------------------------------------------


def evidence_correlation(state: dict, llm_factory: Callable[[], Any]) -> dict:
    if state.get("validation_error"):
        return {}  # routed around by the conditional edge; defensive

    prompt = build_correlation_prompt(
        transaction=state.get("transaction", {}),
        prediction=state.get("model_prediction", {}),
        context=state.get("transaction_context", {}),
        indicators=state.get("risk_indicators", []),
        documents=state.get("rag_documents", []),
    )

    try:
        llm = llm_factory()
    except Exception:
        log_event("investigation_llm_factory", status="error", error="factory_failed")
        return {
            "degraded": True,
            "correlation": {},
            "investigation_error": "llm_factory_failed",
        }

    parsed, error = invoke_structured(llm, prompt, CorrelationResult)

    if parsed is None:
        log_event(
            "investigation_evidence_correlation",
            status="degraded",
            error=error,
        )
        return {
            "degraded": True,
            "correlation": {},
            "investigation_error": error,
        }

    log_event("investigation_evidence_correlation", status="ok")
    return {"correlation": parsed.model_dump(), "degraded": False}


# ---------------------------------------------------------------------
# Node 5 — assemble the validated report via deterministic guardrails
# ---------------------------------------------------------------------


def investigation_report(state: dict) -> dict:
    investigation_id = state.get("investigation_id") or "unknown"
    validation_error = state.get("validation_error", "")

    report: InvestigationReport = build_investigation_report(
        investigation_id=investigation_id,
        transaction_reference=state.get("transaction_reference", "unknown"),
        transaction=state.get("transaction", {}),
        prediction=state.get("model_prediction", {}),
        context=state.get("transaction_context", {}),
        indicators=state.get("risk_indicators", []),
        documents=state.get("rag_documents", []),
        retrieval_status=state.get("retrieval_status", "skipped"),
        correlation=state.get("correlation") or {},
        degraded=bool(state.get("degraded")),
        validation_error=validation_error,
        prediction_status=state.get("prediction_status", "ok"),
        degradation_reason=(validation_error or state.get("investigation_error") or None),
    )

    status = "degraded" if (report.degraded or validation_error) else "ok"
    log_event(
        "investigation_report_assembled",
        status=status,
        investigation_id=investigation_id,
        recommended_action=report.recommended_action,
    )
    return {
        "investigation_report": report.model_dump(),
        "recommended_action": report.recommended_action,
        "requires_human_review": report.requires_human_review,
    }


# ---------------------------------------------------------------------
# Node 6 — HUMAN approval (interrupt; the decision is never automated)
# ---------------------------------------------------------------------


def human_approval(state: dict) -> dict:
    """Pause execution and present the case to a human investigator.

    interrupt() halts the graph here; it returns only when the workflow
    is resumed with Command(resume={"decision": ..., "comments": ...}).
    Invalid decisions re-prompt; NOTHING is ever auto-approved."""
    from langgraph.types import interrupt

    report = state.get("investigation_report") or {}

    review_payload = {
        "investigation_id": state.get("investigation_id"),
        "transaction_id": state.get("transaction_id"),
        "transaction": state.get("transaction", {}),
        "model_prediction": state.get("model_prediction", {}),
        "risk_indicators": report.get("risk_indicators", []),
        "evidence_sources": report.get("evidence_sources", []),
        "rag_findings": [
            {
                "source": doc.get("source"),
                "chunk_text": (doc.get("chunk_text") or "")[:REVIEW_CHUNK_PREVIEW_CHARS],
            }
            for doc in state.get("rag_documents", [])
            if isinstance(doc, dict)
        ],
        "investigation_report": report,
        "recommended_action": state.get("recommended_action"),
        "requires_human_review": state.get("requires_human_review", True),
        "valid_decisions": sorted(VALID_DECISIONS),
    }

    prompt: Any = review_payload

    while True:
        decision_data = interrupt(prompt)

        if isinstance(decision_data, dict) and decision_data.get("decision") in VALID_DECISIONS:
            break

        prompt = {
            "status": "invalid_decision",
            "message": (
                "Decision must be APPROVE, DECLINE or ESCALATE. Resubmit "
                "via resume_investigation()."
            ),
            "review_payload": review_payload,
        }

    log_event(
        "investigation_human_decision",
        status="ok",
        investigation_id=state.get("investigation_id", "unknown"),
        decision=decision_data["decision"],
    )
    return {
        "human_decision": decision_data["decision"],
        "reviewer_comments": decision_data.get("comments", ""),
        "review_payload": review_payload,
    }
