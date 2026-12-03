"""LangGraph node functions for the fraud investigation subgraph.

Every node returns a partial state update (dict). External calls (LLM,
Vector Search) go through injected dependencies (llm_factory /
retriever) so unit tests run fully mocked and never contact live
Databricks endpoints. The default dependencies lazily import the
EXISTING app modules (llm.get_llm, rag_retriever.retrieve_documents) —
reuse, not duplication.

Observability uses the existing observability.py (log_event /
log_exception / timed) — stage names, latencies, statuses and exception
class names only; never credentials, transaction data or document
content. observability is optional at import time so the package can
also run standalone outside the app root.
"""

from __future__ import annotations

import contextlib
from typing import Any, Callable, Dict, Optional, Tuple

from pydantic import ValidationError

try:  # existing app module (stdlib-only) — optional for standalone use
    import observability
except ImportError:  # pragma: no cover — package used outside app root
    observability = None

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
    new_investigation_id,
    parse_model_prediction,
)


def _timed(stage: str):
    """observability.timed, or a no-op context manager if unavailable."""
    if observability is not None:
        return observability.timed(stage)
    return contextlib.nullcontext()


def _log_event(stage: str, status: str = "success", **fields):
    if observability is not None:
        observability.log_event(stage, status=status, **fields)


def _log_exception(stage: str, exc: BaseException):
    if observability is not None:
        observability.log_exception(stage, exc)


def _normalize_prediction(
    raw: Any,
) -> Tuple[Optional[dict], Optional[str]]:
    """Accept {label|prediction|predictions} dicts, ModelPrediction, or
    the raw serving string returned by the existing fraud_prediction
    tool. Returns (normalized_dict, error_or_None)."""
    if isinstance(raw, ModelPrediction):
        return raw.model_dump(), None
    if isinstance(raw, dict):
        label = raw.get("label", raw.get("prediction", raw.get("predictions")))
        if isinstance(label, str):
            try:
                return parse_model_prediction(label).model_dump(), None
            except Exception:
                return None, "model_prediction string could not be parsed"
        if label in (0, 1, 0.0, 1.0):
            return {
                "label": int(label),
                "model_name": raw.get("model_name"),
            }, None
        return None, "model_prediction is missing a valid 'label' (0/1)"
    if isinstance(raw, str):
        try:
            return parse_model_prediction(raw).model_dump(), None
        except Exception:
            return None, (
                "model_prediction string could not be parsed "
                "(no predictions=[...] found)"
            )
    return None, "model_prediction is missing"


# ---------------------------------------------------------------------
# Node 1 — validate inputs and derive deterministic transaction context
# ---------------------------------------------------------------------

def transaction_context_analysis(state: dict) -> dict:
    investigation_id = state.get("investigation_id") or new_investigation_id()
    errors = []
    context: Dict[str, Any] = {}
    tx = None

    try:
        tx = TransactionDetails.model_validate(state.get("transaction") or {})
    except ValidationError as exc:
        fields = sorted(
            {
                str(err["loc"][0])
                for err in exc.errors()
                if err.get("loc")
            }
        )
        errors.append(
            "invalid or missing transaction fields: "
            + (", ".join(fields) if fields else "unspecified")
        )

    prediction, prediction_error = _normalize_prediction(
        state.get("model_prediction")
    )
    if prediction_error:
        errors.append(prediction_error)

    if tx is not None:
        with _timed("investigation_context_analysis"):
            context = analyze_transaction(tx)

    if errors:
        _log_event("investigation_started", status="error", error="invalid_input")
        # The conditional edge routes straight to investigation_report,
        # bypassing the retrieval node — set the status here so the
        # output state contract always carries retrieval_status.
        return {
            "investigation_id": investigation_id,
            "transaction_context": context,
            "model_prediction": prediction or {},
            "validation_error": "; ".join(errors),
            "retrieval_status": "skipped",
        }

    _log_event("investigation_started", status="success")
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
    with _timed("investigation_pattern_identification"):
        indicators = [
            i.model_dump() for i in identify_risk_indicators(tx, context)
        ]
        rag_query = build_rag_query(tx, context, indicators)
    _log_event("investigation_patterns_identified", status="success")
    return {"risk_indicators": indicators, "rag_query": rag_query}


# ---------------------------------------------------------------------
# Node 3 — evidence retrieval via the EXISTING RAG retriever
# ---------------------------------------------------------------------

def rag_evidence_retrieval(state: dict, retriever: Callable[[str], dict]) -> dict:
    if state.get("validation_error"):
        _log_event("investigation_rag_retrieval", status="skipped")
        return {"retrieval_status": "skipped", "rag_documents": []}

    provided = state.get("provided_evidence") or []
    if provided:
        sources = sorted(
            {
                d.get("source", "")
                for d in provided
                if isinstance(d, dict)
            }
        )
        _log_event("investigation_rag_retrieval", status="provided")
        return {
            "retrieval_status": "provided",
            "rag_documents": list(provided),
            "documents": list(provided),
            "sources": sources,
        }

    query = (
        state.get("rag_query")
        or state.get("question")
        or "fraud investigation red flags"
    )
    try:
        with _timed("investigation_rag_retrieval"):
            result = retriever(query)
        documents = (
            result.get("documents", [])
            if isinstance(result, dict)
            else list(result)
        )
        sources = (
            result.get("sources")
            if isinstance(result, dict)
            else None
        )
        if sources is None:
            sources = sorted(
                {
                    d.get("source", "")
                    for d in documents
                    if isinstance(d, dict)
                }
            )
        status = "success" if documents else "empty"
        _log_event("investigation_rag_retrieval", status=status)
        return {
            "retrieval_status": status,
            "rag_documents": documents,
            "documents": documents,
            "sources": sources,
        }
    except Exception as exc:
        _log_exception("investigation_rag_retrieval", exc)
        return {
            "retrieval_status": "error",
            "rag_documents": [],
            "documents": [],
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
    except Exception as exc:
        _log_exception("investigation_llm_factory", exc)
        return {
            "degraded": True,
            "correlation": {},
            "investigation_error": "llm_factory_failed",
        }

    with _timed("investigation_evidence_correlation"):
        parsed, error = invoke_structured(llm, prompt, CorrelationResult)

    if parsed is None:
        _log_event(
            "investigation_evidence_correlation",
            status="degraded",
            error=error,
        )
        return {
            "degraded": True,
            "correlation": {},
            "investigation_error": error,
        }

    _log_event("investigation_evidence_correlation", status="success")
    return {"correlation": parsed.model_dump(), "degraded": False}


# ---------------------------------------------------------------------
# Node 5 — assemble the validated report via deterministic guardrails
# ---------------------------------------------------------------------

def investigation_report(state: dict) -> dict:
    investigation_id = (
        state.get("investigation_id") or new_investigation_id()
    )
    validation_error = state.get("validation_error", "")

    try:
        report = build_investigation_report(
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
            degradation_reason=(
                validation_error
                or state.get("investigation_error")
                or None
            ),
        )
        status = (
            "degraded" if (report.degraded or validation_error) else "success"
        )
    except Exception as exc:  # defensive — never crash at reporting time
        _log_exception("investigation_report_assembly", exc)
        report = InvestigationReport(
            investigation_id=investigation_id,
            transaction_reference=state.get("transaction_reference", "unknown"),
            model_prediction=ModelPrediction(label=None),
            investigation_summary=(
                "Investigation could not be completed: report assembly error."
            ),
            reasoning=f"report_assembly_error: {type(exc).__name__}",
            confidence=0.0,
            recommended_action="ESCALATE",
            requires_human_review=True,
            degraded=True,
            retrieval_status=state.get("retrieval_status", "unknown"),
            prediction_status=state.get("prediction_status", "ok"),
            degradation_reason="report_assembly_error",
        )
        status = "degraded"

    _log_event("investigation_completed", status=status)
    return {
        "investigation_report": report.model_dump(),
        "recommended_action": report.recommended_action,
        "requires_human_review": report.requires_human_review,
        "answer": report.investigation_summary,
    }
