"""Phase 2A thin-wrapper integration: investigation subgraph in the
HITL fraud review graph.

This module wires the EXISTING fraud agent nodes together with the
investigation subgraph (fraud_agent/investigation) WITHOUT modifying
any of them:

    START -> safe_retrieval -> assistant
               |- no tool call, RAG healthy -> END          (pure RAG, unchanged)
               |- no tool call, RAG outage  -> rag_outage_response -> END
               |                                   (deterministic fallback)
               +- tool call -> tools (fraud_prediction, exactly once)
             -> prediction_handoff (normalize; never calls tools)
                  |- prediction missing -> human_review
                  +- valid/error/malformed -> guarded_investigation
             -> ALWAYS human_review (interrupt; decision vocabulary
                 APPROVE | REJECT | INVESTIGATE is authoritative and
                 unchanged — the investigation recommendation is
                 advisory context only, NEVER an auto-clear)
             -> final_response -> END

HUMAN AUTHORITY: nothing in this module can approve, reject or clear a
transaction. Every outcome — CLEAR, INVESTIGATE, ESCALATE, degraded
results and prediction failures — routes to the existing
human_review interrupt.

SAFETY: prediction errors are surfaced only as CLOSED error
categories; raw endpoint responses, exception messages and stack
traces never enter graph state, review payloads, logs or the UI.

RETRIEVAL BUDGET: at most two Vector Search attempts per transaction —
one from the existing parent retrieval node and (only when the
parent found nothing) one from the investigation subgraph. Degraded
fallbacks perform zero retrieval.

Entry point:
    build_hitl_graph_with_investigation(checkpointer=None,
        prediction_tool=None, investigation_graph=None)

hitl.build_hitl_graph(checkpointer) keeps the LEGACY topology by
default — the investigation graph is OPT-IN via
with_investigation=True or FRAUD_INVESTIGATION_ENABLED=true/1/yes/on
(flag defaults to OFF; see hitl.py).
"""

from __future__ import annotations

import os
import uuid
from typing import Any, Dict, List, NotRequired, Optional

from langgraph.graph import END, START, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition

import observability

from agent_graph import assistant_node, retrieval_node
from hitl import (
    ReviewAgentState,
    final_response_node,
    human_review_node,
)

__all__ = [
    "InvestigationAgentState",
    "ERROR_CATEGORIES",
    "PREDICTION_MISSING",
    "PREDICTION_VALID",
    "PREDICTION_ENDPOINT_ERROR",
    "PREDICTION_TOOL_REJECTED",
    "PREDICTION_MALFORMED",
    "RAG_OUTAGE_MESSAGE",
    "normalize_prediction",
    "prediction_handoff_node",
    "safe_retrieval_node",
    "rag_outage_response_node",
    "build_hitl_graph_with_investigation",
]

# ---------------------------------------------------------------------
# Closed prediction-error vocabulary — the ONLY thing that may surface
# in state, review payloads, logs and the reviewer UI. Never raw
# endpoint responses, exception messages or stack traces.
# ---------------------------------------------------------------------

PREDICTION_VALID = "valid"
PREDICTION_ENDPOINT_ERROR = "endpoint_error"
PREDICTION_TOOL_REJECTED = "tool_input_rejected"
PREDICTION_MALFORMED = "malformed_response"
PREDICTION_MISSING = "missing"

ERROR_CATEGORIES = {
    PREDICTION_ENDPOINT_ERROR: "MODEL_SERVING_ERROR",
    PREDICTION_TOOL_REJECTED: "INVALID_TRANSACTION_INPUT",
    PREDICTION_MALFORMED: "MALFORMED_MODEL_RESPONSE",
    PREDICTION_MISSING: "NO_PREDICTION_AVAILABLE",
}

_ENDPOINT_ERROR_PREFIX = "Fraud prediction endpoint error:"
_TOOL_VALIDATION_PREFIXES = ("Invalid transaction type:", "Invalid transaction:")

# Deterministic pure-RAG outage fallback (no LLM, no retrieval,
# no question echo — a fixed, safe template).
RAG_OUTAGE_MESSAGE = (
    "Knowledge retrieval is currently unavailable, so this question "
    "cannot be answered from the fraud knowledge base right now. No "
    "answer was generated without supporting evidence. Please retry "
    "later or contact the fraud team."
)


# ---------------------------------------------------------------------
# Parent state — superset of ReviewAgentState (add_messages and all
# existing fields preserved by inheritance). All new keys are
# NotRequired so legacy invocations and old checkpoints stay valid.
# ---------------------------------------------------------------------


class InvestigationAgentState(ReviewAgentState):
    """ReviewAgentState + investigation inputs/outputs.

    Inputs (marshalled by prediction_handoff_node):
        transaction: the 7 raw PaySim fields from the tool call
        transaction_reference: caller-supplied if provided, else a
            unique per-instance UUID (NEVER a hash of transaction data)
        model_prediction: normalized closed-enum dict (see
            normalize_prediction) — the raw serving string is never
            stored in state
        provided_evidence: parent RAG documents, reused by the
            subgraph so no duplicate Vector Search call happens
    Health:
        rag_status: "success" | "error" for the parent retrieval
    Outputs (written by the guarded investigation node):
        investigation_report: schema-valid InvestigationReport (dict)
        recommended_action: CLEAR | INVESTIGATE | ESCALATE (advisory)
        requires_human_review: always respected — True routes to the
            existing human_review interrupt
    """

    # inputs
    transaction: NotRequired[dict]
    transaction_reference: NotRequired[str]
    model_prediction: NotRequired[dict]
    provided_evidence: NotRequired[list]
    # pipeline health
    rag_status: NotRequired[str]
    # outputs
    investigation_report: NotRequired[dict]
    recommended_action: NotRequired[str]
    requires_human_review: NotRequired[bool]


# ---------------------------------------------------------------------
# Prediction normalization (safe error categories only)
# ---------------------------------------------------------------------


def normalize_prediction(raw: Optional[str]) -> Dict[str, Any]:
    """Classify and validate the raw fraud_prediction ToolMessage.

    Returns a closed-vocabulary dict:
        {"status": ..., "label": 0|1|None, "model_name": str|None,
         "error_category": str|None}

    Raw endpoint responses, exception messages and stack traces are
    NEVER included — only the bounded enums above. The fraud
    prediction model's output (label) and the investigation agent's
    later recommendation remain strictly separate fields.
    """

    if raw is None or not str(raw).strip():
        return _prediction(PREDICTION_MISSING, label=None, model_name=None)

    text = str(raw)

    if text.startswith(_ENDPOINT_ERROR_PREFIX):
        # The existing tool already reduces serving failures to a safe
        # prefix + exception class name; we surface only the closed
        # category, never the suffix.
        return _prediction(PREDICTION_ENDPOINT_ERROR, label=None, model_name=None)

    if text.startswith(_TOOL_VALIDATION_PREFIXES):
        return _prediction(PREDICTION_TOOL_REJECTED, label=None, model_name=None)

    try:
        from investigation.schemas import parse_model_prediction

        parsed = parse_model_prediction(text)
    except Exception:  # malformed serving output — closed category only
        return _prediction(PREDICTION_MALFORMED, label=None, model_name=None)

    return _prediction(
        PREDICTION_VALID,
        label=parsed.label,
        model_name=parsed.model_name,
    )


def _prediction(
    status: str,
    label: Optional[int],
    model_name: Optional[str],
) -> Dict[str, Any]:
    return {
        "status": status,
        "label": label,
        "model_name": model_name,
        "error_category": ERROR_CATEGORIES.get(status),
    }


# ---------------------------------------------------------------------
# Wrapper nodes
# ---------------------------------------------------------------------


def safe_retrieval_node(state: InvestigationAgentState) -> dict:
    """Thin wrapper around the EXISTING retrieval_node.

    A Vector Search outage must degrade the workflow, never terminate
    it: on failure the graph continues with empty documents and
    rag_status="error" (pure-RAG questions then get the deterministic
    outage answer; transaction questions still reach the prediction
    tool and human review). The successful path is byte-identical to
    the original node.
    """

    try:
        update = retrieval_node(state)
    except Exception as exc:
        observability.log_exception("parent_rag_retrieval", exc)
        return {"documents": [], "sources": [], "rag_status": "error"}

    merged = dict(update or {})
    merged["rag_status"] = "success"
    return merged


def rag_outage_response_node(state: InvestigationAgentState) -> dict:
    """Deterministic pure-RAG fallback during Vector Search outages.

    No LLM generation, no retrieval, no question echo — a fixed
    template, so the degraded answer can never hallucinate. The
    healthy pure-RAG path (assistant -> END) is unchanged.
    """

    observability.log_event("pure_rag_response", status="degraded_outage")
    return {"answer": RAG_OUTAGE_MESSAGE, "sources": []}


def prediction_handoff_node(state: InvestigationAgentState) -> dict:
    """Extract, normalize and marshal the prediction for investigation.

    Reads the message history only — it NEVER invokes fraud_prediction
    (the single ToolNode execution remains the only one) — and reuses
    the parent RAG documents as provided evidence so the subgraph
    performs no duplicate retrieval.
    """

    # Lazy import: hitl.build_hitl_graph imports this module lazily, so
    # a top-level import here would be circular.
    from hitl import _extract_review_context
    from investigation.schemas import RAW_TRANSACTION_FIELDS

    transaction_args, raw_prediction = _extract_review_context(
        state.get("messages", [])
    )

    normalized = normalize_prediction(raw_prediction)

    transaction = {}
    if transaction_args:
        transaction = {
            field: transaction_args.get(field)
            for field in RAW_TRANSACTION_FIELDS
            if transaction_args.get(field) is not None
        }

    # Caller-supplied reference wins; otherwise a unique per-instance
    # UUID — NEVER a deterministic hash of transaction data.
    transaction_reference = (
        state.get("transaction_reference")
        or f"invref-{uuid.uuid4().hex[:16]}"
    )

    # Reuse parent evidence: only well-formed chunks flow through.
    provided_evidence = [
        doc
        for doc in state.get("documents", [])
        if isinstance(doc, dict)
        and {"chunk_id", "source", "chunk_text"} <= doc.keys()
    ]

    observability.log_event(
        "prediction_handoff", status=normalized["status"]
    )

    return {
        "transaction": transaction,
        "transaction_reference": transaction_reference,
        "model_prediction": normalized,
        "provided_evidence": provided_evidence,
    }


def _route_after_handoff(state: InvestigationAgentState) -> str:
    """Only a MISSING prediction (no ToolMessage at all) skips the
    investigation; valid, endpoint-error, tool-rejected and malformed
    predictions ALL still produce an investigation report and reach
    human review (the subgraph degrades invalid inputs safely).
    """

    prediction = state.get("model_prediction") or {}
    if prediction.get("status") == PREDICTION_MISSING:
        return "human_review"
    return "investigation"


def _route_after_assistant(state: InvestigationAgentState) -> str:
    """tools_condition semantics + the deterministic outage fallback.

    Healthy pure-RAG questions end exactly as before; only a no-tool-
    call answer DURING a retrieval outage is replaced by the fixed
    degraded message.
    """

    if tools_condition(state) == "tools":
        return "tools"
    if state.get("rag_status") == "error":
        return "rag_outage_response"
    return END


# ---------------------------------------------------------------------
# Guarded investigation node — unexpected exceptions degrade instead
# of killing the review thread.
# ---------------------------------------------------------------------

# Parent-state keys the subgraph update may write back (anything else
# the subgraph keeps internally).
_PARENT_SYNC_KEYS = (
    "investigation_report",
    "recommended_action",
    "requires_human_review",
    "documents",
    "sources",
    "answer",
)


def _default_investigation_subgraph():
    """The existing compiled subgraph with the real dependencies."""

    from investigation import get_investigation_subgraph

    return get_investigation_subgraph()


def _investigation_input(state: InvestigationAgentState) -> dict:
    """The exact input contract of the investigation subgraph."""

    return {
        "transaction": state.get("transaction") or {},
        "transaction_reference": state.get("transaction_reference", "unknown"),
        "model_prediction": state.get("model_prediction") or {},
        "provided_evidence": state.get("provided_evidence") or [],
        "messages": state.get("messages", []),
        "question": state.get("question", ""),
        "documents": state.get("documents", []),
        "sources": state.get("sources", []),
        "answer": state.get("answer", ""),
    }


def degraded_fallback_report(
    transaction_reference: Optional[str],
    model_prediction: Optional[dict],
) -> Any:
    """Deterministic, schema-valid degraded report for unexpected
    subgraph exceptions. Built here so the investigation package stays
    untouched; mirrors its fallback semantics (never invents a label,
    never auto-decides — always INVESTIGATE + human review).
    """

    from investigation.schemas import (
        InvestigationReport,
        ModelPrediction,
        new_investigation_id,
    )

    return InvestigationReport(
        investigation_id=new_investigation_id(),
        transaction_reference=transaction_reference or "unknown",
        model_prediction=ModelPrediction(
            label=None,
            model_name=(model_prediction or {}).get("model_name"),
        ),
        risk_indicators=[],
        supporting_evidence=[],
        evidence_sources=[],
        missing_information=[
            "Automated investigation could not complete; manual "
            "review of the transaction and prediction is required."
        ],
        investigation_summary=(
            "The automated investigation could not complete and was "
            "safely degraded. No conclusion was drawn automatically; "
            "a human reviewer must assess this transaction."
        ),
        reasoning=(
            "An unexpected internal error occurred while running the "
            "investigation pipeline. The report was replaced by a "
            "deterministic degraded fallback; nothing was fabricated "
            "and no action was auto-decided."
        ),
        confidence=0.0,
        recommended_action="INVESTIGATE",
        requires_human_review=True,
        degraded=True,
        retrieval_status="skipped",
        prediction_status=(
            "missing" if not model_prediction else "parse_error"
        ),
        degradation_reason="investigation pipeline internal error",
    )


def _make_guarded_investigation_node(investigation_graph=None):
    """Build the guarded investigation node (deps injectable for tests)."""

    def guarded_investigation_node(state: InvestigationAgentState) -> dict:
        subgraph = investigation_graph or _default_investigation_subgraph()
        try:
            update = subgraph.invoke(_investigation_input(state))
        except Exception as exc:
            # ANY unexpected subgraph exception degrades to a
            # schema-valid report and continues to human review —
            # the review thread never dies.
            observability.log_exception("investigation_node", exc)
            report = degraded_fallback_report(
                state.get("transaction_reference"),
                state.get("model_prediction"),
            )
            update = {
                "investigation_report": report.model_dump(),
                "recommended_action": "INVESTIGATE",
                "requires_human_review": True,
            }

        merged = {k: update[k] for k in _PARENT_SYNC_KEYS if k in update}

        if "investigation_report" not in merged or "recommended_action" not in merged:
            # Defensive: even a misbehaving injected graph cannot break
            # the output contract.
            report = degraded_fallback_report(
                state.get("transaction_reference"),
                state.get("model_prediction"),
            )
            merged.update(
                {
                    "investigation_report": report.model_dump(),
                    "recommended_action": "INVESTIGATE",
                    "requires_human_review": True,
                }
            )

        return merged

    return guarded_investigation_node


# ---------------------------------------------------------------------
# Graph assembly
# ---------------------------------------------------------------------


def _human_review_bridge(state: InvestigationAgentState):
    """Annotation wrapper around the EXISTING human_review_node.

    This langgraph version filters a node's input state to the keys
    declared by the node function's `state` annotation. The existing
    node is annotated ReviewAgentState, which would strip the
    investigation keys; this wrapper's InvestigationAgentState
    annotation passes the full superset through, and delegates to
    the original node completely unchanged (human authority and
    interrupt semantics identical).
    """

    return human_review_node(state)


def build_hitl_graph_with_investigation(
    checkpointer=None,
    prediction_tool=None,
    investigation_graph=None,
):
    """Compile the HITL graph with the investigation subgraph wired in.

    Reuses the EXISTING nodes unchanged (assistant, tools, human_review,
    final_response) and adds only wrapper nodes (safe_retrieval,
    rag_outage_response, prediction_handoff, guarded investigation).

    Args (dependency injection for tests — production uses defaults):
        checkpointer: durable checkpointer (e.g. Lakebase PostgresSaver);
            MemorySaver fallback is development-only.
        prediction_tool: a langchain tool with the SAME 7-arg contract as
            fraud_tools.fraud_prediction (stub for tests).
        investigation_graph: a compiled investigation subgraph built
            with injected fakes (build_investigation_subgraph).
    """

    if prediction_tool is None:
        from fraud_tools import fraud_prediction  # existing tool — reuse

        prediction_tool = fraud_prediction

    builder = StateGraph(InvestigationAgentState)

    builder.add_node("retrieve", safe_retrieval_node)
    builder.add_node("assistant", assistant_node)
    builder.add_node("tools", ToolNode([prediction_tool]))
    builder.add_node("prediction_handoff", prediction_handoff_node)
    builder.add_node(
        "investigation", _make_guarded_investigation_node(investigation_graph)
    )
    builder.add_node("human_review", _human_review_bridge)
    builder.add_node("final_response", final_response_node)
    builder.add_node("rag_outage_response", rag_outage_response_node)

    builder.add_edge(START, "retrieve")
    builder.add_edge("retrieve", "assistant")

    # Pure RAG healthy path is UNCHANGED; outage gets the deterministic
    # degraded answer; tool calls proceed to the single prediction.
    builder.add_conditional_edges(
        "assistant",
        _route_after_assistant,
        {
            "tools": "tools",
            "rag_outage_response": "rag_outage_response",
            END: END,
        },
    )

    builder.add_edge("tools", "prediction_handoff")
    builder.add_conditional_edges(
        "prediction_handoff",
        _route_after_handoff,
        {
            "investigation": "investigation",
            "human_review": "human_review",
        },
    )

    # HUMAN AUTHORITY: the investigation outcome NEVER bypasses the
    # reviewer — CLEAR, INVESTIGATE, ESCALATE and every degraded result
    # pause at the same existing interrupt.
    builder.add_edge("investigation", "human_review")

    builder.add_edge("human_review", "final_response")
    builder.add_edge("final_response", END)
    builder.add_edge("rag_outage_response", END)

    from langgraph.checkpoint.memory import MemorySaver

    return builder.compile(
        checkpointer=checkpointer if checkpointer is not None else MemorySaver()
    )
