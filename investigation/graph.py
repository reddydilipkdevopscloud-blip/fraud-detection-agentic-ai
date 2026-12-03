"""Compilation and entry points of the fraud investigation subgraph.

Topology (conditional routing only where genuinely required — the
single validation-error bypass):

    START
      -> transaction_context_analysis
         |- validation error -> investigation_report -> END
         - otherwise continue:
      -> suspicious_pattern_identification
      -> rag_evidence_retrieval      (existing retrieve_documents)
      -> evidence_correlation        (existing Llama 3.3 70B via get_llm)
      -> investigation_report        (deterministic guardrail + Pydantic)
      -> END

The compiled subgraph can be added as a node to the existing agent /
supervisor graph because InvestigationState is a superset of
FraudAgentState (see state.py).

Dependency injection: build_investigation_subgraph(llm_factory=...,
retriever=...) accepts test doubles; the defaults lazily import the
existing app modules so importing this package never touches the
Databricks SDK (unit tests stay fully isolated).
"""

from __future__ import annotations

from typing import Any, Callable, Optional

from langgraph.graph import END, START, StateGraph

from .nodes import (
    evidence_correlation,
    investigation_report,
    rag_evidence_retrieval,
    suspicious_pattern_identification,
    transaction_context_analysis,
)
from .state import InvestigationState


# ---------------------------------------------------------------------
# Default dependencies — LAZY imports of the existing app modules
# (never executed during unit tests, which always inject fakes)
# ---------------------------------------------------------------------

def _default_llm_factory() -> Any:
    """Return the existing shared Llama 3.3 70B ChatDatabricks instance."""
    from llm import get_llm  # existing module — reuse, not duplication

    return get_llm()


def _default_retriever(query: str) -> dict:
    """Query the EXISTING Vector Search index via the existing retriever."""
    from rag_retriever import retrieve_documents  # existing module

    return retrieve_documents(query)


def _route_after_validation(state: dict) -> str:
    """Bypass the analysis pipeline entirely on invalid input."""
    if state.get("validation_error"):
        return "investigation_report"
    return "suspicious_pattern_identification"


def build_investigation_subgraph(
    llm_factory: Optional[Callable[[], Any]] = None,
    retriever: Optional[Callable[[str], dict]] = None,
):
    """Compile the investigation subgraph.

    Args:
        llm_factory: zero-arg callable returning an object with
            .invoke(prompt) -> {content}; defaults to the existing
            llm.get_llm() (Llama 3.3 70B).
        retriever: callable(query) -> {"documents": [...], "sources": [...]};
            defaults to the existing rag_retriever.retrieve_documents.
    """
    llm_factory = llm_factory or _default_llm_factory
    retriever = retriever or _default_retriever

    builder = StateGraph(InvestigationState)

    builder.add_node("transaction_context_analysis", transaction_context_analysis)
    builder.add_node(
        "suspicious_pattern_identification", suspicious_pattern_identification
    )
    # injected dependencies are bound with functools-style closures
    builder.add_node(
        "rag_evidence_retrieval",
        lambda state, _r=retriever: rag_evidence_retrieval(state, _r),
    )
    builder.add_node(
        "evidence_correlation",
        lambda state, _f=llm_factory: evidence_correlation(state, _f),
    )
    builder.add_node("investigation_report", investigation_report)

    builder.add_edge(START, "transaction_context_analysis")
    builder.add_conditional_edges(
        "transaction_context_analysis",
        _route_after_validation,
        {
            "investigation_report": "investigation_report",
            "suspicious_pattern_identification": (
                "suspicious_pattern_identification"
            ),
        },
    )
    builder.add_edge(
        "suspicious_pattern_identification", "rag_evidence_retrieval"
    )
    builder.add_edge("rag_evidence_retrieval", "evidence_correlation")
    builder.add_edge("evidence_correlation", "investigation_report")
    builder.add_edge("investigation_report", END)

    return builder.compile()


_graph = None


def get_investigation_subgraph():
    """Return the compiled subgraph with the real (existing) deps,
    compiling it once on first use."""
    global _graph
    if _graph is None:
        _graph = build_investigation_subgraph()
    return _graph


def run_investigation(
    transaction: dict,
    model_prediction: Any,
    transaction_reference: str = "unknown",
    provided_evidence: Optional[list] = None,
    thread_id: Optional[str] = None,
) -> dict:
    """Standalone convenience entry point (uses the real LLM + RAG).

    For unit tests, invoke build_investigation_subgraph() directly with
    injected fakes instead of this function.
    """
    try:
        from config import RECURSION_LIMIT  # existing module
    except ImportError:  # standalone use outside the app root
        RECURSION_LIMIT = 25

    if thread_id and observability_available():
        import observability

        observability.set_context(thread_id=thread_id)

    try:
        result = get_investigation_subgraph().invoke(
            {
                "transaction": transaction,
                "transaction_reference": transaction_reference,
                "model_prediction": model_prediction,
                "provided_evidence": provided_evidence or [],
                "messages": [],
                "question": "",
                "documents": [],
                "sources": [],
                "answer": "",
            },
            config={"recursion_limit": RECURSION_LIMIT},
        )
    finally:
        if thread_id and observability_available():
            import observability

            observability.clear_context()
    return result


def observability_available() -> bool:
    try:
        import observability  # noqa: F401

        return True
    except ImportError:
        return False
