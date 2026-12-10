"""Compilation of the investigation workflow graph (Phase 7).

Topology (conditional routing only where genuinely required — the
single validation-error bypass):

    START
      -> transaction_context_analysis
         |- validation error -> investigation_report -> human_approval
         - otherwise:
      -> suspicious_pattern_identification
      -> rag_evidence_retrieval
      -> evidence_correlation
      -> investigation_report
      -> human_approval  [interrupt — pauses for a human decision]
      -> END

Dependency injection: build_workflow(llm_factory=..., retriever=...,
checkpointer=...) accepts test doubles. The default LLM factory lazily
builds the ChatDatabricks client for Llama 3.3 70B (live calls cost
tokens — tests always inject a fake). The default retriever is a
Phase 8 placeholder returning no documents; the guardrail policy then
never recommends CLEAR on empty evidence, so the platform fails safe.

CHECKPOINTING: pass a durable checkpointer (PostgresSaver on the
fraud-platform DB) so an interrupted (AWAITING_REVIEW) workflow can be
resumed from ANY process; MemorySaver keeps state in-process only.
"""

from __future__ import annotations

from typing import Any, Callable, Optional

from langgraph.graph import END, START, StateGraph

from ..common.config import Settings, get_settings
from ..observability.agent_metrics import observe_node
from .nodes import (
    evidence_correlation,
    human_approval,
    investigation_report,
    rag_evidence_retrieval,
    suspicious_pattern_identification,
    transaction_context_analysis,
)
from .state import WorkflowState


def _default_llm_factory() -> Any:
    """Llama 3.3 70B via ChatDatabricks (lazy import; live calls cost
    tokens — unit tests inject a fake and never touch this path)."""
    from databricks_langchain import ChatDatabricks  # validated integration;
    # do NOT use langchain_databricks — frozen at langchain-core<0.4, conflicts
    # with langgraph>=1.1 (and drags mlflow→matplotlib into resolution)

    settings = get_settings()
    return ChatDatabricks(endpoint=settings.llm_model_endpoint)


def _default_retriever(query):
    """Real RAG retriever (Phase 8): the EXISTING fraud_policy Vector
    Search index — read-only queries only, nothing created/modified.
    Import stays lazy so unit tests (fake retrievers) never build a
    WorkspaceClient."""
    from ..rag.client import make_rag_retriever

    return make_rag_retriever()(query)


def _route_after_validation(state: dict) -> str:
    """Bypass the analysis pipeline entirely on invalid input."""
    if state.get("validation_error"):
        return "investigation_report"
    return "suspicious_pattern_identification"


def build_workflow(
    llm_factory: Optional[Callable[[], Any]] = None,
    retriever: Optional[Callable[[str], dict]] = None,
    checkpointer: Any = None,
):
    """Compile the investigation workflow.

    Args:
        llm_factory: zero-arg callable returning an object with
            .invoke(prompt) -> response with .content; defaults to
            ChatDatabricks(Llama 3.3 70B).
        retriever: callable(query) -> {"documents": [...],
            "sources": [...]}; defaults to the Phase 8 placeholder.
        checkpointer: langgraph checkpointer for durable interrupt/
            resume (PostgresSaver in production, MemorySaver in tests).
    """
    llm_factory = llm_factory or _default_llm_factory
    retriever = retriever or _default_retriever

    builder = StateGraph(WorkflowState)

    # U7.2 observability: every node is wrapped with observe_node (node
    # execution/duration metrics on AGENT_REGISTRY). human_approval uses
    # timed=False — it blocks inside interrupt() until a human resumes,
    # so its elapsed time would be human wait latency, not node latency.
    builder.add_node(
        "transaction_context_analysis",
        observe_node("transaction_context_analysis", transaction_context_analysis),
    )
    builder.add_node(
        "suspicious_pattern_identification",
        observe_node(
            "suspicious_pattern_identification",
            suspicious_pattern_identification,
        ),
    )
    builder.add_node(
        "rag_evidence_retrieval",
        observe_node(
            "rag_evidence_retrieval",
            lambda state, _r=retriever: rag_evidence_retrieval(state, _r),
        ),
    )
    builder.add_node(
        "evidence_correlation",
        observe_node(
            "evidence_correlation",
            lambda state, _f=llm_factory: evidence_correlation(state, _f),
        ),
    )
    builder.add_node(
        "investigation_report",
        observe_node("investigation_report", investigation_report),
    )
    builder.add_node(
        "human_approval",
        observe_node("human_approval", human_approval, timed=False),
    )

    builder.add_edge(START, "transaction_context_analysis")
    builder.add_conditional_edges(
        "transaction_context_analysis",
        _route_after_validation,
        {
            "investigation_report": "investigation_report",
            "suspicious_pattern_identification": ("suspicious_pattern_identification"),
        },
    )
    builder.add_edge("suspicious_pattern_identification", "rag_evidence_retrieval")
    builder.add_edge("rag_evidence_retrieval", "evidence_correlation")
    builder.add_edge("evidence_correlation", "investigation_report")
    builder.add_edge("investigation_report", "human_approval")
    builder.add_edge("human_approval", END)

    return builder.compile(checkpointer=checkpointer)


def build_checkpointer(settings: Optional[Settings] = None):
    """Checkpointer per settings: 'postgres' uses the fraud-platform DB
    (durable, resumable from any process); anything else uses
    MemorySaver (in-process only). PostgresSaver.setup() is idempotent.

    The installed langgraph's from_conn_string is a context manager
    (saver only lives inside the with-block), so we mirror its exact
    internals — psycopg.connect(autocommit=True, prepare_threshold=0,
    dict_row) — and keep the connection open for the caller's workflow
    lifetime. Single connection: not thread-safe; one workflow run at
    a time per checkpointer (our usage is sequential).

    Lifecycle contract (final remediation): the caller that OWNS the
    checkpointer (i.e. built it because none was injected) must call
    close_checkpointer() when finished. Checkpoints already live in
    PostgreSQL — closing the connection never loses durable state,
    and any later process resumes by rebuilding a fresh checkpointer."""
    settings = settings or get_settings()
    if settings.checkpoint_backend == "postgres" and settings.database_url:
        import psycopg
        from psycopg.rows import dict_row
        from langgraph.checkpoint.postgres import PostgresSaver

        conn_string = settings.database_url.replace("postgresql+psycopg://", "postgresql://")
        conn = psycopg.connect(
            conn_string,
            autocommit=True,
            prepare_threshold=0,
            row_factory=dict_row,
        )
        checkpointer = PostgresSaver(conn)
        checkpointer.setup()
        return checkpointer
    from langgraph.checkpoint.memory import MemorySaver

    return MemorySaver()


def close_checkpointer(checkpointer) -> None:
    """Close the underlying psycopg connection (no-op for MemorySaver
    and injected checkpointers whose owner manages their lifecycle).
    Best-effort: never raises — a stuck connection must not poison the
    caller's success path after checkpoints are already persisted."""
    conn = getattr(checkpointer, "conn", None)
    if conn is None:
        return
    try:
        conn.close()
    except Exception:  # noqa: BLE001 — checkpoints are already durable
        pass


def invoke_config(thread_id: str, settings: Optional[Settings] = None):
    """langgraph config dict for one investigation thread."""
    settings = settings or get_settings()
    return {
        "configurable": {"thread_id": thread_id},
        "recursion_limit": settings.graph_recursion_limit,
    }


_graph = None


def get_workflow():
    """Compiled workflow with the REAL (live) dependencies, built once.
    Production path — tests call build_workflow() with fakes instead."""
    global _graph
    if _graph is None:
        _graph = build_workflow()
    return _graph
