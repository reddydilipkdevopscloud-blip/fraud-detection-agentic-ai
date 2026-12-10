"""Agent / LangGraph Prometheus instrumentation (U7.2).

All agent metrics live on their OWN CollectorRegistry (AGENT_REGISTRY)
so they can be served from BOTH processes that run agent code:

  * the WORKER process (process_pending_investigations runs the LangGraph
    workflow) — served by observability.worker_metrics, aggregated via
    PROMETHEUS_MULTIPROC_DIR under the Celery prefork pool;
  * the API process (resume_investigations runs the human-decision path)
    — appended to GET /metrics by api.metrics.render_metrics.

Dashboards aggregate with sum by (...) / histogram_quantile so series
from both scrape jobs (fraud-workers, fraud-api) combine correctly.

Cardinality hygiene (same rule as api/metrics.py):
  * node labels come from the FIXED workflow node set (7 values);
  * tool labels are bounded (rag_retrieval | llm_correlation);
  * status/outcome labels are bounded enums. Raw errors, investigation
    ids and thread ids are NEVER metric labels — drill-down uses the
    structured log_event trail (event_id correlated; no OpenTelemetry
    tracing is configured, which this module states honestly).
"""

from __future__ import annotations

import functools
import time
from collections.abc import Callable
from typing import Any, TypeVar

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
)

AGENT_REGISTRY = CollectorRegistry()

# --- workflow execution ----------------------------------------------------
EXECUTIONS = Counter(
    "fraud_agent_executions_total",
    "Investigation workflow executions, by stage reached",
    labelnames=("status",),  # started | reported | failed
    registry=AGENT_REGISTRY,
)
WORKFLOW_DURATION = Histogram(
    "fraud_agent_workflow_duration_seconds",
    "Seconds to run one workflow to the human interrupt (successes only)",
    buckets=(0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0),
    registry=AGENT_REGISTRY,
)
WORKFLOW_OUTCOMES = Counter(
    "fraud_agent_workflow_outcomes_total",
    "Human resume outcomes (resume_investigation result codes)",
    labelnames=("outcome",),  # decided | duplicate | invalid_decision | ...
    registry=AGENT_REGISTRY,
)
REVIEW_RESUMES = Counter(
    "fraud_agent_review_resumes_total",
    "Human-in-the-loop resume invocations, by decision",
    labelnames=("decision",),  # APPROVE | DECLINE | ESCALATE
    registry=AGENT_REGISTRY,
)
RETRIES = Counter(
    "fraud_agent_retries_total",
    "Internal LLM re-prompt retries (JSON/schema repair attempts)",
    registry=AGENT_REGISTRY,
)
ERRORS = Counter(
    "fraud_agent_errors_total",
    "Agent-path errors, by bounded kind",
    labelnames=("kind",),  # workflow | llm | rag
    registry=AGENT_REGISTRY,
)

# --- LangGraph node execution ----------------------------------------------
NODE_EXECUTIONS = Counter(
    "fraud_agent_node_executions_total",
    "Workflow node executions, by node and status",
    labelnames=("node", "status"),  # ok | error
    registry=AGENT_REGISTRY,
)
NODE_DURATION = Histogram(
    "fraud_agent_node_duration_seconds",
    "Per-node execution seconds (human_approval excluded: it blocks "
    "inside interrupt() until a human resumes, so its elapsed time would "
    "be human response latency, not node latency)",
    labelnames=("node",),
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0),
    registry=AGENT_REGISTRY,
)

# --- tool invocations (RAG retrieval + LLM correlation) -------------------
TOOL_INVOCATIONS = Counter(
    "fraud_agent_tool_invocations_total",
    "Tool invocations, by tool and status",
    labelnames=("tool", "status"),  # tool: rag_retrieval | llm_correlation
    registry=AGENT_REGISTRY,
)
TOOL_DURATION = Histogram(
    "fraud_agent_tool_duration_seconds",
    "Tool execution seconds, by tool",
    labelnames=("tool",),
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0),
    registry=AGENT_REGISTRY,
)

# --- LLM observability ------------------------------------------------------
LLM_REQUESTS = Counter(
    "fraud_agent_llm_requests_total",
    "LLM invocations via invoke_structured, by final status",
    labelnames=("status",),  # ok | degraded | invoke_failed
    registry=AGENT_REGISTRY,
)
LLM_LATENCY = Histogram(
    "fraud_agent_llm_latency_seconds",
    "LLM invoke() latency in seconds",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0),
    registry=AGENT_REGISTRY,
)
LLM_TOKENS = Counter(
    "fraud_agent_llm_tokens_total",
    "LLM token usage, only where the provider response exposes it "
    "(langchain usage_metadata input_tokens/output_tokens)",
    labelnames=("kind",),  # prompt | completion
    registry=AGENT_REGISTRY,
)

# --- RAG retrieval -----------------------------------------------------------
RAG_RETRIEVALS = Counter(
    "fraud_agent_rag_retrievals_total",
    "RAG evidence retrievals, by status",
    labelnames=("status",),  # success | empty | error | skipped
    registry=AGENT_REGISTRY,
)
RAG_DURATION = Histogram(
    "fraud_agent_rag_duration_seconds",
    "RAG retrieval latency in seconds",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0),
    registry=AGENT_REGISTRY,
)
RAG_DOCUMENTS = Counter(
    "fraud_agent_rag_documents_total",
    "Documents returned by RAG retrievals",
    registry=AGENT_REGISTRY,
)


def render_agent_metrics() -> bytes:
    """Exposition for AGENT_REGISTRY (debug/tests; production serving goes
    through api /metrics and observability.worker_metrics)."""
    return generate_latest(AGENT_REGISTRY)


F = TypeVar("F", bound=Callable[..., Any])


def observe_node(name: str, fn: F, *, timed: bool = True) -> F:
    """Wrap a workflow node for execution/duration metrics.

    timed=False fits human_approval: it blocks inside interrupt() until
    a human resumes, so only its execution COUNT is meaningful.
    """

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        started = time.perf_counter()
        try:
            result = fn(*args, **kwargs)
        except Exception:
            NODE_EXECUTIONS.labels(node=name, status="error").inc()
            ERRORS.labels(kind="workflow").inc()
            raise
        NODE_EXECUTIONS.labels(node=name, status="ok").inc()
        if timed:
            NODE_DURATION.labels(node=name).observe(time.perf_counter() - started)
        return result

    return wrapper  # type: ignore[return-value]


def observe_llm_response(started: float, response: Any) -> None:
    """Record LLM invoke() latency + token usage. Best-effort: NEVER raises
    (an instrumentation failure must not degrade the investigation)."""
    try:
        LLM_LATENCY.observe(time.perf_counter() - started)
        usage = getattr(response, "usage_metadata", None)
        if isinstance(usage, dict):
            if isinstance(usage.get("input_tokens"), int):
                LLM_TOKENS.labels(kind="prompt").inc(usage["input_tokens"])
            if isinstance(usage.get("output_tokens"), int):
                LLM_TOKENS.labels(kind="completion").inc(usage["output_tokens"])
    except Exception:
        ERRORS.labels(kind="llm").inc()
