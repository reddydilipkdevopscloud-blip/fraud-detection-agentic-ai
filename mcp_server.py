"""MCP (Model Context Protocol) server exposing the fraud agent's tools.

Tools exposed over stdio (run: python mcp_server.py):
  - fraud_prediction_tool     score a PaySim transaction via the existing
                              Model Serving endpoint (reuses fraud_tools —
                              no duplicate implementation)
  - retrieve_fraud_documents RAG retrieval over the fraud corpus
                              (reuses rag_retriever)
  - get_review_status         inspect a HITL review thread, persisted
                              in Lakebase PostgreSQL

Security: OAuth credentials are minted dynamically per connection;
no credentials or transaction data are logged. Lazy initialization —
no connections are opened until the first tool call needs them.

ERROR HANDLING: tool failures are logged IN DETAIL on the server side
(observability.log_exception, includes the traceback in the app's
structured log), but clients only ever receive a SAFE, generic error
message with the exception class name — never a full Python
traceback. The MCP server is a separate process from the FastAPI
app (stdio transport); it is never launched by api.py.
"""

import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from mcp.server.fastmcp import FastMCP

import hitl
import lakebase_pool
import observability
from fraud_tools import fraud_prediction
from rag_retriever import retrieve_documents

# Host/port are configurable via env (MCP_HOST/MCP_PORT) so the same
# server app can run standalone via stdio, or in-process over a
# loopback streamable-http transport for testing.
mcp = FastMCP(
    "fraud-agent",
    host=os.environ.get("MCP_HOST", "127.0.0.1"),
    port=int(os.environ.get("MCP_PORT", "8000")),
)

_state = {}


def _durable_hitl():
    """Lazily build the durable (Lakebase) HITL graph for the
    review-status tool. Reuses hitl's module-level shared graph."""
    if "graph" not in _state:
        pool = lakebase_pool.create_pool(min_size=1, max_size=1)
        _state["pool"] = pool
        _state["graph"] = hitl.get_hitl_graph(
            checkpointer=lakebase_pool.create_checkpointer(pool)
        )
    return _state["graph"]


@mcp.tool()
def fraud_prediction_tool(
    step: float,
    type: str,
    amount: float,
    oldbalanceOrg: float,
    newbalanceOrig: float,
    oldbalanceDest: float,
    newbalanceDest: float,
) -> str:
    """Predict whether a PaySim transaction is fraudulent.
    Provide the raw transaction values: step, type, amount,
    oldbalanceOrg, newbalanceOrig, oldbalanceDest, newbalanceDest."""
    started = time.perf_counter()
    try:
        result = fraud_prediction.func(
            step=step,
            type=type,
            amount=amount,
            oldbalanceOrg=oldbalanceOrg,
            newbalanceOrig=newbalanceOrig,
            oldbalanceDest=oldbalanceDest,
            newbalanceDest=newbalanceDest,
        )
        observability.log_tool_call(
            "mcp_fraud_prediction",
            (time.perf_counter() - started) * 1000.0,
            status="success",
        )
        return result
    except Exception as exc:
        observability.log_exception("mcp_fraud_prediction", exc)
        observability.log_tool_call(
            "mcp_fraud_prediction",
            (time.perf_counter() - started) * 1000.0,
            status="error",
            error=observability.classify_error(exc),
        )
        # Safe generic client message — never a traceback.
        return (
            "Tool execution failed: "
            f"{observability.classify_error(exc)}"
        )


@mcp.tool()
def retrieve_fraud_documents(question: str) -> str:
    """Retrieve relevant fraud/regulatory documents via Vector Search RAG.
    Returns documents with chunk text and source filenames as JSON."""
    started = time.perf_counter()
    # Input validation: bounded, non-empty questions only.
    if not isinstance(question, str) or not question.strip():
        return "Invalid input: question must be a non-empty string."
    if len(question) > 2000:
        return "Invalid input: question exceeds the 2000-character limit."
    try:
        docs = retrieve_documents(question)
        observability.log_tool_call(
            "mcp_rag_retrieval",
            (time.perf_counter() - started) * 1000.0,
            status="success",
        )
        return json.dumps(docs)
    except Exception as exc:
        observability.log_exception("mcp_rag_retrieval", exc)
        observability.log_tool_call(
            "mcp_rag_retrieval",
            (time.perf_counter() - started) * 1000.0,
            status="error",
            error=observability.classify_error(exc),
        )
        return (
            "Tool execution failed: "
            f"{observability.classify_error(exc)}"
        )


@mcp.tool()
def get_review_status(thread_id: str) -> str:
    """Inspect the status of a human-in-the-loop fraud review thread
    (paused or decided), persisted in Lakebase PostgreSQL."""
    started = time.perf_counter()
    # Input validation: thread IDs are short, plain identifiers.
    if (
        not isinstance(thread_id, str)
        or not thread_id.strip()
        or len(thread_id) > 120
        or any(c.isspace() for c in thread_id)
    ):
        return "Invalid input: thread_id must be a non-empty identifier."
    try:
        _durable_hitl()  # ensure the shared graph uses Lakebase
        state = hitl.get_review_state(thread_id)
        observability.log_tool_call(
            "mcp_review_status",
            (time.perf_counter() - started) * 1000.0,
            status="success",
        )
        return json.dumps(state)
    except Exception as exc:
        observability.log_exception("mcp_review_status", exc)
        observability.log_tool_call(
            "mcp_review_status",
            (time.perf_counter() - started) * 1000.0,
            status="error",
            error=observability.classify_error(exc),
        )
        return (
            "Tool execution failed: "
            f"{observability.classify_error(exc)}"
        )


if __name__ == "__main__":
    mcp.run(transport="stdio")
