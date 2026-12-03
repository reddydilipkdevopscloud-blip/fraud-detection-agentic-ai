"""MCP server error-handling and input-validation tests.

Clients must only ever receive a SAFE, generic message with the
exception CLASS NAME — never a traceback, never the exception's own
message (which can contain hostnames, credentials or query text).
Full detail is logged server-side only.

All tool dependencies are MOCKED (the Lakebase endpoint is disabled
and the fraud serving endpoint does not exist) — these are NOT live
integration tests. Tools are invoked through their underlying python
functions, bypassing stdio transport.
"""

import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import mcp_server


def _tool(name):
    """Return the underlying callable of an @mcp.tool()-decorated name
    (FastMCP >=1.2 returns a FunctionTool whose .fn is the function;
    older versions return the plain function)."""
    obj = getattr(mcp_server, name)
    return getattr(obj, "fn", obj)


VALID_TX = dict(
    step=10,
    type="TRANSFER",
    amount=1000.0,
    oldbalanceOrg=500.0,
    newbalanceOrig=0.0,
    oldbalanceDest=0.0,
    newbalanceDest=1000.0,
)


# ---------------- fraud_prediction_tool ----------------


def test_fraud_prediction_success_passthrough(monkeypatch):
    monkeypatch.setattr(
        mcp_server,
        "fraud_prediction",
        SimpleNamespace(func=lambda **kw: "predictions=[0.0]"),
    )
    result = _tool("fraud_prediction_tool")(**VALID_TX)
    assert result == "predictions=[0.0]"


def test_fraud_prediction_error_is_class_name_only(monkeypatch):
    def _boom(**kw):
        raise RuntimeError(
            "Traceback (most recent call last): host=internal.db "
            "token=secret123"
        )

    monkeypatch.setattr(
        mcp_server, "fraud_prediction", SimpleNamespace(func=_boom)
    )
    result = _tool("fraud_prediction_tool")(**VALID_TX)
    assert result == "Tool execution failed: RuntimeError"
    # no traceback, no internal details, no credentials to the client
    assert "Traceback" not in result
    assert "internal.db" not in result
    assert "secret123" not in result


# ---------------- retrieve_fraud_documents ----------------


def test_rag_rejects_empty_question(monkeypatch):
    called = []
    monkeypatch.setattr(
        mcp_server, "retrieve_documents", lambda q: called.append(q)
    )
    result = _tool("retrieve_fraud_documents")(question="   ")
    assert "Invalid input" in result
    assert called == []


def test_rag_rejects_oversized_question(monkeypatch):
    called = []
    monkeypatch.setattr(
        mcp_server, "retrieve_documents", lambda q: called.append(q)
    )
    result = _tool("retrieve_fraud_documents")(question="x" * 3000)
    assert "Invalid input" in result
    assert "2000-character" in result
    assert called == []


def test_rag_error_is_class_name_only(monkeypatch):
    def _boom(q):
        raise ValueError("internal index host=vs-internal endpoint detail")

    monkeypatch.setattr(mcp_server, "retrieve_documents", _boom)
    result = _tool("retrieve_fraud_documents")(question="wire fraud rules")
    assert result == "Tool execution failed: ValueError"
    assert "internal index" not in result


def test_rag_success_returns_json(monkeypatch):
    monkeypatch.setattr(
        mcp_server,
        "retrieve_documents",
        lambda q: [{"text": "doc chunk", "source": "fincen.pdf"}],
    )
    import json

    result = _tool("retrieve_fraud_documents")(question="wire fraud")
    parsed = json.loads(result)
    assert parsed[0]["source"] == "fincen.pdf"


# ---------------- get_review_status ----------------


def test_review_status_rejects_invalid_thread_id(monkeypatch):
    monkeypatch.setattr(mcp_server, "_durable_hitl", lambda: None)
    called = []
    import hitl

    monkeypatch.setattr(
        hitl, "get_review_state", lambda tid: called.append(tid)
    )
    result = _tool("get_review_status")(thread_id="has space")
    assert "Invalid input" in result
    assert called == []


def test_review_status_rejects_oversized_thread_id(monkeypatch):
    result = _tool("get_review_status")(thread_id="x" * 200)
    assert "Invalid input" in result


def test_review_status_error_is_class_name_only(monkeypatch):
    monkeypatch.setattr(mcp_server, "_durable_hitl", lambda: None)
    import hitl

    def _boom(tid):
        raise ConnectionError("lakebase host=pg-internal password=xyz")

    monkeypatch.setattr(hitl, "get_review_state", _boom)
    result = _tool("get_review_status")(thread_id="t-1")
    assert result == "Tool execution failed: ConnectionError"
    assert "pg-internal" not in result
    assert "password" not in result


def test_review_status_success_returns_json(monkeypatch):
    monkeypatch.setattr(mcp_server, "_durable_hitl", lambda: None)
    import hitl

    state = {
        "thread_id": "t-1",
        "next_node": ["human_review"],
        "paused_for_review": True,
        "human_decision": "",
        "reviewer_comments": "",
        "answer": "",
    }
    monkeypatch.setattr(hitl, "get_review_state", lambda tid: dict(state))
    import json

    result = _tool("get_review_status")(thread_id="t-1")
    parsed = json.loads(result)
    assert parsed["paused_for_review"] is True


# ---------------- MCP server stays separate from the API ----------------


def test_mcp_server_does_not_launch_fastapi():
    """The MCP server must be a separate process (stdio); api.py must
    never import or run it."""
    api_src = (
        Path(__file__).resolve().parent.parent / "api.py"
    ).read_text()
    assert "mcp_server" not in api_src.replace("mcp_server tests", "")


def test_mcp_lazy_no_connections_at_import():
    """Importing mcp_server must not open any pool (lazy init)."""
    assert mcp_server._state == {}