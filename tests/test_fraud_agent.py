"""Tests for the agentic fraud detection project.

Run from the fraud_agent directory (or the notebook test cell):
    pytest -v tests/test_fraud_agent.py

Categories:
  - Unit (no external services, fast, deterministic).
  - Reviewer auth (mocked, no lifespan: auth logic only).
  - Live integration (marked "live"): touch Lakebase, Model Serving,
    Vector Search or the LLM. The notebook's durable-HITL cells cover
    the full restart-and-resume flow, which cannot run under pytest.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest


# ---------------- Unit tests (no external services) ----------------

def test_valid_decisions_defined():
    import hitl

    assert hitl.VALID_DECISIONS == {"APPROVE", "REJECT", "INVESTIGATE"}


def test_invalid_decision_raises_value_error_before_invoke():
    import hitl

    with pytest.raises(ValueError):
        hitl.resume_with_decision("unit-test-thread", "MAYBE")


def test_thread_config_shape():
    import hitl

    cfg = hitl._thread_config("t-1")
    assert cfg["configurable"]["thread_id"] == "t-1"
    assert cfg["recursion_limit"] == 10


def test_get_hitl_graph_accepts_checkpointer_param():
    import inspect

    import hitl

    params = inspect.signature(hitl.get_hitl_graph).parameters
    assert "checkpointer" in params


def test_model_input_contract_is_15_fields():
    import config

    assert len(config.MODEL_INPUT_FIELDS) == 15


def test_extract_review_context_empty_history():
    import hitl

    assert hitl._extract_review_context([]) == (None, None)


def test_review_state_extends_agent_state():
    import agent_state
    import hitl

    for key in agent_state.FraudAgentState.__annotations__:
        assert key in hitl.ReviewAgentState.__annotations__
    for key in ("human_decision", "reviewer_comments", "review_payload"):
        assert key in hitl.ReviewAgentState.__annotations__


def test_observability_records_metrics():
    from observability import METRICS, log_tool_call

    log_tool_call("unit_test_stage", 12.3)
    summary = METRICS.summary()
    assert summary["latency_ms"]["unit_test_stage"]["count"] >= 1


def test_lakebase_pool_module_exposes_factories():
    import lakebase_pool

    assert callable(lakebase_pool.create_pool)
    assert callable(lakebase_pool.create_checkpointer)
    assert "endpoints/primary" in lakebase_pool.LAKEBASE_ENDPOINT


def test_mcp_server_importable_without_side_effects():
    import mcp_server

    assert mcp_server._state == {}  # lazy: no pool opened at import


# ---------------- API endpoint tests (no lifespan: no Lakebase) ----------------
# The Lakebase endpoint is currently DISABLED, so no test here starts
# the app lifespan (which would open a pool and fail). Live, durable-
# checkpoint tests are marked `live` and skipped by default — enable
# with RUN_LIVE_TESTS=1 after the endpoint is re-enabled.


def _plain_client():
    from fastapi.testclient import TestClient

    import api

    return TestClient(api.app)


def test_health_endpoint():
    client = _plain_client()
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "alive"
    assert isinstance(body["checkpointer"], str) and body["checkpointer"]
    assert body["pool_open"] is False  # no lifespan -> no pool


def test_ui_served():
    client = _plain_client()
    r = client.get("/")
    assert r.status_code == 200
    assert "Fraud Review Console" in r.text


def test_invalid_decision_returns_422(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _plain_client()
    r = client.post(
        "/fraud/review/whatever/decision",
        json={"decision": "MAYBE", "comments": ""},
        headers={"X-Forwarded-Email": REVIEWER},
    )
    assert r.status_code == 422


def test_unknown_thread_returns_404(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _plain_client()
    r = client.get(
        "/fraud/review/does-not-exist-xyz",
        headers={"X-Forwarded-Email": REVIEWER},
    )
    assert r.status_code == 404
    r = client.post(
        "/fraud/review/does-not-exist-xyz/decision",
        json={"decision": "APPROVE", "comments": ""},
        headers={"X-Forwarded-Email": REVIEWER},
    )
    assert r.status_code == 404


# ------------- Reviewer authentication (mocked, no external services) -------------
# The Databricks Apps reverse proxy forwards the authenticated user's
# identity in X-Forwarded-* headers; the API authorizes reviewers
# against the AUTHORIZED_REVIEWERS allow-list (fail-closed). These
# tests use TestClient WITHOUT the lifespan context, so no Lakebase
# pool is created and no external service is called: they exercise
# the auth dependency and routing only.

REVIEWER = "authorized.reviewer@example.com"
OTHER_USER = "someone.else@example.com"


def _auth_client():
    """TestClient without lifespan: no Lakebase, no external calls."""
    from fastapi.testclient import TestClient

    import api

    return TestClient(api.app)


def test_missing_identity_returns_401(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _auth_client()
    r = client.get("/fraud/review/any-thread")
    assert r.status_code == 401
    r = client.post(
        "/fraud/review/any-thread/decision",
        json={"decision": "APPROVE", "comments": ""},
    )
    assert r.status_code == 401
    r = client.post(
        "/fraud/analyze", json={"question": "inspect suspicious activity"}
    )
    assert r.status_code == 401


def test_unauthorized_reviewer_returns_403(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _auth_client()
    r = client.get(
        "/fraud/review/any-thread",
        headers={"X-Forwarded-Email": OTHER_USER},
    )
    assert r.status_code == 403


def test_empty_identity_headers_return_401(monkeypatch):
    # Blank/whitespace identity headers must not count as a login.
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _auth_client()
    r = client.get(
        "/fraud/review/any-thread",
        headers={"X-Forwarded-Email": "   "},
    )
    assert r.status_code == 401


def test_auth_unconfigured_returns_503(monkeypatch):
    # Fail-closed: identity present but no allow-list configured.
    monkeypatch.delenv("AUTHORIZED_REVIEWERS", raising=False)
    client = _auth_client()
    r = client.get(
        "/fraud/review/any-thread",
        headers={"X-Forwarded-Email": REVIEWER},
    )
    assert r.status_code == 503


def test_authorized_reviewer_reaches_endpoint_logic(monkeypatch):
    # Auth passes; the request reaches the handler. The graph is
    # rewired to an isolated in-memory graph so this test does not
    # depend on (or pollute) the durable singleton wired by earlier
    # live tests — no external service is called.
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    import hitl

    monkeypatch.setattr(hitl, "_hitl_graph", hitl.build_hitl_graph())
    client = _auth_client()
    r = client.get(
        "/fraud/review/does-not-exist-xyz",
        headers={"X-Forwarded-Email": REVIEWER},
    )
    assert r.status_code == 404


def test_health_and_ui_remain_open_without_auth(monkeypatch):
    monkeypatch.delenv("AUTHORIZED_REVIEWERS", raising=False)
    client = _auth_client()
    assert client.get("/health").status_code == 200
    assert client.get("/").status_code == 200


def test_allow_list_parsing_is_case_insensitive(monkeypatch):
    import api as api_module

    monkeypatch.setenv("AUTHORIZED_REVIEWERS", " First@Example.com , second@example.com ")
    assert api_module._authorized_reviewers() == frozenset(
        {"first@example.com", "second@example.com"}
    )
