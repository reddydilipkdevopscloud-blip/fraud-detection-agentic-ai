"""API hardening tests: middleware, /metrics auth, health readiness,
duplicate-decision 409 and concurrency safety.

All tests run WITHOUT the FastAPI lifespan (no Lakebase pool is
created) and with MOCKED graph/probe dependencies — the Lakebase
endpoint is currently disabled and the fraud serving endpoint does
not exist, so nothing here is a live integration test.
"""

import json
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

REVIEWER = "authorized.reviewer@example.com"


def _client():
    """TestClient without lifespan: no Lakebase, no external calls."""
    from fastapi.testclient import TestClient

    import api

    return TestClient(api.app)


def _headers():
    return {"X-Forwarded-Email": REVIEWER}


# ---------------- X-Request-ID middleware ----------------


def test_request_id_echoed_when_supplied():
    client = _client()
    r = client.get("/health", headers={"X-Request-ID": "fixed-rid-42"})
    assert r.status_code == 200
    assert r.headers["X-Request-ID"] == "fixed-rid-42"


def test_request_id_generated_when_absent():
    client = _client()
    r = client.get("/health")
    assert r.status_code == 200
    assert r.headers["X-Request-ID"].startswith("req-")


# ---------------- /metrics (reviewer-authenticated) ----------------


def test_metrics_requires_authentication(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _client()
    assert client.get("/metrics").status_code == 401


def test_metrics_requires_authorized_reviewer(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _client()
    r = client.get(
        "/metrics", headers={"X-Forwarded-Email": "attacker@example.com"}
    )
    assert r.status_code == 403


def test_metrics_prometheus_format(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _client()
    r = client.get("/metrics", headers=_headers())
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    # Prometheus exposition markers present
    assert "fraud_agent_stage_events_total" in r.text
    # labels are bounded: no thread/request ids as labels
    assert "thread_id" not in r.text
    assert "request_id" not in r.text


def test_metrics_json_format(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    client = _client()
    r = client.get("/metrics", params={"format": "json"}, headers=_headers())
    assert r.status_code == 200
    body = r.json()
    assert "total_events" in body
    assert "latency_ms" in body
    assert "status_counts" in body


# ---------------- /health (alive) and /health/ready ----------------


def test_health_alive_shape_without_lifespan():
    client = _client()
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "alive"
    assert isinstance(body["checkpointer"], str) and body["checkpointer"]
    assert body["pool_open"] is False  # no lifespan -> no pool


def test_health_ready_degrades_without_crashing(monkeypatch):
    """All dependencies down: 503 not_ready, per-component status,
    only exception CLASS names (no hosts/credentials), never a crash."""
    import api

    monkeypatch.setattr(
        api, "_probe_llm", lambda: (_ for _ in ()).throw(RuntimeError("llm down"))
    )
    monkeypatch.setattr(
        api,
        "_probe_vector_search",
        lambda: (_ for _ in ()).throw(RuntimeError("vs down")),
    )
    monkeypatch.setattr(
        api,
        "_probe_model_serving",
        lambda: (_ for _ in ()).throw(RuntimeError("serving down")),
    )
    client = _client()
    r = client.get("/health/ready")
    assert r.status_code == 503
    body = r.json()
    assert body["status"] == "not_ready"
    comps = body["components"]
    assert comps["llm"]["status"] == "unavailable"
    assert comps["llm"]["error"] == "RuntimeError"  # class name only
    # no internal detail leaked
    assert "llm down" not in json.dumps(body)
    # no lifespan: pool never initialized
    assert comps["lakebase"]["status"] == "unavailable"


def test_health_ready_ok_when_core_healthy(monkeypatch):
    import api

    monkeypatch.setattr(api, "_probe_lakebase", lambda: None)
    monkeypatch.setattr(
        api, "_checkpointer_status", lambda: {"status": "ok", "detail": "PostgresSaver"}
    )
    monkeypatch.setattr(api, "_probe_llm", lambda: None)
    monkeypatch.setattr(api, "_probe_vector_search", lambda: None)
    monkeypatch.setattr(api, "_probe_model_serving", lambda: None)
    # audit_db is a real readiness component (non-core): stub it ok so
    # this test isolates the CORE-healthy path.
    monkeypatch.setattr(
        api.audit, "status", lambda: {"status": "ok", "detail": {}}
    )
    client = _client()
    r = client.get("/health/ready")
    assert r.status_code == 200
    assert r.json()["status"] == "ready"


def test_health_ready_degraded_when_non_core_down(monkeypatch):
    import api

    monkeypatch.setattr(api, "_probe_lakebase", lambda: None)
    monkeypatch.setattr(
        api, "_checkpointer_status", lambda: {"status": "ok", "detail": "PostgresSaver"}
    )
    monkeypatch.setattr(api, "_probe_llm", lambda: None)
    monkeypatch.setattr(api, "_probe_vector_search", lambda: None)
    monkeypatch.setattr(
        api,
        "_probe_model_serving",
        lambda: (_ for _ in ()).throw(RuntimeError("deleted endpoint")),
    )
    client = _client()
    r = client.get("/health/ready")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ready-degraded"
    assert body["components"]["model_serving"]["status"] == "unavailable"


# ---------------- Duplicate decision -> 409 ----------------


_PAUSED_STATE = {
    "thread_id": "t-dup",
    "next_node": ["human_review"],
    "paused_for_review": True,
    "human_decision": "",
    "reviewer_comments": "",
    "answer": "",
    # Must mirror hitl.get_review_state: the API's _unknown_thread
    # check 404s threads whose state lacks thread_exists=True.
    "thread_exists": True,
}


def test_duplicate_decision_returns_409(monkeypatch):
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    import hitl

    monkeypatch.setattr(hitl, "get_review_state", lambda tid: dict(_PAUSED_STATE))

    def _already_decided(thread_id, decision, comments="", reviewer=""):
        raise ValueError(
            f"Review thread '{thread_id}' already has a recorded "
            f"decision (APPROVE); duplicate or conflicting decisions "
            f"are rejected."
        )

    monkeypatch.setattr(hitl, "resume_with_decision", _already_decided)
    client = _client()
    r = client.post(
        "/fraud/review/t-dup/decision",
        json={"decision": "REJECT", "comments": "dup"},
        headers=_headers(),
    )
    assert r.status_code == 409
    assert "already has a recorded" in r.json()["detail"]


def test_hitl_duplicate_decision_guard_raises_value_error(monkeypatch):
    """The hitl-level guard itself: a decided thread raises ValueError
    BEFORE the graph is invoked (no silent overwrite)."""
    import hitl

    decided_state = {
        "thread_id": "t-decided",
        "next_node": [],
        "paused_for_review": False,
        "human_decision": "APPROVE",
        "reviewer_comments": "ok",
        "answer": "done",
    }
    monkeypatch.setattr(hitl, "get_review_state", lambda tid: dict(decided_state))
    invoked = []

    class _NeverGraph:
        def invoke(self, *a, **kw):
            invoked.append(True)
            raise AssertionError("graph must not be re-invoked")

    monkeypatch.setattr(hitl, "get_hitl_graph", lambda **kw: _NeverGraph())
    with pytest.raises(ValueError, match="already has a recorded"):
        hitl.resume_with_decision("t-decided", "REJECT")
    assert invoked == []


# ---------------- Concurrency: parallel duplicate decisions ----------------


def test_concurrent_decisions_exactly_one_wins(monkeypatch):
    """Two reviewers submit different decisions for the SAME thread at
    the same time. The per-thread lock + duplicate guard must produce
    exactly one 200 and one 409 — never two 200s, never an overwrite.
    """
    monkeypatch.setenv("AUTHORIZED_REVIEWERS", REVIEWER)
    import hitl

    lock = threading.Lock()
    shared = {"decided": False, "decision": None}

    monkeypatch.setattr(hitl, "get_review_state", lambda tid: dict(_PAUSED_STATE))

    def _resume(thread_id, decision, comments="", reviewer=""):
        with lock:
            if shared["decided"]:
                raise ValueError(
                    f"Review thread '{thread_id}' already has a recorded "
                    f"decision ({shared['decision']}); duplicate or "
                    f"conflicting decisions are rejected."
                )
            time.sleep(0.3)  # widen the race window
            shared["decided"] = True
            shared["decision"] = decision
            return {"status": "completed", "thread_id": thread_id}

    monkeypatch.setattr(hitl, "resume_with_decision", _resume)

    results = []

    def _submit(name):
        c = _client()
        r = c.post(
            "/fraud/review/t-race/decision",
            json={"decision": name, "comments": f"from {name}"},
            headers=_headers(),
        )
        results.append((name, r.status_code))

    t1 = threading.Thread(target=_submit, args=("APPROVE",))
    t2 = threading.Thread(target=_submit, args=("REJECT",))
    t1.start()
    time.sleep(0.1)  # ensure t1 holds the thread lock first
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)

    codes = sorted(code for _, code in results)
    assert codes == [200, 409], f"expected one 200 + one 409, got {results}"
    # the winner's decision is the one recorded exactly once
    assert shared["decided"] is True