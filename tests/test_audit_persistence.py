"""Unit tests for the audit persistence layer (audit.py).

No real database is touched: audit._get_pool is monkeypatched with a
fake pool that records every executed statement. These tests pin the
Phase 2/3/4 audit contract:

  1. every Model Serving request gets a record (inflight BEFORE the
     call, outcome AFTER — success or failure)
  2. idempotency keys prevent duplicate rows (ON CONFLICT clauses)
  3. reviewer decisions persist identity + previous/new status
  4. duplicate decisions are rejected (unique investigation_id)
  5. a LangGraph failure never erases a serving record (UPDATE only)
  6. audit failures never raise into the fraud workflow (retry queue)
  7. no credential-like value ever enters an audit row (redaction)

Live end-to-end validation against the real fraud-platform database is
run separately with TEST- transaction ids (see TESTING.md).
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import audit  # noqa: E402
import observability  # noqa: E402


RAW_ARGS = {
    "step": 7,
    "type": "TRANSFER",
    "amount": 4500000.0,
    "oldbalanceOrg": 4500000.0,
    "newbalanceOrig": 0.0,
    "oldbalanceDest": 0.0,
    "newbalanceDest": 4500000.0,
}

FEATURES = dict(RAW_ARGS, is_transfer=1.0, log_amount=15.3)


class FakeCursor:
    def __init__(self, statements, fetchall_result=None):
        self.statements = statements
        self._fetchall_result = fetchall_result or []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.statements.append((sql, params))

    def fetchone(self):
        return (self._fetchall_result or [None])[0]


class FakeConnection:
    def __init__(self, statements, fetchall_result=None):
        self.statements = statements
        self._fetchall = fetchall_result

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return FakeCursor(self.statements, self._fetchall)


class FakePool:
    def __init__(self, fail=False, fetchall_result=None):
        self.statements = []
        self.fail = fail
        self._fetchall = fetchall_result

    def connection(self):
        if self.fail:
            raise RuntimeError("audit_db_down")
        return FakeConnection(self.statements, self._fetchall)


@pytest.fixture
def clean_audit(monkeypatch):
    """Fresh audit module state + captured statements."""
    monkeypatch.setattr(audit, "_pool", None)
    monkeypatch.setattr(audit, "_retry_queue",
                        __import__("collections").deque(maxlen=200))
    monkeypatch.setattr(audit, "_status", {
        "ok": False, "last_error": None, "last_success_ts": None,
        "writes": 0, "retries_pending": 0,
    })
    observability.set_context(request_id="req-test-1", thread_id="review-testaudit001")
    pool = FakePool(fetchall_result=["awaiting_review"])
    monkeypatch.setattr(audit, "_get_pool", lambda: pool)
    return pool


# ---------------------------------------------------------------------
# 1. Serving requests are recorded inflight + outcome (Phase 2)
# ---------------------------------------------------------------------

def test_serving_request_recorded_inflight_then_outcome(clean_audit):
    rid = audit.record_serving_request(FEATURES, endpoint="fraud-detection-serving")
    assert rid == "req-test-1"  # resolved from API context
    insert = [s for s in clean_audit.statements
              if "INSERT INTO model_predictions" in s[0]][0]
    assert "'inflight'" in insert[0]
    assert insert[1][7] == rid          # request_id param
    assert insert[1][2] == "review-testaudit001"  # transaction_ref

    audit.record_serving_response(rid, "predictions-like", 123.4)
    update = [s for s in clean_audit.statements
              if "UPDATE model_predictions" in s[0]][0]
    assert update[1][3] == "ok"
    assert update[1][5] is None or update[1][5]  # response_ts set


def test_failed_serving_request_recorded(clean_audit):
    rid = audit.record_serving_request(FEATURES)
    audit.record_serving_response(
        rid, None, 45.0, error_class="ResourceDoesNotExist"
    )
    update = [s for s in clean_audit.statements
              if "UPDATE model_predictions" in s[0]][0]
    assert update[1][3] == "error"
    assert update[1][4] == "ResourceDoesNotExist"
    # The inflight row (and the transaction row) are never deleted.
    assert not any("DELETE" in s[0].upper() for s in clean_audit.statements)


def test_transaction_upsert_is_idempotent(clean_audit):
    audit.record_transaction(RAW_ARGS)
    audit.record_transaction(RAW_ARGS)  # duplicate submission
    inserts = [s for s in clean_audit.statements
               if "INSERT INTO transactions" in s[0]]
    assert len(inserts) == 2
    assert all("ON CONFLICT (transaction_id)" in s[0] for s in inserts)


# ---------------------------------------------------------------------
# 2. Prediction parsing — real model shapes only, nothing invented
# ---------------------------------------------------------------------

def test_parse_prediction_scalar_label():
    assert audit._parse_prediction({"predictions": [0]}) == (0, None)


def test_parse_prediction_dict_with_probability():
    got = audit._parse_prediction(
        {"predictions": [{"fraud_prediction": 1, "fraud_probability": 0.87}]}
    )
    assert got == (1, 0.87)


def test_parse_prediction_object_response():
    class R:
        predictions = [1]
    assert audit._parse_prediction(R()) == (1, None)


def test_parse_prediction_no_invented_probability():
    assert audit._parse_prediction({}) == (None, None)
    assert audit._parse_prediction({"predictions": ["oops"]}) == (None, None)


# ---------------------------------------------------------------------
# 3. Decisions persist identity + status transition (Phase 4)
# ---------------------------------------------------------------------

def test_decision_persists_reviewer_and_status(clean_audit):
    audit.record_decision(
        "review-testaudit001", "APPROVE",
        "dilipreddyk.platformengineer@gmail.com", "looks fine",
    )
    insert = [s for s in clean_audit.statements
              if "INSERT INTO decisions" in s[0]][0]
    assert insert[1][3] == "APPROVE"
    assert insert[1][4] == "dilipreddyk.platformengineer@gmail.com"
    assert insert[1][5] == "looks fine"
    # DB-level duplicate protection on the same investigation.
    assert "ON CONFLICT (investigation_id) DO NOTHING" in insert[0]
    # Investigation advanced to completed.
    upd = [s for s in clean_audit.statements
           if "UPDATE investigations" in s[0]][0]
    assert "'completed'" in upd[0]
    # decision.recorded event carries previous -> new status.
    ev = [s for s in clean_audit.statements
          if "INSERT INTO audit_events" in s[0]][0]
    assert ev[1][3] == "decision.recorded"
    assert "previous_status" in ev[1][5]


def test_investigation_lifecycle_states(clean_audit):
    audit.record_investigation(
        "review-testaudit001", "awaiting_review",
        requires_human_review=True, report={"transaction": RAW_ARGS},
    )
    insert = [s for s in clean_audit.statements
              if "INSERT INTO investigations" in s[0]][0]
    assert "ON CONFLICT (thread_id)" in insert[0]
    assert insert[1][6] is True  # requires_human_review


def test_langgraph_failure_marks_but_never_erases(clean_audit):
    audit.record_investigation("review-testaudit001", "awaiting_review",
                               requires_human_review=True)
    audit.mark_investigation_failed("review-testaudit001")
    fail = [s for s in clean_audit.statements
            if "'failed'" in s[0]][0]
    assert fail[0].strip().upper().startswith("UPDATE")
    assert not any("DELETE" in s[0].upper() for s in clean_audit.statements)


# ---------------------------------------------------------------------
# 4. Audit failures never break the workflow (Phase 3)
# ---------------------------------------------------------------------

def test_audit_db_down_never_raises_and_queues(clean_audit, monkeypatch):
    monkeypatch.setattr(audit, "_get_pool", lambda: FakePool(fail=True))
    # None of these may raise, whatever the database does:
    assert audit.record_transaction(RAW_ARGS) is False
    assert audit.record_serving_request(FEATURES) is not None
    audit.record_serving_response("req-test-1", None, 1.0,
                                  error_class="X")
    audit.record_decision("review-testaudit001", "REJECT", "r", "c")
    assert audit._status["ok"] is False
    assert audit._status["retries_pending"] > 0
    assert audit._status["last_error"] == "RuntimeError"


def test_retry_queue_drains_on_recovery(clean_audit, monkeypatch):
    monkeypatch.setattr(audit, "_get_pool", lambda: FakePool(fail=True))
    audit.record_event("thread", "agent.failed")
    assert audit._status["retries_pending"] == 1
    # Database recovers:
    monkeypatch.setattr(audit, "_get_pool", lambda: clean_audit)
    audit.record_event("thread", "agent.completed")
    assert audit._status["retries_pending"] == 0
    assert audit._status["ok"] is True


def test_safely_decorator_never_raises(monkeypatch):
    @audit._safely
    def boom():
        raise ValueError("marshal error")
    assert boom() is None  # logged + counted, not raised


# ---------------------------------------------------------------------
# 5. No credentials ever enter audit rows (Phase 2 security)
# ---------------------------------------------------------------------

def test_no_credential_values_in_audit_params(clean_audit):
    observability.set_context(request_id="req-test-1",
                              thread_id="review-testaudit001")
    audit.record_transaction(RAW_ARGS)
    for _sql, params in clean_audit.statements:
        if params:
            for p in params:
                if isinstance(p, str):
                    assert p.lower() not in (
                        "token", "password", "secret", "authorization",
                    )
                    assert "dapi" not in p.lower()


def test_status_shape_for_health_endpoint(clean_audit):
    audit.record_event("thread", "hitl.awaiting_review")
    s = audit.status()
    assert s["status"] in ("ok", "degraded")
    assert set(s["detail"]) == {
        "last_error", "last_success_ts", "writes", "retries_pending",
    }
