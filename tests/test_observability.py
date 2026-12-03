"""Observability tests: central redaction, safe error classification,
metrics registry, Prometheus exposition, bounded labels.

All unit-level: no external services involved.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import observability
from observability import METRICS


# ---------------- Central redaction ----------------


def test_redact_replaces_credential_like_keys():
    payload = {
        "Authorization": "Bearer abc123",
        "password": "hunter2",
        "token": "t-xyz",
        "api_key": "k",
        "safe_field": "value",
        "nested": {"access_token": "x", "ok": 1},
    }
    red = observability._redact(payload)
    assert red["Authorization"] == observability._REDACTED
    assert red["password"] == observability._REDACTED
    assert red["token"] == observability._REDACTED
    assert red["api_key"] == observability._REDACTED
    assert red["nested"]["access_token"] == observability._REDACTED
    # non-credential values survive
    assert red["safe_field"] == "value"
    assert red["nested"]["ok"] == 1


def test_redact_bounds_string_length():
    long_value = "x" * 100000
    red = observability._redact(long_value)
    assert len(red) <= observability._MAX_STRING


def test_redact_bounds_recursion_depth():
    deep = {}
    node = deep
    for _ in range(50):
        node["child"] = {}
        node = node["child"]
    red = observability._redact(deep)
    # depth-capped, never a RecursionError
    assert isinstance(red, dict)


def test_redact_bounds_list_size():
    red = observability._redact(list(range(10000)))
    assert len(red) <= 50


# ---------------- Error classification ----------------


def test_classify_error_returns_class_name_only():
    class _CustomInternalError(Exception):
        pass

    exc = _CustomInternalError("secret internal detail host=internal.db")
    assert observability.classify_error(exc) == "_CustomInternalError"


def test_classify_error_none():
    assert observability.classify_error(None) == "unknown"


# ---------------- Metrics registry ----------------


def test_metrics_record_redacts_tags_central():
    stage = "unit_redaction_check"
    before = len(METRICS._events)
    METRICS.record(stage, status="ok", token="should-not-be-stored")
    event = METRICS._events[-1]
    assert event.get("token") == observability._REDACTED
    assert "should-not-be-stored" not in str(event)
    assert len(METRICS._events) == before + 1


def test_metrics_summary_shape():
    METRICS.record("unit_summary_stage", latency_ms=10.5, status="ok")
    METRICS.record("unit_summary_stage", latency_ms=20.5, status="ok")
    summary = METRICS.summary()
    stage = summary["latency_ms"]["unit_summary_stage"]
    assert stage["count"] >= 2
    assert stage["min_ms"] <= stage["avg_ms"] <= stage["max_ms"]
    assert summary["total_events"] >= 2


def test_metrics_thread_safety():
    """Concurrent record() from many threads must not lose events."""
    import threading

    before = len(METRICS._events)
    n_threads, per_thread = 8, 50

    def _hammer():
        for _ in range(per_thread):
            METRICS.record("unit_hammer", latency_ms=1.0, status="ok")

    threads = [threading.Thread(target=_hammer) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(METRICS._events) >= before + n_threads * per_thread


# ---------------- Prometheus exposition ----------------


def test_prometheus_text_format():
    METRICS.record("unit_prom_stage", latency_ms=5.0, status="ok")
    text = METRICS.prometheus_text()
    assert "# TYPE fraud_agent_stage_events_total counter" in text
    assert 'fraud_agent_stage_events_total{stage="unit_prom_stage",status="ok"}' in text


def test_prometheus_labels_are_bounded():
    """Labels are ONLY stage/status — no thread ids, request ids or
    transaction/customer data ever appear as labels."""
    METRICS.record(
        "unit_label_stage",
        latency_ms=5.0,
        status="ok",
        thread_id="thread-secret-1",
        request_id="req-secret-2",
    )
    text = METRICS.prometheus_text()
    assert "thread-secret-1" not in text
    assert "req-secret-2" not in text
    assert 'stage="unit_label_stage"' in text


def test_prometheus_label_injection_is_escaped():
    """Quotes/backslashes inside label values are neutralized, so a
    hostile stage/status string cannot terminate its label early and
    break out into the exposition format.

    The metrics registry is process-global and shared across tests, so
    the assertions below target the INJECTED event's exposition line
    (not the whole document, which legitimately contains other tests'
    status="ok" lines)."""
    METRICS.record('unit_bad"stage', status='ok"; DROP')
    text = METRICS.prometheus_text()
    # the embedded quotes are escaped away -> the label cannot terminate early
    assert 'unit_bad"stage' not in text
    assert 'ok"; DROP' not in text
    # escaped forms present: the hostile values stayed INSIDE their labels
    assert 'stage="unit_bad_stage"' in text
    assert 'status="ok_; DROP"' in text
    # every exposition line still ends with a numeric sample (parseable)
    for line in text.splitlines():
        if line and not line.startswith("#"):
            tail = line.rsplit("}", 1)[-1].strip()
            assert tail.replace(".", "").isdigit(), f"unparseable line: {line}"


# ---------------- Request/trace IDs ----------------


def test_new_request_id_format():
    rid = observability.new_request_id()
    assert rid.startswith("req-")
    assert len(rid) > 4


def test_set_and_clear_context():
    observability.set_context(request_id="req-ctx-1", thread_id="t-ctx-1")
    observability.clear_context()
    # no exception; context is resettable
    observability.set_context(request_id=None, thread_id=None)


# ---------------- Structured logging utilities ----------------


def test_log_event_emits_without_raising():
    observability.log_event(
        "unit_log_stage", status="success", token="never-logged-plainly"
    )


def test_log_exception_emits_without_raising():
    observability.log_exception(
        "unit_log_stage", RuntimeError("internal detail with host=secret")
    )


def test_log_tool_call_records_latency():
    observability.log_tool_call("unit_tool_stage", 33.3)
    summary = METRICS.summary()
    assert summary["latency_ms"]["unit_tool_stage"]["count"] >= 1