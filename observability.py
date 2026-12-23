"""Lightweight structured observability for the fraud agent.

Captures per-stage latencies and status events as structured JSON log
lines plus an in-process metrics registry, exposed as JSON (summary())
or Prometheus text exposition format (prometheus_text()) for /metrics.

Safety rules (ENFORCED CENTRALLY - callers cannot bypass them):
  - Every log line and metric event passes through _redact() which
    replaces values of credential-like keys (token, password, secret,
    authorization, api_key, credential, ...) with "[REDACTED]".
  - Long strings are truncated so raw payloads / tracebacks never
    flood the logs.
  - No OAuth tokens, passwords or credentials are ever logged.
  - No transaction-sensitive values are logged — only stage names,
    latencies, statuses, thread/request IDs and exception type names.
  - Prometheus labels are BOUNDED (stage + status only). Thread IDs,
    transaction IDs and customer data are NEVER used as metric
    labels; they may appear only as log fields (request_id/thread_id).
"""

import json
import logging
import statistics
import threading
import time
import uuid
from contextlib import contextmanager
from contextvars import ContextVar

_request_id = ContextVar("request_id", default=None)
_thread_id = ContextVar("thread_id", default=None)

# ---------------------------------------------------------------------
# Central redaction — applied in the formatter and in Metrics.record,
# so no caller convention can leak credential-like values.
# ---------------------------------------------------------------------
_REDACTED_KEYS = frozenset({
    "token", "password", "secret", "authorization", "auth",
    "api_key", "apikey", "credential", "credentials", "bearer",
    "access_token", "refresh_token", "cookie", "set-cookie",
    "x-forwarded-email", "x-forwarded-user", "pgpassword", "sslpassword",
})
_REDACTED = "[REDACTED]"
_MAX_STRING = 300


def _redact(value, _depth=0):
    """Recursively redact credential-like values and bound string length."""
    if _depth > 6:
        return _REDACTED
    if isinstance(value, str):
        return value[:_MAX_STRING]
    if isinstance(value, dict):
        return {
            k: (_REDACTED if str(k).lower() in _REDACTED_KEYS else _redact(v, _depth + 1))
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_redact(v, _depth + 1) for v in value[:50]]
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value)[:_MAX_STRING]


def classify_error(exc):
    """Safe error classification for logs/metrics: exception class name only."""
    return builtins_type(exc).__name__ if exc is not None else "unknown"


def builtins_type(obj):
    """Return type() of obj - safe to call from scopes shadowing `type`."""
    import builtins
    return builtins.type(obj)


def new_request_id():
    """Generate a fresh request/correlation ID."""
    return f"req-{uuid.uuid4().hex[:16]}"


def set_context(request_id=None, thread_id=None):
    """Attach request/thread identifiers to subsequent log lines."""
    if request_id is not None:
        _request_id.set(request_id)
    if thread_id is not None:
        _thread_id.set(thread_id)


def clear_context():
    """Reset context (used at the end of each API request)."""
    _request_id.set(None)
    _thread_id.set(None)


def get_context():
    """Return the current (request_id, thread_id) context values.

    Read-only accessor for the audit layer (audit.py), which resolves
    its idempotency keys from the API request context.
    """
    return _request_id.get(), _thread_id.get()


class _JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "ts": time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime(record.created)
            ),
            "level": record.levelname,
            "logger": record.name,
            "message": _redact(record.getMessage()),
            "request_id": _request_id.get(),
            "thread_id": _thread_id.get(),
        }
        for key in ("stage", "status", "latency_ms", "error", "decision",
                    "method", "path", "status_code"):
            if hasattr(record, key):
                payload[key] = _redact(getattr(record, key))
        if record.exc_info:
            payload["exception"] = _redact(self.formatException(record.exc_info)[:500])
        return json.dumps(payload)


_log = logging.getLogger("fraud_agent")
if not _log.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(_JsonFormatter())
    _log.addHandler(_handler)
    _log.setLevel(logging.INFO)
_log.propagate = False


def log_event(stage, status="success", level="INFO", **fields):
    """Emit a structured event (redaction enforced in the formatter).

    Use for stage markers: api_request, llm_invoke, rag_retrieval,
    model_serving, mcp_tool, hitl_started, hitl_decision, hitl_completed,
    checkpoint_op, api_startup, api_shutdown, exceptions.
    """
    extras = {"stage": stage, "status": status}
    for key in ("decision", "method", "path", "status_code", "error"):
        if key in fields:
            extras[key] = fields.pop(key)
    extras.update(fields)
    getattr(_log, level.lower())("event", extra=extras)


def log_exception(stage, exc, status="error", **fields):
    """Log a DETAILED exception server-side (with traceback, redacted
    and truncated by the formatter). MCP/API clients must only ever
    receive the safe classification, never this detail.
    """
    extras = {"stage": stage, "status": status,
              "error": classify_error(exc), **fields}
    _log.error("exception", extra=extras, exc_info=True)


class Metrics:
    """In-process metrics registry (stage latencies + statuses).

    Also renders a Prometheus text exposition of bounded-label
    counters/summaries (see prometheus_text) WITHOUT adding any new
    dependency to the validated Stack A baseline.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._events = []

    def record(self, stage, latency_ms=None, status="success", **tags):
        # Central redaction: no credential-like value ever enters the registry.
        tags = _redact(tags)
        event = {
            "ts": time.time(),
            "stage": str(stage)[:80],
            "status": str(status)[:40],
            "latency_ms": latency_ms,
            **tags,
        }
        with self._lock:
            self._events.append(event)
        _log.info(
            "metric",
            extra={
                "stage": event["stage"],
                "status": event["status"],
                "latency_ms": latency_ms,
            },
        )

    def summary(self):
        """JSON summary (bounded; used by /metrics?format=json)."""
        with self._lock:
            events = list(self._events)
        by_stage = {}
        for event in events:
            latency = event.get("latency_ms")
            if latency is None:
                continue
            by_stage.setdefault(event["stage"], []).append(latency)
        latencies = {
            stage: {
                "count": len(values),
                "avg_ms": round(statistics.fmean(values), 1),
                "min_ms": round(min(values), 1),
                "max_ms": round(max(values), 1),
            }
            for stage, values in by_stage.items()
        }
        status_counts = {}
        for event in events:
            status_counts[event["status"]] = (
                status_counts.get(event["status"], 0) + 1
            )
        return {
            "total_events": len(events),
            "status_counts": status_counts,
            "latency_ms": latencies,
        }

    # ---- Prometheus text exposition (bounded labels: stage, status) ----

    def prometheus_text(self, prefix="fraud_agent"):
        """Render registry as Prometheus text exposition format.

        Labels are ONLY stage and status (bounded, non-sensitive).
        thread_id / request_id / transaction data are never labels.
        """
        with self._lock:
            events = list(self._events)
        counters = {}
        lats = {}
        for event in events:
            stage = event["stage"].replace('"', "_").replace("\\", "_")
            status = str(event["status"]).replace('"', "_").replace("\\", "_")
            key = (stage, status)
            counters[key] = counters.get(key, 0) + 1
            latency = event.get("latency_ms")
            if latency is not None:
                lats.setdefault(stage, []).append(float(latency))

        lines = [
            f"# TYPE {prefix}_stage_events_total counter",
        ]
        for (stage, status), count in sorted(counters.items()):
            lines.append(
                f'{prefix}_stage_events_total{{stage="{stage}",status="{status}"}} {count}'
            )
        lines.append(f"# TYPE {prefix}_stage_latency_ms_count counter")
        for stage, values in sorted(lats.items()):
            lines.append(
                f'{prefix}_stage_latency_ms_count{{stage="{stage}"}} {len(values)}'
            )
        lines.append(f"# TYPE {prefix}_stage_latency_ms_sum counter")
        for stage, values in sorted(lats.items()):
            lines.append(
                f'{prefix}_stage_latency_ms_sum{{stage="{stage}"}} {round(sum(values), 1)}'
            )
        lines.append(f"# TYPE {prefix}_stage_latency_ms_max gauge")
        for stage, values in sorted(lats.items()):
            lines.append(
                f'{prefix}_stage_latency_ms_max{{stage="{stage}"}} {round(max(values), 1)}'
            )
        return "\n".join(lines) + "\n"


METRICS = Metrics()


def log_tool_call(stage, latency_ms, status="success", **tags):
    """Record a tool/stage call (used by fraud_tools, rag_retriever, MCP)."""
    METRICS.record(stage, latency_ms=round(latency_ms, 1), status=status, **tags)


@contextmanager
def timed(stage, **tags):
    """Context manager that records latency + status for a code block."""
    started = time.perf_counter()
    status = "success"
    try:
        yield
    except Exception as exc:
        status = "error"
        tags = {**tags, "error": classify_error(exc)}
        raise
    finally:
        METRICS.record(
            stage,
            latency_ms=round((time.perf_counter() - started) * 1000.0, 1),
            status=status,
            **tags,
        )
