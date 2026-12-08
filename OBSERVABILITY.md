# Observability — Fraud Detection Agent
> **Scope note (repository consolidation, 2026-12):** this document covers the
> **Agentic AI application** at the repository root (`fraud_agent`). The canonical
> platform implementation lives in [fraud-platform/](fraud-platform/README.md); see the
> repository [README.md](README.md) for the full map.

All observability is implemented in `observability.py` (no external
monitoring dependency — keeps the validated Stack A dependency set
untouched) and surfaced through `api.py`.

## Structured logging

* `log_event(stage, status, level, **fields)` — one JSON log line per
  event. Emitted via a custom `logging.Formatter` (`_JsonFormatter`)
  that ALWAYS runs values through central redaction before output.
* `log_exception(stage, exc)` — full traceback logged SERVER-SIDE only
  (exc_info); clients of the API/MCP only ever receive
  `classify_error(exc)` (the exception class name).
* Instrumented stages: `api_request` (received/completed/error),
  `api_startup`, `api_shutdown`, `api_analyze`, `api_get_review`,
  `api_decision`, LLM invoke (in `agent_graph.assistant_node`), RAG
  retrieval, `model_serving`, MCP tool calls (`mcp_*`), HITL
  (`hitl_review_started`, `hitl_decision`), checkpoint ops.
* Correlation: `contextvars` carry `request_id` / `thread_id`; every
  log line includes them. `X-Request-ID` is honored if the client
  supplies one, else `new_request_id()` generates `req-<hex16>`.

## Central redaction (`_redact`)

Every log field and every metric tag passes through `_redact`:

* Credential-like keys are replaced with `[REDACTED]` — the set
  includes `token`, `password`, `secret`, `authorization`, `auth`,
  `api_key`, `apikey`, `credential(s)`, `bearer`, `access_token`,
  `refresh_token`, `cookie`, `set-cookie`, `x-forwarded-email`,
  `x-forwarded-user`, `pgpassword`, `sslpassword`.
* Strings are capped at 300 chars; lists at 50 items; recursion
  depth at 6. Never raises.

## Metrics (`METRICS` registry)

* `record(stage, latency_ms=None, status, **tags)` — thread-safe
  (lock-guarded); tags are redacted centrally before storage.
* `summary()` — bounded JSON (total_events, status_counts,
  per-stage latency count/avg/min/max) → served at
  `GET /metrics?format=json`.
* `prometheus_text()` — Prometheus text exposition
  (`fraud_agent_stage_events_total{stage,status}` counters + latency
  summaries). Labels are ONLY `stage` and `status`; embedded
  quotes/backslashes are escaped so hostile values cannot break out
  of the label. No thread ids, request ids or transaction data are
  ever labels — verified by tests.

## Endpoints (api.py)

| Endpoint | Auth | Purpose |
| --- | --- |
| `GET /health` | public | Liveness — process answering; no external calls; never crashes on dependency outages |
| `GET /health/ready` | public | Readiness — per-component probes (Lakebase, checkpointer, LLM, Vector Search, Model Serving); `ready` / `ready-degraded` (200) / `not_ready` (503); failures report the exception CLASS NAME only — no hosts, no credentials |
| `GET /metrics` | reviewer | Prometheus text (default) or `?format=json`; authenticated so operational counters are not exposed anonymously |

Middleware (`request_middleware`) attaches `X-Request-ID` to every
response, logs request start/end with method/path, and records
per-request latency. The request path appears only in LOG fields,
never as a metric label.

## Verification

Covered by `tests/test_observability.py` (redaction, bounds,
classification, registry thread-safety, exposition format, label
escaping) and `tests/test_api_security.py` (metrics auth, health
shapes). Full suite: 81/81 passing, 2026-12-02.