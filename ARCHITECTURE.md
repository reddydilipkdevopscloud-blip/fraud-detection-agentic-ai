# Architecture — Agentic Fraud Detection
> **Scope note (repository consolidation, 2026-12):** this document covers the
> **Agentic AI application** at the repository root (`fraud_agent`). The canonical
> platform implementation lives in [fraud-platform/](fraud-platform/README.md); see the
> repository [README.md](README.md) for the full map.

## End-to-end flow

```
                   ┌───────────────────────────────────────────────────┐
                   │                    NOTEBOOK / API / UI             │
                   └───────────────────────────────────────────────────┘
  question  ──▶  POST /fraud/analyze  (api.py)  or  hitl.start_transaction_review()
                                  │
                                  ▼
        ┌──────────────────────── HITL LangGraph (hitl.py) ────────────────────────┐
        │                                                                          │
        │   START → retrieve ──▶ assistant (Llama 3.3 70B, tools bound)           │
        │              │                 │                                         │
        │   Vector Search RAG            ├── no tool call → END (RAG-only answer)  │
        │   (fraud_detectionrag)          │                                         │
        │                               tool call: fraud_prediction                │
        │                                 │  ── Model Serving (random forest v1,  │
        │                                 │       15-field contract)                │
        │                                 ▼                                       │
        │                          human_review  ⟪INTERRUPT: genuine pause⟩        │
        │                                 │  ◀── reviewer decision (authoritative)│
        │                                 ▼                                       │
        │                          final_response (LLM case summary, cites sources)│
        │                                 ▼                                       │
        │                                END                                      │
        └──────────────────────────────────────────────────────────────────────────┘
                                  │ checkpoints (every node)
                                  ▼
        Lakebase PostgreSQL ── ConnectionPool (OAuth token per connection,
        project: fraud-agent-checkpoints / branch production / endpoint primary,
        max_lifetime 1800s < token TTL) ── PostgresSaver
        Tables: checkpoints · checkpoint_blobs · checkpoint_writes ·
        checkpoint_migrations
```

## Persistence design

* `hitl.get_hitl_graph(checkpointer=PostgresSaver(pool))` — one shared
  graph per process; all threads durable in Lakebase.
* Restart-and-resume: `resume_with_decision(thread_id, ...)` rehydrates
  state from the `checkpoints`/`checkpoint_blobs` tables — nothing lives
  in process memory once the checkpointer is wired.
* `MemorySaver` remains only as an explicit development fallback
  (`get_hitl_graph()` with no argument).

## Interfaces

* **FastAPI** (`api.py`): `/health` (liveness, public),
  `/health/ready` (component readiness, public), `POST
  /fraud/analyze`, `GET /fraud/review/{id}`, `POST
  /fraud/review/{id}/decision` (all reviewer-authenticated,
  fail-closed), `/metrics` (reviewer-authenticated Prometheus/JSON),
  `/` (UI shell). X-Request-ID middleware on every request;
  duplicate decisions → 409 under a per-thread lock.
* **Reviewer UI** (`static/index.html`): plain HTML/JS calling the real
  API — analyze → review payload → decision → final summary.
  XSS-safe by construction: createElement/textContent only, no
  innerHTML, no inline event handlers, explicit 401/403/404/409/503
  handling.
* **MCP** (`mcp_server.py`): `fraud_prediction_tool`,
  `retrieve_fraud_documents`, `get_review_status`. MCP tools reuse the
  same `fraud_tools` / `rag_retriever` / `hitl` modules — no duplicate
  implementations. Standalone transport is stdio; on serverless
  notebooks the SDK's `runtime` auth does not propagate to spawned
  subprocesses, so the same server app is run in-process over a
  loopback streamable-http transport for testing (full MCP protocol,
  real tool calls). Agent LLM tool-binding verified via
  `langchain-mcp-adapters` in the notebook.

## Observability

`observability.py` (see OBSERVABILITY.md): structured JSON logging
with CENTRAL redaction (`_redact` — credential-like keys replaced,
strings capped), correlation IDs via contextvars (`request_id`,
`thread_id`) honored from `X-Request-ID`, safe error
classification (exception class names only), and a thread-safe
metrics registry exposed at `/metrics` as Prometheus text
(bounded `stage`/`status` labels only — never thread/request/
transaction ids) or JSON. Instrumented stages: `api_request`,
`api_analyze`, `api_get_review`, `api_decision`, `api_startup`,
LLM invoke, RAG retrieval, `model_serving`, `mcp_*`, HITL
lifecycle, checkpoint ops.

## Data/model resources (existing, unchanged)

* ETL + gold tables: `fraud_detection` Unity Catalog schema (unchanged).
* Model: `fraud_detection.ml_models.fraud_random_forest` v1 via
  `fraud_detection_model_serving` endpoint (Free Edition).
* RAG: `fraud_detection.rag.fraud_detectionrag` vector index + pipeline.
* HITL state: Lakebase project `fraud-agent-checkpoints` (Free tier).

## Security

* Reviewer authentication is FAIL-CLOSED (see SECURITY.md):
  identity exclusively from the Databricks Apps trusted
  X-Forwarded-* headers; missing identity → 401, unconfigured
  allow-list → 503, non-authorized reviewer → 403. Health endpoints
  and the UI shell stay public.
* MCP clients only ever receive exception CLASS NAMES; full
  tracebacks go to server-side logs. Tool inputs validated
  (question length, thread-id shape). MCP runs as a separate stdio
  process — never launched by `api.py`.
* HITL decision integrity: APPROVE/REJECT/INVESTIGATE only;
  duplicate/conflicting decisions rejected (ValueError → HTTP 409)
  under a per-thread lock — earlier decisions are never overwritten;
  the human decision always overrides the model score.
* OAuth credentials for Lakebase minted per connection via the Databricks
  SDK (`generate_database_credential`); never hardcoded, stored or logged;
  all log fields/metric tags centrally redacted.
* Input validation at every boundary (pydantic for the API, tool-arg
  validation for serving, decision whitelist in `hitl`).
