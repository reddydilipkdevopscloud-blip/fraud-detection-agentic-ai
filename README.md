# Agentic Fraud Detection — fraud_agent

Modular agentic fraud-detection system on Databricks (Free Edition):
RAG-grounded LangGraph agent, Model Serving fraud scoring, and a
durable human-in-the-loop (HITL) review workflow persisted in
**Lakebase PostgreSQL** (LangGraph `PostgresSaver`).

## Modules

| File | Purpose |
| --- | --- |
| `config.py` | Central constants: endpoints, index, model contract, clients |
| `agent_state.py` | TypedDict fraud agent state schema |
| `llm.py` | Llama 3.3 70B via Databricks Model Serving (SDK) |
| `agent_graph.py` | Base LangGraph agent nodes (retrieve -> assistant -> tools) |
| `fraud_tools.py` | `fraud_prediction` tool — Model Serving, 15-field contract (observed) |
| `rag_retriever.py` | Vector Search RAG retrieval (observed) |
| `hitl.py` | HITL graph: pause at `human_review`, decisions APPROVE/REJECT/INVESTIGATE |
| `lakebase_pool.py` | Lakebase OAuth pool + `PostgresSaver` factory (shared) |
| `observability.py` | Structured JSON logging + central redaction + metrics (Prometheus/JSON) |
| `mcp_server.py` | MCP stdio server exposing the agent's tools (safe errors, input validation) |
| `api.py` | FastAPI backend: auth (fail-closed), analyze / review / decision, /health, /health/ready, /metrics, X-Request-ID middleware |
| `static/index.html` | Reviewer console UI (XSS-safe rendering, no inline handlers) |
| `app.yaml`, `requirements.txt`, `requirements-lock.txt` | Databricks Apps deployment prep + exact Stack A pins (17 direct, 161-distribution lock). No auto-deploy. |
| `tests/` | 6 files, 81 unit/mocked tests (security, observability, MCP, HITL concurrency, fraud-tool regression) — see TESTING.md |
| `.github/workflows/ci.yml` | CI: pins, compile, tests, secret + XSS scans — never deploys |
| `.github/workflows/deploy.yml` | MANUAL gated deploy prep (workflow_dispatch only, production environment) |
| `OBSERVABILITY.md`, `SECURITY.md`, `CI_CD.md`, `TESTING.md` | Operational documentation set |
| `backups/` | Verbatim pre-change backups (restore points) |

## Durable HITL (how persistence works)

`hitl.get_hitl_graph(checkpointer=...)` wires the Lakebase
`PostgresSaver`. Review threads then survive process restarts:

```python
import hitl, lakebase_pool

pool = lakebase_pool.create_pool()
hitl.get_hitl_graph(checkpointer=lakebase_pool.create_checkpointer(pool))

r = hitl.start_transaction_review(question, "durable-hitl-001")  # pauses
r2 = hitl.resume_with_decision("durable-hitl-001", "REJECT", "reasons")
```

The notebook `02_langgraph_agent` proves restart-and-resume durability
(live): a paused thread is resumed after `%restart_python` with all
state loaded from PostgreSQL.

## Run

* Notebook: run cells 47/48 (pool + saver), then the durable-HITL
  cells at the notebook tail.
* Tests (isolated — see TESTING.md): `PYTHONPATH=/tmp/stacka_libs
  python -m pytest tests/ -p no:cacheprovider` (81/81 passing,
  2026-12-02).
* API (local): `uvicorn api:app --port 8000`, then open `/`.
  Production auth requires the Databricks Apps proxy — a standalone
  run is development only.
* MCP: `python mcp_server.py` (stdio transport).

## Guardrails

* Reviewer auth is fail-closed: no forwarded identity → 401;
  `AUTHORIZED_REVIEWERS` unconfigured → 503; not on the list → 403.
  Only `/health`, `/health/ready` and the UI shell are public.
* Duplicate/conflicting human decisions are rejected (HTTP 409) and
  never overwrite an earlier decision; concurrent submissions are
  serialized per thread.
* OAuth credentials minted dynamically per connection; never stored
  or logged; all logs/metrics pass central redaction (no tokens,
  passwords or transaction data).
* Invalid decisions rejected with `ValueError` / HTTP 422; a paused
  thread is never auto-approved.
* All original files backed up in `backups/` before any change.
* Free Edition only: no new serving endpoints, no paid features, no
  auto-deployment (see `DEPLOYMENT.md` for GUI steps).
