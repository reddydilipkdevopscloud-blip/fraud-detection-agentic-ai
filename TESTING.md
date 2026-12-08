# Testing — Fraud Detection Agent
> **Scope note (repository consolidation, 2026-12):** this document covers the
> **Agentic AI application** at the repository root (`fraud_agent`). The canonical
> platform implementation lives in [fraud-platform/](fraud-platform/README.md); see the
> repository [README.md](README.md) for the full map.

## Result (verified 2026-12-02)

**81 passed, 0 failed, 0 skipped** in a clean interpreter against
the isolated Stack A dependency set (pytest 8.4.2, Python 3.12,
`/tmp/stacka_libs`, `-p no:cacheprovider`). One non-actionable
warning from a third-party package (pydantic deprecation raised by
`unitycatalog-ai`'s own code, not this project's).

## Suite layout (6 files, 81 tests — all unit/mocked)

| File | Tests | Covers |
| --- | --- | --- |
| `test_fraud_agent.py` | 21 | Core unit contracts (decisions, state, thread config, 15-field model contract), API endpoints without lifespan, reviewer auth (401/403/404/422/503, case-insensitive allow-list, public health/UI) |
| `test_fraud_tools_errors.py` | 9 | The `type`-shadowing bug fix: success, endpoint unavailable, auth failure, invalid input, unexpected response, never-raises-second-exception, exact 15-field payload + feature formulas, zero-balance division guard |
| `test_api_security.py` | 13 | X-Request-ID middleware, `/metrics` auth + Prometheus/JSON formats, `/health` vs `/health/ready` (ok / degraded / not_ready, class-name-only errors), duplicate decision → 409, hitl-level duplicate guard, concurrent two-thread decision race (exactly one 200 + one 409) |
| `test_mcp_errors.py` | 12 | MCP class-name-only errors (no traceback/host/credential leakage), input validation (empty/oversized question, malformed thread ID), JSON success shapes, MCP never launched by api.py, lazy init |
| `test_observability.py` | 17 | Central redaction (credential keys, length/recursion/list bounds), classify_error, registry thread-safety, Prometheus format + bounded labels + label-injection escaping, request IDs, log utilities |
| `test_ui_security.py` | 9 | No innerHTML/insertAdjacentHTML/document.write/eval in executable UI code, safe DOM API usage, 401/403/409/503 handling, no inline event handlers, same-origin fetch paths |

## Mocked vs live — clearly labeled

Everything in `tests/` is **unit-level with mocks**. These are NOT
live integration tests:

* Model Serving is stubbed (`fraud_tools.get_workspace_client` →
  stub client) — the real fraud serving endpoint is currently
  DELETED in the workspace.
* No test starts the FastAPI lifespan — no Lakebase pool is created
  (the Lakebase `primary` endpoint is currently DISABLED).
* Graph/probe dependencies in API tests are monkeypatched; auth
  tests use TestClient without lifespan.

Live validation that HAS been done historically (2026-12-01/02,
  recorded in project notes, outside this pytest suite): live LLM
  (Llama 3.3 70B), live RAG retrieval, full HITL pause→decision→
  resume cycle, and durable Postgres checkpointing — before the
  Lakebase endpoint was disabled and the serving endpoint deleted.

## How to run (isolated — never pollutes the session env)

```bash
# 1. Install Stack A into an isolated target (never the shared env)
pip install --target /tmp/stacka_libs -r requirements.txt

# 2. Copy the project to a writable scratch dir (the /Workspace FS
#    cannot host pytest cache/pyc writes)
cp -r <fraud_agent> /tmp/fv/fraud_agent

# 3. Run the suite in a clean interpreter
PYTHONPATH=/tmp/stacka_libs python -m pytest /tmp/fv/fraud_agent/tests/ \
    -p no:cacheprovider -v
```

Notes verified on serverless scratch sessions:

* Use `-p no:cacheprovider` — pytest cannot write its cache on the
  /Workspace filesystem.
* Always run in a CLEAN SUBPROCESS with `PYTHONPATH` pointing at the
  isolated libs — reloading modules in a warm interpreter breaks
  numpy C-extension modules and produces misleading failures.
* Auth-dependent tests set `AUTHORIZED_REVIEWERS` per-test via
  monkeypatch (no real reviewer list needed).