# Deployment — Databricks Apps (GUI, manual — no auto-deploy)
> **Scope note (repository consolidation, 2026-12):** this document covers the
> **Agentic AI application** at the repository root (`fraud_agent`). The canonical
> platform implementation lives in [fraud-platform/](fraud-platform/README.md); see the
> repository [README.md](README.md) for the full map.

This project is prepared for deployment as a **Databricks App** but is
NOT deployed automatically. Nothing in the repo creates, enables or
modifies paid or provisioned resources. Free Edition allows up to 3
apps per workspace, with apps running up to 24 hours before
auto-suspension — sufficient for evaluation.

## What is prepared

* `app.yaml` — app command (`uvicorn api:app`) + `LAKEBASE_ENDPOINT`
  env (`valueFrom: postgres`).
* `requirements.txt` — 17 exact Stack A direct pins;
  `requirements-lock.txt` — the full 161-distribution transitive lock
  (both validated against the workspace package mirror on
  2026-12-02).
* `api.py` — verified by the hermetic test suite (81/81 passing,
  2026-12-02: auth, endpoints, health, metrics, UI-serving).
* `AUTHORIZED_REVIEWERS` must be set in the app's environment
  configuration (comma-separated reviewer emails) — the API
  fail-closes with 503 on sensitive routes until it is configured.
* `lakebase_pool.py` reads `PGHOST`/`PGUSER`/`PGDATABASE`/
  `LAKEBASE_ENDPOINT` from the environment, so the same code runs in
  the notebook and in the app runtime.

## GUI deployment steps (manual)

1. In the Databricks workspace, open **Apps** in the left sidebar.
2. Click **Create app** (or **Add app**).
3. Give the app a name (e.g. `fraud-agent-hilt-api`), and select the
   `fraud_agent` folder as the source directory.
4. When configuring resources, add the **Lakebase** postgres resource
   for the project `fraud-agent-checkpoints`, branch `production`,
   endpoint `primary`. The platform injects `PGHOST`, `PGUSER`,
   `PGDATABASE`, `PGPORT`, `PGSSLMODE` into the app runtime, and
   `app.yaml` declares `LAKEBASE_ENDPOINT` via `valueFrom: postgres`.
5. Set the app environment variable `AUTHORIZED_REVIEWERS` to the
   comma-separated list of reviewer emails (required — auth
   fail-closes without it).
6. Confirm the app YAML (command: `uvicorn api:app --host 0.0.0.0
   --port 8000`) and click **Deploy**.
7. Wait for the app state to become **RUNNING**, then open the app URL.
8. Verify: open `/` — the Fraud Review Console loads; `/health`
   returns `status: alive` with `checkpointer: PostgresSaver` and
   `pool_open: true`; `/health/ready` reports per-component status.

## Post-deployment verification checklist

* `GET /health` → 200, `status: alive`, `checkpointer: PostgresSaver`,
  `pool_open: true` (with the app lifespan running).
* `GET /health/ready` → 200 `ready` (or `ready-degraded` if only
  non-core dependencies are down); component statuses include
  lakebase, checkpointer, llm, vector_search, model_serving.
* `GET /metrics` (as an authorized reviewer) → Prometheus text.
* `POST /fraud/analyze` with a transaction question → pauses with
  `awaiting_review` and a thread id.
* `GET /fraud/review/{thread_id}` → `paused_for_review: true`.
* `POST /fraud/review/{thread_id}/decision` → final case summary with
  the human decision marked authoritative; a second, conflicting
  decision on the same thread returns **409**.
* Restart/suspend-resume the app: threads remain resumable (state lives
  in Lakebase, not in the app process).

## Current blockers (verified read-only, 2026-12-02 — no changes made)

1. **Lakebase `primary` endpoint is DISABLED** (scale-to-zero idle
   timeout). The app's lifespan pool creation and durable HITL will
   fail until it is re-enabled. Data is preserved (the database,
   `checkpoints` tables and all paused threads are intact).
   Manual re-enable (GUI): **Lakebase → project
   `fraud-agent-checkpoints` → endpoint `primary` → Enable**.
   Free Edition: 1 CU, scale-to-zero, no fixed cost while suspended;
   wake is ~100 ms–a few seconds. Nothing in this repo re-enables it
   automatically — that decision stays with you.
2. **The fraud Model Serving endpoint (`fraud-detection-serving`,
   `FRAUD_MODEL_ENDPOINT` in `config.py`) no longer exists** — no
   fraud serving endpoints remain in the workspace. Live fraud
   scoring is blocked until it is recreated. The registered model
   `fraud_detection.ml_models.fraud_random_forest` **v1 is intact
   and fully loadable** (MLflow artifacts verified), so recreation
   does NOT require retraining.
   Manual recreate (GUI): **Serving → Create endpoint** → serve
   `fraud_detection.ml_models.fraud_random_forest` version 1 →
   name it `fraud-detection-serving` → keep scale-to-zero for the
   Free Edition cost profile. Cold start ~76–80 s, warm ~0.25 s
   (observed 2026-12-01).
   `GET /health/ready` will report `model_serving: unavailable`
   (app stays `ready-degraded`) until then.

## Cost/safety notes

* The app uses only existing resources (Model Serving endpoint, Vector
  Search index, Lakebase Free-tier project) — no new paid services.
* OAuth credentials are minted dynamically per connection; none are
  stored in the repo or app config.
* If anything misbehaves, stop the app from the Apps page and restore
  code from `backups/` (latest full set:
  `backups/pre_prod_readiness_2026-12-02/`).
