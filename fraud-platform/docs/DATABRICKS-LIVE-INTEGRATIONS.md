# Live Databricks integration — activation checklist

The platform is fully functional OFFLINE today: deterministic mock
scoring (labeled), fake-LLM/retriever tests, and a fail-safe
investigation workflow (degraded reports, CLEAR impossible) when
Databricks credentials or resources are absent. Nothing below is
required for the local Docker deployment. Every live step is
APPROVAL-GATED — do not execute any of it without explicit operator
approval, and note that foundation-model LLM calls and any custom
serving endpoint are PAY-PER-TOKEN / metered.

## Current state (verified 2026-12-06, read-only + staged M2 execution)

* Workspace has 11 pay-per-token FOUNDATION endpoints READY, including
  `databricks-meta-llama-3-3-70b-instruct` (workflow LLM) and
  `databricks-qwen3-embedding-0-6b` (RAG embeddings). All are
  PAY-PER-TOKEN — no token-consuming call is approved.
* `fraud-detection-serving` does NOT exist (deleted earlier; re-creation
  requires approval).
* Vector Search endpoints: ZERO exist. Creating one could not be
  confirmed as free (usage-based search units + storage pricing) —
  NOT created under the cost-control rules.
* **M2a DONE (2026-12-06, user-approved, no cost)**: schema
  `workspace.fraud_detection` and managed volume
  `workspace.fraud_detection.artifacts` created in THIS (Free Edition)
  workspace — verified empty and accessible. Upload destination:
  `/Volumes/workspace/fraud_detection/artifacts/`.
* The trained `fraud_random_forest` model artifact and the 43
  fraud-policy source documents live in the OLD workspace and are
  NOT accessible from this session — the operator must export them
  from the old workspace and upload them to the volume above.

## Activation steps (in order; M2 = resources, M3 = config + validation)

1. **M2a — Data plane: DONE for the destination** (schema + volume
   created, above). REMAINING (operator): export the 43 fraud-policy
   documents (FinCEN/FDIC/BSA sources) and the model artifact from
   the old workspace and upload to
   `/Volumes/workspace/fraud_detection/artifacts/`.
2. **M2b — Vector Search (BLOCKED: cost not confirmable as free)**:
   creating the ONE Vector Search endpoint is usage-based pricing
   (search units + storage) — not within a confirmed free allowance,
   so it was NOT created. When approved: create the endpoint, then
   the hybrid index over the policy docs in
   `workspace.fraud_detection` with
   `databricks-qwen3-embedding-0-6b` embeddings; index target name:
   `workspace.fraud_detection.fraud_detectionrag` (Free Edition
   has no separate `fraud_detection` catalog — set
   `FRAUD_RAG_INDEX_NAME=workspace.fraud_detection.fraud_detectionrag`).
   Grant the app's principal `CAN_USE` on the endpoint and `SELECT`
   on the index.
3. **M2c — Model serving (BLOCKED: artifact unavailable + endpoint
   cost not confirmable as free)**: the `fraud_random_forest` artifact
   is in the old workspace; a custom endpoint is metered. When
   approved: re-register the model in Unity Catalog, re-create
   endpoint `fraud-detection-serving` (CPU — random forest needs no
   GPU); grant `CAN_QUERY`.
4. **M3 — Configuration (no code changes)**: set environment variables
   `DATABRICKS_HOST` + `DATABRICKS_TOKEN` (or ambient workspace auth
   for local dev via `databricks auth login`),
   `FRAUD_SCORING_PROVIDER=serving`,
   `FRAUD_RAG_INDEX_NAME=fraud_detection.rag.fraud_detectionrag`.
   Keep `FRAUD_ALLOW_MOCK_IN_PRODUCTION` unset.
5. **M3 — Verification**: run the live-RAG smoke test (currently
   skip-guarded when auth is absent); run one live-scoring E2E ingest
   and confirm prediction rows have `provider='serving'`; confirm
   LLM correlation produces cited (not degraded) reports.

## Authentication & secrets

* The SDK uses ambient `WorkspaceClient` auth — no tokens in code or
  config. Docker/K8s supply `DATABRICKS_HOST`/`DATABRICKS_TOKEN` via
  env/secrets (placeholders only in the shipped templates).
* Local dev: `databricks auth login` (OAuth U2M) — no PAT needed.

## Fail-safe behavior while inactive (verified by tests)

* Scoring: `ScoringError` → decision engine HOLDs; nothing auto-approves.
  Mock stays available in dev/test; in production the mock is
  hard-blocked (`mock_not_allowed_in_production`).
* RAG: retrieval errors → `retrieval_status=error` → CLEAR impossible.
* LLM: no credentials → degraded reports; the human still decides.
* Serving client: 401/403/404 fail fast; transients retry with backoff;
  circuit breaker opens after repeated failures but NEVER fabricates a
  score.
