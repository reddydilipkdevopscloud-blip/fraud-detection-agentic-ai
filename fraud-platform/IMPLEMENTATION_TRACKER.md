# fraud-platform — Implementation Tracker

Living record of phase status, files, tests, issues, dependencies.

## Phase 1 — Architecture & plan ✅ COMPLETE (2026-12-03)

* Approved architecture; 11-phase plan; 5 user decisions recorded
  (defer serving endpoint to Phase 4; new `fraud-platform` repo —
  `fraud_agent/` untouched; dual PostgreSQL support Lakebase+Docker;
  reuse XSS-safe reviewer console; Docker-first deployment).

## Phase 2 — PostgreSQL schema + FastAPI ingestion ✅ COMPLETE (2026-12-05)

* **Files (30)**: `src/fraud_platform/` (common/config|logging|db,
  models/entities, schemas/transaction, api/app|auth|deps +
  routers/health|transactions, outbox/writer), `migrations/` (env,
  script.py.mako, versions/0001), `tests/` (conftest, unit ×2,
  integration ×2), `pyproject.toml`, `alembic.ini`, `.env.example`,
  `README.md`.
* **Schema**: `transactions`, `outbox_messages`, `investigations`,
  `decisions`, `audit_events` (Alembic `0001`, applied live).
* **Tests**: 26/26 passed against Databricks Lakebase PostgreSQL 18.7
  (database `fraud-platform`, project `fraud-agent-checkpoints`,
  production branch). Checkpoints DB `databricks-postgres` untouched.
* **Verified**: live schema + row counts via direct psycopg; idempotent
  replay; atomic outbox rollback.
* **Issues fixed during testing**: pydantic-settings JSON-parsing of
  List env vars (NoDecode fix); configparser `%` interpolation with
  Lakebase usernames (URL used directly in Alembic); SQLAlchemy
  `str(URL)` masking tokens (`render_as_string(hide_password=False)`).

## Phase 3 — PaySim transaction simulator ✅ COMPLETE (2026-12-05)

* **Files**: `src/fraud_platform/simulator/` (reader.py, client.py,
  engine.py, `__main__.py`), `data/paysim_sample.csv` (240 rows:
  200 legit + 40 fraud, deterministic export from
  `fraud_detection.gold.fraud_features_v2`),
  `tests/unit/test_simulator.py` (24 tests),
  `tests/integration/test_simulator_e2e.py` (3 tests),
  updated `tests/conftest.py` + Phase 2 integration tests for scoped
  cleanup (see below).
* **Behavior**: reads PaySim CSV; maps rows to the exact
  TransactionIn contract (labels never sent); deterministic SHA-256
  transaction ids (idempotent replay); HTTP client with retries+
  exponential backoff on 5xx/transport errors, fail-fast on 4xx;
  engine with tps/batch/duration/max-transactions/continuous modes,
  SIGINT/SIGTERM graceful shutdown, JSON stats; CLI
  `python -m fraud_platform.simulator`.
* **Tests**: 49/49 passed (exit 0) against Lakebase PostgreSQL —
  20 new simulator unit tests (reader/client/engine, httpx
  MockTransport — no network), 14 prior unit tests, 15 integration
  tests including 3 E2E that run a real uvicorn server over loopback
  HTTP and verify database row counts (10 created; full replay = 10
  duplicates, 0 new rows; bad API key = 403, nothing persisted).
* **Issues found & fixed during testing**: (1) engine drain overshoot
  — the "source drained" check ran only after a full batch, sending
  15 of 12 rows; fixed with per-row termination checks. (2) pacing
  flaw — sleep applied only between batches so the final batch was
  never paced (20 rows @ 20 tps finished in 0.5 s); fixed with per-send
  scheduling (send k due at start + k/tps), interruptible and
  stop-event aware. (3) two digit transpositions in the hand-written
  sample CSV caught by byte-comparison with the authoritative export
  and corrected (repo file now byte-identical: verified True).
* **Cleanup policy change**: `clean_db` no longer truncates all rows.
  It deletes ONLY test-fixture rows (`transaction_id` matching
  `^(TX|PAYSIM)-` + their children). Real records are preserved;
  existing test rows outside a run's scope are never touched.

## Phase 4 — Databricks model integration ✅ COMPLETE (2026-12-05)

* **Live verification**: 15-field contract confirmed from the training
  notebook (`fraud_model_training`) output AND cross-validated row-by-row
  against live `fraud_detection.gold.fraud_features_v2` (all 5 derived
  formulas match). UC model v1 READY; endpoint `fraud-detection-serving`
  still DELETED — **live serving remains blocked on approval**; all
  testing used injectable fakes (no fabricated live results).
* **Files**: `scoring/` (base, features, serving_client, provider,
  fallback, store, __init__), `migrations/versions/0002_model_predictions.py`,
  `ModelPrediction` entity, config scoring fields, `tests/unit/test_scoring.py`
  (22 tests), `tests/integration/test_scoring.py` (3 tests).
* **Behavior**: exact 15-field feature engineering; deterministic mock
  provider (always labeled mock/mock-heuristic); serving client with
  exponential-backoff retries on transient errors, fail-fast on auth /
  missing endpoint, bounded ScoringError reasons; circuit breaker
  (closed/open/half-open) that only changes failure speed — never
  converts failure to a score; predictions persisted with full feature
  vector + provider + latency; failures persisted as status='error' rows.
* **Tests**: 80/80 passed (exit 0) against Lakebase PostgreSQL — 22 new
  scoring unit, 3 scoring integration (migration 0002 verified live),
  plus all Phase 2/3 tests.
* **Issues found & fixed**: (1) missing `save_failed_score` export;
  (2) mock heuristic missed origin-drained transfers (books-reconciled
  amount==balance shape scored 0.40 instead of >0.60) — added
  origin-drained term (+1.0); (3) test Clock class-attr bug; (4) test
  module name collision — added `tests/unit/__init__.py` +
  `tests/integration/__init__.py`; (5) **durability race**: FastAPI
  yield-dependency teardown commits AFTER the response is sent, so the
  Phase 3 E2E count saw 9/10 rows — fixed by committing INSIDE the
  ingest route before the 201 (ack now guarantees durability; atomic
  outbox intact via get_db rollback on exception).

## Phase 5 — Decision engine ✅ COMPLETE (2026-12-05)

* **Files**: `decision/` (policy, engine, service, __init__), policy
  config fields (policy_version, low_risk_max, medium_risk_max),
  `tests/unit/test_decision.py` (14 tests),
  `tests/integration/test_decision.py` (5 tests).
* **Behavior**: RiskPolicy (demo-v1, LOW<0.20 / 0.20–0.60 MEDIUM / HIGH
  ≥0.60, boundary-exact, validation, versioned, from_settings);
  decide(): AUTO_CLEAR / INVESTIGATE / HOLD. FAIL-CLOSED CONTRACT verified
  by test: scoring errors, missing scores, and label-only results can
  never produce AUTO_CLEAR (label-0-no-probability conservatively →
  INVESTIGATE; everything else → HOLD). score_and_decide() persists
  prediction + transaction status (AUTO_CLEARED/UNDER_REVIEW/ON_HOLD) +
  risk_band + decision.recorded audit event with reason + policy_version.
* **Tests**: 101/101 passed (exit 0) vs Lakebase PG — 19 new (14 unit
  + 5 integration), incl. fail-closed DeadProvider integration test.
* **Issues found & fixed**: (1) accidental duplicate TestDecisionService
  class + malformed assert line — cleaned up; (2) first medium-band
  fixture actually scored 0.183 (LOW); replaced with numerically
  verified mismatch-transfer fixture (p≈0.384 MEDIUM).

## Phase 6 — Redis + Celery + outbox dispatcher ✅ COMPLETE (2026-12-05)

* **Files**: `worker/` (celery_app, tasks, dispatcher, __init__), worker
  config fields (worker_mode, broker_url, result_backend, queue,
  batch/attempts/retries), `tests/unit/test_worker.py` (6 tests),
  `tests/integration/test_worker.py` (5 tests). celery 5.7.0 installed
  on the compute.
* **Behavior**: dispatcher claims PENDING rows with FOR UPDATE SKIP
  LOCKED; publishes via injectable publisher (Celery send_task or
  inline direct call); marks DISPATCHED + dispatched_at; publish
  failures keep row PENDING with attempts+1; rows exceeding
  dispatch_max_attempts parked FAILED + outbox.dead_lettered audit
  event (never silently dropped). Pipeline (run_transaction_pipeline)
  is IDEMPOTENT: duplicate delivery skipped once status != RECEIVED
  (verified: exactly one decision.recorded after redelivery).
  INVESTIGATE/HOLD create a PENDING investigations row (thread_id,
  unique constraint) + investigation.created audit. Celery app:
  json-only, task_acks_late (at-least-once, never exactly-once),
  prefetch 1. Inline mode (FRAUD_WORKER_MODE=inline) runs the same
  claim path with no broker — dev/tests/no-Redis fallback.
  worker_health() bounded probe snapshot.
* **Tests**: 112/112 passed (exit 0) vs Lakebase PG — 11 new (6 unit +
  5 integration incl. dead-letter path and duplicate-delivery no-op).
* **Issues found & fixed**: (1) repeated `status` kwarg SyntaxError in
  tasks.py log_event; (2) test fixture used app without client →
  session_factory never installed on app.state; (3) clean_db only
  deleted entity_type='transaction' audit rows — Phase 6
  investigation/outbox audit events leaked across runs → broadened to
  delete by details.transaction_id prefix for ALL entity types (TX-2002
  baseline still preserved).

## Phase 4/5 safety corrections (user-requested review) ✅ COMPLETE (2026-12-05)

* **Mock-scoring production guard**: `get_provider()` (scoring/provider.py)
  now fails closed with ScoringError("mock_not_allowed_in_production")
  when scoring_provider="mock" AND environment="production" AND the
  operator has not set the explicit allow_mock_in_production override
  (new Settings field, default False). Failure routes through the
  decision engine's fail-closed path → HOLD, so a misconfigured
  production deployment can never silently score with the heuristic.
  Mock remains explicitly labeled (provider="mock",
  model_name="mock-heuristic"). 4 new unit tests in TestProductionMockGuard.
* **Model-label conflict guard**: decide() (decision/engine.py) — an
  explicit fraud prediction (label=1) NEVER auto-clears regardless of
  probability. label=1 + band LOW/MEDIUM → HOLD/HIGH with bounded reason
  "label_positive_probability_conflict" (previously a low probability
  would have AUTO_CLEARed despite the model asserting fraud);
  label=1 + HIGH keeps reason "probability_above_medium_max". label=0
  with medium/high probability still never auto-clears (band routing).
  Fail-closed docstring contract updated. 7 new tests in
  TestLabelProbabilityConflict (boundaries p=0.0/1.0, medium band,
  permissive-policy survival, consistent-low still auto-clears).
* **Regression**: 123/123 passed (exit 0) vs Lakebase PG — 112 previous
  + 11 new guard/conflict tests. No existing test modified.

## Phase 7 — LangGraph workflow + HITL ✅ COMPLETE (2026-12-05)

* **Reference preserved**: adapted from the proven
  `fraud_agent/investigation` subgraph + `hitl.py` (reference folder
  untouched, read-only).
* **Files**: `investigation/` (schemas, state, patterns, reasoning,
  nodes, graph, service, __init__), config Phase 7 fields
  (llm_model_endpoint, graph_recursion_limit, checkpoint_backend),
  `tests/unit/test_investigation.py` (12 tests),
  `tests/integration/test_investigation.py` (4 tests). langgraph +
  langgraph-checkpoint-postgres installed on the compute.
* **Behavior**: 6-node graph — transaction_context_analysis (Pydantic
  validation + deterministic context; conditional bypass to report on
  invalid input) → suspicious_pattern_identification (deterministic
  red-flag rules, numeric basis for every indicator) →
  rag_evidence_retrieval (injectable; Phase 8 wires the real client) →
  evidence_correlation (Llama 3.3 70B via injectable factory;
  defensive JSON parse + one repair retry + degraded fallback) →
  investigation_report (Pydantic-validated; fabricated citations
  filtered against retrieved chunk_ids) → human_approval
  (langgraph interrupt — pauses for a human; nothing auto-decides).
  SAFETY: LLM only PROPOSES; recommended_action always derived by the
  deterministic guardrail (CLEAR requires model-negative + no
  indicators + successful retrieval + cited evidence + consistent
  alignment; degraded/empty/error retrieval never CLEAR; confidence
  capped by evidence health). Service: process_pending_investigations
  claims PENDING rows (SKIP LOCKED), runs to the interrupt, persists
  report (AWAITING_REVIEW) + audit; resume_investigation records the
  HUMAN Decision row (APPROVE/DECLINE/ESCALATE), investigation
  COMPLETED, transaction APPROVED/DECLINED/ESCALATED, audit
  investigation.decided. Duplicate decision protection: pre-check +
  UNIQUE(investigation_id). Checkpointers: MemorySaver (in-process)
  and PostgresSaver on the fraud-platform DB (durable — cross-process
  resume VERIFIED vs Lakebase: process in "process A", resume via a
  fresh checkpointer in "process B").
* **Tests**: 139/139 passed (exit 0) vs Lakebase PG — 16 new (12 unit
  with fake LLM/retriever: run-to-interrupt, resume, invalid-decision
  re-prompt, validation bypass, degraded LLM never CLEAR, fabricated
  citations dropped, CLEAR-requires-evidence, deterministic guardrail;
  4 integration: full HITL chain (report + DECLINE + Decision row +
  DECLINED status + audit), PG cross-process resume, duplicate
  rejection, invalid resume inputs).
* **Issues found & fixed**: (1) literal `\n` syntax artifact in
  service.py; (2) Decision insert missed NOT NULL transaction_id;
  (3) installed langgraph's PostgresSaver.from_conn_string is a
  context manager, not a constructor → build_checkpointer now opens
  the psycopg connection itself (mirroring the library's exact
  internals: autocommit, prepare_threshold=0, dict_row);
  (4) checkpoint-cleanup DELETE needed an existence guard
  (to_regclass) — DELETE on a missing table fails at parse time.

## Phase 8 — RAG integration ✅ COMPLETE (2026-12-05)

* **Files**: `rag/` package (client.py: make_rag_retriever(client,
  settings) — injectable SDK-shaped client, positional row mapping
  chunk_id/source/chunk_text, unique sources, latency+status logging
  only — never document content), config fields (rag_index_name =
  fraud_detection.rag.fraud_detectionrag, rag_num_results = 5),
  `tests/unit/test_rag.py` (7 tests), `tests/integration/test_rag.py`
  (1 live smoke, auth-guarded skip).
* **Behavior**: queries the EXISTING hybrid Vector Search index
  (43 fraud-policy docs — FinCEN/FDIC/BSA sources; qwen3-embedding
  0-6b; existing fraud-rag-vs-endpoint) — strictly READ-ONLY: nothing
  created or modified, no new cost. Errors propagate to the workflow
  node, which records retrieval_status="error" → guardrail treats as
  insufficient evidence → never CLEAR. Wired as the workflow's default
  retriever (investigation/graph.py); lazy import keeps tests and
  no-auth contexts SDK-free. Fabricated-citation filtering from
  Phase 7 already enforces that only real retrieved chunk_ids can be
  cited in reports.
* **Tests**: 146 passed + 1 skipped (exit 0) vs Lakebase PG — 7 new
  unit tests (mapping, unique sources, kwargs contract, empty result,
  short-row skip, plain-dict response, error propagation, prod-default
  index name). Live smoke EXECUTED successfully in-session against
  the real index: 3 documents retrieved with real regulatory sources
  (FDIC_BSA_AML, FinCEN advisories) and citable chunk_ids; the
  in-suite variant skips when workspace auth is unavailable in the
  execution context (subprocess on serverless) by design.
* **Issues found & fixed**: SDK API drift — VectorSearchIndexesAPI
  .get_index takes index_name= (not name=).

## Phase 9 — Investigator dashboard ✅ COMPLETE (2026-12-05)

* **Files**: `api/routers/reviews.py` (reviewer API),
  `dashboard/` (XSS-safe static console at /console), app.py wiring
  (reviews router + static mount),
  `tests/integration/test_reviews.py` (8 tests).
* **Behavior**: GET /v1/reviews (AWAITING_REVIEW queue with model
  context) · GET /v1/reviews/history (human decisions + the advisory
  AI recommendation side by side) · GET /v1/reviews/{id} (full case
  file: Pydantic-validated report, transaction, prediction status,
  decision, audit trail) · POST /v1/reviews/{id}/decision (human
  APPROVE/DECLINE/ESCALATE → resume_investigation from the durable PG
  checkpoint; humans retain final authority; the AI recommendation is
  advisory only). Outcome→status: decided 200 · duplicate/
  not_awaiting_review 409 · invalid_decision/missing_reviewer 400 ·
  unknown 404 · processing failure 503 with the case NOT decided.
  All routes fail-closed behind the same X-API-Key auth (401/403/503).
  Console: plain HTML/JS, NO innerHTML anywhere — createElement/
  textContent rendering only, so transaction/report/comment strings
  can never inject markup; API key held in memory only; explicit
  401/403/409/5xx handling. Decision resume uses the durable PG
  checkpointer (cross-process resume proven in Phase 7); deployments
  set checkpoint_backend=postgres; app.state.review_checkpointer can
  inject a checkpointer for tests.
* **Tests**: 154 passed + 1 skipped (exit 0) vs Lakebase PG — 8 new
  integration tests over real HTTP: queue, detail+report+audit,
  decide+persist (Decision row, tx DECLINED, audit, history),
  duplicate 409, invalid decision 400, whitespace reviewer 400,
  unknown/malformed id 404, auth fail-closed (401/403), /console
  served + no innerHTML assignment.
* **Issues found & fixed**: (1) resume outcome now includes
  transaction_status (service contract improvement); (2) XSS test
  originally matched the security COMMENT — now asserts no
  `.innerHTML` property write.

## Phase 10 — Docker + Kubernetes ✅ COMPLETE (2026-12-05)

* **Files**: `worker/celery_entry.py` (production Celery entrypoint:
  app instance + registered tasks fraud.process_transaction /
  fraud.dispatch_outbox / fraud.process_investigations + beat schedule
  5s/15s), `deploy/Dockerfile.py`, `deploy/docker-compose.yml`,
  `deploy/.env.example`, `deploy/prometheus/prometheus.yml`,
  `deploy/k8s/00-namespace…08-ingress-hpa.yaml` (9 manifests),
  `tests/unit/test_deploy.py` (12 tests).
* **Docker**: one python:3.12-slim image, four roles by command — api
  (uvicorn, image CMD), worker (celery worker --concurrency=2), beat
  (celery beat), migrate (alembic upgrade head, one-shot). Non-root
  uid 10001, stdlib-urllib HEALTHCHECK, layer-cached dep install
  (stub package trick), alembic.ini + migrations + data copied.
* **Compose**: postgres:16 + redis:7 (both healthchecked, persistent
  volumes), migrate gate (service_completed_successfully) before
  api/worker/beat start, api + worker healthchecks, graceful shutdown
  stop_grace_period 30s, prometheus + grafana wired.
* **K8s**: namespace, configmap (non-secret config only), secrets
  TEMPLATE (REPLACE_ME placeholders, never commit the filled file),
  api Deployment×2 replicas rolling (zero-downtime maxUnavailable 0)
  + Service, worker Deployment×2, beat singleton (Recreate strategy),
  migrate Job, least-privilege SA + empty Role (no API access needed,
  automountServiceAccountToken false), default-deny + ingress-nginx
  NetworkPolicies, Ingress, CPU HPA (2→6). Liveness/readiness probes,
  resource requests/limits, non-root securityContext everywhere.
* **Beat wiring (gap found & closed)**: the Phase 6 code had an inline
  fallback but NO registered Celery tasks — the outbox publisher sends
  `fraud.process_transaction` by name, which nothing registered.
  celery_entry.py registers all three tasks, wires the beat schedule,
  and reuses process_pending_investigations for the LangGraph phase.
* **Tests**: 168 passed + 1 skipped (exit 0) — 12 new unit tests: task
  registration + beat schedule + publisher/task-name match, Dockerfile
  hardening (non-root, healthcheck, no Python syntax), compose
  services/healthchecks/gates/grace periods/one-image-many-roles,
  Prometheus scrape config, K8s kinds present, namespacing, api
  probes/resources/securityContext, beat singleton, secrets template
  placeholder-only, configmap secret-free, .env.example completeness.
* **Limits (documented)**: YAML-validated only — no docker build/
  compose up/cluster dry-run executed (no Docker daemon or K8s
  cluster in this workspace; none provisioned — no paid resources).
  The workspace file tooling cannot author extension-less filenames,
  so the Dockerfile is `deploy/Dockerfile.py`; compose references it
  explicitly (`dockerfile: deploy/Dockerfile.py`). Rename in Git if
  desired. Prometheus /metrics endpoint arrives in Phase 11 (the
  fraud-api target stays DOWN until then, by design).

## Phase 11 — CI/CD + observability ✅ COMPLETE (2026-12-05)

* **Files**: `api/metrics.py` + app.py middleware wiring (+ /metrics
  endpoint), counters in transactions/reviews routers,
  `deploy/grafana/provisioning/` (datasource, provider,
  Fraud Platform — Operations dashboard, 6 panels),
  `.github/workflows/ci.yml` (lint/test/build/audit),
  `.github/workflows/deploy.yml` (production-environment gated),
  `.gitignore`, `docs/` (ARCHITECTURE/API/DEPLOYMENT/SECURITY/
  OPERATIONS), README rewrite, pyproject (ruff rules + deps),
  `tests/integration/test_metrics.py` (5),
  `tests/integration/test_resilience.py` (2).
* **Metrics**: fraud_http_requests_total{method,route,status} and
  latency histogram keyed by ROUTE TEMPLATES (cardinality hygiene —
  unique ids can never inflate series), fraud_transactions_ingested
  _total, fraud_review_decisions_total{decision}, pull-time gauge
  fraud_investigations_awaiting_review. A DB outage degrades the
  gauge, never fails the scrape.
* **Gotcha found & fixed**: Starlette sets scope["route"]/"endpoint"
  only AFTER call_next — resolving the template before the router ran
  labeled everything "unmatched". The middleware now resolves the
  route template after the router executes.
* **Resilience tests**: scoring outage at pipeline level → HOLD/ON_HOLD
  + investigation queued (never approved); full in-process chain
  ingest → worker → LangGraph to interrupt → human DECLINE →
  COMPLETED/DECLINED/audited.
* **Lint**: ruff defect-focused rule set (E4/E7/E9/F/B) configured in
  pyproject; 11 findings fixed (unused imports, exception chaining
  B904, incl. the pre-existing unused `Callable`). ruff check exit 0.
* **Tests**: 175 passed + 1 skipped (exit 0) — 7 new (5 metrics + 2
  resilience). Full suite executed 4× this phase; every count real.
* **Limits (documented)**: no Docker daemon / K8s cluster in this
  workspace — CI/CD YAML is linted/test-adjacent but not executed on
  GitHub runners here; Grafana dashboard JSON is provisioned but not
  rendered against live Prometheus. Serving endpoint re-creation
  remains the ONLY blocked live capability (approval pending).

## Final remediation & validation pass ✅ COMPLETE (2026-12-05)

Focused pass over the existing repo — no rebuild, no new features.

* **Files changed**: `deploy/k8s/09-redis.yaml` (NEW),
  `tests/unit/test_deploy.py` (+4 tests, kind counts updated),
  `src/fraud_platform/api/metrics.py` (new gauges),
  `src/fraud_platform/api/app.py` (/metrics passes broker URL + queue
  name), `deploy/grafana/provisioning/dashboards/
  fraud-platform-dashboard.json` (5 new panels, 11 total),
  `pyproject.toml` (celery[redis] + redis deps),
  `src/fraud_platform/investigation/graph.py` (close_checkpointer +
  lifecycle contract), `src/fraud_platform/investigation/service.py`
  (owned-checkpointer close on both paths),
  `tests/integration/test_metrics.py` (+4),
  `tests/integration/test_resilience.py` (+2).
* **Issues found & fixed**:
  1. K8s pointed broker/backend at redis://redis:6379 but shipped NO
     Redis manifest — API/worker/beat would crash-loop. Added 09-redis.yaml:
     Deployment (Recreate, appendonly AOF, probes, resources, non-root
     uid 999) + Service named `redis` (matches the configmap URLs) +
     allow-redis-ingress NetworkPolicy (default-deny stays intact) +
     1Gi PVC — the ONLY PVC: Postgres is external/managed in K8s by
     design, so no database StatefulSet/PVC exists (tested).
  2. pyproject declared plain `celery` — the image would lack the Redis
     broker transport. Now `celery[redis]>=5.4` + `redis>=5.0`.
  3. Observability gaps: model latency, prediction distribution,
     scoring errors, investigation duration, human approval turnaround,
     real Celery queue depth and broker reachability. Added as pull-time
     gauges. fraud_celery_queue_depth is the REAL Redis LLEN (absent
     when the broker is not Redis/unreachable) — the DB review-queue
     gauge keeps its own honest name; a broker outage sets
     fraud_broker_reachable=0, never fabricates a depth, never fails a
     scrape (all tested).
  4. Checkpointer connection LEAK: every beat batch (15s) and every
     decision POST built a psycopg connection and never closed it.
     Fixed with an owned-checkpointer lifecycle — the service closes
     what it built; injected checkpointers stay caller-owned. The API
     deliberately keeps per-request connections (FastAPI threadpool:
     a shared psycopg connection is not thread-safe). Durability
     unaffected: checkpoints live in PostgreSQL; proven by a new test
     that runs two workflows CONCURRENTLY (SKIP LOCKED splits rows)
     then resumes both with FRESH connections after the writers' were
     closed.
  5. Grafana dashboard had no panels for the new gauges — 5 added
     (model latency, prediction distribution, queue depth + broker,
     investigation duration/turnaround, completed stat).
* **Exact validation commands executed** (this session, repo copied to
  /tmp/fp, tests vs Lakebase PostgreSQL `fraud-platform`):
  `ruff check src tests` · `python -m pytest tests -q --tb=short`
  (env FRAUD_DATABASE_URL=<Lakebase token URL>, FRAUD_API_KEYS=
  test-api-key-1) · `which docker` / `which kubectl` (both absent) ·
  K8s YAML + compose structure verified inside test_deploy.py (all
  manifests YAML-parsed by the suite).
* **Actual results**: ruff exit 0 · **185 passed + 1 skipped, exit 0**
  (175 before the pass; +4 deploy, +4 metrics, +2 resilience/checkpointer
  tests; the 1 skip is the auth-guarded live-RAG smoke).
* **Docker & K8s validation**: K8s — all 10 manifests YAML-parsed +
  structure-tested (Redis reachable-by-construction, probes, resources,
  secrets template placeholder-only, RBAC, NetworkPolicies); NOT
  deployed to any cluster (none exists here; constraint respected).
  Docker — Dockerfile COPY sources verified present in the build
  context + compose build anchors consistent; docker build / compose up
  **could NOT be executed — no Docker daemon in this workspace.** No
  build/health success is claimed.
* **Remaining blockers**: none technical. (1) live model serving still
  awaits approval to re-create `fraud-detection-serving`; (2) docker
  build + compose-up and any cluster dry-run need a local machine.
* **Next local end-to-end test** (exact):
  ```bash
  cd deploy && cp .env.example .env      # set FRAUD_API_KEYS, Databricks host/token (optional)
  docker compose --env-file .env up -d --build
  curl -s localhost:8000/health         # {"status": "ok"}
  curl -s localhost:9090/-/ready        # Prometheus
  open http://localhost:3000            # Grafana (admin/admin) — Fraud Platform — Operations
  docker compose --env-file .env exec api python -m fraud_platform.simulator \
      --api-url http://localhost:8000 --api-key <YOUR-KEY> \
      --csv data/paysim_sample.csv --max-transactions 10 --tps 2
  open http://localhost:8000/console     # review queue → decide a case
  docker compose --env-file .env ps      # all services healthy/up
  ```

## External dependencies / approvals ledger

| Resource | Status | Approval |
| --- | --- | --- |
| Lakebase DB `fraud-platform` | live, in use | granted (Phase 2) |
| Lakebase DB `databricks-postgres` (checkpoints) | untouched | protect — never modify |
| Serving endpoint `fraud-detection-serving` | deleted | **REQUIRED before Phase 4 live tests** |
| VS endpoint `fraud-rag-vs-endpoint` + index | online (Phase 1) | reused as-is |
| LLM `databricks-meta-llama-3-3-70b-instruct` | READY (Phase 1) | reused as-is |
| Databricks App `fraud-detection-agent` | not deployed | deferred (Docker-first) |
| `fraud_agent/` workspace folder | read-only reference | never modify/delete |
