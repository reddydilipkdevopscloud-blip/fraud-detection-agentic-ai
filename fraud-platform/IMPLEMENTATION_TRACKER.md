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

## Continuation & validation pass (2026-12-05, second workspace session) ✅ COMPLETE

Follow-up pass after the prior regression run was interrupted (LLM
quota). The interrupted run's result was UNKNOWN and was never claimed
as passed; this pass re-ran everything. The blockers below were
RESOLVED in-session (except Docker) and all results below are real.

* **Project re-located**: the prior session's path
  `/Users/dilipreddyk.platformengineer@gmail.com/fraud-platform/` does not
  exist in this workspace. The repo was recovered from
  `/Volumes/workspace/default/freetrailvolume/fraud-platform.zip` and
  extracted to `/Users/reddydilip1984@gmail.com/fraud-platform/`
  (111 files, all 12 component groups present, matches the zip manifest).
* **Three prior changes verified by source inspection**: (1) compose
  `migrate: condition: service_completed_successfully` gates for api /
  worker / beat; (2) `test_deploy.py::test_healthchecks_and_gates`
  asserts all three; (3) tracker simulator flags are
  `--api-url --api-key --csv --max-transactions --tps`.
* **Environment note**: on serverless, resolving `celery[redis]` +
  `langchain-databricks` in ONE pip invocation backtracks into building an
  ancient matplotlib (mlflow chain requires `matplotlib<4`; backtracking
  hits sdist-only versions). Installing in separate batches works.
* **Regression re-run (repo copied to /tmp/fp, as before)**:
  `ruff check src tests` → clean, exit 0. `python -m pytest tests -q`
  without `FRAUD_DATABASE_URL` → **132 passed, 54 skipped** (all 54 are
  integration tests skipping with reason "FRAUD_DATABASE_URL not set";
  unit tests: 132/132 pass, 0 failures).
* **RESOLVED — PostgreSQL**: no Lakebase project exists in this
  workspace (and none was provisioned — no approval needed). Instead an
  embedded PostgreSQL 16.15 (`postgresql-binaries` pip wheel,
  loopback-only 127.0.0.1:55432, ephemeral under /tmp — nothing
  persistent touched) ran the FULL suite and all live E2E. Gotcha hit &
  fixed: `initdb` under LC_ALL=C creates SQL_ASCII encoding → psycopg
  returns bytes → SQLAlchemy's version regex crashes; create the DB
  with `createdb -E UTF8 -T template0`.
* **Full regression (repo at /tmp/fp, embedded PostgreSQL 16.15)**:
  `ruff check src tests` → clean, exit 0. `python -m pytest tests -q`
  with FRAUD_DATABASE_URL → **186 passed + 1 skipped, exit 0**
  (the 1 skip is the auth-guarded live-RAG smoke — the index does not
  exist in this workspace). Versions under test: langgraph 1.0.1,
  langgraph-checkpoint-postgres 3.0.5, psycopg 3, FastAPI/pydantic 2.
  The earlier unit-only run in this workspace (132 passed / 54
  integration skipped) is superseded by this full result.
* **Fixes made this pass (no test weakened)**:
  1. `tests/unit/test_investigation.py::test_invalid_decision_reprompts_`:
     langgraph ≥ 1.0 no longer lists a resumed node in `snap.next`; the
     pending re-prompt (invalid_decision payload) lives on
     `snap.tasks[].interrupts`. Test now asserts BOTH surfaces —
     version-robust and stronger than before.
  2. **Checkpoint leak (genuine gap)**: `resume_investigation` never
     deleted a decided thread's langgraph checkpoint rows (~20 rows
     leaked per final decision, forever). Added guarded best-effort
     `_cleanup_thread_checkpoints` AFTER the decision commit (cleanup
     failure can never endanger the committed decision; memory-backend
     deployments no-op safely) + new integration test
     `TestCheckpointCleanupAfterDecision`. Verified live over HTTP:
     7 checkpoint rows → 0 after the decision.
* **Live E2E (real HTTP + real PostgreSQL; mock scoring + fake LLM —
  no unapproved token spend)**: /health 200 · simulator 10 PaySim rows
  at ~2.2 tps · replay idempotent (0 new rows) · bad key fails fast
  403 · outbox 10/10 DISPATCHED · 7 AUTO_CLEARED / 3 UNDER_REVIEW ·
  LangGraph batch claimed 3 / reported 3 / failed 0 with the durable PG
  checkpointer · reviewer queue/detail/history 200 · human DECLINE →
  tx DECLINED · duplicate decision 409 · invalid decision 400 ·
  whitespace reviewer 400 · auth fail-closed 401/403 · console serves,
  no innerHTML · /metrics correct (route-template counters, ingested
  counts only NEW, awaiting-review gauge matches DB). RAG live:
  ResourceDoesNotExist in this workspace → degraded never-CLEAR path
  verified live.
* **BLOCKER — no Docker daemon / kubectl in this workspace** (unchanged
  from Phase 10/11): `docker build`, `compose up`, cluster dry-run cannot
  run. Static compose validation stands (YAML-parsed + structure-tested by
  the passing suite; migration gates verified by inspection; `.env`
  template variables map 1:1 onto Settings fields with the `FRAUD_`
  prefix).
* **Security/reliability review (source-verified this session)**:
  auth is fail-closed (503 unconfigured / 401 missing / 403 invalid,
  `hmac.compare_digest`, key never logged); ingestion idempotency is
  DB-enforced (unique index + IntegrityError race guard + replay 200);
  duplicate final reviewer decisions return explicit 409 `duplicate`
  (pre-check + status guard + UNIQUE(investigation_id)); decision engine
  FAIL-CLOSED; outbox publish failures keep rows PENDING with attempts+1,
  exceeding max parks FAILED + audit event (never dropped); worker
  duplicate delivery is a no-op once status != RECEIVED; RAG errors
  propagate → retrieval_status=error → guardrail never CLEAR; input
  validation strict at the boundary (type allow-list, bounded ids,
  non-negative amounts → 422 before persistence); /health never touches
  the DB, /ready round-trips with 503 on failure.
* **Gaps found (documented, not fixed)**:
  1. Ingestion and reviewer endpoints share ONE `FRAUD_API_KEYS` set —
     any valid key can both ingest and decide. No separate reviewer
     role; the authenticated principal is a constant "api-client" label,
     and Decision rows record the human-supplied free-text reviewer name
     (audit actor is unauthenticated input).
  2. `worker/tasks.py::uuid_nil()` returns a RANDOM `uuid4`, not a nil
     UUID — dead-letter audit events for missing records reference a
     non-existent entity_id (cosmetic, audit-data quality).
  3. `/metrics` is unauthenticated by design (network-position auth;
     acceptable inside compose/K8s NetworkPolicy, worth revisiting if
     ever exposed).
  4. Grafana ships default admin/admin (documented demo-only).
* **Observability (static)**: prometheus.yml scrapes `api:8000/metrics`
  at 15s; the API defines 13 metrics with route-TEMPLATE labels
  (cardinality hygiene) and pull-time gauges that degrade, never fail,
  a scrape; Grafana datasource → `http://prometheus:9090`; dashboard
  "Fraud Platform — Operations" provisions 11 panels (verified by
  parsing the JSON). Live scraping/dashboards not verifiable without a
  running stack. Known limitation (in-code documented): worker-process
  counters are not scraped — Prometheus only reaches the API.
* **Exact next steps**: (a) DONE this session — full regression + E2E
  green (above); (b) run the Phase 10 local Docker checklist on a machine
  with a Docker daemon (commands in the section above); (c) address
  reviewer-auth gap 1 before any multi-user review deployment; (d)
  serving endpoint re-creation still awaits approval; (e) optionally pin
  `langgraph<2.0` in pyproject (1.0.1 verified green); (f) consider a
  periodic sweep for orphaned checkpoint rows (threads abandoned in
  AWAITING_REVIEW); (g) fix the `uuid_nil()` gap below when touching
  worker/tasks.py next.

## Final validation & remediation pass (2026-12-05, third session) ✅ COMPLETE

Independent re-validation — no rebuild, no repeated feature work; every
claim below backed by fresh evidence from this session.

* **Three prior changes re-verified by source inspection**: (1) compose
  migrate gates for api/worker/beat (`service_completed_successfully`);
  (2) `test_deploy.py::test_healthchecks_and_gates` asserts all three;
  (3) simulator flags `--api-url --api-key --csv --max-transactions
  --tps`.
* **Environment**: no docker / kubectl (persistent blocker, unchanged).
  Fresh embedded PostgreSQL 16.15 database `fp-validation` created
  (nothing deleted; prior `fraud-platform` DB untouched); alembic
  0001+0002 applied cleanly to it.
* **Regression (fresh)**: `ruff check src tests` → exit 0 ·
  `python -m pytest tests -q` → **187 passed + 1 skipped, exit 0, 0
  failures** (skip = auth-guarded live-RAG smoke, "no workspace auth in
  this environment"). Supersedes any earlier UNKNOWN run.
* **Fixed this session — `uuid_nil()` gap (was gap 2)**: `worker/tasks.py
  ::uuid_nil()` now returns the true RFC 4122 nil UUID
  (00000000-0000-0000-0000-000000000000) instead of a random uuid4 —
  dead-letter audit events for missing records no longer reference
  fabricated entity ids. +1 unit test (`TestUuidNil`: nil value, int==0,
  determinism). Suite 186 → 187 passed. No test weakened.
* **Live E2E (fresh; real HTTP + real PostgreSQL; mock scoring + fake
  LLM/retriever — zero token spend)**: /health 200 · simulator 12/12
  PaySim rows @ 6.16 tps · idempotency: three consecutive identical
  batches → 36 sends, 12 rows total, resends 200 `duplicate=true`,
  created=0, DB count unchanged · auth fail-closed 401 (no key) / 403
  (bad key) · outbox dispatch 12/12 DISPATCHED, 0 publish failures, 0
  dead letters · decision engine 9 AUTO_CLEAR / 3 INVESTIGATE ·
  LangGraph batch claimed 3 / reported 3 / failed 0 (durable PG
  checkpointer) · reviewer queue 3 → detail 200 (Pydantic-validated
  report + audit trail) · human DECLINE → 200 tx DECLINED · duplicate
  decision → **explicit 409 `duplicate`** (never silently ignored) ·
  invalid decision 400 · whitespace reviewer 400 · unknown id 404 ·
  APPROVE → APPROVED · ESCALATE → ESCALATED · history 3/3 decisions ·
  queue drained to 0 · langgraph checkpoints 21 → **0** after the
  decisions (leak fix re-proven live) · /metrics: 13 families,
  ingested=12 (new only), decisions by outcome =1/1/1,
  awaiting_review gauge matches DB, route-TEMPLATE labels
  (`/v1/transactions` 201×12; 401 counted under its template) ·
  /console 200, 11.6 KB, zero innerHTML writes (XSS-safe rendering).
* **RAG**: live index absent in this workspace (skip-guarded by
  design); degraded never-CLEAR path covered by the passing suite;
  fabricated-citation filtering test-verified.
* **Observability re-verified**: prometheus.yml scrapes `api:8000`
  /metrics @15s (test-asserted); Grafana "Fraud Platform — Operations"
  11 panels incl. the 5 remediation gauges; structured JSON app logs
  verified in the live server log.
* **Operational caveat (new)**: the suite's `clean_db` deletes rows
  matching `^(TX|PAYSIM)-` — running the test suite on the SAME
  database AFTER a simulator/E2E run removes those rows (observed
  live; intended for test isolation). Run the suite first, or use a
  separate database for E2E.
* **Remaining gaps (unchanged)**: reviewer-role separation (single
  `FRAUD_API_KEYS` set for ingestion AND review; audit actor is
  unauthenticated free text) · /metrics network-position auth ·
  Grafana admin/admin demo default. Docker build + compose-up still
  needs a machine with a Docker daemon. Live model serving still
  awaits endpoint re-creation approval.

## Databricks / ML platform integration assessment — Free Edition migration (2026-12-05, fourth session) ✅ COMPLETE

Scope: design, verification and migration documentation ONLY. No
component recreated, no test suite re-run, no paid resources, no
endpoint created/deleted, no Codex-owned files touched. Every claim
below is backed by a live API call in THIS workspace or by source
inspection.

### 1. Model Serving integration & fraud scoring provider

* `scoring/serving_client.py` (ServingModelProvider) queries via
  `WorkspaceClient().serving_endpoints.query` — ambient SDK auth, no
  tokens in code/config (source-verified); wrapped in ResilientProvider
  (circuit breaker); 401/403/404 fail immediately, transient errors
  retried with backoff; fail-closed everywhere.
* Live inventory (GET /api/2.0/serving-endpoints): `fraud-
  detection-serving` does NOT exist here. Only 11 pay-per-token
  FOUNDATION endpoints exist, all READY, including
  `databricks-meta-llama-3-3-70b-instruct` (the workflow LLM) and
  `databricks-qwen3-embedding-0-6b` (the RAG embedding model).
* The trained `fraud_random_forest` model artifact lived in the OLD
  workspace registry — it must be re-registered to THIS workspace's
  Unity Catalog before the endpoint can be re-created (approval
  required, per standing rule).
* Mock provider stays the validated default until then (prod-guard
  fail-closed, source-verified).

### 2. Vector Search & RAG integration

* `rag/client.py` queries index `fraud_detection.rag.fraud_detectionrag`
  via `client.vector_search_indexes.query_index` (read-only; SDK
  drift fix `index_name=` documented in Phase 8 still applies).
* Live inventory: GET /api/2.0/vector-search/endpoints → **empty**;
  catalogs are only `workspace`, `samples`, `system` — the
  `fraud_detection` catalog and its index do NOT exist here (matches
  the ResourceDoesNotExist seen live in the E2E pass).
* Free Edition permits **one** AI Search endpoint, one search unit,
  no Direct Vector Access — sufficient for a 43-doc hybrid index but
  capacity-constrained. Embedding model `databricks-qwen3-embedding-0-6b`
  is READY here (pay-per-token).

### 3. Unity Catalog & volumes

* Catalog `workspace` with schema `default` and volume
  `freetrailvolume` exist (GET volumes API — verified) — volumes ARE
  available here for re-hosting fraud-policy docs and the model
  artifact.
* Lakebase: zero projects in this workspace (GET
  /api/2.0/postgres/projects → []). Free Edition allows ONE project,
  scale-to-zero. The app already supports both DB modes
  (`db_auth_mode=url` external/local PostgreSQL — the validated path;
  `lakebase` OAuth per-connection, never stored).

### 4. Free Edition compatibility

* Restrictions that apply (docs + live evidence): serverless-only
  compute; SQL warehouse one 2X-Small; Jobs ≤5 concurrent tasks;
  model serving endpoint COUNT limits, **no GPU endpoints, no
  provisioned throughput, no batch-inference GPU**; apps ≤3, auto-stop
  after 24h; auth limited to email OTP / Google / Microsoft (no SSO,
  no SCIM); no account console/APIs; serverless outbound egress
  restricted to trusted domains; fair-usage quotas with same-day
  shutdown risk; no R/Scala, no online tables, no Clean rooms.
* **The fraud platform maps cleanly**: it is a Python/FastAPI app that
  runs locally (Docker/local + external PostgreSQL/Redis) and reaches
  Databricks ONLY outbound over HTTPS for three SDK calls (scoring,
  vector search, foundation LLM). No compute, pipelines, or jobs run
  inside Databricks. Structural code changes for FE migration: NONE —
  only resource re-creation + env settings. Serverless egress limits
  would only matter if the app itself ever ran inside Databricks
  (Databricks Apps) — then it must use Lakebase (not external PG/Redis).

### 5. Secrets, permissions & endpoint configs

* Auth for SDK calls (ambient, no code change): local dev = OAuth U2M
  via `databricks auth login` (CLI profile); Docker/K8s =
  `DATABRICKS_HOST` + `DATABRICKS_TOKEN` env vars (secrets template
  already placeholder-only; token API available here, none created);
  Databricks App hosting (deferred `fraud-detection-agent`) = ambient
  OAuth.
* Permissions to grant once resources exist: `CAN_QUERY` on
  `fraud-detection-serving`; `CAN_USE` on the Vector Search endpoint
  + `SELECT` on the index. App-level `FRAUD_API_KEYS` unchanged.
* Workspace secrets API is available (no scopes yet) if keys are to
  be stored server-side later.
* Open question to verify: workspace-level service principals under
  Free Edition (no account console) — needed only for non-interactive
  container auth if PATs are disallowed.

### 6. Unavailable / restricted in Free Edition (impact)

* GPU serving / provisioned throughput / GPU batch inference — none
  needed (random forest is CPU-eligible).
* ONE AI Search endpoint (1 search unit, no direct vector access) —
  fits the 43-doc index; no second index for other corpora.
* No SSO/SCIM, single workspace+metastore — per-user access only.
* Jobs ≤5 concurrent tasks; Apps ≤3 with 24h auto-stop — only relevant
  to the deferred in-Databricks deployment path.
* Serverless egress allowlist — blocks external Postgres/Redis from
  in-Databricks app hosting (use Lakebase instead).

### 7. Migration plan (ordered; steps M2/M3 execute only on approval)

* **M1 — done**: project re-hosted at
  `/Users/reddydilip1984@gmail.com/fraud-platform`; `db_auth_mode=url`
  with local PostgreSQL validated end-to-end (187 tests + live E2E).
* **M2 — re-create FE-native resources (no cost, but approval first)**:
  (a) create catalog/schema + volume (e.g.
  `workspace.fraud_detection.artifacts`) and upload the 43 fraud-policy
  docs + model artifact; (b) create the ONE Vector Search endpoint +
  `fraud_detectionrag` hybrid index (qwen3-embedding-0-6b); (c) re-register
  `fraud_random_forest` in UC and re-create `fraud-detection-serving`
  (CPU, no GPU needed).
* **M3 — config switch + live validation**: set
  `FRAUD_SCORING_PROVIDER=serving`, `FRAUD_CHECKPOINT_BACKEND=postgres`,
  `FRAUD_RAG_INDEX_NAME=fraud_detection.rag.fraud_detectionrag`; run the
  live-RAG smoke (currently skip-guarded) and a live-scoring E2E; LLM
  correlation stays fake-LLM in tests (live calls are pay-per-token —
  budget approval needed for live runs).
* **M4 — optional later**: Lakebase project (the one allowed) to
  replace external PostgreSQL; Databricks Apps hosting (≤3, 24h
  auto-stop) — requires Lakebase because of the egress allowlist.

### 8. Local application ↔ Databricks communication

* Transport: outbound HTTPS 443 to the workspace URL only. Three call
  paths, all through `databricks-sdk` `WorkspaceClient`: (1) scoring →
  serving-endpoint invocation; (2) RAG → vector-search index query;
  (3) LLM → ChatDatabricks(`databricks-meta-llama-3-3-70b-instruct`).
* No inbound ports, no credentials in code, no tokens logged;
  Postgres/Redis remain local/external — unchanged by migration.

### 9. Tasks requiring a live endpoint / index (everything else runs offline)

* Real-model scoring — requires `fraud-detection-serving` re-created
  AND the model re-registered (M2c). Until then mock + fail-closed.
* Live RAG retrieval + the live-RAG smoke test — require the Vector
  Search endpoint + index (M2b). Currently degraded never-CLEAR path
  (verified) and skip-guarded test (verified).
* Live LLM evidence-correlation — endpoint READY today but
  pay-per-token; needs explicit budget approval; tests use fake LLM.
* API, ingestion, decision engine, worker/outbox, LangGraph HITL,
  reviewer console, observability — fully functional offline
  (verified by 187-test suite + live E2E).

Note: the old-workspace approvals ledger (Lakebase DB, `fraud-rag-vs-
endpoint`, index) refers to resources that do NOT exist in this
workspace and cannot be referenced — they are re-created under M2.

## Security hardening C1–C6 (2026-12-06, fifth session)

Approved scope only. No Docker/cloud/endpoint/persistent-data changes.
Every change verified with targeted tests first, then full regression:
**214 passed, 1 skipped** (same auth-guarded live-RAG skip as the 187-test
baseline; +27 new tests), `ruff check src tests` exit 0.

### Environment restoration (this session)

* The serverless compute reset wiped the validated env; restored ONLY
  the 9 missing manifest-declared deps under a 10-pin constraint file
  (8 present packages + preinstalled protobuf/mlflow-skinny) with
  `--only-binary=:all:` and `pip check` clean; langgraph pinned to the
  baseline-validated 1.0.1.
* `langchain-databricks` (manifest-declared) is UNINSTALLABLE on this
  compute without downgrading preinstalled protobuf 6.33.5 /
  mlflow-skinny 3.12.0 — blocked by the version-preservation
  safeguard, DEFERRED to the live-LLM/RAG phase. Zero test impact:
  its only import site is a lazy `_default_llm_factory` used solely
  for pay-per-token live calls (no test imports it).
* Embedded PostgreSQL 16.15 (postgresql-binaries, /tmp only) restored:
  initdb trust auth, port 55432, `fp-validation` DB, `alembic upgrade
  head` → 0001+0002, 7 public tables.

### C1 — Reviewer authN/authZ (P0)

* Problem: reviewer identity was SELF-DECLARED in the request body
  (Decision.reviewer / AuditEvent.actor trusted input) — anyone with an
  ingestion key could attribute decisions to anyone.
* Files: `common/config.py` (+`reviewer_api_keys`, "name:key" entries,
  identity name regex `[A-Za-z0-9._@-]{1,64}` validated at load),
  `api/auth.py` (+`require_reviewer_key`: 503 unset / 401 missing / 403
  unknown, constant-time compare, returns the AUTHENTICATED identity,
  disjoint from ingestion keys), `api/routers/reviews.py` (dependency
  swap; `body.reviewer` accepted but IGNORED — legacy compat),
  `dashboard/static/index.html` (self-declared reviewer field removed),
  tests (`test_auth.py` +12, `test_reviews.py` contract updates,
  conftest reviewer key "alice@example.com:test-reviewer-key-1").
* Evidence: 33/33 targeted (test_auth 17, test_worker, test_reviews 9);
  ingest-key-on-reviews → 403; reviewer-key-on-ingest → 403; spoof
  test: body.reviewer="mallory@example.com" ignored, DB
  Decision.reviewer AND AuditEvent.actor = "alice@example.com";
  blank legacy reviewer field no longer blocks a decision.

### C2 — /metrics authentication (P1)

* Problem: /metrics relied solely on network position; a NetworkPolicy
  gap alone exposed it.
* Files: `common/config.py` (+`metrics_api_keys`), `api/app.py`
  (gate: `Authorization: Bearer <key>` or `X-Metrics-Key`; 401 missing
  / 403 wrong; unset → open in development/test, 503 fail-closed in
  production), `deploy/prometheus/prometheus.yml` (authorization via
  `${FRAUD_METRICS_API_KEY}` env expansion), `deploy/.env.example`,
  `deploy/docker-compose.yml` (prometheus service gets required
  `${FRAUD_METRICS_API_KEY:?}`).
* Evidence: 8 new TestMetricsAuth tests (401/403/200 via both headers,
  dev open, prod 503, ingestion key rejected) — 26/26 with
  test_ingestion preceding. NOTE (pre-existing, not a regression):
  `test_exposes_core_series` asserts a LABELED histogram series that
  prometheus_client only exposes after the first labeled observation —
  the middleware observes after rendering, so the file alone in a
  fresh process fails that one assertion; it passes in suite order
  (any earlier request creates the label child). Verified 26/26 vs
  17/17 isolated — order dependence proven, not a C2 break.

### C3 — Worker observability gauges (P1)

* Problem: dispatcher/worker state (outbox backlog, retries,
  dead-letters) was invisible to Prometheus.
* File: `api/metrics.py` (+`_update_worker_gauges`, best-effort like
  every pull-time gauge): `fraud_outbox_messages{status}` (bounded
  PENDING/DISPATCHED/FAILED), `fraud_outbox_retrying` (PENDING with
  attempts>0), `fraud_dead_letter_events` (audit action
  outbox.dead_lettered), `fraud_transactions_by_status{status}`
  (bounded decision statuses). Labels are status enums ONLY — no
  transaction ids (cardinality + hygiene).
* Evidence: seeded-value test (exact counts 2/1/1, retrying=1,
  dead=1, statuses) + label-hygiene test (no ids, only whitelisted
  status values); 28/28 with test_ingestion preceding.

### C4 — Grafana credentials (P1)

* Problem: compose shipped literal `admin`/`admin` Grafana admin
  credentials.
* Files: `deploy/docker-compose.yml` (GF_SECURITY_ADMIN_USER/PASSWORD
  → required `${GRAFANA_ADMIN_USER:?}` / `${GRAFANA_ADMIN_PASSWORD:?}`
  interpolation — compose refuses to start without them), `.env.example`
  (+GRAFANA_ADMIN_*, +FRAUD_METRICS_API_KEY(S), reviewer/ingest key
  split per C1).
* Evidence: 19/19 test_deploy (required-interpolation assertions, no
  literal admin/admin, .env.example completeness, prometheus
  authorization block).

### C5 — K8s hardening (P2)

* Files: `deploy/k8s/03-api-deployment.yaml`, `04-worker-deployment.yaml`
  (worker + beat), `05-migrate-job.yaml` (migrate also gained the full
  securityContext) — all add `capabilities: drop: ["ALL"]`;
  `07-networkpolicy.yaml` (+`allow-prometheus-metrics-ingress`: api
  pods, port 8000, from namespace labeled
  `kubernetes.io/metadata.name: prometheus`).
* Namespace-label verification status: **DEPLOYMENT-PENDING, not
  live-verified.** No Kubernetes cluster was reachable in this
  environment (no kubeconfig/kubectl; these are deploy templates), so
  the actual monitoring namespace and its labels were NOT verified
  against a live cluster. What WAS verified: pattern consistency only
  — the repo's existing ingress-nginx allow rule already selects
  namespaces by the built-in `kubernetes.io/metadata.name` label
  (auto-applied by Kubernetes ≥1.21), so the new rule assumes no
  custom labels. AT DEPLOY TIME: confirm the monitoring namespace's
  actual name/labels and rename `prometheus` in the selector if it
  differs (the manifest comment says the same).
* Final read-only pass (2026-12-06): the prometheus compose service
  lacked `--config.expand-env`, so Prometheus 3.x would NOT expand
  `${FRAUD_METRICS_API_KEY}` in prometheus.yml (v3 default: env
  expansion OFF) — scrapes would send the literal placeholder and
  fail auth against the C2 gate. One-line correction
  (`command: ["--config.expand-env"]`) + targeted compose test
  proposed to the user; applied only on approval.
* **Correction APPLIED (2026-12-06, user-approved)**: added
  `command: ["--config.expand-env"]` to the prometheus service in
  `deploy/docker-compose.yml` (no other service/config touched) and
  `TestCompose::test_prometheus_expands_env_in_config` in
  `tests/unit/test_deploy.py`. Evidence: **23 passed** test_deploy
  (21 prior + 2 env-example tests now unshadowed + 1 new), ruff
  clean on the touched test file. Docker/Prometheus NOT started,
  per instruction.
* Evidence: 21/21 test_deploy (drop-ALL on every app container incl.
  migrate; prometheus rule selector/port/target assertions;
  NetworkPolicy count 3→4). Redis (third-party image) out of scope.

### C6 — Regression + notes

* Full suite: **214 passed, 1 skipped, 0 failed** (ruff exit 0) on the
  restored environment.
* One test-class name collision introduced and fixed mid-session: my
  new `TestEnvExample` shadowed a pre-existing class (F811) — renamed
  `TestEnvExampleSecrets`; both tests now run.
* Deferred: `langchain-databricks` install (see above); live LLM/RAG
  and serving-endpoint work remain gated on approvals (M2).

## Phase 1 deployment-readiness audit — corrections applied (2026-12-06)

Read-only audit passed (findings classified READY / DEPLOYMENT-PENDING
/ NEEDS CORRECTION; code and manifests READY for local deployment).
The three NEEDS-CORRECTION items were user-approved and applied as
documentation/template-only changes — no source logic, no tests
changed, no Docker/K8s/cloud started:

* `deploy/k8s/02-secrets.template.yaml`: added
  `FRAUD_REVIEWER_API_KEYS` (C1, "name:key" pair placeholder) and
  `FRAUD_METRICS_API_KEYS` (C2) placeholders with comments stating
  the production fail-closed behavior (reviews 503 / metrics 503
  without them); stale "ingestion/review" comment on FRAUD_API_KEYS
  fixed. A mid-edit indentation slip (stringData nested one level too
  deep) was caught by re-reading the file and fixed before testing.
* `README.md`: test count 175 → **214 passed + 1 skipped**; Grafana
  quickstart note no longer says admin/admin (credentials come from
  GRAFANA_ADMIN_USER/_PASSWORD in deploy/.env); API table /metrics row
  now documents metrics-key auth (X-Metrics-Key or Bearer).
* Root `.env.example`: repurposed as a pointer file — clearly directs
  to `deploy/.env.example` as the authoritative deployment template;
  keeps only bare-metal dev vars, no deployment secrets.

Validation: `tests/unit/test_deploy.py` → **23 passed, 0 failed**
(includes YAML parsing of every k8s manifest and the placeholder-only
secrets-template guard); edited secrets template parsed standalone —
6 keys, all REPLACE_ME placeholders, no real credentials. No Python
files touched, so ruff was not required (no Python changed anywhere).
Remaining deployment-pending items (unchanged): monitoring-namespace
confirmation for the prometheus NetworkPolicy selector, Ingress host
placeholder, real 02-secrets.yaml creation, external PostgreSQL for
K8s, M2 approval-gated live scoring/RAG/LLM.

## Reviewer API module docstring fix (2026-12-06)

* Fixed stale comment in src/fraud_platform/api/routers/reviews.py that claimed all review endpoints use the same X-API-Key as ingestion; since C1, all review endpoints are behind reviewer-key authentication (FRAUD_REVIEWER_API_KEYS), not ingestion keys.
* No change to runtime logic, router dependencies, or any logic; docstring only.
* Cross-checked router dependencies (require_reviewer_key vs require_api_key) before applying the edit.

## README auth-table consistency fix (2026-12-06, pre-deployment)

* Cross-checked README's API authentication table against the actual
  routers: all four /v1/reviews* routes sit behind the router-level
  `Depends(require_reviewer_key)` (C1 — FRAUD_REVIEWER_API_KEYS), but
  the table still said X-API-Key (ingestion). Corrected the four rows
  to "reviewer key (X-API-Key)" — the header name is unchanged, only
  the validating key set differs — and clarified the ingest-side row
  ("X-API-Key (ingest)"). Added a one-line note under the table
  explaining the separate key set and that the authenticated key
  identity is recorded as the decision's reviewer.
* Application code untouched (README + this tracker only). Verified
  by grep against src/fraud_platform/api/routers/*.py router
  dependencies. No Docker/resources started.

## Handoff session — documentation/config consistency fixes (2026-12-06)

Full read-only audit (TODO/FIXME/placeholder scan + docs cross-check
against the C1–C6 implementation) found zero code TODOs; six stale
doc/config items were corrected — documentation and metadata only,
no source logic, no runtime behavior, no Docker/K8s/cloud started:

* `docs/API.md`: auth intro now documents the TWO separate key sets
  (C1: ingestion FRAUD_API_KEYS vs reviewer FRAUD_REVIEWER_API_KEYS on
  the same X-API-Key header); /metrics bullet documents C2 metrics-key
  auth (X-Metrics-Key / Bearer; 503 fail-closed in production);
  decision-body `reviewer` documented as accepted-but-ignored legacy
  (identity comes exclusively from the authenticated key);
  outcome-table row "whitespace-only reviewer" replaced with the
  accurate defensive-path wording; console note now says reviewer key.
* `docs/SECURITY.md`: authentication section rewritten — it was the
  pre-C1 single-key description; now documents the ingestion/reviewer
  key split (C1), the metrics key (C2), identity-from-credential, and
  fail-closed semantics per set.
* `docs/DEPLOYMENT.md`: the K8s apply sequence was MISSING
  `09-redis.yaml` (the Celery broker Deployment+PVC+Service the
  configmap points at) — added, plus Redis noted in the "Includes" list.
* `docs/OPERATIONS.md`: added the C3 worker-side gauge series
  (fraud_outbox_messages{status}, fraud_outbox_retrying,
  fraud_dead_letter_events, fraud_transactions_by_status{status}) and
  the Prometheus scrape auth note (Bearer via --config.expand-env).
* `docs/ARCHITECTURE.md`: auth guardrail bullet extended with the
  three key-set split (C1/C2).
* `pyproject.toml`: project description was stale ("Phase 2:
  PostgreSQL schema + FastAPI ingestion"); updated to describe the
  full platform. No test asserts the old value (verified by grep).

Audit classification summary: code/manifests/CI = COMPLETE (statically
validated); Dockerfile.py→Dockerfile rename = APPROVAL REQUIRED
(cross-cutting: tests, CI, compose all assert the current name;
workaround documented in compose/CI/DEPLOYMENT); K8s runtime items =
DEPLOYMENT-PENDING (unchanged list); live Databricks scoring/RAG/LLM =
DEPLOYMENT-PENDING, approval-gated (unchanged); Docker daemon runtime
validation = EXTERNAL (absent in this workspace).

### Final handoff validation (2026-12-06)

Executed after all handoff-session fixes, on a fresh /tmp copy against
an isolated embedded PostgreSQL 16.15 (loopback-only, ephemeral;
nothing persistent touched; clean_db fixture scoped to TX|PAYSIM test
rows on the throwaway DB only):

* Alembic `upgrade head` → 0001 + 0002 applied cleanly.
* `ruff check src tests` → **exit 0** (all checks passed).
* `python -m pytest tests -q` → **215 passed, 1 skipped, 0 failed**
  (11.1s). The 1 skip is the auth-guarded live-RAG smoke (by design).
  216 test functions collected; this session added ZERO tests (docs/
  docstring/metadata changes only) — the +1 pass vs the C6-counted 214
  baseline is `test_prometheus_expands_env_in_config`, applied after
  that count was recorded (see C5/C6 sections).
* Static: all 16 YAML files (k8s ×10, compose, prometheus, grafana ×3,
  CI ×2) parse cleanly; compose env refs map 1:1 onto deploy/.env.example
  (`$${HOSTNAME}` is the healthcheck's shell escape, not interpolation);
  Grafana dashboard JSON valid with 11 panels; pyproject parses (15
  deps, current description).
* Secret scan (Databricks PAT / AWS / GitHub / Slack / private-key /
  JWT patterns) across all 111 files: **zero hits**; no `.env`, filled
  `02-secrets.yaml`, caches, or DB artifacts present in the repo.
* Read-only workspace inventory re-verified (no-cost GETs): 11
  pay-per-token foundation endpoints (incl. the workflow LLM and RAG
  embedding model, both READY); `fraud-detection-serving` still absent;
  catalogs = workspace/samples/system. Unchanged from the fourth-session
  assessment; live integrations remain external/approval-gated (M2).
* Docker/K8s: NOT started/applied (per instruction); static validation
  only, as above.

## Trial-exit completion session (2026-12-06)

Final assignment: deployment readiness + workspace independence before
the Free Trial window closes. No source logic changed; all work was
backup, assessment, and documentation.

### P0 — Project protection (done FIRST)

* Verified existing archives: `fraud-platform-handoff-final-2026-12-06.zip`
  (111 entries, 194,155 B, CRC OK) and
  `fraud-platform-hardened-2026-12-06.zip` (111 entries, 189,847 B,
  CRC OK) — both preserved, untouched.
* Created independent backup
  `fraud-platform-final-backup-2026-12-06.zip`: 111 entries, 194,155 B,
  CRC OK, byte-identical to the live repo, existing archives not
  overwritten.
* Workspace asset inventory: the project folder + the archives are
  the ONLY user assets (no notebooks, no UC tables/models/endpoints
  created here — verified by directory listing + asset search + live
  API inventory). Volume
  `workspace.default.freetrailvolume/fraud-platform.zip` holds an
  older pre-C1-C6 snapshot (superseded by the new archives).

### P1 — Trial-expiry assessment (read-only)

* Workspace user: reddydilip1984@gmail.com. Exact trial expiry is
  NOT exposed by any accessible API — stated honestly; conservative
  deadline: download archives immediately.
* system.billing.usage (read-only): GENIE_FREE_USAGE 132.9 DBU,
  serverless ~0.97 DBU/day, real-time inference 0.14 DBU — free-tier
  SKUs, no pending paid charge pattern visible. No account/billing
  changes made.

### P3 — Deployment-prep completions

* `docs/DEPLOYMENT.md`: added "Generating secure secrets" section
  (token_urlsafe recipe, per-variable guidance, disjoint key sets).
* Compose re-verified: restart=unless-stopped on all long-running
  services (migrate restart:no by design), migrate gate, healthchecks,
  volumes, ports, stop_grace 30s via the x-app anchor. Dockerfile.py
  naming intentional + documented (rename left as approval-gated
  operator choice; tests/CI/compose assert the current name).

### P4/P5/P7 — New documentation (deliverables)

* `docs/DATABRICKS-LIVE-INTEGRATIONS.md` — approval-gated M2a-c/M3
  activation checklist, auth model, fail-safe offline behavior.
* `docs/RECOVERY.md` — workspace-independent recovery: archive
  download instructions (Genie CANNOT download to the user's machine —
  stated explicitly), Windows extraction, dependency classification
  table, bare-metal + Docker recovery paths, non-recoverable list.
* `docs/WINDOWS-RUNBOOK.md` — Windows/WSL2/Docker Desktop first-run
  runbook: prerequisites (incl. how to re-check available RAM — the
  earlier 13.83 GiB figure must not be assumed), exact startup and
  verification commands, logs/restart/backup/restore, explicit
  warning against `down -v`.
* README.md: docs index extended with the three new guides.

### P6 — Final validation (final state, isolated embedded PG 16.15)

* Alembic 0001+0002 clean · `ruff check src tests` exit 0 ·
  **215 passed, 1 skipped, 0 failed** (11.0s) — identical to the
  baseline; no regression.
* 16 YAML files parse · 3 new docs present · secret scan clean ·
  no `.env`/filled-secrets/caches in the workspace repo.
* Docker runtime validation: NOT EXECUTED (no daemon). Kubernetes
  cluster deployment: NOT EXECUTED (no cluster).

### P8 — Final archive

* `fraud-platform-deployment-ready-2026-12-06.zip` — deployment-ready
  package: 114 entries (111 prior + 3 new docs), CRC-verified,
  no credentials (REPLACE_ME placeholders only), all prior archives
  preserved.

## M2/M3 staged execution (2026-12-06, user-approved, cost-controlled)

Approval: staged M2/M3 with mandatory cost controls (no paid resources,
no provisioned throughput, no paid VS/serving endpoints, no token
spend, no destructive ops). Every operation's cost was reported before
execution.

* **Archives**: all 4 verified + preserved; no external export exists
  from this session — user download remains the only export path.
* **Workspace inspection (read-only)**: schema list = default +
  information_schema; ZERO Vector Search endpoints; 11 pay-per-token
  foundation endpoints (no custom); 0 Lakebase projects. The OLD
  workspace is NOT accessible from this session (external dependency).
* **M2a EXECUTED (no cost)**: created schema `workspace.fraud_detection`
  + managed volume `workspace.fraud_detection.artifacts` in the current
  Free Edition workspace (cost basis reported pre-creation: metastore
  metadata + empty managed storage, 0 bytes, no DBU). Volume verified
  empty/accessible. Policy docs + model artifact remain in the old
  workspace — operator must export/upload to
  `/Volumes/workspace/fraud_detection/artifacts/`.
* **M2b NOT EXECUTED (cost blocked)**: no Vector Search endpoint exists;
  creating one is usage-based pricing not confirmable within a free
  allowance — not provisioned, blocker documented.
* **M2c NOT EXECUTED (artifact + cost blocked)**: `fraud_random_forest`
  artifact unavailable (old workspace); custom serving endpoint is
  metered — not provisioned, blocker documented.
* **M3 EXECUTED (offline scope)**: `docs/DATABRICKS-LIVE-INTEGRATIONS.md`
  updated with actual FE state, new resource names (index target
  `workspace.fraud_detection.fraud_detectionrag`, FRAUD_RAG_INDEX_NAME
  override), and per-step blockers. Live config/test deferred until
  M2b/M2c unblock — no code changes required.
* **Validation**: targeted offline integration 46 passed; ruff exit 0;
  full regression **215 passed + 1 skipped** — baseline preserved exactly.
* **Actual cost exposure: zero.** No tokens consumed, no paid resources
  created, no billing changes.
* New archive `fraud-platform-m2-executed-2026-12-06.zip` (updated
  activation doc); all 4 prior archives untouched.

## Freeze — final consolidation (2026-12-06)

Implementation FROZEN at user direction. This session made NO changes
to source code, dependencies, fraud logic, thresholds, authentication,
Databricks resources, or database resources. Verification only:

* **Categorized test baseline (fresh /tmp copy; isolated embedded
  PostgreSQL 16.15 on loopback, disposable — Lakebase NOT required
  and NOT contacted; the production endpoint stays disabled)**:
  * Unit tests: 150 passed, 0 failed.
  * PG-dependent integration tests: 65 passed, 1 skipped — the
    auth-guarded live-RAG smoke (no workspace auth in the execution
    context, by design; the only Databricks-dependent test).
  * Full suite: 215 passed, 1 skipped, 0 failed (10.3s) — matches
    every prior baseline exactly. Ruff: exit 0.
  * Environment-only note (no repo change): installing
    langchain-databricks resolved langchain-core 0.3.86, which breaks
    the preinstalled langgraph 1.2.25 import (missing
    langchain_core.language_models._compat_bridge); the ephemeral
    test container was repaired with langchain-core 1.9.1. Local
    operators rebuilding deps should ensure langchain-core>=1.0 when
    langgraph is installed (ChatDatabricks imports cleanly under
    1.9.1).
* **Docker runtime validation: PENDING — operator action.** This
  serverless environment has no Docker daemon or WSL2, so only static
  compose verification was possible here. Exact Windows PowerShell
  commands for local runtime validation: docs/WINDOWS-RUNBOOK.md.
* **Freeze archive**: `fraud-platform-frozen-2026-12-06.zip` captures
  the repo at freeze (including this entry). All 5 prior archives
  preserved untouched.

## Visual demonstration — live monitor + console timeline (2026-12-06, user-authorized)

Authorized minimal implementation for the visual demonstration
(the freeze was lifted BY THE USER for this scope only; fraud logic,
 thresholds, auth, Databricks resources all untouched; no commit/push).

* **P1 — Live transaction monitor** (new):
  * `api/routers/monitor.py` — read-only `GET /v1/monitor/recent?limit=`
    (1..200, default 50): newest transactions LEFT JOIN their newest
    model_predictions row (subquery max(created_at) per transaction).
    Returns payload, status, risk band + prediction (label, probability,
    provider, model name/version, latency, features vector).
    Ingestion-key fail-closed auth (require_api_key), same contract as
    POST /v1/transactions. No writes, no side effects.
  * `dashboard/static/monitor.html` — live monitor at
    `/console/monitor.html` (served by the existing StaticFiles mount,
    zero routing changes): built-in PaySim CSV feed (8 sample rows,
    deterministic GUI- ids so replays surface as 200 duplicates) sent
    via fetch at a configurable tps; live stats (sent / 201 / 200 /
    errors / scored / TPS); table of CSV row · JSON · HTTP status ·
    status+risk band · provider (clear MOCK badge) · P(fraud) · label ·
    latency; row drawer shows the JSON payload, the model request
    (feature vector) and the model response. Mock inference is labeled
    MOCK everywhere (provider='mock', model mock-heuristic).
  * XSS-safe by construction: no innerHTML, createElement/textContent
    only; key held in memory; 1.5s polling.
  * `api/app.py` +2 lines (import + include_router). `docs/API.md`
    documents the route + page.
* **P2 — Console timeline** (additive display only, no graph
  restructuring): `dashboard/static/index.html` case detail now renders
  an Execution timeline derived purely from the already-returned
  audit trail (investigation.created / investigation.reported /
  investigation.decided) + report status line + active HITL interrupt
  marker when AWAITING_REVIEW. Evidence, sources, decisions, review
  status, history all remain as built (Phase 9).
* **Packaging fix (pre-existing gap found by the new wheel check)**:
  `pyproject.toml` gained [build-system] + [tool.setuptools.packages.find]
  + package-data for `fraud_platform.dashboard/static/*.html` — without
  it the wheel (and therefore the Docker image) shipped NO static HTML,
  so /console was missing in Docker too. Wheel re-verified: both pages
  now included.
* **Tests**: `tests/integration/test_monitor.py` (4 new: fail-closed
  auth, joined row with mock prediction, unscored→unavailable,
  newest-first + limit clamp).
* **Validation** (fresh /tmp copy, isolated embedded PostgreSQL 16.15
  on loopback — Lakebase never contacted):
  * Full suite: **219 passed + 1 skipped, 0 failed** (215 baseline + 4
    new; 11.8s). Ruff: exit 0. Alembic 0001→0002 clean on fresh DB.
  * Config: 16 YAML files parse (multi-doc K8s manifests included);
    compose 8 services (api/worker/beat/redis/postgres/prometheus/
    grafana/migrate), api 8000:8000; Grafana dashboard JSON parses.
    Docker daemon still unavailable here — runtime up remains operator
    action (docs/WINDOWS-RUNBOOK.md).
  * Wheel ships index.html + monitor.html + monitor.py.
  * Live TestClient smoke: monitor page 200 (no innerHTML usage),
    console 200 with timeline, /v1/monitor/recent 401 without key,
    ingest 201 + replay 200, scored row (mock, mock-heuristic, 15
    features, latency), full offline HITL chain with the Postgres
    checkpointer: ingest → INVESTIGATE/UNDER_REVIEW → LangGraph run
    (gracefully degraded offline: RAG retrieval error + LLM factory
    unavailable → guardrail ESCALATE, never CLEAR) → AWAITING_REVIEW →
    DECLINE decision 200 → COMPLETED + DECLINED + history row + all
    three timeline audit events.
  * Note: cross-process resume requires checkpoint_backend=postgres
    (compose default via deploy/.env.example); the in-memory default
    is for tests only.
* **Cost exposure: zero.** No Databricks endpoints, no LLM tokens, no
  provisioning; mock provider only.

## GKE deployment preparation (2026-12-06, user-authorized)

Three-phase task: file-backed secrets, a deploy/k8s/gke/ overlay for
the existing GKE cluster, and validation. No kubectl/docker/cluster
operations were executed; nothing outside the repo was touched; no
commit/push.

* **Phase 1 — code correction (file-backed DB URL)**:
  * `migrations/env.py` now resolves db_url via
    `fraud_platform.common.config.resolve_database_url()`:
    FRAUD_DATABASE_URL (direct, preferred) wins; FRAUD_DATABASE_URL_FILE
    (mounted secret file) is read only when the direct variable is
    absent; unreadable/empty files raise with the PATH only — the URL
    and credentials are never logged.
  * `src/fraud_platform/common/config.py` gained FILE_BACKED_SETTINGS
    (database_url, api_keys, reviewer_api_keys, metrics_api_keys —
    each with a FRAUD_*_FILE variant), read_secret_file() (strips,
    path-only errors), resolve_database_url(), and a model_validator
    that reads mounted files only when the direct env var is absent —
    the same precedence the K8s overlay relies on.
  * `tests/unit/test_secret_file_settings.py` (17 tests): direct
    preferred / file fallback / missing / unreadable (directory) /
    empty-file failures, no-leak assertions, Settings construction
    from all four *_FILE variables, and the REAL migrations/env.py
    loaded under a stubbed alembic context (offline mode — never
    connects) asserting the resolver is actually wired in.
* **Phase 2 — deploy/k8s/gke/ overlay (14 new files, none modify the
  base overlay, compose, or any cluster resource)**:
  00-namespace (istio-injection enabled; postgres/redis/migrate opt
  out per-pod), 01-serviceaccount (+ empty Role), 10-resourcequota
  (ResourceQuota + LimitRange sized incl. sidecars), 20-configmap
  (non-secret config; FRAUD_SCORING_PROVIDER=mock +
  FRAUD_ALLOW_MOCK_IN_PRODUCTION=true, explicitly labelled mock —
  NOT the trained Random Forest; serving mode not configured),
  30-postgres (headless Service + StatefulSet + 10Gi PVC,
  standard-rwo, POSTGRES_PASSWORD_FILE from the postgres-password
  Secret, non-root uid 999 + PGDATA subdir), 31-redis (PVC 1Gi +
  Deployment + Service, appendonly), 40/41/42 api+worker+beat (1
  replica each; beat Recreate singleton; all four application
  Secrets subPath-mounted at the ConfigMap *_FILE paths),
  50-migrate-job (wait-for-postgres init container, alembic upgrade
  head, no sidecar), 60-virtualservice (references ONLY the existing
  istio-system/istio-ingressgateway; host placeholder),
  70-networkpolicies (default-deny ingress + 4 allows: istio ingress,
  GMP scrape incl. gke.io/managed-by: gmp label, postgres 5432,
  redis 6379; egress left open with documented rationale),
  secrets.template.md (markdown ON PURPOSE so kubectl apply -f .
  can never apply placeholder secrets; exact kubectl create secret
  commands for the five Secrets), README.md (exact 7-step deployment
  sequence, placeholder replacement, smoke test, GMP PodMonitor
  guidance, rollback/rotation notes). Images are a single
  REPLACE_WITH_ARTIFACT_REGISTRY_IMAGE placeholder; no Secret values
  or placeholder secrets in any deployable manifest.
* **Phase 3 — validation (isolated embedded PostgreSQL 16.15,
  loopback; no cluster access)**:
  * Programmatic manifest validation: 22 YAML docs parsed; selectors
    subset of template labels; Service selectors matched exactly one
    workload; every ConfigMap FRAUD_* key maps to a Settings field or
    FILE_BACKED_SETTINGS entry; mountPath/subPath/secretName chains
    match the ConfigMap paths for all 4 app secrets; postgres
    POSTGRES_PASSWORD_FILE/USER/DB + standard-rwo verified; VS
    gateway/destination verified; NetworkPolicy set + ports verified;
    all replicas == 1; beat Recreate; alembic chain single-head
    (0001→0002); no `kind: Secret`/REPLACE_ME in any .yaml.
  * **Full suite: 236 passed + 1 skipped, 0 failed** (219 baseline +
    17 new) in 10.5s; ruff clean (src, tests, migrations).
  * End-to-end Phase-1 proof: `alembic upgrade head` on a FRESH
    database driven ONLY by FRAUD_DATABASE_URL_FILE (direct var unset)
    → 0001 + 0002 applied, 7 tables created.
  * LIMITS (honest): no kubectl/kubeval/cluster dry-run possible in
    this environment (no cluster access by directive AND no kubectl);
    Istio/GMP label selectors verified logically, not against a live
    cluster; runtime rollout is operator action per the README
    sequence.

## 2026-12-07 — Redis Read Scaling & HA (additive; session 33)

USER TASK: extend the existing GKE Redis (Celery broker/backend) with
read scaling + HA for the Kafka high-volume initiative, guardrails:
read-only audit first, preserve all existing resources, no paid infra,
no broker-read rerouting to replicas, N/A-not-fabricated metrics.

DELIVERED (all additive — 31-redis.yaml/PVC redis-data/Service redis and
all broker data UNTOUCHED):
* docs/REDIS-SCALING.md — audit findings (complete Redis-consumer
  inventory: broker/backend + LLEN/PING probes ONLY; no existing
  read-heavy paths), topology decision (primary–replica; Cluster
  rejected, Sentinel deferred w/ migration design §8, HPA rejected
  w/ rationale), workload-separation rules, cost estimate, staged
  50→100→250→500→1000 TPS load-test plan with green-gate criteria,
  test matrix (what is verified where), dashboard widget mapping
  (redis_exporter series + fraud_redis_replica_reachable; N/A until
  scraped), rollback.
* deploy/k8s/gke/redis-ha/ — 32-redis-replicas.yaml (StatefulSet
  fraud-platform-redis-replicas 2× ephemeral read-only replicas w/
  exporter sidecars, Services redis-replicas + headless; distinct
  labels so Service redis never routes to a replica) +
  33-redis-primary-exporter.yaml (primary metrics w/o touching the
  primary) + README.md (apply, scaling, manual-promotion failover
  runbook, rollback).
* App surface (default-inert): config.redis_read_urls
  (FRAUD_REDIS_READ_URLS, comma-separated, default empty),
  metrics.fraud_redis_replica_reachable{replica} probe (safe reads
  only, bounded host:port labels), wired via app.py /metrics; broker/
  backend NEVER rerouted. .env.example documented.
* tests/unit/test_redis_read_scaling.py (9 tests: parsing, gauge 1/0,
  absence-when-unset — no sample lines, import-error no-op, bounded
  labels).

VERIFIED THIS SESSION: 9/9 new tests; FULL REGRESSION 316 passed +
2 skipped, 14 failed = EXACTLY the known pre-existing Kafka integration
set (httpx 0.28.1 ASGITransport + bridge NotNull fixtures — in-flight
Kafka U6 work, untouched by this task); ruff clean on all touched
files; redis-ha YAML parses (9 documents across 2 files). Redis
behavioral/cluster tests (replication, failover, staged load) are
PREPARED in docs + runbook, runnable only where a cluster + redis
binaries exist (absent in this serverless env — verified).
LIMITS (honest): GKE cluster is operator-side; cost figures are
ballpark list-price classes, not quotes; no execution of stages 1–8
tests; exporter image (oliver006/redis_exporter:v1.66.0) should be
digest-pinned in CD like other images.

## 2026-12-08 — Redis HA continuation (additive; session 33, second round)

* deploy/k8s/gke/redis-ha/32-redis-replicas.yaml: readiness probe
  HARDENED with a staleness gate (fails readiness when
  master_link_status is not up — a replica lagging/disconnected from
  the primary stops taking traffic instead of serving stale reads).
* deploy/k8s/gke/redis-ha/33-redis-primary-exporter.yaml: added
  (metrics for the primary only — read routing stays inactive).
* deploy/k8s/gke/redis-ha/README.md: rewritten — failover procedure,
  backups/restore, honest durability claims.
* docs/REDIS-SCALING.md: §3.1 read-routing INACTIVE (default), §3.2
  selector-isolation structural proof, §3.3 distribution semantics;
  §6.1 repo-verified, §6.2 operator procedure T1–T8, §6.3 what is
  deliberately NOT claimed; §8 FULL Sentinel evaluation (manual vs
  automatic — delivered = MANUAL only; what Sentinel adds: 3 pods,
  quorum 2, down-after ~30s, parallel-syncs 1; required app changes:
  redis.sentinel.Sentinel master_for/slave_for + Celery
  redis-sentinel:// scheme + rolling restart; split-brain/fencing:
  min-slaves-to-write 1 + min-slaves-lag 10 with the trade-off
  documented; side-by-side migration with NO data movement; rollback
  = revert URLs + scale sentinels to 0, configuration-only; why
  deferred).

VERIFIED THIS SESSION: all REDIS-SCALING.md edits confirmed by re-read
(§8 verified by reading lines 288–360 — one editAsset call reported a
persistence error but the change WAS applied; do not re-apply).
LIMITS (honest): no cluster executed anywhere; Sentinel is an
evaluation + runbook, not delivered infrastructure; broker/backend
rerouting never happened.

## 2026-12-08 — Kafka Phase 2 (U6): architecture + event contracts (additive)

USER CORRECTION RECORDED: a portquiz.net TCP connect on 9092 does NOT
establish Kafka broker connectivity. The Phase 1 feasibility claim is
RETRACTED in docs/KAFKA-INTEGRATION.md §2. Kafka connectivity is NOT
VERIFIED and will not be marked verified until a real-broker test
completes ALL six steps: (1) Kafka protocol handshake (ApiVersions/
Metadata, not a socket connect), (2) TLS verification if applicable,
(3) SASL authentication if applicable, (4) topic metadata retrieval,
(5) test message production, (6) test message consumption. Operator
verification procedure anchors on a kafka_events audit row with
outcome=ingested — durable proof steps 1–6 completed.

DELIVERABLES (all additive in the Free Edition dev workspace;
FRAUD_KAFKA_ENABLED=false default; no broker provisioned, nothing
purchased, nothing deployed to the original workspace, no production
resource touched):
* docs/KAFKA-INTEGRATION.md — architecture, corrected feasibility §2,
  envelope contract v1, six topic contracts, partitioning, retention,
  retries/DLQ/idempotency, kafka_events PG audit, runtime config,
  honest test status, changelog.
* src/fraud_platform/kafka/ — events.py, topics.py, transport.py
  (lazy confluent-kafka + InMemoryTransport), producer.py (PaySim
cursor), consumer.py, audit.py, bridge.py (uuid5 event ids +
  watermark cursors), metrics.py, replay.py (dry-run default),
  runtime.py, __init__.py.
* Migration 0003: kafka_events table (event_id UNIQUE, topic/
  partition/offset, transaction_id, source_dataset, outcome
  ingested|duplicate|dlq, dlq_reason ≤64, attempts, timestamps).
* Six topic contracts: fraud.transactions.raw|validated,
  fraud.predictions.completed, fraud.investigations.triggered,
  fraud.decisions.completed, fraud.transactions.dlq — keyed by
  transaction_id, 6 partitions (DLQ 3), retentions 7d/3d/7d/14d/14d/
  30d, retry budget 3 (DLQ 0).
* Tests: unit test_kafka_events/producer/runtime/replay/transport;
  integration test_kafka_consumer/bridge/live (skip-guarded)/
  test_serving_audit.

VERIFIED (this session, evidence in repo):
* Full test suite re-run against embedded PostgreSQL 16.15: 330
  passed, 2 skipped (test_kafka_live — real broker not provisioned;
  test_rag live smoke — no workspace auth), 0 failed; ruff clean on
  tests/ + src/fraud_platform/kafka/.
* The 12 in-flight failures from the previous round RESOLVED:
  (a) sink fixture now uses a lifespan-aware sync transport
  (TestClient inner transport) because httpx 0.28.1 made
  ASGITransport async-only — the app's session_factory lives in the
  lifespan, so the TestClient is held open for the test;
  (b) kafka integration session_factory fixtures depend on clean_db
  and clean_db now also deletes scoped kafka_events rows (incl.
  NULL transaction_id rows from malformed-input fixtures) —
  per-test isolation makes DLQ/count assertions deterministic;
  (c) two consumer robustness fixes: shutdown flush catches ANY
  exception (bounded reason, was TransportError-only) and run()
  returns per-run stats (was cumulative across runs).
* Consumer reliability contract exercised end-to-end in-process:
  validate → dedupe → POST /v1/transactions (real app, real DB) →
  audit → commit; invalid/4xx → DLQ; transient 5xx → backoff →
  retry → success; audit failure leaves offset uncommitted;
  redelivery idempotent on transaction_id; replay dry-run default.

UNVERIFIED (no claim made, requires a real external broker):
* Kafka protocol connectivity in ANY form — steps 1–6 above, TLS,
  SASL, topic metadata/auto-creation, end-to-end produce/consume,
  producer/consumer behavior against real broker semantics
  (rebalances, partition assignment, cursor persistence vs a real
  offset store).
* Performance, ordering under real partitions, retention/replay
  against real broker retention.

PENDING (operator-side, blocked on broker availability):
* Run the §2 operator verification procedure and record outputs next
  to each of the six steps; only then update this entry to verified.
* Populate FRAUD_KAFKA_BOOTSTRAP_SERVERS (+ TLS/SASL) — it stays
  empty by default and must never hold an unverified endpoint.
* Topic creation (or authorization to auto-create) for the six
  fraud.* topics with the declared partition counts/retentions.

LIMITS (honest): TCP-egress-on-9092 ≠ Kafka connectivity and remains
so; the suite never needs a broker (InMemoryTransport); Free Edition
cannot host one; the embedded-PG recipe is a test-environment
reproducibility tool, not infrastructure.

## 2026-12-08 — Redis observability dashboard update package (additive)

USER TASK: update the EXISTING "Platform Reliability & Observability"
dashboard (ID 01f1f141b3f016788ef4fe6ee7497536, workspace 7474654746348484)
with a Redis observability section, delivered as an OPERATOR IMPORT PACKAGE
from the Free Edition dev repo. Boundaries honored: no live dashboard touched
from this session, no duplicate dashboard created, no GKE resources modified,
no paid resources, no fabricated values.

DELIVERED — deploy/dashboards/redis-observability/ (8 new files, all additive):
* widget-pack.json — declarative pack: telemetry contract (ts, series, role,
  target, label, value), 16 SQL datasets (redisobs_*), 12 sections with live
  AND N/A variants (primary availability, replica availability+count,
  replication lag, commands/sec, primary write-class throughput, memory+
  utilization, clients, cache hit ratio, evictions, command latency, Celery
  broker/queue depth PRIMARY-scoped, instance-detail drill-down table), plus
  permanent header + replica-read-distribution N/A note (not instrumented BY
  DESIGN — read routing inactive; probes are not read traffic).
* pack_lib.py — merge engine: additive (only redisobs_* datasets + one page
  redis_observability; asserts unrelated datasets/pages/variables/uiSettings
  preserved verbatim) and idempotent (re-merge = no-op; variant switch
  replaces cleanly); honest-N/A (unconfirmed sections render text widgets,
  never zeros).
* apply_pack.py — operator import: Lakeview GET by dashboard ID → timestamped
  backup (serialized JSON + etag) → merge → PATCH under etag → re-GET verify;
  --dry-run preview and --restore rollback. Stdlib only.
* validate_pack.py — offline validation V1–V11 (structure, placeholder hygiene,
  section/dataset/wiring integrity incl. every encoding fieldName ←→ query
  field match, GRID_V1 bounds, no-overlap in both variants, synthetic-merge
  preservation, double-merge idempotency, shipped-example all-N/A default,
  all-live build completeness, verify.sql ↔ contract coverage).
* bindings.example.json — every section ships 'na'; telemetry_view bound by the
  operator only after verify.sql confirms series presence.
* verify.sql + telemetry-view-template.sql — series-presence checklist and the
  operator-side redis_telemetry view contract over the GMP export.
* README.md — full widget→telemetry trace (exporter 33/32 manifests → GMP
  scrape → sync → view → dataset → widget), import/rollback procedure, and the
  explicit missing-instrumentation list.

TELEMETRY-PATH DEFECTS FOUND & DOCUMENTED (not fixed in manifests — task
forbids modifying GKE resources this round; exact additive fixes shipped in
the README as operator-applied YAML):
1. NO PodMonitoring/ScrapeConfig exists for the exporters — GMP managed
   collection does NOT honor prometheus.io/scrape pod annotations (the
   33-redis-primary-exporter.yaml comment claiming "annotations + GMP
   allow-list suffice" is WRONG for GMP; flagged for operator-approved fix).
2. 70-networkpolicies.yaml allow-gmp-metrics-ingress selects only
   component=api on port 8000 — exporter pods (redis-metrics, redis-replica)
   on 9121 would be BLOCKED by default-deny even with a PodMonitoring.
3. GMP → Databricks sync is not implemented anywhere in the repo; the
   redis_telemetry view contract + template are the required operator piece.
4. Replica read distribution: not instrumented by design (documented, N/A).

VERIFIED THIS SESSION: validate_pack.py → 547 checks, ALL PASSED (in-session
run); syntax/JSON compile checks on all 3 scripts + 2 JSON files; apply_pack
--help CLI works; pack_lib builds 16 live datasets / 19 widgets with zero
unresolved placeholders when bound. A Lakeview live-save smoke test (scratch
table + scratch .lvdash.json in dev) was BLOCKED by Auto Mode as a stray
dashboard file — not retried; the operator's --dry-run + apply performs the
same Lakeview save-side validation. Scratch UC table created for that test
was DROPPED (schema verified empty of tables; artifacts volume untouched).

STATUS (explicit): package IMPLEMENTED + offline-validated; import is
PACKAGE-READY as operator actions; NOTHING is operator-verified — the
dashboard is updated only after apply_pack.py runs in workspace
7474654746348484 and the page is verified there. No repo code, manifests,
secrets, or cluster resources were modified (new files only + this entry +
pointers in docs/DASHBOARD-REDESIGN-AUDIT.md and docs/REDIS-SCALING.md).

## 2026-12-08 — PostgreSQL audit test isolation: Lakebase env-leak
hypothesis PROVEN and fixed (2-line pin; no skips, no autouse)

USER TASK: targeted audit-test isolation + pool-injection refactor, with
the Lakebase connection issue treated as a HYPOTHESIS to prove via call
stack before any code change.

PREMISE CHECK (honest): the named artifacts do NOT exist in this repo —
no `_get_pool()` anywhere, no test_api_security.py /
test_investigation_integration.py / test_audit_persistence.py. The real
code was traced instead: kafka/audit.py EventAudit (session_factory, sleep,
max_attempts, backoff all injectable), scoring/store.py (caller session),
common/db.py build_engine (url | lakebase; called ONLY from api/app.py:30
lifespan and worker/celery_entry.py:43), db_auth_mode default "url"
(config.py:81), env_prefix FRAUD_ (config.py:69).

HYPOTHESIS PROVEN (dynamic, zero real network): sentinel stub on
databricks.sdk.WorkspaceClient. Pre-fix, with leaked env
FRAUD_DB_AUTH_MODE=lakebase + FRAUD_DB_USER set, the ACTUAL
tests/unit/test_auth.py `_app()` path (TestClient lifespan) reached
_lakebase_engine and constructed WorkspaceClient — stack: lifespan →
app.py:30 build_engine → db.py:27 _lakebase_engine → db.py:46. Clean env:
sentinel NOT invoked, /health=200. Root cause: the only two test Settings
constructions on the engine path (test_auth._app() and the conftest.py app
fixture) did NOT pin db_auth_mode, so a leaked shell/CI env var (or .env
file; none exists in repo) could flip UNIT tests onto the Lakebase engine
(OAuth minting + psycopg.connect → real network, potential hang/timeout).

FIX (minimal, evidence-driven): db_auth_mode="url" pinned in
tests/unit/test_auth.py (line 33, _app helper) and tests/conftest.py
(line 109, app fixture) with explanatory comments. No autouse fixture, no
skips, no assertion changes; EventAudit/store injection and the existing
integration markers were already correct and untouched.

POST-FIX PROOF: leak env STILL set → sentinel_invoked=False, /health=200
(unit test now ignores a leaked FRAUD_DB_AUTH_MODE).

VALIDATION (fresh /tmp copies, embedded PG 16.15, constraints-pinned env,
pip check clean every run):
* Collection: 332 tests collected, 0 errors (1.63s).
* Targeted audit tests (test_auth, test_kafka_events, test_investigation
  unit; test_kafka_consumer, test_serving_audit, test_investigation
  integration): 71 passed, 0 failed, 0 skipped, 0 unexecuted (3.33s).
* FULL REGRESSION: 330 passed + 2 skipped (the known env-gated by-design
  skips: live-broker + RAG-auth) + 0 failed, 0 unexecuted of 332 (13.52s).
  Baseline 330+2 preserved exactly — the run COMPLETED (no timeout).
* ruff: `src tests` and the two edited files — exit 0, all checks passed.
  Bare `ruff check .` = 38 invalid-syntax in deploy/Dockerfile.py (PRE-
  EXISTING naming quirk; rename needs approval) + 1 B007 (unused loop var)
  in the dashboard pack's pack_lib.py:143 — fixed (i → _i), folder now
  ruff-clean, pack re-validated 547/547 checks passed.
  NOTE: earlier reports of "ruff exit 0" must have been scoped runs — a
  bare `ruff check .` has never passed while Dockerfile.py carries a .py
  name.

GOTCHAS (recorded): (a) `pkill -f postgresql-16.15.0` KILLED the test
shell itself — the pattern matches the script's own command line; use
`pkill -f 'bin/[p]ostgres'` (bracket trick) or a non-literal path;
(b) when a pip-install+pytest call is guarded by `set -e` and a trailing
ruff step fails, the PG stop line never runs — order cleanup BEFORE
lint steps in combined scripts.

STATUS: implemented + tested (dev repo). Unexecuted by design: real
Lakebase connectivity (any mode) — the leak path itself is now provably
unreachable from unit tests; lakebase mode remains a production deploy
option exercised only by operator-side runs. No engine/migration/schema
changes; no new dependencies; no Databricks/GKE resources touched.

## Phase U1–U5 + Phase E — Databricks pipeline upgrade pack (audit §7) ✅ AUTHORED (2026-12-08)

Implements the dev-side deliverables of `docs/MLOPS-UPGRADE-AUDIT.md`
§7.2 items 1–5 + the telemetry-sync gap (all new files; operator imports
them into the PROD workspace 7474654746348484 — nothing was deployed from
dev; no pipeline/training/retrieval was run; no metrics, DQ rows, or
retrieval scores exist because none were executed).

**Files (10, all NEW)**: `deploy/databricks/pipeline1/dq_pack.sql` (U1:
run registry + quarantine + watermark tables in a NEW `dq` schema;
Bronze→Silver→Gold reconciliation + health-report views, thresholds in
one CTE; rollback = DROP SCHEMA dq CASCADE), `pipeline1/ingestion_incremental.py`
(U2: Auto Loader file tracking + checkpoint recovery, batch
`trigger(availableNow=True)` vs stream, bounded microbatches,
dropDuplicates key protection, rescuedData schema-drift capture),
`pipeline2/training_gates.py` (U3: MLflow metadata standard incl.
feature-schema + code version; bounded 3×2 grid search, stratified CV;
fraud-weighted gates precision/recall/F1/PR-AUC/ROC-AUC/FPR/FNR in ONE
GATES dict; FAILED gate blocks registration; endpoint NEVER auto-updated;
in-notebook rollback runbook), `pipeline2/drift_queries.sql` (U3: score/
feature/latency drift over `model_predictions` — operational
fraud-platform PG, schema verified from migrations 0002+0004; label-gated
outcome drift separate), `pipeline3/rag_operations.py` (U4: content-hash
versioned doc registry in NEW `ragops` schema, bounded incremental scan,
index sync-mode confirmation REQUIRED before propagation, read-only index
health check, ungraded question set), `orchestration/databricks.yml` (U5:
DAB fragment — one job P1→DQ-gate→P2 with task depends_on, gate fails
job on any FAIL row; P3 independent; retries, notifications,
max_concurrent_runs 1), `telemetry/gcp_monitoring_to_uc.py` (Phase E:
Cloud Monitoring → dashboard-contract rows ts/series/role/target/label/
value; MERGE dedup; asserts ZERO points ≠ success; CANNOT run from dev —
FE serverless egress allowlist), docs/DATA-QUALITY.md, MODEL-LIFECYCLE.md,
RAG-OPERATIONS.md (status/import/rollback procedures, TODO-PROD markers
for every [UNVERIFIED-PROD] value).

**VALIDATION (verified evidence, fresh /tmp copies)**: all 5 .py
artifacts compile from REAL contents (5049/6626/7205/6608/3579 chars);
orchestration YAML parses + structure asserted (P1→gate→P2 chain, P3
independent; 47 docs across deploy/); ruff on deploy/databricks/ +
deploy/db/ EXIT 0 after fixes (scoped `# ruff: noqa: E402, F821` headers
on the 4 notebook-source files — dbutils/spark are notebook builtins);
ruff src+tests EXIT 0; FULL REGRESSION 330 passed + 2 skipped + 0 failed
(13.85s) — baseline preserved exactly.

**Defects caught & fixed during validation (evidence-driven)**:
(1) my first compile check passed file PATHS as code — invalid check,
caught and redone reading real contents; (2) `{run}`/`{bronze}`/`{tbl}`
placeholders inside f-strings in ingestion_incremental.py would NameError
at runtime (ruff F821 exposed) — replaced with direct {RUN_ID}/{BRONZE}
interpolation, .replace chains removed, regex guard added (no f-string/
.replace pattern remains); (3) unused `json`/`timedelta` imports removed;
(4) a duplicated sa_json block in the telemetry notebook (edit race)
removed — exactly one assignment verified.

STATUS: authored + offline-validated (dev repo). NOT DEPLOYED — every
artifact carries an explicit NOT-DEPLOYED header + operator import +
rollback procedure; TODO-PROD placeholders mark all [UNVERIFIED-PROD]
values (bronze/silver table names, job cluster, sync mode, GCP project).
Blocked items unchanged: prod workspace unreachable (audit §0, 2026-12-07);
FIX-1, broker verification, GKE applies, DAB deploy = operator procedures.
No src/tests changes; no engine/migration/schema changes; no new
dependencies; no Databricks/GKE resources touched.

## 2026-12-08 (final session): Tasks 1-3, 5, 6 complete; Task 4 dashboards authored+validated; final regression + DEVELOPMENT_COMPLETION_REPORT.md

- T1 Kafka: fresh unit+integration run 79 passed + 1 skipped (live-broker env-gated), 1.97s; 12 metric contracts in kafka/metrics.py. Kafka dashboard datasets (redisobs_kafka_topic_outcomes / topic_offsets / dlq_trend) + kafka_events_audit section (4 live widgets) appended to deploy/dashboards/redis-observability/widget-pack.json; pack_lib/validate_pack/apply_pack/bindings.example extended to dual placeholders ({{VIEW}} + {{KAFKA_EVENTS_TABLE}}); validator 739 checks PASS (baseline 547).
- T2 Redis package: README telemetry links 1/2 → DELIVERED IN-REPO (34-PodMonitoring /metrics 60s, selector In [redis-metrics, redis-replica]; 35-NetworkPolicy TCP 9121 gmp namespaces); item 3 → AUTHORED, OPERATOR-DEPLOYED (gcp_monitoring_to_uc.py, TODO-PROD auth); item 4 replica read distribution remains N/A (no app read traffic instrumented).
- T3 Grafana/Prometheus: prometheus.yml rule_files + redis-exporters job (DOWN until operator adds container; PG exporter N/A; Kafka broker scrape N/A per KAFKA-INTEGRATION.md §9); alerts.yml NEW (10 SLI alerts, absent-series-inactive contract); fraud-platform-alerts.yaml NEW (6 Grafana-managed rules, offline-validated only — operator runtime verify required); datasource uid: prometheus; dashboard JSON 11→14 panels (Redis targets N/A, Kafka outcome stat, Kafka staleness); docs/AGENT-METRICS-COLLECTION.md NEW (GMP leg + Databricks pull leg, auth/network limits, explicit NOT-collected list).
- T4 Dashboards: deploy/dashboards/lakeview/dashboard-definitions.json NEW — 4 dashboards (Executive Overview violet / Ingestion Command Center graphite / Agentic AI teal / Platform Reliability blue), 29 datasets, 30 widgets, honest N/A widgets (Prometheus, Redis, LangGraph); columns verified from migrations 0001-0003; ALL 29 dataset queries executed OK on embedded PG (alembic 0001→0004 + TX-DASH rows). Live .lvdash.json save is BLOCKED by Lakeview save-time warehouse validation (operational PG tables not in UC) — operator binds PG mirror then materializes from definitions. Four empty placeholder .lvdash.json files left in deploy/dashboards/lakeview/ (delete blocked by guardrails) — remove via UI.
- T5: serving-audit+scoring 38 passed; 0004 prod variant upgrade/downgrade bodies regex-identical to dev; alembic dev head→base downgrade roundtrip verified live this session.
- T6 fixes: training_gates.py out-of-sample gates (cross_val_predict); gcp_monitoring_to_uc.py typed values (double/int64) + seconds+nanos; both compile-verified on fresh copies.
- Final regression (fresh env): 235 passed / 97 skipped (env gates: no live Redis/broker/HTTP) / 0 failed, exit=0; ruff src+tests clean; pack validator 739 checks PASS.
- docs/DEVELOPMENT_COMPLETION_REPORT.md CREATED: full per-item classification (IMPLEMENTED AND TESTED / STATICALLY VALIDATED / EXTERNAL INTEGRATION UNVERIFIED / NOT IMPLEMENTED / BLOCKED / PRODUCTION HANDOVER REQUIRED), defects fixed, operator actions.
- Known issue: 3 empty stray files at home root from earlier createAsset mishap (alerts.yml, grafana fraud-platform-alerts.yaml, AGENT-METRICS-COLLECTION.md) — deletions blocked (API 404 / guardrails); manual UI removal required. Repo copies are the authoritative filled versions.
- No prod changes; no broker provisioning; no restarts; no paid resources; CI/CD untouched.

## 2026-12-08 (final integration session): 10-workstream completion — real dev executions, 7 defects found+fixed, 11 acceptance docs

Final integration assignment executed end-to-end in the dev workspace
(dev UC catalog `workspace`; NEW schemas `fraud_platform_dev` +
`fraud_platform_dev_dq` + `fraud_platform_dev_ragops` + volume `testdata`;
pre-existing `workspace.fraud_detection` untouched):

- **WS6 Lakeview MATERIALIZED (was blocked)**: 6 controlled UC sample tables
  (TX-DASH rows) + 4 real .lvdash.json dashboards (4/29/30) with fully-qualified
  bound SQL; 29/29 dataset queries executed OK; replaced the 4 empty placeholders.
- **WS7 Pipeline-1 real run**: Auto Loader controlled ingest — dedup (7 distinct
  keys from 8 rows), restart recovery (+0), schema-evolution retry (NEW_FIELDS
  → attempt 2 OK, `new_flag` native column), idempotency (+0); dq runs/watermarks
  MERGE verified.
- **WS8 Pipeline-2 gates**: PASS case (all 5 gates, roc_auc .964) registered
  `workspace.fraud_platform_dev.fraud_rf_dev_acceptance` v1 + `champion` alias;
  FAIL case (shuffled labels, roc_auc .505) registered NOTHING (fail-closed).
- **WS9 Pipeline-3 registry**: scans 0/0/0 when stable, version bump v2 on
  change, soft-delete preserved, oversized flag verified.
- **WS10 bundle validate**: CLI run found invalid task `retries:` field +
  sequence-form sql parameters → fixed to `max_retries` (verified against
  /api/2.2/jobs/create schema) + map-form note; final validate CLEAN (only the
  by-design fragment bundle-name error).
- **WS5 alert harness**: 10/10 alerts.yml expressions validated offline
  (fire/healthy/missing-series frames); runtime = handover.
- **WS1/2/3/4**: Kafka runbook (no broker possible in FE), Redis read routing
  documented-INACTIVE by design + manifests ready, exporters + GMP handovers.
- **7 defects found & fixed with re-execution evidence**: (1) ag_duration
  epoch-extract → unix_timestamp diff; (2) ingestion toTable/trigger order;
  (3) ingestion NEW_FIELDS retry; (4) ingestion markdown overstatement;
  (5) training_gates model signature (UC registration requirement);
  (6) rag_operations changed/deleted persistence; (7) orchestration retries
  field + parameters shape.
- **Final regression**: pytest 235 passed / 97 skipped / 0 failed (exact
  baseline; ran from /tmp copy — /Workspace mount rejects __pycache__ writes,
  errno 95, so in-place pytest/compileall fail with OSError); ruff src+tests
  clean (bare `ruff check .` = 38 pre-existing Dockerfile.py invalid-syntax,
  rename still APPROVAL REQUIRED); AST parse clean otherwise; pack validator
  739/739 PASS.
- **11 docs created**: FINAL_INTEGRATION_ACCEPTANCE_REPORT.md + 10 per-workstream
  status/acceptance docs (Kafka, Redis, exporters, GMP, Grafana alerts,
  Lakeview, Pipeline1/2/3, orchestration) with commands/verification/rollback/
  authorization; DEVELOPMENT_COMPLETION_REPORT.md addendum appended.
- Still true: no prod contact; no broker/paid infra; no CI/CD; controlled data
  only; PRODUCTION HANDOVER REQUIRED for everything living only in prod.


---

## 2026-12-08 — Repository consolidation (integration/dec-2026-transfer)

- Consolidation commit on the integration branch: `fraud-platform/` confirmed
  as the CANONICAL platform; the root `fraud_agent` Databricks App is RETAINED
  as the deployed agentic front-end (own docs/tests/CI; own pinned runtime
  `langgraph==1.0.10` + `langgraph-prebuilt==1.0.8`; platform lock stays
  `langgraph==1.2.25` per the >=1.1,<2 interrupt-safety invariant — pins are
  deliberately NOT unified).
- New authoritative root README.md (repository map, both components, config
  separation, split CI, manual-gated deploy, pending decisions).
- Scope banners added to the six agent docs; canonical banner added to the
  platform README; stale test-count line corrected to the verified branch
  state; the one broken doc link (DATABRICKS-LIVE-INTEGRATIONS — doc pending
  import approval) de-linked.
- New regression suite `tests/unit/test_repo_integration.py`: canonical file
  presence, Lakeview JSON validity, retained agent files, repo-wide doc link
  integrity, placeholder-only env templates.
- Untouched: agent code, both lockfiles, protected k8s files (Stage A edits
  remain uncommitted and separate), migrations, production resources.


---

## 2026-12-08 — Conflict resolutions C3–C6 + Stage A repair (integration branch)

- **C3 RESOLVED — renamed**: `deploy/Dockerfile.py` → `deploy/Dockerfile`
  (git mv). Updated references: root fraud-platform-ci.yml, inner
  ci.yml/deploy.yml comments, docker-compose.yml, docs/DEPLOYMENT.md,
  requirements-prod.txt header, test_deploy.py, test_repo_integration.py.
  Historical mentions in IMPLEMENTATION_TRACKER.md and
  docs/FINAL_INTEGRATION_ACCEPTANCE_REPORT.md deliberately left as records.
- **C4 RESOLVED — imported**: docs/DASHBOARD-REDESIGN-AUDIT.md (15,159 B)
  and docs/DATABRICKS-LIVE-INTEGRATIONS.md (4,584 B) imported verbatim from
  the verified transfer package (secret-pattern scan clean); platform README
  DATABRICKS-LIVE-INTEGRATIONS link restored.
- **C5 RESOLVED — validated + documented**: orchestration fragment, Grafana
  alert rules + dashboard, Prometheus alert rules parse-validated (new
  tests); Lakeview dev-catalog binding (workspace.fraud_platform_dev.*)
  pinned by test as the deliberate deferred state — rebinding to
  fraud_detection stays an operator action; production dashboard
  identities untouched.
- **C6 RESOLVED — layout installed**: 0004_prod variant installed at
  migrations/versions/0004_serving_audit_lifecycle_prod.py (single-head
  chain 0001 → 0002 → 0004_prod; verified revision ids); deploy/db copy
  retained byte-identical (test-enforced); README-PROD-MIGRATION.md updated
  with installed-layout note. NO MIGRATION EXECUTED.
- New regression suite: tests/unit/test_conflict_resolutions.py (6 tests).


---

## 2026-12-08 — CI fix: kafka_events migration + serving-audit lifecycle import (integration branch)

- **Root cause 1 (kafka UndefinedTable)**: the consumer-side `kafka_events`
  audit table lived only in dev migration 0003, which was never imported; the
  repo chain ended at 0004_prod so `alembic upgrade head` (tests/conftest.py
  session fixture) never created it. Fixed by installing the dev 0003 body
  verbatim as `migrations/versions/0005_kafka_events.py`
  (revision `0005_kafka_events`, down_revision `0004_prod`): single-head
  chain 0001 -> 0002 -> 0004_prod -> 0005_kafka_events. NO MIGRATION
  EXECUTED anywhere; deploy/db handover copy of 0004 untouched (test-enforced).
- **Root cause 2 (serving-audit lifecycle)**: the repo kept pre-lifecycle
  versions of 10 src files while the consumer+audit tests had been imported.
  Imported the verified dev superset verbatim: api/app.py (monitor router +
  /metrics auth + redis read URLs), api/auth.py (require_reviewer_key),
  api/routers/reviews.py (reviewer-key auth), api/routers/monitor.py (NEW,
  GET /v1/monitor/recent), decision/service.py (finalize lifecycle),
  investigation/service.py (checkpoint cleanup after final decision),
  models/entities.py (ModelPrediction audit fields + request_id index,
  Decision previous/new status), scoring store.py + __init__.py
  (save_pending_score/finalize_prediction/finalize_failed_score),
  worker/tasks.py (RFC4122 nil UUID). interview/graph.py intentionally NOT
  applied (dev version is a langchain_databricks regression vs the repo's
  deliberate databricks-langchain pin). migrations/env.py: resolve db_url via
  resolve_database_url() (identical when FRAUD_DATABASE_URL set; adds the
  FRAUD_DATABASE_URL_FILE secret-file fallback).
- **Tests aligned with implementation** (all imported from the verified dev
  tree): conftest.py (kafka_events cleanup + reviewer key fixture),
  test_metrics.py (TestMetricsAuth, TestWorkerGauges), test_resilience.py
  (TestCheckpointCleanupAfterDecision), test_reviews.py (reviewer-key
  identity-spoof protections), test_auth.py (reviewer role),
  test_investigation.py (langgraph>=1.0 interrupt semantics),
  test_worker.py (TestUuidNil), NEW test_monitor.py, NEW
  test_secret_file_settings.py. unit/test_deploy.py deliberately kept at the
  repo (rename-aware) version — the dev copy tests hardening not present in
  the repo's deploy files.
- **Regression coverage updated**: test_conflict_resolutions.py C6 test now
  asserts the 4-revision single-head chain including 0005_kafka_events and
  that the migration creates kafka_events; README chain text +
  README-PROD-MIGRATION.md layout note updated.
- **Validation (CI parity, branch `integration/dec-2026-transfer`)**:
  `pytest tests -q` against local embedded PostgreSQL 18.6 (unix-socket, user
  fraud / db fraud_platform, `alembic upgrade head` from conftest):
  334 passed, 4 skipped (kafka-live needs a real broker; RAG needs workspace
  auth; 2 repo-root-walk tests skip outside a full checkout). CI ran 25
  failures before the fix. `ruff check --no-cache src tests`: clean.
  `alembic heads`: 0005_kafka_events (single head). Note: local PG is 18.6,
  CI service is 16 — CI rerun remains the authoritative PG-16 check.
- **Untouched**: production databases (no migration executed), deploy/k8s
  protected manifests, .github workflows, fraud_agent app, DAB fragments,
  lockfiles; main not modified; PR #1 not merged.


---

## 2026-12-10 — Kafka real-broker path, alembic logging fix, consumer verification

- **Verified (not redone)**: the consumer test state "4 passed / 10 failed,
  httpx AssertionError" from the operator brief was already fixed by cb339fa
  (TestClient/httpx2 bridge, merged via PR #1). Consumer + bridge + unit
  suites re-run green on main b8505ef against an isolated embedded
  PostgreSQL test database (`fraud_platform_kafka_test`).
- **Fixed real defect — alembic silenced the app logger**
  (`migrations/env.py`): `fileConfig()` defaulted to
  `disable_existing_loggers=True`, permanently disabling the
  `fraud_platform` logger in any process that ran migrations (reproduced:
  bridge-test-then-runtime-test ordering failed `test_disabled_log_is_clean`
  with empty capture; also latent in migrate Jobs). One-line fix +
  comment; suite went 338→338 green on the ordering case that previously
  failed.
- **Phase 4 real-broker path completed (prepared, honestly not executed
  against a broker here)**:
  - pyproject: new optional `kafka` extra (`confluent-kafka>=2.16`) — the
    transport error message referenced `'.[kafka]'` but the extra never
    existed; dev extra gains the client so CI runs the new tests.
  - `requirements-dev.txt` regenerated per the documented dry-run delta
    process: previous 10 pins + `confluent-kafka==2.16.2` (no other
    changes; prod lock untouched — see DEPENDENCY_AUDIT.md note 5 for
    documented 22-package upstream drift, deliberately not relocked).
  - `transport.py`: `flush(timeout_seconds=None)` optional override
    (fixes latent TypeError in the live roundtrip test, which called
    `flush(timeout=10)`; backwards compatible).
  - NEW unit tests `TestConfluentClientConstruction` (6): config merge,
    eager librdkafka SASL/SSL validation, manual-commit contract
    (`enable.auto.commit=False`), publish-buffers + flush-times-out-loudly
    (never silently drop, against the real client), idempotent close.
  - `test_publish_without_client_raises_transport_error` made
    environment-independent (monkeypatched sys.modules) — it previously
    assumed confluent-kafka was absent and would fail in CI once added.
  - `tests/integration/test_kafka_live.py` rewritten: 5 broker-gated
    tests (roundtrip with unique groups; same-key→same-partition;
    uncommitted-redelivered/committed-not; consumer ingest+retry+DLQ
    with exact counters — DLQ path commits after audit per consumer.py;
    replay fresh-identity). Self-skip without
    `FRAUD_KAFKA_TEST_BOOTSTRAP` + client.
  - NEW `deploy/docker-compose.kafka.yml`: apache/kafka 3.9.0 KRaft
    single-node (localhost:29092 host / kafka:9092 compose), healthcheck,
    dev-only override; NO cloud broker deployed (EKS t3.small
    insufficient; MSK blocked by SCP p-367dpt1b).
  - NEW `docs/KAFKA-LIVE-VALIDATION.md` (status matrix + runbook +
    approval-gated deployment options) and `docs/DEPENDENCY_AUDIT.md`
    (full declared/installed matrix + findings).
- **Validation (main b8505ef + this change-set)**: `pytest tests -q`
  against isolated embedded PostgreSQL: **344 passed, 6 skipped**
  (5 kafka-live broker skips + 1 repo-root-walk skip) in 13.1s;
  `ruff check src tests`: clean (1 B007 found and fixed).
- **Untouched**: consumer/producer/audit/replay runtime logic, fraud API,
  migrations 0001-0005 chain, prod lockfile, k8s manifests, CI
  workflows, agent app, production databases.

## 2026-12-10 — U6 MLOps retraining trigger (REBUILD — original U6 commits cc9a800/3db3637 destroyed by environment wipes, never pushed; rebuilt from the preserved design spec on kafka/real-broker-path @ be08cf8 in the fraud-u6-rebuild clone — see U6-RECOVERY-INVENTORY.md)

- **Scope**: repository-level only. UNCOMMITTED changes for review —
  nothing deployed, scheduled, run in Databricks, or pushed; no model
  registered or promoted; no migrations (records reuse the existing
  append-only `audit_events` table).
- **NEW `src/fraud_platform/mlops/retraining.py`** (501 lines) —
  `RetrainingTrigger`: mode-aware (scheduled / data-quality /
  manual — each recorded distinctly per run); dataset validation
  BEFORE training, fail-closed, for EVERY mode (manual can never
  bypass validation or gates); the five thresholds are PARSED from
  the authoritative `deploy/databricks/pipeline2/training_gates.py`
  `GATES` dict (never redefined; missing/unparsable/incomplete source
  → `GatesUnavailableError`, the trigger refuses to run at all);
  registration called ONLY when all five gates pass; NO promotion API
  (champion alias + endpoint updates stay manual operator steps);
  file-based single-flight TTL lock (atomic O_EXCL acquire, stale
  takeover after TTL with takeover provenance recorded, malformed
  locks never stolen, ownership-guarded release so a run can never
  release another run's lock, explicit release on success AND
  failure); full `RetrainingRecord` per attempt (run_id, trigger,
  timestamps, metrics, gate evaluations, validation outcome,
  model_version, mlflow_run_id, failure reason + error class — no
  secrets) with `to_dict()` and an injectable record sink.
- **`src/fraud_platform/common/config.py`** — additive settings only:
  retraining_default_mode / lock TTL / lock path / min rows / max
  null rate / gates path (FRAUD_-prefixed, no defaults weakened).
- **Tests (NEW)**: `tests/unit/test_retraining.py` — 28 test
  functions / 32 pytest items incl. authoritative GATES pinned to the
  documented table (0.60/0.60/0.60/0.70/0.80 parsed from the real
  source), fail-closed on missing/unparsable/incomplete GATES, each of
  the five thresholds at its boundary, manual override cannot bypass
  validation or gates, registration blocked on any gate fail +
  allowed on all-pass, lock acquire/contention/TTL-takeover/malformed/
  release-after-success-and-failure/ownership, training/evaluation/
  registration failure reporting, metadata round-trip, no-promotion
  API scan, invalid trigger mode rejected.
  `tests/integration/test_retraining.py` — 7 tests against real
  PostgreSQL (migrations to head): end-to-end records persisted to
  audit_events (completed / gates_failed / declined / rejected /
  lock_contention / training_failed), full metadata in the audit
  details JSONB, lock released after failure; training/registration
  are injected callables — no MLflow, no Databricks, no actual model
  registration.
- **NEW `deploy/databricks/pipeline2/retraining_trigger.py`** —
  dbutils wrapper notebook (widgets: mode/git_sha/gold_table/
  gates_path; dataset summary computed from gold, fail-closed UNKNOWN
  health; delegates training/registration to the existing training_gates
  notebook; register_fn VERIFIES the version created during the run;
  post-run defense-in-depth consistency check that a gates-failed run
  registered NOTHING; manual promotion steps documented as
  deliberately manual). AUTHORED, NOT DEPLOYED/NOT RUN.
- **`deploy/databricks/orchestration/databricks.yml`** — added job
  `pipeline2_retraining_trigger` (max_concurrent_runs: 1; paused
  weekly QUARTZ placeholder 0 0 3 ? * MON Australia/Sydney; mode
  parameter so scheduled + manual share one job; max_retries: 0 —
  failed gates must not retry blind). pyyaml-validated; existing
  pipeline1_to_2_chain + pipeline3_rag_ops intact. FRAGMENT ONLY —
  NOT DEPLOYED.
- **`docs/MODEL-LIFECYCLE.md`** — appended U6 section (trigger modes,
  single-flight, records; implemented vs unit/integration/full-suite
  tested vs configured-locally vs NOT deployed/scheduled; promotion
  stays manual).
- **Validation (all executed 2026-12-10 against isolated embedded
  PostgreSQL 18.6 — migrations to head; kafka-branch clean-tree baseline
  348 passed / 6 skipped + the 39 new U6 tests = exact match, no
  regressions)**:
  - `python -m pytest tests/unit/test_retraining.py -q`:
    **32 passed** in 0.73s
  - `python -m pytest tests/integration/test_retraining.py -q`
    (FRAUD_DATABASE_URL=embedded PG): **7 passed** in 0.67s
  - `python -m pytest -q` (FULL canonical suite):
    **387 passed, 6 skipped** in 13.81s (5 kafka-live broker-gated
    skips — no Docker broker in this environment — plus 1 repo-root
    walk skip; both pre-existing, deliberate)
  - `ruff check src tests`: **All checks passed** (after fixing 2 B904
    + 1 F401 found in the new code)
  - compile check (`compile()` over all 106 .py in src+tests —
    compileall cannot be used: /Workspace rejects `__pycache__`
    writes; PYTHONDONTWRITEBYTECODE=1 throughout):
    **0 failures**
  - 1 test bug found and fixed during validation
    (test_concurrent_execution_rejected originally locked a different
    file than the trigger — a TEST defect, module behavior was
    correct).

---

## U7 — HPA: High Availability & Persistence Architecture (2026-12-11)

**Recovery verdict:** no original HA artifacts existed anywhere reachable
(exhaustive search 2026-12-11: all branches + `git log --all` + fsck, transfer
ZIP, backups, /Users, /Shared, conversations — see
docs/infrastructure/infrastructure-audit.md). The work was implemented FRESH
in the isolated development configuration; every constraint respected
(application PG/Redis untouched; no GKE/EKS/MSK changes; SCP p-367dpt1b and
EKS t3.small constraints preserved).

**New files (19) — all UNCOMMITTED on `kafka/real-broker-path` @ a939169:**
- `deploy/docker/docker-compose.ha.yml` — isolated project
  `fraud-platform-ha`: PG primary (5433; wal_level=replica,
  max_wal_senders=10, wal_keep_size=256MB, hot_standby=on, archive_mode=on
  -> shared ha-wal-archive volume) + read-only streaming replica (5434,
  pg_basebackup -R bootstrapped, never publishes 5432), Redis primary
  (6380, AOF) + replica (6381, replicaof), 3 Sentinels (26380-26382,
  quorum 2, fraudmaster), redis_exporter v1.66.0 on 9130/9131 (GKE parity).
- `deploy/docker/docker-compose.kafka-ha.yml` — isolated project
  `fraud-platform-kafka-ha`: 3 combined-mode KRaft brokers (voters 1/2/3 on
  :29093), RF=3 offsets/txn/default, min.insync.replicas=2, auto-create OFF,
  host ports 29094-29096 (no clash with 29092 single-broker compose).
- `scripts/bootstrap-replica.sh` — guarded pg_basebackup -R -X stream -C -S
  ha_replica_slot; REFUSES non-empty datadir without standby.signal;
  injection-safe idempotent replicator role (\gexec %I/%L) + grep-guarded
  pg_hba append.
- `scripts/replication-status.sh` — asserts pg_stat_replication=streaming,
  pg_is_in_recovery=t, transaction_read_only=on, replay lag; optional
  --probe end-to-end data-replication check.
- `scripts/redis-ha-drill.sh` — Phase A replication/sentinel checks; Phase
  B --failover: stop primary, automatic Sentinel failover <= 60s, promoted
  node writable, old primary rejoined via REPLICAOF (swap = documented end
  state).
- `scripts/kafka-topics.sh` — creates the platform catalogue (pinned to
  src/fraud_platform/kafka/topics.py, unit-tested) with RF=3/minISR=2 and
  ASSERTS per-partition leader + ISR>=2 + quorum >= 3 voters.
- `scripts/backup/backup-all.sh` — pg_dump -Fc + WAL archive snapshot +
  Redis BGSAVE, SHA256SUMS generated AND verified, non-empty checks,
  manifest (UTC + sizes), retention keep-5.
- `scripts/restore/validate-restore.sh` — checksum verify; restore into
  uniquely named disposable DB fraud_ha_restore_check_<ts> ONLY (double
  prefix guard + trap EXIT cleanup); per-table row-count reconciliation;
  disposable --rm Redis RDB load.
- `docs/infrastructure/` — 10 documents (audit, postgres-ha, redis-ha,
  kafka-ha, backup-and-restore, disaster-recovery, monitoring-and-alerting,
  kubernetes-storage, capacity-and-cost-analysis, infrastructure-readiness
  evidence tracker).
- `tests/unit/test_ha_infrastructure.py` — 36 tests: compose structure
  (isolation/ports/WAL settings/quorum/RF-ISR), bash -n + strict-mode on
  all 6 scripts, safety guards, docs presence, additive monitoring config
  (pre-existing alert/job names pinned), topic-catalogue parity.

**Additively EDITED (2, nothing removed/renamed):**
- `deploy/prometheus/prometheus.yml`: + `ha-redis-exporters` job
  (host.docker.internal:9130/9131, honest-DOWN convention).
- `deploy/prometheus/alerts.yml`: + group `ha-infrastructure` with
  PgHaReplicationDown / PgHaReplicationLagHigh / RedisHaExporterDown /
  RedisHaReplicaLinkDown (expected-but-absent PG series documented as
  inactive-until-exporter; existing honest-telemetry header preserved).
- `docs/REDIS_EXPORTER_AND_READ_SCALING_STATUS.md`: corrected "38 passed"
  -> "9 passed" (the file has 9 tests; re-verified 2026-12-10 19:40Z run).

**Validation (executed 2026-12-11, serverless compute 1210-200704):
- Focused: tests/unit/test_ha_infrastructure.py — **36 passed in 1.37s**
  (PYTHONDONTWRITEBYTECODE=1, -p no:cacheprovider).
- Unit suite: `pytest tests/unit` — **315 passed in 6.17s** (279 pre-HPA
  + 36 new, zero regressions).
- FULL suite (isolated embedded PostgreSQL 18.6.3, /tmp, migrations to
  head via conftest, FRAUD_DATABASE_URL socket URI): **424 passed /
  5 skipped in 14.4s**. The 5 skips are all kafka-live broker-gated
  (honest self-skip, unchanged). vs the U6 baseline 387/6: +36 new HPA
  tests and +1 pass because the repo-scope secret/doc scan
  (test_repo_integration.py) now RUNS in the real Git checkout and passes
  (it also scans the new docs/infrastructure/*.md — clean).
- `ruff check .`: **All checks passed**; `ruff format --check` on the new
  test file: already formatted.
- bash -n on all 6 scripts: 0 syntax errors (inside the test suite).

**Runtime status (honest):** every Docker/kubectl drill is WAITING FOR
RUNTIME — this workspace's serverless compute has no Docker daemon, no
kubectl/gcloud/aws CLI (probed 2026-12-10; re-confirmed: pip reinstall was
needed after a compute restart, no container runtime appeared). Exact
operator runbooks are in docs/infrastructure/*.md and consolidated in
infrastructure-readiness.md. Production Kafka remains BLOCKED BY EXTERNAL
DEPENDENCY (SCP p-367dpt1b + single t3.small EKS worker). Nothing here
claims runtime success that was not demonstrated.

**Not committed/pushed** — commit + push of the 19 new + 2 edited files is
pending explicit user authorization (this entry records the state at
working tree; U6-RECOVERY-INVENTORY.md remains deliberately untracked).

### U7.1 (2026-12-11) — HA implementation COMMITTED; PG exporters + HA Grafana dashboard draft

**Commit:** the HPA implementation above was committed as
`07d634a` `feat(infrastructure): add isolated HA architecture` (19 new +
4 edited files — prometheus.yml, alerts.yml, REDIS_EXPORTER_AND_READ_SCALING_STATUS.md, this tracker)
and pushed to `origin/kafka/real-broker-path` on explicit user authorization;
remote tip verified = 07d634a (history preserved, no force-push;
U6-RECOVERY-INVENTORY.md still excluded). Re-validated before commit:
full suite 424 passed / 5 skipped (embedded PG 18.6.3, fp_ha_validation),
unit suite 315 passed, ruff clean, secret-pattern scan 0 hits over all
staged candidates.

**Added after that commit (this subsection):**

1. **PostgreSQL exporters in docker-compose.ha.yml** — two pinned
   `prometheuscommunity/postgres_exporter:v0.15.0` services
   (`ha-pg-primary-exporter` host :9132, `ha-pg-replica-exporter` :9133,
   exporter port 9187, `--config.file=/queries/queries.yml`).
   Least-privilege `ha_monitor` role (LOGIN + pg_monitor, no superuser/no
   writes) created idempotently on the primary by bootstrap-replica.sh §2b
   (CREATE ROLE + GRANT pg_monitor pattern verified on real PostgreSQL
   18.6, 2026-12-11); credentials via env interpolation
   (HA_PG_MONITOR_USER/PASSWORD, drill defaults) — no port 5432, no app-PG
   touch. NEW FILE `deploy/docker/postgres-exporter-queries.yml` defines
   the metrics consumed by alerts/dashboard: `ha_pg_replication_byte_lag`
   (pg_wal_lsn_diff(sent_lsn, replay_lsn) per pg_stat_replication row),
   `ha_pg_in_recovery`, `ha_pg_wal_receiver_active` — SQL EXECUTED and
   verified against embedded PostgreSQL 18.6 (replication query parses,
   returns per-replica rows; recovery query returns 0/1).
2. **prometheus.yml** — added `ha-postgres-exporters` job
   (host.docker.internal:9132/:9133). **alerts.yml** — reconciled
   PgHaReplicationDown to `up{job="ha-postgres-exporters"} == 0` and
   PgHaReplicationLagHigh to `ha_pg_replication_byte_lag > 10485760` (the
   old assumed `pg_replication_lag` metric no longer appears anywhere);
   all existing rules untouched, alert-name sets and group set unchanged.
3. **HA Grafana dashboard DRAFT** — NEW FILE
   `deploy/grafana/provisioning/dashboards/ha-infrastructure-dashboard.json`
   (uid fraud-platform-ha, schemaVersion 39, follows existing dashboard
   conventions; existing fraud-platform-dashboard.json untouched). 13
   panels: PG primary/replica exporter up, replica in recovery (expect 1),
   primary in recovery (expect 0), WAL lag bytes, all-HA-exporter target
   health, Redis primary/replica exporter up (redis_up), replica master
   link up (redis_master_link_up, labelled for first-runtime verification),
   HA alert rules firing, Redis exporter targets over time, Kafka
   APP-LEVEL telemetry staleness (clearly labelled NOT broker HA), and a
   text panel listing deliberately-unshown metrics (Kafka broker/ISR — no
   exporter; PG per-DB stats; backup/restore/failover events). Not
   deployed/auto-reloaded; offline JSON-validated only.
4. **Docs** — monitoring-and-alerting.md (PG exporter + dashboard sections,
   updated alert table + coverage map), postgres-ha.md (Monitoring section
   + verified-where table), infrastructure-readiness.md (open items
   renumbered: exporter now runtime-verify + dashboard review items).

**Validation (this subsection):** test_ha_infrastructure.py extended to 41
tests (5 new: exporter service pinning/least-privilege/env-interpolation,
queries-file metric definitions, bootstrap monitor-role grant, PgHa expr
reconciliation, dashboard JSON validity/separation/allowed-metrics) — 41
passed. Ruff + full suite re-run after all edits (results in final report).

### U7.2 (2026-12-11) — Grafana observability layer (four platform dashboards)

**Scope (user brief):** complete all four Grafana dashboards + supporting
instrumentation; preserve ops panels 1–14 and queries; fixed UIDs
(fraud-platform-redis-celery / -kafka / -agent-observability); wire the
kafka client metrics into a scrape endpoint; real Celery instrumentation
(queue depth alone not sufficient); agent metrics; PG exporter with
least-privilege credentials; node_exporter; never invent metrics; missing
telemetry shown as unavailable, never healthy; app-level vs broker-level
kept distinct; no commit without authorization.

**New files (9):** src/fraud_platform/observability/{__init__,agent_metrics,
celery_metrics,worker_metrics}.py; deploy/docker/postgres-monitor-init.sh
(least-privilege fraud_monitor role, CREATE ROLE + GRANT pg_monitor only,
idempotent, manual one-time command for existing volumes documented);
three dashboards — redis-celery (21 panels), kafka-streaming (17),
langgraph-agent (17); tests/unit/test_observability.py (25 tests).

**Modified (11):** investigation/{graph,reasoning,nodes,service}.py
(instrumentation only — return contracts unchanged),
worker/celery_entry.py (setup_celery_metrics after app creation),
api/metrics.py (AGENT_REGISTRY appended to /metrics),
deploy/docker-compose.yml (3 exporter services, worker
PROMETHEUS_MULTIPROC_DIR, postgres monitor env + initdb mount),
deploy/docker/docker-compose.kafka-ha.yml (additive kafka-ha-exporter
sidecar), deploy/prometheus/prometheus.yml (4 new jobs), ops dashboard
(+9 panels: availability/exporter ups/firing alerts/host CPU+mem/p99/
platform min(up); panel-12 stale N/A title corrected),
tests/unit/test_deploy.py (service set += 3 exporters),
monitoring-and-alerting.md + this tracker (U7.2 sections).
HA dashboard ha-infrastructure-dashboard.json UNTOUCHED.

**Instrumentation bugs caught by the new tests and fixed (this session,
uncommitted):**
1. postrun handler emitted raw lowercased celery states
   (success/failure/retry) instead of the documented bounded enum →
   mapped to started|succeeded|failed|retried.
2. `signals.worker_heartbeat` does not exist in celery 5.x — the worker
   heartbeat signal is `heartbeat_sent` (verified against celery 5.7.0
   source: celery/signals.py:115, dispatched by celery/worker/heartbeat.py).
3. `MultiprocessCollector` misspelled — prometheus_client >=0.21 exposes
   `MultiProcessCollector` (capital P; verified on installed 0.21.1);
   import made lazy so single-process mode and tests never touch it.

**Validation:** test_observability.py 25/25 passed standalone; every fraud_*
metric name referenced by the four dashboards is asserted to exist in src (no
invented metrics). Final full-suite validation (embedded PostgreSQL 18.6.3,
socket URI rewritten to postgresql+psycopg://…/fraud-platform): **450 passed,
12 skipped, 0 failed/errors, exit 0** (self-gated live-infra tests skip);
ruff check clean repo-wide at the pinned 0.17.6; changed infra files secret-
scan clean (env-interpolated placeholders only). Full-suite run caught two more
test-side issues, fixed: (a) RAG_DOCUMENTS assertion compared an absolute
counter value instead of a before/after delta (passed standalone, failed under
suite-ordering pollution); (b) the HA ports test's expected host-port set
needed the additive exporter sidecar's 9308. **NOT COMMITTED** — pending
explicit user authorization, same as the 7 HA audit-fix files.
