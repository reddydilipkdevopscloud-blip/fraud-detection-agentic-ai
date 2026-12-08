# MLOps Upgrade — Phase 1 Read-Only Audit

**Date:** 2026-12-07 · **Session workspace:** 7474657207211685 (Databricks Free
Edition, us-east-2) · **Target platform workspace:** 7474654746348484

**Scope:** Read-only audit of the three existing pipelines (Data Engineering,
ML Model Training & Lifecycle, RAG Document Intelligence) plus cross-pipeline
orchestration and the optional Kafka stream, per the master upgrade
assignment. **No implementation is performed in this phase.**

## 0. Access constraint (verified, governs everything below)

This session executes in the Free Edition dev workspace. The deployed
platform — app `fraud-detection-agent`, serving endpoint
`fraud-detection-serving`, reviewer console, Lakebase project
`fraud-agent-checkpoints`, the four AI/BI dashboards, the `fraud_detection`
catalog with Bronze/Silver/Gold, and the 6.36M-row PaySim source — lives in
workspace **7474654746348484** and is **not reachable from this session**
(re-verified today: apps list empty, serving endpoints = 11 pay-per-token
foundation models only, no Lakebase projects, no fraud jobs/pipelines).

Consequence for this audit:

* Everything below is grounded in the development repository
  (`/Users/reddydilip1984@gmail.com/fraud-platform/`, 132 files, incl.
  `IMPLEMENTATION_TRACKER.md` — the verified phase-by-phase build log) and in
  session records from when prod assets were reachable or user-reported.
* Items that can only be confirmed by reading live prod assets (job IDs,
schedules, MLflow run IDs, index health, endpoint config) are marked
  **[UNVERIFIED-PROD]**. Items verified from repo code/tests are
  **[VERIFIED-REPO]**; from repo docs/session records **[VERIFIED-DOC]**.
* All Phase 2+ implementation is authored in the dev repo as importable,
  reviewable artifacts (Databricks notebooks/SQL/DAB fragments + docs) and
  deployed to prod by the operator from the prod workspace. Nothing is
  deployed or claimed deployed from this session.

## 1. Platform inventory (context for all three pipelines)

| Component | Location | State | Evidence |
| --- | --- | --- | --- |
| Fraud app + reviewer console + 4 AI/BI dashboards | prod 7474654746348484 | Deployed; app has two open auth blockers (OAuth token layer rejects raw PAT; PG role mismatch on Lakebase branch) | [VERIFIED-DOC] RCA session 2026-12-07 |
| Serving endpoint `fraud-detection-serving` | prod | Deployed (user-stated); serving CPU (random forest) | [UNVERIFIED-PROD] config, model version, permissions |
| UC model `fraud_random_forest` v1 | prod | Trained from `fraud_model_training` notebook; 15-field input signature | [VERIFIED-DOC] Phase-4 tracker (contract cross-validated row-by-row against gold on 2026-12-05) |
| Lakebase `fraud-agent-checkpoints` (branch production, DB `databricks_postgres`, role `rol-npgc-87ly90jurq`) | prod | Live; app operational DB + LangGraph checkpoints (38/138/56/6 rows at RCA time) | [VERIFIED-DOC] RCA session |
| Vector Search index `fraud_detection.rag.fraud_detectionrag` (hybrid, `databricks-qwen3-embedding-0-6b`, 5,030 chunks / 43 policy docs) + endpoint `fraud-rag-vs-endpoint` | prod | Live; read-only; never modified by the platform | [VERIFIED-DOC] architecture + M2 records |
| PaySim source (6,362,620 records) | prod | Never re-run or re-published from any audit/upgrade session | [VERIFIED-DOC] boundary rules |
| Dev-repo application (FastAPI + Celery/Redis + outbox + LangGraph HITL + RAG client + scoring + Kafka module) | dev repo | Full suite 242 passed + 1 skipped at serving-audit baseline; Kafka work in flight (§5) | [VERIFIED-REPO] tracker + test runs |

## 2. Pipeline 1 — Data Engineering (PaySim → Bronze → Silver → Gold)

**Identity:** Databricks-side, in prod: catalog `fraud_detection` with
bronze/silver/gold schemas; gold table `fraud_detection.gold.fraud_features_v2`
(15 engineered features; exact formulas verified against the training notebook
output and live gold rows on 2026-12-05). Job/pipeline IDs, task graph,
schedules: **[UNVERIFIED-PROD]** — the pipeline was built and last inspected in
prior prod-workspace sessions; no copy of the Bronze/Silver/Gold notebook or
job definition exists in the dev repo.

**Dev-repo surface (the API ingestion path, verified by code + tests):**

* `src/fraud_platform/simulator/` — PaySim CSV reader (`PaySimRow`,
  `row_to_request`, deterministic SHA-256 transaction ids), HTTP client with
  retry + exponential backoff on 5xx, fail-fast 4xx, paced engine
  (tps/batch/duration/continuous, graceful SIGINT/SIGTERM).
* `data/paysim_sample.csv` — 240-row deterministic sample (200 legit + 40
  fraud) exported from gold; byte-verified against the authoritative export.
* `src/fraud_platform/api/` — idempotent POST /v1/transactions (unique index +
  IntegrityError race guard); single atomic commit of transaction + audit
  event + outbox row (ack ⇒ durable).
* Tests: 24 simulator unit, 3 simulator E2E (real HTTP over loopback, DB row
  counts, replay-idempotency, 403 no-persist) + ingestion suite.

| Attribute | Current state | Evidence |
| --- | --- | --- |
| Orchestration | Bronze/Silver/Gold jobs in prod **[UNVERIFIED-PROD]**; repo path is API-ingestion only | — |
| Error handling / retries | Simulator: retry+backoff on 5xx/transport; API: fail-closed auth, atomic outbox | [VERIFIED-REPO] |
| Checkpointing | Simulator is deterministic-id idempotent (replay = duplicates, 0 new rows); no Bronze file-checkpoint in repo | [VERIFIED-REPO] |
| Data quality validation | Pydantic `TransactionIn` contract at API; NO measurable Bronze→Silver→Gold reconciliation, quarantine, or rejected-record tracking anywhere | [VERIFIED-REPO] gap |
| Logging / monitoring | Structured JSON logs (`log_event`), `fraud_transactions_ingested` counter, per-status gauges, outbox gauges; no pipeline-level DQ metrics | [VERIFIED-REPO] |
| Tests | 24 unit + 3 E2E (simulator), ingestion integration suite | [VERIFIED-REPO] |

**Limitations:** (1) Bronze/Silver/Gold definitions live only in prod and are
unauditable from here — job IDs, schedules, incremental vs full-refresh
behavior unknown. (2) No DQ expectations, quarantine tables, reconciliation
counts, or run/watermark tracking in the medallion layer. (3) No Auto Loader
/checkpoint recovery artifacts in the repo. (4) Gold→model coupling is only
protected by the hand-verified 15-field contract — no schema-drift guard.

## 3. Pipeline 2 — ML Model Training and Model Lifecycle

**Identity:** prod-side one-shot: notebook `fraud_model_training` → MLflow run →
UC registered model `fraud_random_forest` v1 → serving endpoint
`fraud-detection-serving`. MLflow experiment/run IDs, dataset versioning,
hyperparameters, promotion process: **[UNVERIFIED-PROD]**.

**Dev-repo surface (serving-consumer side, verified):**

* `src/fraud_platform/scoring/` — `features.py` (exact 15-field feature
  engineering, byte-matched to gold), `serving_client.py` (exponential-backoff
  retries on transients, fail-fast 401/403/404, circuit breaker closed/open/
  half-open that only changes failure speed — never fabricates a score),
  `provider.py`/`fallback.py` (deterministic mock labeled mock/mock-heuristic,
  hard-blocked in production unless overridden), `store.py` (serving-audit
  lifecycle: pending→ok|error on the SAME row, committed BEFORE the provider
  call — crash-durable evidence, `request_id`, latency, endpoint name).
* `src/fraud_platform/decision/` — versioned fail-closed policy (demo-v1);
  label=1 never auto-clears.
* `models/entities.py` + migrations 0001/0002/0004 — `model_predictions` with
  full feature vector, provider, latency, audit fields.
* Tests: 22 scoring unit + 3 integration + 6 serving-audit integration
  (TX-AUDIT-1..6), decision suites.

| Attribute | Current state | Evidence |
| --- | --- | --- |
| Training triggers | None — training was a manual notebook run; no scheduled/data-triggered retraining exists | [VERIFIED-DOC] gap |
| Reproducibility | Model reproducible via notebook + UC v1 artifact; NO captured dataset version, feature-schema version, or source-code version linkage in repo | [UNVERIFIED-PROD] / gap |
| Hyperparameter optimization | None (single random-forest config) | [UNVERIFIED-PROD] |
| Evaluation / gates | Fraud metrics were produced at training time **[UNVERIFIED-PROD]**; no precision/recall/F1/ROC-AUC/PR-AUC gates or promotion thresholds exist as config; endpoint is never auto-updated | [VERIFIED-REPO] guard |
| Registry / governance | UC model + version exist; no lineage, approval-status, promotion-history, or rollback automation | [UNVERIFIED-PROD] |
| Drift monitoring | None — `model_predictions` stores full feature vectors + labels-permitting rows, so input/score-distribution drift is COMPUTABLE but no jobs/queries exist | [VERIFIED-REPO] gap |
| Serving compatibility | 15-field contract enforced client-side; contract drift guard absent | [VERIFIED-REPO] |

**Limitations:** no retraining automation, no evaluation gates, no drift
detection, no promotion/rollback runbook artifacts, no ground-truth-label
feedback loop into gold (labels in prod gold only).

## 4. Pipeline 3 — RAG Document Intelligence

**Identity:** prod-side ingestion (43 fraud-policy documents, FinCEN/FDIC/BSA)
→ chunking → `databricks-qwen3-embedding-0-6b` embeddings → Vector Search
index `fraud_detection.rag.fraud_detectionrag` (hybrid, 5,030 chunks) on
endpoint `fraud-rag-vs-endpoint`. Ingestion code, chunk-size/overlap config,
index sync status: **[UNVERIFIED-PROD]**. The dev repo never modifies the
index (read-only contract).

**Dev-repo surface (retrieval-consumer side, verified):**

* `src/fraud_platform/rag/client.py` — Vector Search retrieval client with
  bounded error reasons; retrieval failure sets `retrieval_status=error` →
  CLEAR becomes impossible (fail-closed).
* `src/fraud_platform/investigation/` — 6-node LangGraph workflow: context →
  red-flag patterns → RAG evidence → LLM correlation (Llama 3.3 70B,
  structured output, never raises) → citation filtering (fabricated chunk ids
  dropped) → interrupt for HITL. Durable PostgreSQL checkpoints; any process
  resumes on a human decision.
* Tests: `test_rag.py` unit + integration (fake retriever/LLM), auth-guarded
  live-RAG smoke (skip when no credentials — the index does not exist in this
  workspace).

| Attribute | Current state | Evidence |
| --- | --- | --- |
| Document ingestion | One-time, prod-side; no incremental ingestion, change detection, dedup, versioning, quarantine, or deletion handling | [UNVERIFIED-PROD] gap |
| Chunking / embeddings | Fixed config baked into the prod index; chunk size/overlap not tracked in repo; embedding model tracked only in docs | [UNVERIFIED-PROD] |
| Retrieval | Hybrid similarity search via client.py; no reranking, no duplicate-chunk removal, top-K fixed; interface kept compatible with LangGraph | [VERIFIED-REPO] |
| RAG evaluation | None — no representative-question test set, no retrieval-relevance/context-precision/faithfulness metrics, no latency tracking | [VERIFIED-REPO] gap |
| Index synchronization | No index-health/pending-update/failure monitoring | [UNVERIFIED-PROD] gap |

## 5. Kafka module (optional Phase 6) — current dev-repo state

`src/fraud_platform/kafka/` (10 modules, all filled): topics catalog (6
topics: raw/validated/predictions/investigations/decisions/dlq), versioned
event envelopes with validation (extra=forbid — ground-truth labels can never
be published), configurable transport (confluent-kafka lazy import + in-memory
broker), PaySim producer (cursor persistence, restart resume, throughput
control, no auto full-dataset publish), consumer (manual offset commit only
after durable audit, bounded retries with backoff, DLQ, poison-pill bypass,
graceful shutdown), audit (`kafka_events` table, idempotent on event_id),
bridge (DB→topic watermarks, deterministic uuid5 event ids), metrics (bounded
labels only), replay (dry-run default, bounded, never auto-replay-all),
runtime (disabled-by-default wiring).

Status: unit tests 58 passed + 1 fixed-pending-rerun; ruff clean on all kafka
files; integration tests (`test_kafka_consumer.py`, `test_kafka_bridge.py`,
`test_kafka_live.py`) still failing from the last run — ASGITransport API
usage in the consumer integration test and missing required fields in bridge
fixtures; `docs/KAFKA-INTEGRATION.md` is an empty stub. Kafka is DISABLED by
default and wired additively — the platform runs unchanged without it.

## 6. Cross-pipeline orchestration — current state

* None in the dev repo beyond Docker Compose / K8s (api, worker, beat, redis,
  postgres, migrate) and GitHub Actions CI. No Databricks job definitions, no
  Pipeline1→Pipeline2 dependency, no failure notifications.
* Prod jobs (if any exist for Bronze/Silver/Gold refresh or training):
  **[UNVERIFIED-PROD]**.

## 7. Gap analysis — consolidated

### 7.1 Existing functionality (to preserve — no redesign)

Verified working: idempotent API ingestion + transactional outbox +
Redis/Celery dispatch (at-least-once, SKIP LOCKED); fail-closed scoring with
serving-audit lifecycle; versioned decision policy; LangGraph HITL with
durable PG checkpoints; read-only RAG with citation filtering; bounded-label
Prometheus metrics + 4 dashboards (prod); Kafka module (additive, disabled by
default).

### 7.2 Missing functionality

1. Medallion DQ layer: expectations, quarantine/rejected-record tables,
   Bronze→Silver→Gold reconciliation counts, run/batch identifiers, schema
   tracking, watermark tables, configurable thresholds, health report.
2. Ingestion hardening (repo-authored, deployable): Auto Loader-style
   incremental patterns, file-tracking, interrupted-run recovery, batch vs
   stream mode config — as Databricks notebook/SQL/DAB artifacts for prod
   import, since the medallion code lives in prod.
3. Training automation: scheduled/data-threshold/manual triggers; MLflow run
   metadata (dataset version, feature-schema version, code version,
   duration); bounded hyperparameter search; fraud-metric evaluation gates
   (precision/recall/F1/ROC-AUC/PR-AUC/confusion matrix/FPR/FNR with class
   imbalance weighting) with configurable promotion thresholds; promotion
   history + rollback runbook; drift monitoring (feature/score distributions
   from `model_predictions`; ground-truth-label metrics only when labels
   exist — never claimed otherwise).
4. RAG operations: incremental document ingestion with versioning/dedup/
   quarantine/deletion; chunk-size/overlap config tracking; embedding model
   version tracking; index sync health queries; retrieval metrics + a
   representative fraud-investigation question set for evaluation (scores
   only from real runs — no invented numbers).
5. Orchestration: DAB/job definitions expressing Pipeline1→Pipeline2
   dependency (P2 gated on P1 gold success) with Pipeline 3 independent;
   job-level retries, notifications, run history, safe reruns.

### 7.3 Reliability gaps

* No DQ reconciliation ⇒ silent data loss possible in the medallion layer
  (unmeasurable today).
* No drift or index-health monitoring ⇒ degradation detected only by users.
* No training-gate ⇒ a bad model could be registered manually (no automated
  block exists in prod today **[UNVERIFIED-PROD]**).
* Kafka consumer integration tests currently failing (known, bounded — see
  §5) before the stream can be considered production-grade.
* App auth blockers in prod (OAuth token layer, PG role) remain open RCA
  items — independent of pipeline upgrades.

### 7.4 Performance limitations

* Single-partition in-memory Kafka transport (tests only; real transport is
  lazy-imported but unexercised against a real broker — Free Edition has no
  broker provisioning).
* Gold→serving feature recomputation per request (15 fields, client-side) —
  acceptable at current volumes; caching would be an optimization only.
* RAG top-K fixed, no reranking — retrieval quality unmeasured.

### 7.5 Automation opportunities

* Scheduled gold-refresh → training-trigger chain (DAB `resources.jobs` with
  `depends_on`), drift-evaluation job on a cadence, index-sync health check,
  DQ report publishing into the existing dashboards (additive queries only).

### 7.6 Cost implications

* Prod (paying): reprocessing 6.36M rows, training compute, endpoint uptime,
  Vector Search units — every artifact is authored to run INCREMENTALLY and
  bounded (never full reprocessing by default).
* Dev (Free Edition): pay-per-token foundation models and usage-based
  Vector Search are metered — all evaluation/validation in this workspace
  stays offline (fakes, embedded PG, in-memory broker); zero-cost rule holds.

### 7.7 Proposed non-destructive upgrades (implementation phases, all in dev repo)

| Phase | Upgrade | New artifacts (no existing file replaced) | Deployed by |
| --- | --- | --- | --- |
| U1 | Medallion DQ + reconciliation pack (expectation SQL, quarantine DDL, reconciliation queries, run/watermark tables, health report query) | `deploy/databricks/data-quality/*.sql`, `deploy/databricks/pipeline1/` notebooks, `docs/DATA-QUALITY.md` | operator, prod |
| U2 | Incremental ingestion patterns (file tracking, checkpoint recovery, batch/stream config, duplicate protection) | `deploy/databricks/pipeline1/ingestion_*.py` notebooks | operator, prod |
| U3 | Training automation + gates + drift (trigger config, MLflow metadata standard, evaluation gates, promotion/rollback runbook, drift queries over `model_predictions`) | `deploy/databricks/pipeline2/`, `docs/MODEL-LIFECYCLE.md` | operator, prod |
| U4 | RAG operations (ingestion/versioning notebook, index-sync health queries, retrieval metrics + question set) | `deploy/databricks/pipeline3/`, `docs/RAG-OPERATIONS.md` | operator, prod |
| U5 | Orchestration DAB fragment (P1→P2 dependency, P3 independent, retries, notifications) | `deploy/databricks/orchestration/databricks.yml` fragment + docs | operator, prod |
| U6 | Kafka completion (fix consumer/bridge integration tests, write `docs/KAFKA-INTEGRATION.md`, regression to ≥242+1 baseline + new tests) | dev-repo tests/docs only | n/a (stays disabled) |

Each phase keeps the non-negotiables: existing app/endpoint/Redis/LangGraph/
RAG/PG untouched; additive tables only; dashboards receive queries via
additive import (no replacement); model features unchanged without
validation against the serving contract; no exactly-once claims.

### 7.8 Exact files and assets needing modification (per upgrade)

* U1–U5: **new files only** under `deploy/databricks/` and `docs/` (plus
  tracker/README index entries). Prod assets modified by the operator during
  import: the Bronze/Silver/Gold jobs (add tasks), the four dashboards
  (add datasets/queries — never replace), the training job (wrap with gates).
* U6: `tests/integration/test_kafka_consumer.py` (ASGITransport usage),
  `tests/integration/test_kafka_bridge.py` (fixture required fields),
  `docs/KAFKA-INTEGRATION.md` (currently empty stub),
  `IMPLEMENTATION_TRACKER.md`.
* No changes to `src/fraud_platform/**` are required by U1–U5 (they are
  platform-side artifacts); U6 touches tests/docs only.

## 8. Open items requiring prod-workspace access (operator actions)

1. Export from prod: job/pipeline definitions (IDs, schedules, task graphs) for
   Bronze/Silver/Gold and any training job; MLflow experiment/run metadata;
   VS endpoint + index config; dashboard dataset lists. This converts every
   [UNVERIFIED-PROD] item above into verified.
2. Re-run the auth RCA fix (app OAuth + Lakebase role) from the prod
   workspace — the two app blockers precede any end-to-end pipeline
   validation.
3. Import and dry-run the U1–U5 artifacts as they are delivered phase by
   phase.

## 9. Recommendation

Proceed with U6 first (closes the in-flight Kafka work in the dev repo, zero
prod involvement, restores the 242+1-plus regression baseline), then U1/U3
(medallion DQ pack and model-lifecycle gates — the two highest-risk gaps),
then U4, U5. Every U1–U5 deliverable ships as operator-executable, rollback-
capable artifacts with explicit NOT-DEPLOYED status — no deployment is
claimed from this session.