# Fraud platform — final integration acceptance report

**Date:** 2026-12-08 · Dev workspace 7474657207211685 (Free Edition).
Baseline: docs/DEVELOPMENT_COMPLETION_REPORT.md (2026-12-08). Prod workspace
7474654746348484 was never contacted. All dev evidence below is from REAL
executions in this workspace this session; every claim that could not be
executed is marked accordingly — nothing offline is reported as live.

## 1. Workstream acceptance table

| # | Workstream | Status | Evidence / reason |
| --- | --- | --- | --- |
| 1 | Kafka live broker integration | PARTIAL + PRODUCTION HANDOVER REQUIRED | Code + transport (SASL/TLS from secret scopes, manual commits) complete; 79 unit tests passed + 1 live-broker skip (regression). No broker may exist in Free Edition — broker handshake/ACLs/produce-consume/offsets/DLQ/restart handover via the 10-step runbook in FINAL_KAFKA_INTEGRATION_STATUS.md. |
| 2 | Redis exporters & read scaling | PARTIAL + PRODUCTION HANDOVER REQUIRED | Read routing NOT implemented BY DESIGN (zero read-heavy Redis paths; activation rules documented, REDIS-SCALING.md §3.1; 38 unit tests). redis-ha overlay + exporters + PodMonitoring/NetworkPolicy authored; cluster apply handover. |
| 3 | PostgreSQL & Kafka exporters | BLOCKED IN DEV + PRODUCTION HANDOVER REQUIRED | No prod PG/broker reachable; manifests + YAML validated (regression); pack validator 739/739 PASS; apply runbook delivered. |
| 4 | GMP / GCP monitoring | PARTIAL + PRODUCTION HANDOVER REQUIRED | gcp_monitoring_to_uc.py typed-value fix verified in regression; live ingestion needs GCP auth (handover steps documented). |
| 5 | Grafana/Prometheus runtime alerts | QUERY VALIDATED (offline) + PRODUCTION HANDOVER REQUIRED | 10/10 alerts.yml expressions validated on bad/healthy/missing synthetic frames (harness output in GRAFANA_RUNTIME_ALERT_ACCEPTANCE.md); no Prometheus exists in dev — runtime firing/recovery handover. |
| 6 | Lakeview dashboards | PASS (dev) + PRODUCTION HANDOVER REQUIRED (prod binding) | 4 real .lvdash.json dashboards materialized over 6 controlled UC sample tables; 29/29 dataset queries executed; 1 SQL defect (epoch extract) found + fixed; N/A panels explicit. |
| 7 | Pipeline 1 live incremental ingestion | PASS (dev, controlled) + PRODUCTION HANDOVER REQUIRED | Real Auto Loader run: dedup (7 distinct keys), restart recovery (+0), schema-evolution retry (+2, new column native), idempotency (+0), DQ runs/watermarks MERGE. 3 defects found + fixed in the notebook. |
| 8 | Pipeline 2 gated training | PASS (dev, controlled) + PRODUCTION HANDOVER REQUIRED | PASS gate: all 5 gates cleared (roc_auc .964) → 1 dev model version registered + champion alias; FAIL gate (shuffled labels, roc_auc .505) → NOTHING registered. Signature defect found + fixed. |
| 9 | Pipeline 3 RAG operations | PARTIAL + PRODUCTION HANDOVER REQUIRED | Registry logic verified live (dedup 0/0/0, version bump v2, soft-delete, oversized flag); persistence defect found + fixed. Index sync + retrieval eval need the PROD VS index (never recreated). |
| 10 | Orchestration / bundle validation | PARTIAL + PRODUCTION HANDOVER REQUIRED | `bundle validate` run: 2 real schema defects found + fixed (task `max_retries` field, map-form sql parameters); final validate CLEAN (only the by-design fragment error). Structural checks pass. Deploy from prod only. |

## 2. Defects found and fixed this session (all verified by re-execution)

1. `ag_duration` dashboard dataset: epoch-extract invalid on Databricks SQL → unix_timestamp difference (dashboard + definitions JSON).
2. Pipeline-1 notebook: `.toTable()` before `.trigger()` — batch mode could never start correctly → reordered; serverless trigger error reproduced then fix verified.
3. Pipeline-1 notebook: no retry on NEW_FIELDS_IN_FILE schema evolution → bounded two-attempt retry added; drift run reproduced then fix verified.
4. Pipeline-1 notebook markdown overstated rescuedData behavior → corrected.
5. Pipeline-2 notebook: signature-less log_model breaks UC registration → infer_signature added; failure reproduced then fix verified.
6. Pipeline-3 notebook: changed/deleted docs detected but never persisted → version-bump + soft-delete UPDATEs added; logic verified on dev registry.
7. Orchestration fragment: invalid `retries:` task field (would be silently dropped) → `max_retries` per /api/2.2/jobs/create schema; sql_task parameters → map form; bundle validate now clean.

## 3. Final regression (2026-12-08, fresh env)

* pytest: **235 passed / 97 skipped / 0 failed** — identical to baseline.
* ruff (src+tests — documented scope): clean. Bare `ruff check .` still
  reports 38 pre-existing invalid-syntax in `deploy/Dockerfile.py` (a
  Dockerfile carrying a .py extension; rename is APPROVAL REQUIRED per
  IMPLEMENTATION_TRACKER.md and docker-compose references the name).
* AST parse: all .py clean except the same Dockerfile.py.
* Pack validator: 739/739 PASS. Bundle + alerts YAML parse.

## 4. Environment note

Regression ran from a /tmp copy: the /Workspace serverless mount rejects
__pycache__ writes (errno 95), which breaks in-place pytest/compileall.
`python -B` or a copied tree is the working recipe.

## 5. Remaining handover index

FINAL_KAFKA_INTEGRATION_STATUS.md · REDIS_EXPORTER_AND_READ_SCALING_STATUS.md
· POSTGRES_KAFKA_EXPORTER_STATUS.md · GMP_GCP_MONITORING_INTEGRATION_STATUS.md
· GRAFANA_RUNTIME_ALERT_ACCEPTANCE.md · LAKEVIEW_MATERIALIZATION_STATUS.md
· PIPELINE1_LIVE_INGESTION_ACCEPTANCE.md · PIPELINE2_TRAINING_GOVERNANCE_ACCEPTANCE.md
· PIPELINE3_RAG_INTEGRATION_ACCEPTANCE.md · ORCHESTRATION_EXECUTION_ACCEPTANCE.md
— each with exact commands, expected output, verification, rollback, and
authorization. Dev artifacts created this session (all clearly-dev named,
all disposable without touching prod): schema workspace.fraud_platform_dev
(+ fraud_platform_dev_dq, fraud_platform_dev_ragops), volume testdata,
MLflow experiment fraud-gates-dev-acceptance + model
fraud_rf_dev_acceptance v1, four dashboard files over dev tables.
