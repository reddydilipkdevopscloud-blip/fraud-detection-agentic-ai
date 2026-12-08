# Dashboard Redesign — Phase 1 Read-Only Audit & Gap Report

**Date:** 2026-12-07 · **Session workspace:** 7474657207211685 (Free Edition dev)
**Target:** the four existing AI/BI dashboards in workspace 7474654746348484

**Governing constraint (re-verified this session):** the four live
dashboards, their IDs, refresh schedules, permissions, warehouse config and
SQL datasets exist only in the prod workspace and are NOT reachable from this
session. Their identities below come from verified session records; every
prod-only attribute is **[UNVERIFIED-PROD]**. Per the established boundary,
this redesign is delivered as **import-ready artifacts in the dev repo**
(four `.lvdash.json` definitions + SQL datasets + import/rollback
instructions); the operator imports them into the prod dashboards (keeping
IDs/names). Nothing is deployed or claimed deployed from this session.

## 1. The four existing dashboards [VERIFIED-DOC]

| Dashboard | Visual identity (recorded) | Purpose |
| --- | --- | --- |
| Executive Overview | navy/blue | Executive summary |
| Ingestion Command Center | teal/emerald | Transaction ingestion monitoring |
| Agentic AI | violet/purple | Agent/LangGraph/RAG/HITL operations |
| Reliability | graphite + orange/red | Platform reliability & errors |

IDs, widget inventories, refresh schedules, permissions, warehouse: **[UNVERIFIED-PROD]** — must be exported by the operator (or read in a
prod session) before import to guarantee ID/name preservation. The redesign
preserves all four names/IDs by design (§5). The repo additionally ships one
Grafana dashboard (11 panels: API request rate, ingestion rate, HTTP latency,
human decisions, awaiting-review, ingestion errors, model latency, prediction
distribution, queue depth+broker, investigation duration/turnaround,
investigations completed) — NOT one of the four; left untouched.

## 2. Telemetry actually available (verified in repo code)

### 2.1 Prometheus — API process `/metrics` (auth-protected, C2)

* `fraud_http_requests_total{method,route,status}` — request rate, error
  rate, status distribution
* `fraud_http_request_duration_seconds` (histogram) — p50/p95/p99 computable
* `fraud_transactions_ingested_total` — newly accepted transactions
* `fraud_review_decisions_total{decision}` — human decisions
* `fraud_investigations_awaiting_review`, `fraud_investigations_completed`
* `fraud_investigation_duration_seconds_avg`,
  `fraud_review_turnaround_seconds_avg`
* `fraud_model_latency_ms_avg` (last-100), `fraud_model_predictions{label}`,
  `fraud_model_scoring_errors`, `fraud_model_predictions_pending`
* `fraud_celery_queue_depth{queue}` (REAL Redis LLEN),
  `fraud_broker_reachable{broker}`
* `fraud_outbox_messages{status}`, `fraud_outbox_retrying`,
  `fraud_dead_letter_events`, `fraud_transactions_by_status{status}`
* Kafka DB pull-time gauges: `fraud_kafka_events{outcome}`,
  `fraud_kafka_events_by_topic{topic}`, `fraud_kafka_redelivery_attempts`,
  `fraud_kafka_last_consumed_unixtime` — **ABSENT by design when Kafka is
  disabled** (never fabricated)

### 2.2 Prometheus — Kafka processes (`render_kafka_metrics()`)

Producer: `fraud_kafka_producer_messages_total{phase}`
(attempted/published/failed), `fraud_kafka_producer_failures_total{reason}`
(validation|transport), `fraud_kafka_producer_batch_seconds` (histogram),
`fraud_kafka_producer_cursor_index`, last-success unixtime.
Consumer: `fraud_kafka_consumer_messages_total`,
`fraud_kafka_consumer_outcomes_total{outcome}` (ingested|duplicate|invalid|
dlq|retried), `fraud_kafka_consumer_processing_seconds` (histogram),
`fraud_kafka_consumer_last_committed_offset{topic,partition}`, last-success.
Reliability: `fraud_kafka_audit_write_failures_total`,
`fraud_kafka_dlq_replays_total{phase}`, `fraud_kafka_bridge_events_total{topic}`.

### 2.3 PostgreSQL operational DB `fraud-platform` (authoritative rows)

* `transactions` — unique `transaction_id`, status, risk_band, payload,
  created_at
* `outbox_messages` — status, attempts, dispatched_at
* `investigations` — thread_id, status (incl. AWAITING_REVIEW),
  requires_human_review, created_at
* `decisions` — APPROVE|DECLINE|ESCALATE, reviewer, previous_status/
  new_status, created_at
* `audit_events` — entity_type, event, status, details JSONB, actor,
  created_at — the execution timeline (investigation.created/reported/
  decided, decision.recorded, outbox.dead_lettered, scoring events)
* `model_predictions` — label, probability, provider (mock|serving),
  model_name/version, latency_ms, status (pending|ok|error), request_id,
  source_dataset, serving_endpoint, request/response timestamps
* `kafka_events` — event_id (unique), topic, transaction_id, outcome
  (ingested|duplicate|dlq), dlq_reason, attempts, partition, offset,
  produced_at, created_at

LangGraph checkpoint tables (checkpoints/blobs/writes) live in the SEPARATE
`databricks_postgres` DB — displayed as their own entity, NEVER as
transaction/investigation counts.

## 3. Per-dashboard metric availability matrix

Legend: ✅ available (source) · 🟡 derivable (not pre-computed) · ❌ not
instrumented (display "N/A — Not Instrumented") · 🔒 prod-only

### Dashboard 1 — Agentic AI & Investigation Intelligence (violet #100D24)

| Requested metric | Status | Source |
| --- | --- | --- |
| Investigations total / completed / awaiting review | ✅ | investigations table, Prometheus |
| Failed investigations | 🟡 | investigations without decision + aged / error audit events |
| Agent service health | 🟡 | app health endpoints via audit/API; no synthetic-probe history |
| Active agent workflows | 🟡 | open investigations + pending checkpoints (separate DB) |
| LangGraph execution volume / node activity / traces | ❌ / 🟡 | node-level timings NOT instrumented; stage timeline derivable from audit_events (created → reported → decided) |
| Agent error distribution / retries / interrupts | 🟡 | audit_events status=error by event type; interrupts via investigation states |
| RAG retrieval count / latency / failures | 🟡 | per-investigation retrieval_status + cited-chunk counts in report payload; NO time-series metrics |
| Vector Search health / index sync | ❌ | not exported; endpoint status prod-side 🔒 |
| Investigation queue w/ risk, stage, HITL status | ✅ | investigations + decisions + transactions join |
| Review duration / backlog / decision history | ✅ | decisions, audit_events, Prometheus gauges |
| Kafka: investigation events received / routed / failed deliveries | 🟡 | kafka_events + bridge events; only when Kafka deployed |

### Dashboard 2 — Platform Reliability & Observability (graphite #111827)

| Requested metric | Status | Source |
| --- | --- | --- |
| Service health (app, console, serving, Redis, PG, LangGraph, RAG, VS, Kafka) | 🟡 | Redis ping + broker gauge ✅; PG health via API probes; serving via model_predictions errors; app/console/VS/Kafka health NOT exported as history — per-check N/A where absent |
| API request/error rate, status distribution, p50/p95/p99 | ✅ | fraud_http_* (histogram quantiles) |
| Timeout / failed requests / recent errors | ✅/🟡 | HTTP 5xx series; error detail from audit_events + logs |
| Service availability / restarts / recovery events | ❌ | no uptime history, no restart counter — display N/A, do not claim SLO |
| DB: connection health, audit-write success/failure, write latency, pool | ❌/🟡 | no write-latency or pool metrics; audit-write failures inferable from outbox FAILED + dead_lettered only |
| Kafka broker connectivity, consumer lag, offset-commit failures, producer/consumer errors, retries, DLQ, recovery | 🟡 | DB-side kafka_events ✅; broker lag ONLY from a real broker (absent — Kafka not deployed in dev; prod status 🔒); producer/consumer series exist only when processes run |
| Incident table (ts, service, severity, category) | 🟡 | derivable from audit_events status=error/warn + outbox DLQ + scoring errors; severity mapping defined in SQL |
| SLO / error budget / latency-target compliance | ❌ | no availability baseline — show raw success rates only, N/A for SLOs |

### Dashboard 3 — Fraud Data Ingestion & Intelligence (teal #071C1B)

| Requested metric | Status | Source |
| --- | --- | --- |
| Transactions received / unique / duplicates | ✅ | transactions (idempotent unique id) + ingestion counter |
| Records validated / rejected | 🟡 | API validation failures = HTTP 4xx series; row-level rejects not stored (all 4xx rejected at contract) |
| Last successful ingestion / throughput | ✅ | max(created_at), ingestion counter over time |
| Kafka topics (6 configured), message counts, throughput, groups, latest event, errors, DLQ trend | ✅ (DB-side) | kafka_events per topic/outcome; producer/consumer series when running; **consumer lag / partition count / broker throughput ❌ (no broker in this environment; prod broker 🔒)** — widgets render N/A unless deployed |
| Medallion Source→Bronze→Silver→Gold counts, DQ, reconciliation, pipeline runs | 🔒/❌ | medallion lives in prod `fraud_detection` catalog 🔒; DQ/reconciliation not yet built (prior audit U1) — N/A until imported |
| Missing values / schema failures / quarantine | ❌ | no DQ tables yet (prior audit gap U1) |

### Dashboard 4 — Fraud Detection Execution Command Center (blue #0A1428)

| Requested metric | Status | Source |
| --- | --- | --- |
| Transaction requests / scored / failed / pending | ✅ | model_predictions status (pending|ok|error) + transactions by status |
| Risk score distribution / high-risk volume & trend | ✅ | probability histogram from model_predictions + transactions.risk_band (policy demo-v1 boundaries 0.20/0.60 — documented, NOT production-approved thresholds) |
| Fraud vs legitimate predictions, prediction trend, model version, latency, success rate | ✅ | model_predictions (label, model_name/version, latency_ms, status) |
| Decisions: investigations triggered, HITL routed, approved/rejected, pending | ✅ | investigations + decisions + outbox statuses |
| End-to-end lifecycle timeline for a transaction | 🟡 | audit_events timeline: received → scored (request/response timestamps) → investigation.created → reported → decided; Redis/Celery hop visible as outbox DISPATCHED time; LangGraph node-level ❌ |
| p50/p95/p99 inference latency | 🟡 | latency_ms per row → percentile SQL; Prometheus histogram also available |
| Model endpoint health | 🟡 | error rate + circuit-breaker effects visible in predictions; no synthetic probe |
| Ground-truth fraud labels | ✅ distinct | model `label` is PREDICTION, never ground truth — kept distinct by design |

## 4. Platform capability notes (AI/BI dashboards)

* Supported: multi-page dashboards, SQL datasets, KPI counters, tables,
  time-series and bar charts, custom Vega-Lite specs (enables heatmaps,
  histograms, distribution visuals), global filters, field parameters,
  cross-filtering, refresh schedules (set on import), drill via table
  cross-filter to a detail page.
* NOT supported / limited: true service-dependency graph views (closest:
  status table with conditional-color cells); free-form dark page
  backgrounds are limited by the AI/BI theme — dark themes approximated via
  widget palettes and custom-spec chart colors (documented per dashboard);
  no live log-streaming panel (logs remain in the app's own console).
* Entity hygiene (task §11) enforced in every dataset: Kafka messages ≠
  unique transactions ≠ inference requests ≠ predictions ≠ LangGraph
  executions ≠ investigations ≠ decisions ≠ pipeline runs ≠ checkpoint
  records. Checkpoint tables are never summed into business counts.

## 5. Implementation plan (Phase 2, after this report)

1. Backup: operator exports the four current dashboard JSONs from prod
   before import (rollback = re-import the export; instructions shipped).
2. Author four `.lvdash.json` definitions in `deploy/dashboards/` (names and
   IDs preserved on import — Lakeview import updates the named dashboard):
   * `agentic-ai-command-center.lvdash.json` — violet theme
   * `platform-reliability-command-center.lvdash.json` — graphite/orange
   * `ingestion-command-center.lvdash.json` — teal
   * `fraud-execution-command-center.lvdash.json` — blue
3. Every dataset = SQL over §2.3 tables (+ Federation/Prometheus note: if
   prod scrapes `/metrics` into a table, the Prometheus series in §2.1/2.2
   plug in as additional datasets; shipped datasets otherwise rely on the
   operational DB only, which is authoritative).
4. Kafka widgets appear ONLY per the task's placement table and ONLY where
   the underlying series/table exists; absent series render explicit
   "N/A — not deployed/not instrumented" states, never zeros.
5. Validation: every dataset SQL executed against embedded PostgreSQL with
   controlled `TX-DASH-*` test rows in the dev repo (never the 6.36M dataset,
   never `review-7e57640ea1f0`); dashboards rendered and widget-by-widget
   verified with dashboard-verification tooling; prod import + reconciliation
   against authoritative row counts is the operator's final validation step.

## 6. Missing instrumentation to add (candidate, additive-only)

For full fidelity the platform would additionally need (all additive,
none blocking the redesign — widgets show N/A until present):

* RAG retrieval latency/failure counters (per-investigation fields exist
  today but no aggregate series).
* LangGraph node-level execution spans (today: stage timeline only).
* PG write latency / audit-write success counter.
* Service restart + availability history (app/host level).
* Bronze/Silver/Gold DQ + reconciliation tables (prior audit U1) and
  pipeline-run history for the medallion widgets.
* Real broker metrics (lag, partitions) — requires Kafka deployment (prod
  decision), never fabricated.

**Rollback:** the four dashboard definitions are additive imports over the
existing dashboards; the operator's pre-import export restores the prior
state exactly. No database, application, or telemetry change is required for
the redesign itself.

## Update (2026-12-08) — Redis observability section delivered as an operator package

The Redis section for the Reliability dashboard is now CONCRETE:
`deploy/dashboards/redis-observability/` (widget-pack.json + merge/apply/
validate scripts + bindings + verify.sql + view contract + README with the
full exporter→scrape→sync→dataset trace). Instead of a standalone
`.lvdash.json` that would overwrite unknown prod content, the package merges
an additive `redis_observability` page + `redisobs_*` datasets INTO the
operator's fresh export of dashboard 01f1f141b3f016788ef4fe6ee7497536 via the
Lakeview API (idempotent, preserves everything else, rollback built in).
Honest-N/A is enforced structurally: unconfirmed sections render
"N/A — Not Instrumented" text widgets, and replica read distribution is N/A
by design. See that folder's README for the missing-instrumentation list
(no exporter PodMonitoring, NetworkPolicy 9121 gap, no GMP→Databricks sync).