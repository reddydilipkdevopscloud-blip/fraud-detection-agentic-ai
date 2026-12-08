# Lakeview dashboard materialization — final status

**Date:** 2026-12-08 · Free Edition dev workspace (catalog `workspace`).

## Verdict: PASS in dev (real .lvdash.json dashboards, structure-validated, 29/29 dataset SQL executed) — prod binding = PRODUCTION HANDOVER REQUIRED

## What was done (new this session)

1. **Dev UC schema** `workspace.fraud_platform_dev` created (isolated; the
   pre-existing `workspace.fraud_detection` schema was NOT touched) + managed
   volume `testdata`.
2. **Six controlled sample tables** with the same TX-DASH sample rows used
   for the earlier embedded-PG validation: `transactions` (4),
   `outbox_messages` (3), `investigations` (2), `decisions` (2),
   `model_predictions` (3), `kafka_events` (3). Sample data, clearly labeled
   — no real metrics implied.
3. **Four real Lakeview dashboards materialized** (the four former EMPTY
   placeholder files were overwritten in place):
   `deploy/dashboards/lakeview/{executive-overview, ingestion-command-center,
   agentic-ai-investigation, platform-reliability-observability}.lvdash.json`
   — 4 dashboards / 29 datasets / 30 widgets, each dataset SQL bound to
   fully-qualified `workspace`.`fraud_platform_dev`.`<table>` references,
   Databricks SQL dialect (INTERVAL 24 HOURS, date_trunc, unix_timestamp).
4. **All 29 dataset queries executed** against the dev UC tables: 29/29 OK
   (row counts returned; N/A note datasets render explicit N/A panels for
   Prometheus/Redis/LangGraph coverage that cannot exist in Databricks).

## Defect found & fixed

* `ag_duration` used `extract(epoch from (decided_at - created_at))` —
  INVALID on Databricks SQL (INVALID_EXTRACT_FIELD; Spark cannot extract
  epoch from an interval difference). Fixed to
  `unix_timestamp(decided_at) - unix_timestamp(created_at)` in BOTH the live
  dashboard file and `deploy/dashboards/lakeview/dashboard-definitions.json`;
  re-executed OK (escalate ≈ +3600s, close ≈ +7200s on the sample rows after
  the sample-ordering correction).

## Production handover

The prod versions must bind to the PROD catalog `fraud_detection` tables:
open each .lvdash.json and replace `workspace`.`fraud_platform_dev`.`<t>`
with the prod table bindings (the definitions JSON keeps unqualified names as
the schema contract). Authorization: prod workspace owner imports the files
into 7474654746348484. Rollback: delete the dashboard files — tables and
pipelines are untouched (dashboards are read-only consumers).
