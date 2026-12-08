# Orchestration execution acceptance — bundle fragment

**Date:** 2026-12-08 · Free Edition dev workspace.

## Verdict: PARTIAL — CLI schema validation now CLEAN (0 warnings); deploy = PRODUCTION HANDOVER REQUIRED

## Executed evidence

`databricks bundle validate` was run against
`deploy/databricks/orchestration/databricks.yml` (dev workspace). Findings
and outcome:

* Initial run surfaced **two real schema defects** (see below) plus the
  expected terminal error `unable to define default workspace root: bundle
  name not defined` — CORRECT for a `resources:` fragment that is merged
  into the prod bundle (it is not and never was a standalone bundle).
* After the fixes, `bundle validate` reports **zero warnings**; only the
  by-design bundle-name error remains.
* Structural assertions (python, on the parsed YAML): 2 jobs; chain
  p1_bronze_ingest → p1_dq_gate → p2_gated_retrain via depends_on;
  max_concurrent_runs = 1 on both jobs (safe reruns); DQ-gate retry = 0
  (fail closed); bronze retry = 1; retrain retry = 0; pipeline3 daily 06:00
  UTC schedule; on_failure emails present.

## Defects found & fixed (in the fragment itself)

1. **Task-level `retries:` is NOT a valid field** — the CLI flagged it as
   unknown on all 4 tasks; on a prod import it would be silently DROPPED
   (the bronze single-retry intent would vanish, and the gate's explicit
   fail-closed "no blind retry" would be implicit only). First fix attempt
   `max_task_retry_attempts` was ALSO rejected by the CLI (not guessed
   further); the authoritative `/api/2.2/jobs/create` schema was then read
   directly: the correct task field is **`max_retries`** (+ optional
   `min_retry_interval_millis`). Applied; re-validate = clean.
2. **`sql_task.parameters` was a sequence** — bundles require map form.
   Removed the placeholder sequence; the TODO-PROD note now specifies map
   form for when the gate SQL is authored.

## Production handover

Merge the fragment into the prod bundle, resolve the TODO-PRODs (notebook
paths post-import, SQL warehouse, gate SQL, email, existing-job wrapping),
then `databricks bundle validate` (expect clean) and `bundle deploy -t <prod>`
from the PROD workspace only. Authorization: prod workspace owner. Rollback:
`bundle destroy` / delete the two jobs — jobs are wrappers; notebooks,
tables, and endpoints are untouched.
