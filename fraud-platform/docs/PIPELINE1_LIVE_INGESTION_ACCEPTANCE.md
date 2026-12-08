# Pipeline 1 — live incremental ingestion acceptance (controlled run)

**Date:** 2026-12-08 · dev workspace, schema `workspace.fraud_platform_dev`.

## Verdict: PASS on dev (real Auto Loader run) — prod source = PRODUCTION HANDOVER REQUIRED (TODO-PROD widgets)

## Executed evidence (real, controlled 3-file sample — never the 6.36M source)

Run on dev serverless with the exact notebook pattern
(`deploy/databricks/pipeline1/ingestion_incremental.py`, dev-bound params):

* **run 1 (initial)**: 2 CSV batches (8 rows, 1 deliberate duplicate key)
  → 7 rows in `bronze_transactions`, 7 distinct keys (dropDuplicates on
  `transaction_id` proven).
* **run 2 (restart recovery, no new files)**: +0 rows — the Delta checkpoint
  persisted across query instances; committed files are never re-ingested.
* **run 3 (schema drift: new `new_flag` column)**: attempt 1 FAILED by design
  (`UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_FILE`, "fixed by an automatic
  retry"); retry succeeded → +2 rows, `new_flag` became a NATIVE column
  (0 rescued rows — the column evolved rather than being dropped to rescue).
* **run 4 (idempotency after drift)**: +0 rows.
* **DQ bookkeeping**: `fraud_platform_dev_dq.runs` row inserted +
  `watermarks` MERGE upsert (one row per layer/table) — the U1 pack logic,
  dev-bound, executes.

## Defects found & fixed (fixed in the notebook itself)

1. **`toTable()` started the stream immediately** (it returns a
   StreamingQuery, not a builder): the original batch cell called
   `.toTable(BRONZE).trigger(availableNow=True).start()` which can never
   work — on serverless it fails INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED;
   on classic clusters it would run unbounded. Fixed: trigger options set
   BEFORE `.toTable()`, `awaitTermination()` on the returned query.
2. **No retry on schema evolution**: the first bounded pass on new columns
   fails with NEW_FIELDS_IN_FILE by design; the notebook now retries ONCE
   (two attempts total; anything else is not simple column addition and
   fails closed for a human).
3. **Overstated markdown**: "rescuedData captures schema drift instead of
   failing the run" was FALSE for genuinely new columns (proven above);
   the cell docs now describe the actual two-attempt evolution behavior.

## Production handover

Import the notebook into prod, set TODO-PROD widgets (source_path — the
operator's bounded landing area, bronze_table
`fraud_detection.bronze.transactions`, checkpoint_dir, key columns), attach
as the Bronze task per `deploy/databricks/orchestration/databricks.yml`.
Authorization: prod workspace owner. Rollback: the job is a wrapper — stop
the task; bronze/checkpoint remain inspectable; `DROP TABLE` on the dev
test table only touches dev.
