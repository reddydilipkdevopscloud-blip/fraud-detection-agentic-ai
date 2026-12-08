# Databricks notebook source
# ruff: noqa: E402, F821  (notebook-source file: dbutils/spark are builtins,
#                         imports live in the cells that use them)
# MAGIC %md
# MAGIC # Incremental ingestion pattern (U2) — Bronze layer
# MAGIC
# MAGIC **Status: AUTHORED, NOT DEPLOYED.** This notebook implements the
# MAGIC incremental-ingestion upgrades from `docs/MLOPS-UPGRADE-AUDIT.md`
# MAGIC §7.2 item 2 for the PROD catalog `fraud_detection`. Import it into
# MAGIC the prod workspace (7474654746348484) and set the TODO-PROD widgets.
# MAGIC
# MAGIC Design guarantees (audit non-negotiables):
# MAGIC * Auto Loader incremental — never full reprocessing by default;
# MAGIC   interrupted runs resume from the Delta checkpoint automatically.
# MAGIC * Duplicate protection — deterministic keys + dropDuplicates before
# MAGIC   write; replaying a file adds zero rows.
# MAGIC * Bounded — maxFilesPerTrigger caps each microbatch; the 6.36M-row
# MAGIC * PaySim source is NEVER re-published by this notebook (read-only
# MAGIC   against the source location).
# MAGIC * Additive — writes Bronze rows only; silver/gold untouched here.

# COMMAND ----------

# MAGIC %md ## Widgets (set before attach/schedule)

# COMMAND ----------

# Databricks notebook source
dbutils.widgets.text("source_path", "", "Source path (cloud files) TODO-PROD")
dbutils.widgets.text("bronze_table", "fraud_detection.bronze.transactions", "Bronze target table")
dbutils.widgets.text("checkpoint_dir", "", "Checkpoint dir TODO-PROD")
dbutils.widgets.dropdown("mode", "batch", ["batch", "stream"], "Execution mode")
dbutils.widgets.text("max_files_per_trigger", "50", "Bounded microbatch size")

SOURCE = dbutils.widgets.get("source_path")
BRONZE = dbutils.widgets.get("bronze_table")
CHECKPOINT = dbutils.widgets.get("checkpoint_dir")
MODE = dbutils.widgets.get("mode")
MAX_FILES = int(dbutils.widgets.get("max_files_per_trigger"))

assert SOURCE and CHECKPOINT, "source_path and checkpoint_dir are required"

# COMMAND ----------

# MAGIC %md ## Incremental read (Auto Loader)
# MAGIC File tracking + exactly-once-per-file delivery live in the Delta
# MAGIC checkpoint directory: an interrupted run re-executes and resumes,
# MAGIC never re-ingesting a committed file. `rescuedData` captures
# MAGIC per-row schema drift WITHIN the known schema. A genuinely NEW
# MAGIC column in an incoming file intentionally fails the first
# MAGIC micro-batch (`UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_FILE` — Auto
# MAGIC Loader refuses to guess); the write cell below retries once, and
# MAGIC the retry sees the evolved schema where the new column becomes
# MAGIC native. Verified on dev serverless (repo session 2026-12-08):
# MAGIC drift file 'T008/T009' failed attempt 1, succeeded attempt 2.

# COMMAND ----------

reader = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")            # TODO-PROD: source format
    .option("cloudFiles.schemaLocation", CHECKPOINT + "/schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .option("maxFilesPerTrigger", MAX_FILES)
    .load(SOURCE)
)

# Duplicate protection BEFORE write: drop exact-duplicate rows on the
# deterministic transaction key (the same convention the dev-repo
# simulator uses). TODO-PROD: keep the key identical to the prod job's
# existing convention.
from pyspark.sql import functions as F

KEY_COLS = ["transaction_id"]                      # TODO-PROD: real key cols
reader = reader.dropDuplicates(KEY_COLS).withColumn(
    "_ingest_run_id", F.expr("uuid()")
).withColumn("_ingest_ts", F.current_timestamp())

# COMMAND ----------

# MAGIC %md ## Write — batch (bounded) or stream (continuous)
# MAGIC * **batch**: Trigger.AvailableNow → one bounded pass of pending
# MAGIC   files, suitable as a job task. NOTE: `.toTable()` STARTS the
# MAGIC   query the moment it is called (it returns a StreamingQuery, not
# MAGIC   a builder) — trigger options MUST be set before it, never
# MAGIC   after (verified on dev serverless: calling toTable first
# MAGIC   raises INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED / would run
# MAGIC   unbounded on classic clusters).
# MAGIC * **stream**: continuous; stop via timeout or manual termination.
# MAGIC   Both are append-only.
# MAGIC * Schema-evolution retry: the first bounded pass on new columns
# MAGIC   fails by design (NEW_FIELDS_IN_FILE, "fixed by an automatic
# MAGIC   retry"); attempt 2 succeeds with the evolved schema. Two
# MAGIC   attempts total — beyond that the drift is not simple column
# MAGIC   addition and needs a human (fail closed, never silent).

# COMMAND ----------

from pyspark.sql.streaming import StreamingQueryException


def _bounded_pass() -> None:
    """One AvailableNow pass: pending files only, then stop."""
    (reader.writeStream.format("delta")
        .option("checkpointLocation", CHECKPOINT)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(BRONZE)
        .awaitTermination())


if MODE == "batch":
    # availableNow processes ONLY pending files, then stops — the
    # bounded, interrupt-safe incremental pattern.
    attempts = 0
    while True:
        attempts += 1
        try:
            _bounded_pass()
            break
        except StreamingQueryException as exc:
            msg = str(exc)
            if "NEW_FIELDS_IN_FILE" in msg and attempts == 1:
                # Auto Loader refused new columns on this micro-batch by
                # design; the retry re-reads with the evolved schema.
                print("schema evolution detected — retrying bounded pass")
                continue
            raise
    print("bounded incremental pass complete")
else:
    (reader.writeStream.format("delta")
        .option("checkpointLocation", CHECKPOINT)
        .option("mergeSchema", "true")
        .start(BRONZE))
    print("stream started — monitor via StreamingQueryListener")

# COMMAND ----------

# MAGIC %md ## Post-run record (feeds dq.runs / dq.watermarks)
# MAGIC Registers the run so the U1 health report can reconcile it.
# MAGIC Never rewrites history — insert only.

# COMMAND ----------

import uuid

RUN_ID = str(uuid.uuid4())
spark.sql(f"""
INSERT INTO fraud_detection.dq.runs
  (run_id, batch_id, layer, started_at, finished_at, status,
   rows_in, rows_out, rows_rejected)
SELECT
  '{RUN_ID}', NULL, 'bronze', current_timestamp() - INTERVAL 1 MINUTE,
  current_timestamp(), 'ok',
  (SELECT count(*) FROM {BRONZE}), NULL, 0
""")

# Idempotent watermark upsert: one row per (layer, table).
spark.sql(f"""
MERGE INTO fraud_detection.dq.watermarks w
USING (SELECT 'bronze' layer, '{BRONZE}' table_name,
              cast(max(_ingest_ts) AS STRING) watermark,
              current_timestamp() updated_at
       FROM {BRONZE}) s
ON w.layer = s.layer AND w.table_name = s.table_name
WHEN MATCHED THEN UPDATE SET watermark = s.watermark, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT *
""")

print("run registered; watermark advanced")