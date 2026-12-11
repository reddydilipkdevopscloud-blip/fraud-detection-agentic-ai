# Databricks notebook source
# ruff: noqa: E402, F821  (notebook-source file: dbutils/spark are builtins,
#                         imports live in the cells that use them)
# MAGIC %md
# MAGIC # Retraining trigger (U6) - mode-aware, gated, single-flight
# MAGIC
# MAGIC **Status: AUTHORED, NOT DEPLOYED/NOT RUN.** Wraps
# MAGIC `src/fraud_platform/mlops/retraining.py` (the U6 trigger module) and
# MAGIC delegates ALL training/evaluation/registration to the existing gated
# MAGIC notebook `pipeline2/training_gates` - this wrapper never duplicates
# MAGIC training code or thresholds (the module parses the GATES dict from
# MAGIC that notebook and fails closed if it is unreadable).
# MAGIC
# MAGIC Trigger modes (widget `mode`, per-run - the module records which
# MAGIC one fired in every run record):
# MAGIC * `scheduled` - cadence owned by the Databricks job schedule
# MAGIC   (weekly cron placeholder, paused, in the orchestration DAB);
# MAGIC * `data-quality` (recommended default) - additionally requires the
# MAGIC   gold health check to PASS before anything runs;
# MAGIC * `manual` - operator-initiated via Run Now. A manual run goes
# MAGIC   through the SAME dataset validation and the SAME five gates -
# MAGIC   manual mode can never bypass either.
# MAGIC
# MAGIC Champion promotion and endpoint updates are NOT here and never
# MAGIC will be: they stay manual operator steps (docs/MODEL-LIFECYCLE.md).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Parameters

dbutils.widgets.text("mode", "data-quality")   # scheduled|data-quality|manual
dbutils.widgets.text("git_sha", "TODO-PROD")    # repo commit running this
dbutils.widgets.text("gold_table",
                     "fraud_detection.gold.fraud_features_v2")
dbutils.widgets.text("gates_path", "")         # default: repo checkout

MODE = dbutils.widgets.get("mode").strip()
GIT_SHA = dbutils.widgets.get("git_sha").strip()
GOLD_TABLE = dbutils.widgets.get("gold_table").strip()
GATES_PATH = dbutils.widgets.get("gates_path").strip() or None

if MODE not in ("scheduled", "data-quality", "manual"):
    raise ValueError(
        f"unknown trigger mode {MODE!r}; scheduled/data-quality/manual")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dataset health summary (gold) - the input to validation
# MAGIC
# MAGIC Bounded aggregate query over the gold table; every number the
# MAGIC validator sees is computed here - nothing is assumed healthy.

from pyspark.sql import functions as F

gold = spark.table(GOLD_TABLE)
row_count = gold.count()
label_col = "label"
fraud_rows = gold.where(F.col(label_col) == 1).count()
null_rate = (
    gold.where(F.col("amount").isNull() | F.col(label_col).isNull()).count()
    / row_count
    if row_count
    else 1.0
)

# Gold DQ health: mirrors the Pipeline-1 health report verdict when the
# table exists, else PASS is never assumed - the run declines.
try:
    health_row = spark.sql(
        "SELECT status FROM fraud_detection.dq.health_report "
        "ORDER BY generated_at DESC LIMIT 1"
    ).first()
    gold_health = health_row["status"] if health_row else "UNKNOWN"
except Exception:
    gold_health = "UNKNOWN"   # fail-closed: UNKNOWN != PASS

dataset_summary = {
    "dataset_version": f"{GOLD_TABLE}@{row_count}",
    "row_count": row_count,
    "fraud_rows": fraud_rows,
    "null_rate": float(null_rate),
    "gold_health": gold_health,
}
print("dataset summary:", dataset_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The gated trigger (single-flight; records every outcome)

import json

from fraud_platform.mlops import retraining

records = []


def record_sink(record):
    records.append(record.to_dict())
    # TODO-PROD: append-only persistence for retraining run records
    # (audit_events in the operational PG, or a
    # fraud_detection.ml.retraining_runs Delta table - requires the
    # platform DB/Delta table to exist in THIS workspace first; until
    # then records are printed below and retained in the job logs only).


trigger = retraining.RetrainingTrigger(
    MODE,
    gates_path=GATES_PATH,
    lock_path="/dbfs/tmp/fraud-platform/retraining.lock",
    git_sha=GIT_SHA,
    record_sink=record_sink,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Execute - training/registration delegated to training_gates
# MAGIC
# MAGIC `train_fn` runs the EXISTING gated notebook (which registers only
# MAGIC on all-pass and never promotes); it returns that notebook's
# MAGIC MLflow metrics. `register_fn` then VERIFIES the registration by
# MAGIC finding a model version created during this run - it registers
# MAGIC nothing itself. Any failure anywhere surfaces as the trigger
# MAGIC record's status (never a silent skip).

import time as _time

import mlflow
from mlflow.tracking import MlflowClient

MODEL_NAME = "fraud_random_forest"
STARTED_AT_MS = int(_time.time() * 1000)


def train_fn():
    # The gated training notebook (training_gates) - source of truth
    # for training, evaluation, gate decisions and registration.
    dbutils.notebook.run(  # noqa: F821 (notebook builtin)
        "../pipeline2/training_gates", 3600,
        {"gold_table": GOLD_TABLE, "git_sha": GIT_SHA,
         "max_rows": "500000"},
    )
    # training_gates logs its run under the notebook's MLflow experiment;
    # pick the latest run of this model and return its metrics.
    latest = mlflow.last_active_run()
    if latest is None:
        raise RuntimeError(
            "training_gates produced no MLflow run; cannot evaluate gates"
        )
    metrics = dict(latest.data.metrics)
    missing = [m for m in retraining.GATE_METRIC.values()
               if m not in metrics]
    if missing:
        raise RuntimeError(
            f"training metrics missing mandatory values: {missing}"
        )
    return metrics


def register_fn(record, metrics):
    # Verification only: training_gates registered on all-pass. Confirm
    # a model version was created during THIS trigger window.
    client = MlflowClient()
    versions = [
        v for v in client.search_registered_versions(f"name='{MODEL_NAME}'")
        if int(v.creation_timestamp) >= STARTED_AT_MS
    ]
    if not versions:
        raise RuntimeError(
            "gates passed but no model version was registered by "
            "training_gates; refusing to report completion"
        )
    version = max(versions, key=lambda v: v.version)
    return {"model_version": int(version.version),
            "mlflow_run_id": version.run_id}


record = trigger.execute(
    dataset_summary, train_fn=train_fn, register_fn=register_fn,
)
print(json.dumps(record.to_dict(), indent=2, default=str))
if record.status != retraining.STATUS_COMPLETED:
    dbutils.notebook.exit(  # noqa: F821 (notebook builtin)
        json.dumps({"status": record.status, "reason": record.reason})
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Defense-in-depth consistency check (post-run)
# MAGIC
# MAGIC If the trigger's own gate evaluation FAILED, no new model version
# MAGIC may exist - training_gates uses the same GATES. A version found
# MAGIC here means two sources of truth disagreed: raise loudly rather
# MAGIC than let a gate-failed model ship.

if record.status == retraining.STATUS_GATES_FAILED:
    client = MlflowClient()
    leaked = [
        v.version for v in client.search_registered_versions(
            f"name='{MODEL_NAME}'")
        if int(v.creation_timestamp) >= STARTED_AT_MS
    ]
    if leaked:
        raise RuntimeError(
            f"CONSISTENCY VIOLATION: trigger gates failed but model "
            f"versions {leaked} were registered - quarantine and review"
        )
    print("consistent: gates failed, nothing registered")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Manual operator steps that are deliberately NOT automated
# MAGIC
# MAGIC 1. Review the new `fraud_random_forest` version + its MLflow run.
# MAGIC 2. Set the `champion` alias (manual promotion decision).
# MAGIC 3. Update serving endpoint `fraud-detection-serving`.
# MAGIC 4. Rollback runbook: docs/MODEL-LIFECYCLE.md.
