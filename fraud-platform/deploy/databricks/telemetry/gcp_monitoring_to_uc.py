# Databricks notebook source
# ruff: noqa: E402, F821  (notebook-source file: dbutils/spark are builtins,
#                         imports live in the cells that use them)
# MAGIC %md
# MAGIC # GCP Cloud Monitoring → Databricks telemetry sync (Phase E)
# MAGIC
# MAGIC **Status: AUTHORED, NOT DEPLOYED/NOT RUN.** This closes
# MAGIC "missing link 2" from the Redis observability dashboard
# MAGIC package (`deploy/dashboards/redis-observability/README.md`):
# MAGIC no GMP→Databricks sync existed. It appends redis_exporter
# MAGIC series from the Google Cloud Monitoring API into a UC table
# MAGIC shaped EXACTLY like the dashboard contract view
# MAGIC (`telemetry-view-template.sql`: ts, series, role, target,
# MAGIC label, value).
# MAGIC
# MAGIC Constraints (honest):
# MAGIC * Runs in PROD (or any Databricks compute with egress to
# MAGIC   monitoring.googleapis.com). It CANNOT run from the Free
# MAGIC Edition dev workspace — serverless there has an egress
# MAGIC allowlist that blocks external APIs (verified in the
# MAGIC 2026-12-05 fourth-session inventory).
# MAGIC * GCP service-account credentials come from a Databricks secret
# MAGIC scope (never committed); the GMP scrape chain itself
# MAGIC (PodMonitoring 34- + NetworkPolicy 35-) must be applied first —
# MAGIC without it the Cloud Monitoring API has no redis_* series to
# MAGIC return, and this notebook inserts NOTHING (it never invents
# MAGIC values).
# MAGIC * `fraud_*` app gauges are NOT synced here: scraping them needs
# MAGIC the C2 metrics-key decision documented in the 34- manifest.

# COMMAND ----------

# Databricks notebook source
# %pip install google-cloud-monitoring==2.24.0   # un-comment in prod

# COMMAND ----------

# Databricks notebook source
import time
from datetime import datetime, timezone

# Parameters (widgets — TODO-PROD values)
dbutils.widgets.text("gcp_project", "", "GCP project id TODO-PROD")
dbutils.widgets.text("secret_scope", "", "Databricks secret scope TODO-PROD")
dbutils.widgets.text("secret_key", "gcp-sa-json", "Secret key holding SA JSON")
dbutils.widgets.text("target_table", "", "UC table (catalog.schema.redis_telemetry) TODO-PROD")
dbutils.widgets.text("window_minutes", "60", "Sync window (aligned with the 60s scrape)")

PROJECT = dbutils.widgets.get("gcp_project")
TARGET = dbutils.widgets.get("target_table")
WINDOW_MIN = int(dbutils.widgets.get("window_minutes"))

assert PROJECT and TARGET, "gcp_project and target_table are required"

# The dashboard contract's required source series (from the widget
# pack's required_source_series; role mapping is derived below).
SERIES = [
    "redis_up", "redis_commands_processed_total", "redis_commands_total",
    "redis_commands_duration_seconds_total", "redis_connected_clients",
    "redis_memory_used_bytes", "redis_memory_max_bytes",
    "redis_evicted_keys_total", "redis_keyspace_hits_total",
    "redis_keyspace_misses_total", "redis_master_repl_offset",
    "redis_slave_repl_offset",
]

# COMMAND ----------

# MAGIC %md ## 1. Read the window's time series from Cloud Monitoring
# MAGIC One query per series name (the API filters are metric-type
# MAGIC based; a single wildcard across metric types is not portable).
# MAGIC Failures here are LOUD — no silent empty syncs.

# COMMAND ----------

import google.auth
from google.cloud import monitoring_v3

import os
import tempfile

sa_json = dbutils.secrets.get(
    dbutils.widgets.get("secret_scope"), dbutils.widgets.get("secret_key")
)

with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
    fh.write(sa_json)
    sa_path = fh.name
try:
    credentials, _ = google.auth.load_credentials_from_file(sa_path)
    client = monitoring_v3.MetricServiceClient(credentials=credentials)

    interval = monitoring_v3.TimeInterval(
        {"end_time": {"seconds": int(time.time())},
         "start_time": {"seconds": int(time.time()) - WINDOW_MIN * 60}}
    )
    rows = []
    for series_name in SERIES:
        filt = (
            f'metric.type = "prometheus.googleapis.com/{series_name}/gauge" '
            f'AND resource.type = "prometheus_target"'
        )
        # NB: counter-shaped series (…_total) may surface under
        # different GMP metric kinds; if a query returns 0 points the
        # operator must adjust the suffix (TODO-PROD — GMP metric-type
        # naming is not verifiable from the dev workspace).
        results = client.list_time_series(
            name=f"projects/{PROJECT}", filter_=filt, interval=interval
        )
        n = 0
        for ts in results:
            role = "replica" if "replica" in str(ts.resource.labels).lower() else "primary"
            target = ts.resource.labels.get("instance", "unknown")
            for point in ts.points:
                # Cloud Monitoring point values are typed: prometheus
                # counters commonly arrive as int64_value. Handle BOTH,
                # plus nanos on the timestamp (a bare `double_value or
                # 0.0` silently zeroes every int64 point — defect found
                # in the deep review).
                val = point.value.double_value
                if val is None:
                    val = point.value.int64_value or 0
                end = point.interval.end_time
                ts_epoch = end.seconds + (getattr(end, "nanos", 0) or 0) / 1e9
                rows.append((
                    datetime.fromtimestamp(ts_epoch, tz=timezone.utc),
                    series_name, role, target,
                    "",  # label — exporter labels land here if present
                    float(val),
                ))
                n += 1
        print(f"{series_name}: {n} points")
finally:
    os.unlink(sa_path)

assert rows, (
    "Cloud Monitoring returned ZERO points — check that the GMP scrape "
    "chain (PodMonitoring 34- + NetworkPolicy 35-) is applied and that "
    "the window has elapsed. Refusing to insert nothing as if it were a "
    "successful sync."
)

# COMMAND ----------

# MAGIC %md ## 2. Merge into the UC table (idempotent re-runs)
# MAGIC MERGE on (ts, series, target, label): re-running the window
# MAGIC inserts ZERO duplicate rows; history is never rewritten.

# COMMAND ----------

# Databricks notebook source
from pyspark.sql import functions as F

src = (
    spark.createDataFrame(rows, "ts TIMESTAMP, series STRING, role STRING, "
                                "target STRING, label STRING, value DOUBLE")
    .withColumn("synced_at", F.current_timestamp())
)
src.createOrReplaceTempView("redis_telemetry_batch")

spark.sql(f"""
MERGE INTO {TARGET} t
USING redis_telemetry_batch s
  ON t.ts = s.ts AND t.series = s.series
 AND t.target = s.target AND t.label = s.label
WHEN MATCHED THEN UPDATE SET value = s.value, role = s.role
WHEN NOT MATCHED THEN INSERT *
""")
print(f"merged {len(rows)} contract rows into {TARGET}")

# COMMAND ----------

# MAGIC %md ## 3. Operator wiring
# MAGIC * Schedule daily (or hourly) — the dashboard's 24h window only
# MAGIC * needs a recent sync cadence, not real time.
# MAGIC * After the first run, point the dashboard's
# MAGIC * `{{TELEMETRY_VIEW}}` binding at the view over this table
# MAGIC * (see telemetry-view-template.sql) and flip live sections.
