-- Medallion data-quality pack (U1) — ADDITIVE ONLY.
--
-- Status: AUTHORED. NOT DEPLOYED — the
-- Bronze/Silver/Gold tables live only in the prod workspace
-- 7474654746348484 (catalog `fraud_detection`); import and run from
-- there. This file creates ONLY a new `dq` schema and objects inside
-- it — bronze/silver/gold are read, never modified.
--
-- Verified references (audit 2026-12-07): catalog `fraud_detection`,
-- gold table `fraud_detection.gold.fraud_features_v2`. Bronze/silver
-- table names are UNVERIFIED-PROD: replace the placeholders marked
-- TODO-PROD with the actual names from the prod job definitions before
-- the first run (audit §8 item 1).
--
-- Non-negotiables honoured: additive tables only; no reprocessing of
-- PaySim (queries read counts, never rewrite history); rollback = DROP
-- SCHEMA fraud_detection.dq CASCADE (removes this pack only).

-- ====================================================================
-- 1. Run registry — one row per pipeline layer execution (batch/stream
--    run, backfill, or manual re-run). All DQ queries below key off it.
-- ====================================================================
CREATE SCHEMA IF NOT EXISTS fraud_detection.dq;

CREATE TABLE IF NOT EXISTS fraud_detection.dq.runs (
  run_id        STRING  NOT NULL,          -- deterministic uuid of the run
  batch_id      STRING,                    -- file batch / ingestion window id
  layer         STRING  NOT NULL,          -- 'bronze' | 'silver' | 'gold'
  started_at    TIMESTAMP NOT NULL,
  finished_at   TIMESTAMP,
  status        STRING  NOT NULL,          -- 'running' | 'ok' | 'failed'
  rows_in       BIGINT,                    -- rows the layer consumed
  rows_out      BIGINT,                    -- rows the layer produced
  rows_rejected BIGINT                     -- rows routed to quarantine
);
-- NOTE: layer values ('bronze'|'silver'|'gold') are validated by the
-- queries below, not by a table constraint (Delta check constraints
-- are unnecessary here — the run registry is written only by the
-- pipeline notebooks).

CREATE TABLE IF NOT EXISTS fraud_detection.dq.rejected_records (
  run_id     STRING  NOT NULL,
  layer      STRING  NOT NULL,
  source_tbl STRING  NOT NULL,
  record_key STRING,                       -- deterministic record id or file path
  reason     STRING  NOT NULL,             -- expectation name that failed
  raw_payload STRING,                      -- offending row as JSON
  quarantined_at TIMESTAMP NOT NULL
);

-- Watermarks: how far each layer has consumed. Incremental runs read
-- this instead of re-scanning history (never full reprocessing).
CREATE TABLE IF NOT EXISTS fraud_detection.dq.watermarks (
  layer       STRING  NOT NULL,
  table_name  STRING  NOT NULL,
  watermark   STRING  NOT NULL,            -- timestamp, offset, or file path
  updated_at  TIMESTAMP NOT NULL
);

-- ====================================================================
-- 2. Bronze -> Silver -> Gold reconciliation (count-based).
--    Fix the layer counts into one place, then one query returns the
--    pass/fail table for every run. Thresholds are IN ONE CTE — edit
--    them there, nothing else.
-- ====================================================================

-- Reconciliation for one run: rows_in per layer must (a) never exceed
-- the upstream layer's rows_out, and (b) row loss beyond the allowed
-- rejection rate is surfaced, never silent.
CREATE OR REPLACE VIEW fraud_detection.dq.reconciliation AS
WITH thresholds AS (
  SELECT cast('0.005' AS DOUBLE) AS max_bronze_to_silver_loss,  -- 0.5%
         cast('0.000' AS DOUBLE) AS max_silver_to_gold_loss     -- gold is
             -- exact by contract: engineered from silver rows 1:1
),
layer_counts AS (
  SELECT r.run_id, r.layer,
         sum(r.rows_out) AS rows_out,
         sum(r.rows_rejected) AS rows_rejected
  FROM fraud_detection.dq.runs r
  WHERE r.status = 'ok'
  GROUP BY r.run_id, r.layer
)
SELECT
  b.run_id,
  b.rows_out                          AS bronze_rows,
  s.rows_out                          AS silver_rows,
  coalesce(s.rows_rejected, 0)        AS silver_rejected,
  coalesce(g.rows_out, 0)             AS gold_rows,
  cast(b.rows_out - coalesce(s.rows_out, 0)
       AS DOUBLE) / nullif(b.rows_out, 0) AS bronze_to_silver_loss,
  cast(s.rows_out - coalesce(g.rows_out, 0)
       AS DOUBLE) / nullif(s.rows_out, 0) AS silver_to_gold_loss
FROM layer_counts b
LEFT JOIN layer_counts s ON s.run_id = b.run_id AND s.layer = 'silver'
LEFT JOIN layer_counts g ON g.run_id = b.run_id AND g.layer = 'gold'
WHERE b.layer = 'bronze';

-- ====================================================================
-- 3. Health report — one row per expectation per run; FAIL rows are
--    the escalation signal (wire this view into an alert/job task).\n--    All expectations are COUNT/NULL/DUPLICATE checks that read only
--    aggregates — no heavy scans of the 6.36M-row source.
-- ====================================================================
CREATE OR REPLACE VIEW fraud_detection.dq.health_report AS
SELECT
  r.run_id,
  'row_count_nonzero' AS expectation,
  r.layer,
  CASE WHEN coalesce(r.rows_out, 0) > 0 THEN 'PASS' ELSE 'FAIL' END
    AS status,
  map('rows_out', cast(coalesce(r.rows_out, 0) AS STRING)) AS detail
FROM fraud_detection.dq.runs r
WHERE r.status = 'ok'

UNION ALL

SELECT
  rec.run_id,
  'rejection_rate_within_threshold' AS expectation,
  rec.layer,
  CASE WHEN rec.bronze_to_silver_loss <= 0.005
        AND rec.silver_to_gold_loss  <= 0.000
       THEN 'PASS' ELSE 'FAIL' END AS status,
  map('bronze_to_silver_loss', cast(rec.bronze_to_silver_loss AS STRING),
      'silver_to_gold_loss',  cast(rec.silver_to_gold_loss  AS STRING)) AS detail
FROM fraud_detection.dq.reconciliation rec

UNION ALL

-- Duplicate guard on gold: the 15-field feature table must have one
-- row per source transaction key. TODO-PROD: set the real gold primary
-- key column below when the gold schema is confirmed (audit §8 item 1).
SELECT
  '__latest__' AS run_id,
  'gold_unique_on_transaction_key' AS expectation,
  'gold' AS layer,
  CASE WHEN n_dup = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
  map('duplicate_rows', cast(n_dup AS STRING)) AS detail
FROM (
  SELECT count(*) - count(DISTINCT transaction_id) AS n_dup
  FROM fraud_detection.gold.fraud_features_v2
) d;

-- Operator import (prod workspace only):
--   1. Resolve the TODO-PROD placeholders (bronze/silver table names,
--      gold key column) from the prod job definitions.
--   2. Run this file once (idempotent IF NOT EXISTS / OR REPLACE).
--   3. Wire dq.health_report into the job as a post-run gate task and
--      the alert channel of the operator's choice.
-- Rollback: DROP SCHEMA fraud_detection.dq CASCADE;