# Data Quality — medallion DQ layer (U1/U2)

**Status: authored in the dev repo. Offline validation (compile/parse)
is recorded in IMPLEMENTATION_TRACKER.md's 2026-12-08 U1–U5 entry.
NOT DEPLOYED.** Delivered per the read-only audit
`docs/MLOPS-UPGRADE-AUDIT.md` §7.2 items 1–2 (its gap analysis remains
the source for what these artifacts cover).

## What was delivered

| Artifact | Covers (audit gap) |
| --- | --- |
| `deploy/databricks/pipeline1/dq_pack.sql` | Run registry + rejected-record quarantine + watermark tables; Bronze→Silver→Gold reconciliation view with configurable thresholds in ONE CTE; health-report view (one row per expectation per run, PASS/FAIL) |
| `deploy/databricks/pipeline1/ingestion_incremental.py` | Auto Loader incremental file tracking + checkpoint recovery (interrupted runs resume, never re-ingest committed files), batch (`trigger(availableNow=True)`) vs stream modes, bounded microbatches, duplicate protection, schema-drift capture via `rescuedDataColumn` |

## Operator import (prod workspace 7474654746348484 only)

1. Resolve the `TODO-PROD` placeholders first (bronze/silver table names,
   gold primary key, source format, key columns) from the prod job
   definitions — these are **[UNVERIFIED-PROD]** from the dev workspace
   (audit §8 item 1: export job/pipeline definitions to verify).
2. Run `dq_pack.sql` once (idempotent).
3. Import `ingestion_incremental.py` as a notebook; set the widgets;
   attach it as the Bronze task in the existing job — do NOT create a
   second source of truth; the existing Bronze/Silver/Gold jobs stay
   authoritative for their layers.
4. Wire `fraud_detection.dq.health_report` into the job as a post-run
   gate task and alert channel.

## Verification SQL (after first prod run)

```sql
SELECT * FROM fraud_detection.dq.health_report;   -- expect all PASS
SELECT * FROM fraud_detection.dq.reconciliation;  -- loss rates within
                                                   -- thresholds
```

## Rollback

```sql
DROP SCHEMA fraud_detection.dq CASCADE;  -- removes this pack only;
                                         -- bronze/silver/gold untouched
```

## Non-negotiables honoured

* Additive only — new `dq` schema; no existing table modified.
* Incremental only — no default reprocessing of the 6.36M-row PaySim
  source; queries read aggregates, never rewrite history.
* No fabricated metrics — DQ rows exist only after the operator runs
  the pack in prod; until then `dq.runs` is empty by design.
