# Production serving-audit migration — operator procedure

**Status: prepared + validated offline; NOT applied.** The development
workspace cannot reach the production PostgreSQL. Everything below is
the exact procedure for the operator with production access.

## What this is

The serving-audit lifecycle (pending inference rows, decision status
transitions) needs nine additive columns + one index on the EXISTING
`model_predictions` and `decisions` tables. The dev migration
(`migrations/versions/0004_serving_audit_lifecycle.py`) descends from
the Kafka migration `0003`, which production does NOT have (prod chain:
`0001 -> 0002`). `0004_serving_audit_lifecycle_prod.py` in this
directory is the same change re-pointed to descend from `0002` — apply
IT in production, never the dev chain (which would drag in the
`kafka_events` table).

Verified lineage (2026-12-08, from the repository files):

* dev: `0001 -> 0002 -> 0003(kafka_events) -> 0004(serving audit)`
* prod target: `0001 -> 0002 -> 0004_prod(serving audit)`

## Preconditions (verify each before proceeding)

1. `alembic current` on the production `fraud-platform` database shows
   `0002` (if it shows `0003`, STOP — the dev 0004 already fits).
2. Confirm the target is the OPERATIONAL `fraud-platform` database,
   NOT `databricks_postgres` (LangGraph checkpoints — out of scope).
3. No pending HITL review threads will be touched: this migration only
   adds columns; it reads/writes no application rows.

## Steps

```bash
# 0) Confirm where you are
kubectl config current-context   # must be the fraud-platform cluster
# 1) Backup (rollback anchor)
#    e.g. pg_dump of the fraud-platform database (full schema+data):
pg_dump -h <HOST> -U <USER> -d fraud-platform -F c -f fraud-platform-$(date +%F-%H%M).dump
# 2) Import the prod migration into the PRODUCTION checkout ONLY
#    (its migrations/versions/ must contain 0001 + 0002, NOT 0003/0004):
cp deploy/db/0004_serving_audit_lifecycle_prod.py \
   migrations/versions/0004_serving_audit_lifecycle_prod.py
# 3) Inspect, then apply
alembic upgrade head          # runs 0001..0002 (no-ops, already applied) -> 0004_prod
alembic current               # expect: 0004_prod (head)
# 4) Verify the additive schema (9 columns + 1 index, NO new tables)
psql -h <HOST> -U <USER> -d fraud-platform -c "\d model_predictions"
psql -h <HOST> -U <USER> -d fraud-platform -c "\d decisions"
psql -h <HOST> -U <USER> -d fraud-platform -c "\dt"   # kafka_events must NOT exist
# 5) Deploy the updated application (usual pipeline), then run
#    controlled TX-AUDIT-* test transactions and check:
psql -d fraud-platform -c "SELECT status, count(*) FROM model_predictions
  WHERE transaction_ref LIKE 'TX-AUDIT-%' GROUP BY status;"
#    expect pending -> ok|error transitions, request_id + timestamps set,
#    a killed-mid-inference attempt stays visible as 'pending'.
```

## Rollback

```bash
# application first (roll back the deployment), then:
alembic downgrade 0002       # drops the 9 columns + index (additive-only,
                             # so existing 0001/0002 data is untouched)
# or restore the pg_dump from step 1 for a full-database rollback.
```

## Validation already done (dev side, honest)

* The identical upgrade/downgrade body passes the full test suite
  (330 passed + 2 skipped, 0 failed — embedded PostgreSQL) via the dev
  chain; integration test `tests/integration/test_serving_audit.py`
  covers idempotency (duplicate requests do not create duplicate audit
  rows), failure visibility (error outcomes recorded, crash leaves
  pending rows), and decision-transition capture.
* The `0004_prod` lineage (0001 -> 0002 -> 0004_prod, WITHOUT 0003) was
  applied and downgraded on an embedded PostgreSQL: columns/index
  appear and disappear correctly and NO `kafka_events` table is created.
  See IMPLEMENTATION_TRACKER.md (2026-12-08) for the exact run.

## NOT done from here (requires production access)

* Backup creation, apply, TX-AUDIT-* verification, health check — all
  operator steps above.
* If production's actual `alembic current` differs from `0002`, STOP
  and re-derive the lineage before applying anything.


## Installed layout (2026-12-08, integration branch)

The production variant is now INSTALLED in the active script directory as
`migrations/versions/0004_serving_audit_lifecycle_prod.py` (single-head chain
`0001 -> 0002 -> 0004_prod -> 0005_kafka_events`, where 0005_kafka_events
imports the dev kafka_events consumer-audit table verbatim, re-pointed to
descend from 0004_prod), and the copy in `deploy/db/` is retained as the
verbatim handover reference. A regression test enforces byte-identity between
the two copies so they cannot drift. The migration has NOT been executed
anywhere; running `alembic upgrade` remains an owner-approved, backup-first
operation per this README.
