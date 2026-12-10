# Disaster recovery runbook (HPA Phase 6)

**Status:** IMPLEMENTED BUT NOT RUNTIME-TESTED — the drills below are the
exact commands for the operator's Docker host; none has been executed in
the authoring workspace (no Docker there; verified).

## Scope tiers

1. **Isolated HA environment (fraud-platform-ha)** — fully scripted below.
2. **GKE production** — operator-side, unchanged from existing handover docs
   (`deploy/k8s/gke/redis-ha/README.md`, `docs/GKE_DEPLOYMENT.md`); no new
   cluster automation is added here.

## RPO / RPO-artifact map (dev)

| Data | Backup artifact | Cadence | RPO |
| --- | --- | --- | --- |
| PostgreSQL (logical) | `postgres-<db>.dump` | per `backup-all.sh` run | since last backup |
| PostgreSQL (physical WAL) | `wal_archive/` | continuous (`archive_command`) + snapshot at backup time | WAL since last archive copy |
| Redis | `redis-dump.rdb` (+ AOF on the live volume) | per `backup-all.sh` run | since last backup |

## DR drill: full environment rebuild from backup

    # 0) verify a restorable backup exists (checksums + restore + row counts)
    scripts/restore/validate-restore.sh
    # 1) destroy the disposable HA environment deliberately
    docker compose -f deploy/docker/docker-compose.ha.yml down -v
    docker compose -f deploy/docker/docker-compose.kafka-ha.yml down -v
    # 2) rebuild from scratch
    docker compose -f deploy/docker/docker-compose.ha.yml up -d pg-ha-primary redis-ha-primary
    # 3) restore the PostgreSQL dump into the fresh primary
    docker compose -f deploy/docker/docker-compose.ha.yml exec -T \
      -e PGPASSWORD=ha-drill-only pg-ha-primary \
      pg_restore -U ha_admin -d fraud_ha --no-owner --no-privileges \
      backups/ha/<timestamp>/postgres-fraud_ha.dump
    # 4) restore Redis keys
    docker cp backups/ha/<timestamp>/redis-dump.rdb \
      $(docker compose -f deploy/docker/docker-compose.ha.yml ps -q redis-ha-primary):/data/dump-restore.rdb
    docker compose -f deploy/docker/docker-compose.ha.yml exec -T redis-ha-primary \
      sh -c 'redis-cli --rdb /data/dump-restore.rdb 2>/dev/null | tail -1 || redis-check-rdb /data/dump-restore.rdb'
    # 5) rebuild replicas + sentinels + exporters, verify
    docker compose -f deploy/docker/docker-compose.ha.yml up -d
    scripts/bootstrap-replica.sh && scripts/replication-status.sh --probe
    scripts/redis-ha-drill.sh

## DR drill: Kafka topic rebuild

    docker compose -f deploy/docker/docker-compose.kafka-ha.yml down -v
    docker compose -f deploy/docker/docker-compose.kafka-ha.yml up -d
    scripts/kafka-topics.sh        # recreates the full catalogue with RF=3

(Kafka data replay is deliberately NOT claimed: dev topics are disposable;
platform events are recoverable from PostgreSQL via the existing bridge/outbox.)

## Failover events (summary — details in postgres-ha.md / redis-ha.md)
* PostgreSQL: `pg_promote()` on the replica (disposable drill, reset after).
* Redis: Sentinel automatic failover (`redis-ha-drill.sh --failover`).
* Kafka: ISR shrinks to 2 with one broker down; no action needed for
  continued `acks=all` writes; restart the broker to rejoin.

## Next actions (owners)
1. Operator (Docker host): execute both drills above; record outputs in
   `infrastructure-readiness.md`.
2. Platform owner: decide scheduled backup cadence + artifact retention host
   (nothing is scheduled today — deliberate).
3. Platform owner: approve PITR drill (clone primary datadir from
   `pg_basebackup` + `restore_command` replay to target time) — the WAL
   archive is already captured by `archive_command`.
