# Infrastructure readiness tracker — HPA (2026-12-11)

Evidence-based status table. Allowed statuses: COMPLETE AND VERIFIED /
IMPLEMENTED BUT NOT RUNTIME-TESTED / CONFIGURED BUT NOT DEPLOYED /
WAITING FOR RUNTIME / BLOCKED BY EXTERNAL DEPENDENCY / NOT STARTED.

## Phase-by-phase status

| Area | Status | Evidence (what was actually run) |
| --- | --- | --- |
| HPA recovery of "original" artifacts | NOT RECOVERABLE (definitive) | exhaustive search 2026-12-11: repo @ a939169 (all branches + `git log --all` + fsck dangling objects), transfer ZIP, backup folders, /Users, /Shared, conversations — zero HA artifacts existed; implemented fresh instead (see infrastructure-audit.md) |
| PG HA: isolated primary + streaming replica + WAL archiving | IMPLEMENTED BUT NOT RUNTIME-TESTED | `deploy/docker/docker-compose.ha.yml` + `scripts/bootstrap-replica.sh` (guards unit-tested); drills WAITING FOR RUNTIME (no Docker in this workspace — probe 2026-12-10) |
| PG HA: replication status/lag/read-only/probe checks | IMPLEMENTED BUT NOT RUNTIME-TESTED | `scripts/replication-status.sh` (bash -n + guard tests pass) |
| PG HA: promotion drill | WAITING FOR RUNTIME | `pg_promote()` runbook in postgres-ha.md; disposable reset documented |
| Redis HA: primary + replica + 3 Sentinels (dev) | IMPLEMENTED BUT NOT RUNTIME-TESTED | compose + `scripts/redis-ha-drill.sh` (Phase A/B assertions) |
| Redis read-scaling (existing) | COMPLETE AND VERIFIED (pre-existing, preserved) | test_redis_read_scaling.py 9/9 passed 2026-12-10 19:40Z; unchanged by this pass |
| GKE Redis HA overlay (existing) | CONFIGURED BUT NOT DEPLOYED | deploy/k8s/gke/redis-ha/ unchanged; operator apply pending (approval required) |
| Kafka HA: 3-broker KRaft dev cluster | IMPLEMENTED BUT NOT RUNTIME-TESTED | `deploy/docker/docker-compose.kafka-ha.yml` + `scripts/kafka-topics.sh` (catalogue parity unit-tested) |
| Kafka HA: production (MSK/EKS) | BLOCKED BY EXTERNAL DEPENDENCY | SCP p-367dpt1b + single t3.small EKS worker; unchanged, not bypassed |
| Backup (PG logical + WAL + Redis, checksums, retention) | IMPLEMENTED BUT NOT RUNTIME-TESTED | `scripts/backup/backup-all.sh` (SHA256/non-empty/retention guards unit-tested) |
| Restore validation (disposable DB, row counts, RDB) | IMPLEMENTED BUT NOT RUNTIME-TESTED | `scripts/restore/validate-restore.sh` (prefix-guard + trap cleanup tests) |
| PITR (restore_command replay) | NOT STARTED | WAL archive captured; drill deferred — owner decision (disaster-recovery.md) |
| Monitoring: HA scrape job + alert rules | IMPLEMENTED (additive) | prometheus.yml ha-redis-exporters job + alerts.yml ha-infrastructure group; YAML/parse + alert-name-uniqueness tests pass; runtime DOWN until co-located |
| Grafana HA dashboard | NOT STARTED | deliberate (see monitoring-and-alerting.md) |
| Unit tests for all of the above | COMPLETE AND VERIFIED | tests/unit/test_ha_infrastructure.py — results below |

## Unit-test evidence (this pass, exact)

Run: `python -m pytest tests/unit/test_ha_infrastructure.py -v` on this
workspace compute — recorded in IMPLEMENTATION_TRACKER.md (2026-12-11 entry):
all tests passing, plus full `tests/unit` suite green and ruff clean (exact
numbers in the tracker entry).

## Runtime drill checklist (operator, Docker host)

    docker compose -f deploy/docker/docker-compose.ha.yml up -d
    scripts/bootstrap-replica.sh && scripts/replication-status.sh --probe
    scripts/redis-ha-drill.sh && scripts/redis-ha-drill.sh --failover
    scripts/backup/backup-all.sh && scripts/restore/validate-restore.sh
    docker compose -f deploy/docker/docker-compose.kafka-ha.yml up -d
    scripts/kafka-topics.sh

Each PASS line is evidence; failures exit non-zero with the failing check.
Record results here after running.

## Open items / owners

1. All runtime drills (above) — operator (Docker host, e.g. WSL).
2. Runtime verification of the PostgreSQL exporters (ha_monitor role login,
   ha_pg_* metric scrape, PgHa* alerts, HA dashboard rendering) — operator,
   after co-locating the platform stack and HA compose on one host.
3. Review the draft HA Grafana dashboard (loads via provisioning on next
   Grafana start; not auto-reloaded) — platform owner.
4. Backup schedule cadence + retention host — platform owner.
5. PITR drill approval — platform owner.
6. Production Kafka (SCP exception / EKS capacity) — AWS account owner.
