# Redis HA — primary + replica + Sentinel (HPA Phase 4)

**Status:** IMPLEMENTED BUT NOT RUNTIME-TESTED (structure + unit tests pass;
drills need a Docker host). The existing GKE read-replica overlay
(`deploy/k8s/gke/redis-ha/`, authored 2026-12-07/08) is PRESERVED untouched;
nothing here deploys to GKE.

## Isolated dev topology (fraud-platform-ha project)

| Node | Host port | Notes |
| --- | --- | --- |
| redis-ha-primary | 6380 | `--appendonly yes`, persistent `ha-redis-primary-data` volume (authoritative store) |
| redis-ha-replica | 6381 | `--replicaof redis-ha-primary 6379 --replica-read-only yes`, ephemeral by design (restart = full resync) |
| redis-ha-sentinel-{1,2,3} | 26380-26382 | quorum 2/3 on master name `fraudmaster`, down-after 5s, failover-timeout 30s |
| ha-redis-{primary,replica}-exporter | 9130/9131 | oliver006/redis_exporter:v1.66.0 (same image as the GKE overlay) |

The application Redis (project `fraud-platform`, service `redis`, port 6379,
the Celery broker) is **never referenced** — isolated project and network.

## Design decision: Sentinel in dev only

`docs/REDIS-SCALING.md` §8 deferred Sentinel for GKE (manual promotion
runbook there — deliberate, unchanged). For the ISOLATED dev environment
this HPA work adds Sentinel-based failover because it is disposable: the
drill validates promotion semantics (role switch, link re-establishment,
write continuity) without any production exposure. Sentinel is NOT proposed
for the GKE topology; that remains the documented manual-promotion design.

## Drill runbook

    # Phase A: replication + sentinel health (no changes)
    scripts/redis-ha-drill.sh
    # Phase B: + disposable primary failure + automatic promotion
    scripts/redis-ha-drill.sh --failover

PASS criteria (the script asserts each and exits non-zero on any failure):
1. primary `role:master`; replica `role:slave`, `master_link_status:up`;
2. a write on the primary is readable on the replica;
3. all 3 sentinels resolve `fraudmaster` to the same address;
4. stopping the primary triggers automatic Sentinel failover (<= 60s);
5. the promoted node is a **writable** master;
6. the old primary rejoins as a replica (`master_link_status:up`).

End state after `--failover`: topology is swapped (replica is now master).
That is the documented drill end state; reset with
`docker compose -f deploy/docker/docker-compose.ha.yml down -v`.

## Exporters + monitoring

Both exporters are scraped by the `ha-redis-exporters` job added to
`deploy/prometheus/prometheus.yml` (via `host.docker.internal:9130/9131`,
honest-DOWN until both stacks run on the same host). Alert rules:
`RedisHaExporterDown`, `RedisHaReplicaLinkDown` (`deploy/prometheus/alerts.yml`,
group `ha-infrastructure`). See monitoring-and-alerting.md.

## What is verified where

| Claim | Evidence |
| --- | --- |
| compose topology, exporter image parity, healthcheck gates | UNIT_TEST (test_ha_infrastructure.py, passing) |
| replication, sentinel failover, promotion | WAITING FOR RUNTIME (runbook above) |
| GKE overlay behaviour | unchanged from 2026-12-07/08 status (PARTIAL, operator handover) |
