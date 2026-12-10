# Infrastructure audit — HPA (High Availability and Persistence Architecture)

**Date:** 2026-12-11 · Branch `kafka/real-broker-path` @ `a939169` · Audit: read-only, evidence-based.

## Audit verdict before this work

An exhaustive search (all 4 remote branches + full Git history + dangling
objects, workspace filename and content search, backup folders, the Dec-2026
transfer ZIP, `/Users`, `/Shared`, and prior conversation history) found that
**no HA implementation artifacts existed anywhere reachable**: no
`docker-compose.ha.yml`, no replica/bootstrap/backup/restore scripts, no
`docs/infrastructure/`, no Sentinel configuration, no multi-broker Kafka
configuration. The only HA work already in the repository at `a939169`:

| Existing artifact | State at a939169 |
| --- | --- |
| `deploy/k8s/gke/redis-ha/` (5 files: 2 read replicas + exporters + PodMonitoring + NP) | authored, YAML-validated, never applied to a cluster |
| `deploy/docker-compose.kafka.yml` | single-broker KRaft dev compose (RF=1), untouched |
| `deploy/prometheus/{prometheus,alerts}.yml` | app + redis-exporter scraping/alerting, no HA targets |
| `docs/REDIS-SCALING.md` + status docs | design + honest PARTIAL/BLOCKED verdicts |
| Unit tests (redis read-scaling, kafka client construction, kafka-live self-skip suite) | passing (9/9, 6, 5-skip verified 2026-12-10) |

**Conclusion:** the HPA work described as "previously created" was NOT
recoverable from this workspace or the Git repository (most plausibly it
lived in the Free Edition dev workspace, which sessions here cannot reach).
It was therefore **implemented fresh** (Phases 3-7 of the HPA task) in the
isolated development configuration — no existing file was modified except
the two additive monitoring files and the implementation tracker.

## What this run added (all new files)

* `deploy/docker/docker-compose.ha.yml` — isolated `fraud-platform-ha`
  project: PostgreSQL primary + streaming replica, WAL archive volume,
  Redis primary + replica + 3 Sentinels, 2 redis exporters.
* `deploy/docker/docker-compose.kafka-ha.yml` — isolated 3-broker KRaft
  cluster (quorum 3, RF=3, min.insync.replicas=2).
* `scripts/{bootstrap-replica,replication-status,redis-ha-drill,kafka-topics}.sh`
  and `scripts/backup/backup-all.sh`, `scripts/restore/validate-restore.sh`.
* `docs/infrastructure/` — this suite (10 documents).
* `tests/unit/test_ha_infrastructure.py` — structural + syntax + catalogue
  pinning tests (all passing; see infrastructure-readiness.md).
* Additive: `deploy/prometheus/prometheus.yml` (ha-redis-exporters job),
  `deploy/prometheus/alerts.yml` (ha-infrastructure group),
  `IMPLEMENTATION_TRACKER.md` entry.

## Runtime constraint (verified, not assumed)

The authoring workspace (7474654746348484) runs on serverless compute with
**no Docker daemon, no containerd/podman, no kubectl/gcloud/aws CLI, no
redis-server/psql/pg_basebackup binaries** (fresh probe 2026-12-10 19:4xZ
UTC). Every runtime drill is therefore WAITING FOR RUNTIME and must run on
the operator's Docker-capable host (e.g. WSL); exact commands are in each
doc below. Nothing here claims runtime success that was not demonstrated.
