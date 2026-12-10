# Kubernetes storage and HA manifests — status (HPA Phase 7 context)

**Status:** NO NEW K8S MANIFESTS. The GKE read-replica Redis overlay authored
2026-12-07/08 is PRESERVED and remains the only K8s HA artifact; nothing was
applied, changed or deployed to any cluster in this HPA pass (explicit
constraint: no GKE deploy without approval).

## Existing K8s HA artifacts (unchanged)

`deploy/k8s/gke/redis-ha/`:
* `32-redis-replicas.yaml` — StatefulSet, 2× read-only replicas, ephemeral
  storage (deliberate: resync-on-restart), oliver006/redis_exporter:v1.66.0
  sidecars, readiness gated on `master_link_status:up`;
* `33-primary-exporter.yaml` — exporter sidecar for the primary;
* `34-podmonitoring.yaml` — GKE PodMonitoring scrape;
* `35-networkpolicy.yaml` — replication traffic isolation;
* `README.md` — manual-promotion runbook (Sentinel deliberately deferred
  there; see redis-ha.md §Design decision).

## Storage classes relevant to HA (operator context)

* GKE: standard-rwo (balanced PD) for the primary's PVC (existing) — replicas
  intentionally ephemeral; persisting them would need a storage-class decision
  and a cost review (capacity-and-cost-analysis.md).
* Compose dev (new): named volumes `ha-pg-primary-data`, `ha-wal-archive`,
  `ha-redis-primary-data` are persistent; `ha-pg-replica-data` and the Redis
  replica are intentionally reset-able (bootstrap/rebuild paths exist).

## PostgreSQL on K8s
NOT STARTED — no Postgres operator/StatefulSet is authored for GKE. The
dev-streaming-replica implementation (postgres-ha.md) is the reference design
for a future GKE deployment (Cloud SQL/AlloyDB evaluation recommended first;
see capacity-and-cost-analysis.md). Deliberately out of scope: no unapproved
cluster changes.

## Kafka on K8s / MSK
NOT STARTED — unchanged blockers: Organizations SCP `p-367dpt1b` denies MSK
discovery; EKS `fraud-platform-sydney` capacity (single t3.small) cannot run
3 brokers. The three-broker dev compose (kafka-ha.md) is the HA reference
until production capacity is approved.
