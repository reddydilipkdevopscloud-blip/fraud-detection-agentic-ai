# Redis Read Scaling & High Availability — design, tests, runbook

**Date:** 2026-12-07 · **Repo session (Free Edition dev).** The GKE
cluster and its live Redis are operator-side; nothing in this session
touched them (no kubectl/redis binaries exist in the serverless test
environment — verified). Everything below is delivered as ready-to-apply
artifacts, validated where this environment allows (code tests + YAML
parse); cluster-side validation steps are documented for the operator.

## 1. Read-only infrastructure audit (findings)

* **Topology (deploy/k8s/09-redis.yaml base + gke/31-redis.yaml
  overlay):** ONE Redis 7-alpine Deployment `fraud-platform-redis`,
  `replicas: 1`, strategy `Recreate` (single writer on the RWO volume),
  PVC `redis-data` (1Gi; `standard-rwo` on GKE) with AOF persistence
  (`--appendonly yes`), Service `redis` (the name every broker URL
  depends on), ping probes, 100m/128Mi → 500m/512Mi, runAsUser 999,
  same-namespace NetworkPolicy on 6379. Docker Compose mirrors this
  (redis:7-alpine, AOF, `redisdata` volume).
* **Application Redis consumers (complete inventory, verified by grep):**
  1. Celery broker `redis://redis:6379/0` + result backend `/1`
     (config: `worker_mode`, `broker_url`, `result_backend`,
     `task_default_queue`; inline mode = no-Redis fallback).
  2. Scrape-time probes in `api/metrics.py`: REAL queue depth via LLEN
     + broker PING (`fraud_celery_queue_depth`, `fraud_broker_reachable`).
  That is ALL direct Redis usage — **no read-heavy cache paths exist
  today**, so "read scaling" is capacity for the Kafka-driven
  high-volume initiative, not a fix for existing hot reads.
* **Credentials:** none in Redis itself (no AUTH configured in either
  manifest); secrets live in app-level keys, not Redis.
* **Consistency requirements:** broker enqueue/dequeue and result
  reads are queue-correctness paths → PRIMARY only. Everything else in
  the platform (transactions, decisions, audit) persists to PostgreSQL
  — Redis loss degrades dispatch latency, never data.

## 2. Target topology (additive — nothing replaced)

```
                    writes (broker/backend, all consistency-sensitive)
  api / worker / beat ────────────────────────────► Service redis ──► Deployment
                                                      (UNCHANGED)     fraud-platform-redis
  ┌────────────────────────────────────────────────────┐   PRIMARY + PVC redis-data (AOF)
  │ redis-ha overlay (NEW, deploy/k8s/gke/redis-ha/)    │        ▲ --replicaof
  │  StatefulSet fraud-platform-redis-replicas (2 pods)  │─────────┘  async replication
  │  ├─ Service redis-replicas   (app READ endpoint)    │   exporter sidecars per pod
  │  └─ Service …-headless       (stable pod DNS)       │
  │  Deployment redis-primary-exporter (metrics)        │
  └────────────────────────────────────────────────────┘
```

Why primary–replica (not Cluster/Sentinel, not HPA):

* **Redis Cluster** shards across ≥3 masters — a migration with
  client-side routing changes and multi-slot keys for Celery; the
  workload (one broker queue) has no sharding need. Rejected.
* **Sentinel** adds 3 quorum pods + config split to run automated
  failover for a single-writer cache whose data is fully re-creatable
  from the outbox (platform durability lives in PostgreSQL). If RTO
  targets later demand it, the migration design is §8. Deferred.
* **HPA on Redis** is rejected: stateful single-writer role + HPA
  semantics (scale on CPU across identical pods) cannot express
  "add read replicas of a fixed primary", and a mid-resync replica
  is not a valid scaling unit. Topology-aware scaling = manual
  `kubectl scale statefulset` (documented) with a replication-sync
  gate before traffic.
* **Manual promotion runbook** (README §Failover) gives bounded RTO
  with zero new moving parts; during failover the outbox absorbs
  dispatch (PENDING + retries) — verified by existing tests
  (`test_outbox.py`, `test_worker.py`: nothing silently lost).

**Replicas are ephemeral by design** (`--replica-read-only yes`, no
PVC): only the primary's AOF is authoritative; a restarted replica
full-resyncs from the primary. No new PVCs are created.

## 3. Workload separation (enforced rules)

| Operation class | Endpoint | Why |
| --- | --- | --- |
| Celery broker enqueue/dequeue, result backend, all read-after-write | primary (`redis://redis:6379/{0,1}`) | async replication ⇒ stale reads possible; broker correctness is platform correctness |
| Health probes (PING per replica) | `redis-replicas` | read-only, staleness-irrelevant |
| Future read-heavy cache lookups | `redis-replicas` | explicitly allowed class; must tolerate staleness |
| Metrics export (exporter) | each pod directly | never affects app traffic |

Application surface (additive, default-inert): `FRAUD_REDIS_READ_URLS`
(comma-separated replica URLs; default empty = behavior identical to
before — verified by unit tests). The `/metrics` scrape gains exactly
one optional series family, `fraud_redis_replica_reachable{replica}`
(bounded host:port labels), wired in `api/app.py` → `render_metrics`.

### 3.1 Read-routing status: infrastructure-ready, application-INACTIVE

The complete consumer inventory (§1) shows the application has **no
read-heavy Redis operations today**. Consequently:

* **No read-client abstraction was implemented.** A replica-selecting,
 pooled, timeout-bounded client with primary fallback would be dead
 code with zero call sites — the task's own guard applies ("implement
 only where actual application use cases justify it"). The probe path
 in `metrics.py` is the only justified safe-read consumer and it is
 trivially a PING per configured endpoint.
* **What is ready now:** the `redis-replicas` Service (round-robin per
 new TCP connection — standard kube-proxy ClusterIP behavior, adequate
 for connection-per-request clients and pooled clients that reconnect;
 NOT per-op load balancing), the readiness staleness gate
 (`master_link_status:up` — a replica that lost its primary leaves the
 endpoints), read-only enforcement on the replicas, and the opt-in
 env var + probe series.
* **Activation rule for any future read path:** (1) the operation must
 tolerate stale data (no read-after-write, no queue semantics);
 (2) it must use `FRAUD_REDIS_READ_URLS` clients only — never
 `broker_url`; (3) if it grows beyond simple GETs, introduce the
 abstraction THEN (pooled connections per endpoint, bounded fan-out,
 circuit-break to the primary only for staleness-irrelevant reads);
 (4) each opt-in adds unit tests proving broker URLs are untouched.
 Candidate future paths (none exist yet, none invented): caching
 read-only transaction metadata for the reviewer console, or
 rate-limit counters IF they move off-DB — both must be re-evaluated
 for staleness semantics first.

### 3.2 Selector isolation — structural proof

Existing Service `redis` selects `component: redis`; replicas carry
`component: redis-replica` (and the exporter pods `redis-metrics`).
Kubernetes Service selection is exact label matching, so:

* `redis` (broker/backend endpoint) can ONLY ever select the original
 primary Deployment — replicas cannot receive broker traffic.
* `redis-replicas` can only select replicas. Neither overlaps.
* The failover runbook's Service-selector re-point is the single,
 operator-executed exception, documented step-by-step.

Reconnection behavior: replicas dial `redis.fraud-platform.svc`
(cluster DNS), so a primary pod restart (Recreate) is followed by
automatic replica reconnect (repl-timeout default 60s, backoff);
no operator action needed — verified logic, cluster behavior in T1.

### 3.3 Distribution semantics of the read Service

`redis-replicas` is a ClusterIP Service: kube-proxy distributes NEW
connections round-robin across ready endpoints. Clients that pool
connections (recommended for any future read path) pin to the
endpoint they first connected to until the pool refreshes — so the
read distribution across replicas is per-connection, not per-command.
Per-pod command counters (T2) measure the actual distribution; the
headless Service allows direct per-replica addressing when a future
reader wants deterministic routing or drain behavior.

## 4. Resource & cost estimate (2-replica default)

| Component | Requests | Limits | GKE cost class (e3/e2 shared-core ballpark) |
| --- | --- | --- | --- |
| 2× replica pods (redis) | 100m/128Mi each | 500m/512Mi each | ≈ 2 × 0.1 vCPU + mem; roughly $8–15/mo combined at list prices, region-dependent |
| 2× exporter sidecars | 10m/16Mi each | 100m/64Mi each | negligible |
| 1× primary-exporter pod | 10m/16Mi | 100m/64Mi | negligible |
| Storage | 0 (replicas ephemeral) | — | $0 — no new PVCs |

Cost exposure of this repo session: **zero** (nothing applied).

## 5. Kafka load-testing integration (controlled stages)

Generator = the existing stack: PaySim producer → Kafka → consumer →
POST /v1/transactions → outbox → Redis/Celery → scoring (the task's
"actual application workload" — no synthetic loop). Stage gate: only
advance when the PREVIOUS stage is green (criteria below).

| Stage | Target TPS | Duration (suggested) | Green criteria |
| --- | --- | --- | --- |
| 1 | 50 | 10 min | 0 outbox FAILED, consumer lag stable, p95 API < 500ms |
| 2 | 100 | 10 min | + replica lag (`master_repl_offset` delta) < 1 MB steady |
| 3 | 250 | 15 min | + no connection saturation (clients < 80% limit) |
| 4 | 500 | 15 min | + primary CPU < 70%, evictions 0, no LLEN growth beyond pace |
| 5 | 1,000 | 20 min | + full reconciliation: transactions == kafka_events ingested + duplicates; no lost tasks (outbox FAILED = 0; audit gap = 0) |

Measurements per stage (all from real sources, never fabricated):
primary/replica read+write TPS and command mix (`redis_commands_processed_total`
per exporter instance), replication lag (offset delta primary vs
replica), memory (`redis_memory_used_bytes`, `redis_memory_max_bytes`),
connections (`redis_connected_clients`), command latency
(`redis_commands_duration_seconds`), evictions & keyspace hit/miss,
API latency/errors (`fraud_http_*`), Celery depth
(`fraud_celery_queue_depth`), per-replica read distribution (count
GET-class commands per exporter instance — replica sidecars only see
their own pod's traffic, which IS the distribution).

Driver knobs (existing, no new code): simulator `--tps`, Kafka producer
throughput config (`kafka_*` settings), consumer `batch_size`. Run from
an environment that can reach both the broker and the API.

## 6. Test plan — what is verified where

### 6.1 Verified in this repo (unit-tested)

* Read-URL parsing incl. default-empty inertness; broker defaults
  unchanged (`tests/unit/test_redis_read_scaling.py`).
* Probe gauge 1/0 semantics, bounded labels, absence-when-unconfigured
  (no sample lines), import-error no-op.
* Outbox no-loss guarantees (existing suite: `test_outbox.py`,
  `test_worker.py`, `test_dispatcher.py`): PENDING + bounded attempts
  + dead-letter audit — this is what absorbs dispatch during any
  Redis outage, failover included.

### 6.2 Cluster-side procedure T1–T8 (OPERATOR — NOTHING BELOW HAS BEEN
EXECUTED; no GKE results are claimed. Record outputs in the environment
where they ran before treating any step as passed.)

**T1 — replication, read-only enforcement, reconnection.**
`kubectl -n fraud-platform exec fraud-platform-redis-replicas-0 --
redis-cli info replication` → `role:slave`, `master_link_status:up`.
Write test: `redis-cli -h redis-replicas set k v` → expect
`(error) READONLY You can't write against a read only replica.`
Delete the primary pod (`kubectl delete pod -l component=redis`);
watch replicas reconnect once the primary re-schedules (AOF/PVC
intact); verify `master_link_status:up` returns.

**T2 — read distribution + connection pinning.** From a test pod,
open N=50 fresh connections to `redis-replicas:6379`, one `GET` per
connection; then per replica `redis-cli -h <pod-dns> info commandstats`
→ compare `cmd_get` across replicas (expect ≈N/2 split). Repeat with one
pooled client to demonstrate connection pinning (§3.3).

**T3 — broker isolation from replicas.** Run a dispatch burst (or a
`celery call`), then `info commandstats` on EACH replica: LPUSH/
RPOPLPUSH/SET counters must NOT grow; the primary's must. Also
`redis-cli -h <pod-dns> monitor` on a replica for 60s during load →
expect read-only traffic (exporter INFO, probes), zero broker ops.

**T4 — primary failure & recovery (pod-level).** `kubectl delete pod
-l component=redis`: Recreate re-schedules on the same PVC; run the T1
checks + `dbsize` equality across nodes; the outbox may show dispatch
retries if the outage exceeded a relay pass — zero FAILED rows expected.

**T5 — replica failure & recovery.** `kubectl delete pod
fraud-platform-redis-replicas-1`: readiness gate drops it from the
`redis-replicas` endpoints; the remaining replica serves reads; the
StatefulSet reschedules it → full resync (`master_link_status:up`,
offsets converge). No app impact expected (reads are probe-only today).

**T6 — promotion drill (NON-PROD ONLY).** Rehearse the README failover
runbook end-to-end on a staging namespace: promote a replica, enable
AOF, re-point Service `redis`, re-point remaining replicas, verify
Celery resumes dispatch, then roll back by reversing the labels.
Confirm the durability caveat: `config set appendonly yes` WITHOUT a
PVC is crash-volatile — schedule the PVC follow-up.

**T7 — staged Kafka load (§5 stages).** Green-gate criteria as
listed; add per-stage replica-lag offset deltas and the T3 isolation
check.

**T8 — persistence & restart recovery.** `redis-cli bgsave` + RDB copy
(README §Backups); restart the primary pod; verify keys survive from
AOF (`dbsize`, spot-check a queue's LLEN). Restore drill: import the RDB
into a throwaway instance and compare `dbsize`.

The 14 known Kafka-integration failures in the repo suite remain
SEPARATELY tracked (httpx 0.28.1 ASGITransport + bridge fixtures —
in-flight Kafka U6 work); they are not part of this task's status and
are not reclassified by it.

### 6.3 What is deliberately NOT claimed

Zero data loss for the broker queue: async replication means a lagging
replica promoted missing the most recent publishes, and the replicas
here are ephemeral. What IS claimable and tested: no transaction,
decision or audit record is silently lost (PostgreSQL outbox + bounded
retries + dead-letter audit — repo tests), and broker data survives
primary pod restarts (AOF-on-PVC).

## 7. Dashboard integration (Platform Reliability & Observability)

Additive widget pack (grounded series only; N/A where not instrumented —
consistent with docs/DASHBOARD-REDESIGN-AUDIT.md):

* Primary health: `redis_up{instance="…primary-exporter…"}`; failover
events: N/A — not instrumented (no automation by design) until run
logs are shipped.
* Replica health: `fraud_redis_replica_reachable{replica}` (app) +
`redis_up` per replica exporter.
* Read/write TPS + command latency: `redis_commands_processed_total` /
`redis_commands_duration_seconds` per instance (primary = writes,
replicas = reads — the per-instance split IS the read distribution).
* Replication lag: offset delta (primary `redis_repl_backlog`/
  `master_repl_offset` vs replica) — exported via redis_exporter INFO.
* Memory / connections / evictions / hit-miss: `redis_memory_*`,
`redis_connected_clients`, `redis_evicted_keys_total`, keyspace series.
* Celery broker: existing `fraud_celery_queue_depth`,
`fraud_broker_reachable` (unchanged, primary-scoped).

None of these series exist until the operator applies the overlay +
GMP scrape; until then widgets render N/A — never zeros.

**Delivered (2026-12-08):** this widget pack now exists as a concrete
operator import package — `deploy/dashboards/redis-observability/` — which
merges the Redis Observability page into the existing Platform Reliability &
Observability dashboard (idempotent, additive, honest-N/A). Note that GMP
scraping additionally requires a PodMonitoring/ScrapeConfig CR (pod
annotations alone do NOT configure GMP) and a NetworkPolicy amendment for
port 9121 — exact manifests in that README's missing-instrumentation list.

## 8. Sentinel evaluation (automatic failover — REQUIRES APPROVAL;
not deployed, current topology unchanged)

**Manual vs automatic, stated plainly:** the delivered design has
MANUAL failover only (README runbook; an operator promotes a replica
and re-points the Service selector — minutes-scale RTO, zero new
components, no self-healing). AUTOMATIC failover requires Redis
Sentinel — evaluated here, deployable only on explicit approval.

### What Sentinel adds

* 3 sentinel pods (quorum 2) continuously PING the primary; after
  `down-after-milliseconds` (e.g. 30s) a quorum is reached, a leader
  is elected, and it promotes the best replica and rewrites the
  topology (`SLAVEOF` chains) — clients learn the new master via
  `SENTINEL get-master-addr-by-name`. No operator in the loop.
* Typical completion: tens of seconds (down-after + election +
  `parallel-syncs 1` keeps one replica serving during resync).

### Required application connection changes

* redis-py clients: construct via `redis.sentinel.Sentinel(...)`;
  `master_for()`/`slave_for()` replace static URLs (the §3.1 read
  abstraction becomes justified at exactly this point).
* Celery: `FRAUD_BROKER_URL` / `FRAUD_RESULT_BACKEND` switch to the
  `redis-sentinel://…@sentinel-0:26379,…,sentinel-2:26379/{0,1}`
  scheme — a config change + rolling restart of api/worker/beat.
  The `redis` Service stays as the initially monitored master address.

### Split-brain and fencing risks

* The OLD primary can wake up mid-failover and briefly accept writes
  from clients with stale DNS. Mitigation: `min-slaves-to-write 1` +
  `min-slaves-lag 10` on the primary — it REFUSES writes when no
  healthy replica is keeping it fenced. Residual trade-off: with only
  two replicas and one down, the primary refuses writes (availability
  traded for correctness; the outbox absorbs the gap).
* Network partition between sentinels and the primary but not clients:
  the quorum design handles it; ensure NetworkPolicies allow
  sentinel→redis 6379 and sentinel port 26379.
* Kubernetes restart ambiguity: prefer a 3-node anti-affinity for
  sentinels so one node loss cannot take quorum.

### Migration design (side-by-side, NO data movement)

1. Deploy sentinels with `sentinel monitor fraudmaster redis 6379 2`
   — they monitor the EXISTING primary; zero traffic changes yet.
2. Optionally set `min-slaves-to-write` (fencing rehearsal).
3. Cutover: switch broker/backend URLs to the sentinel scheme, drain a
   relay pass, rolling restart api/worker/beat.
4. Verify `SENTINEL get-master-addr-by-name fraudmaster` matches the
   primary and T1–T3 still pass.

### Rollback

Revert broker/backend URLs to `redis://redis:6379/{0,1}`, rolling
restart, scale sentinels to 0 (keep manifests for a retry). Broker
data never moved — rollback is configuration-only.

### Why deferred

Single-writer cache, data re-creatable from the outbox, RTO tolerance
already minutes-scale; Sentinel's cost is 3 more stateful pods + a new
failure mode (sentinel quorum) + a client-layer migration. Adopt when
an RTO target below manual-promotion time becomes a real requirement,
together with the §3.1 abstraction.

## 9. Rollback

`kubectl -n fraud-platform delete -f deploy/k8s/gke/redis-ha/` + unset
`FRAUD_REDIS_READ_URLS` (README §Rollback). The primary Deployment,
PVC `redis-data`, Service `redis` and all broker data were never
modified — the cluster returns to its exact prior state. Repo-side,
the additive code is default-inert (empty list ⇒ identical behavior,
verified by unit test).