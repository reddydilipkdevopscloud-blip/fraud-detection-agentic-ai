# Redis HA / Read Scaling — additive overlay (GKE)

Extends the existing single-instance Redis (the Celery broker + result
backend, defined in `../31-redis.yaml`) with **two read replicas** and
full metrics export — WITHOUT touching the existing Deployment, PVC
`redis-data`, Service `redis`, Secrets, or application defaults.

Full design, capacity/cost notes, load-test plan and dashboard widget
mapping live in `docs/REDIS-SCALING.md`.

## Files

| File | Adds | Modifies |
| --- | --- | --- |
| `32-redis-replicas.yaml` | StatefulSet `fraud-platform-redis-replicas` (2× read replicas, exporter sidecars), Services `redis-replicas` (read endpoint) + `redis-replicas-headless` (stable pod DNS) | NOTHING |
| `33-redis-primary-exporter.yaml` | Deployment `redis-primary-exporter` (metrics for the existing primary) | NOTHING |
| `34-podmonitoring-redis-exporters.yaml` | PodMonitoring `redis-exporters` — the ACTUAL GMP scrape trigger for both exporter sources (added 2026-12-08; closes the missing-PodMonitoring audit gap) | NOTHING |
| `35-networkpolicy-redis-exporter.yaml` | NetworkPolicy `allow-gmp-redis-exporter-ingress` — opens TCP 9121 to GMP namespaces only (added 2026-12-08; 70-'s allow-list covered api:8000 only) | NOTHING |

## Apply (after the base overlay 00–70)

```bash
kubectl -n fraud-platform apply -f deploy/k8s/gke/redis-ha/
# verify replication before pointing anything at the replicas:
kubectl -n fraud-platform exec fraud-platform-redis-replicas-0 -- \
  redis-cli info replication   # expect role:slave, master_link_status:up
kubectl -n fraud-platform exec fraud-platform-redis-replicas-0 -- \
  redis-cli --no-raw KEYS '*' | head   # broker keys present (async copy)
```

## Opting in (application side — all optional)

Set the additive env var on the api Deployment (03/40) to expose
per-replica health on `/metrics`:

```yaml
FRAUD_REDIS_READ_URLS: "redis://redis-replicas.fraud-platform.svc.cluster.local:6379"
```

Rules (enforced by design, see `docs/REDIS-SCALING.md`):

* `FRAUD_BROKER_URL` / `FRAUD_RESULT_BACKEND` NEVER change — the Celery
  broker and result backend always use the primary (`redis://redis:6379/{0,1}`).
* Only SAFE reads (health PINGs today, read-heavy cache lookups later)
  use `redis-replicas`; read-after-write operations always use the primary
  (asynchronous replication ⇒ possible stale reads).

## Scaling replicas (topology-aware, NOT HPA)

Redis is a stateful single-writer service; HPA on a Deployment target
would scale *pods of the same role* and can spread state — for replicas it
would also fight the replication topology (a replica scaled up mid-resync
looks "ready" while its dataset lags). Scale deliberately:

```bash
kubectl -n fraud-platform scale statefulset fraud-platform-redis-replicas --replicas=3
```

then confirm `master_link_status:up` + `master_repl_offset` closing on the
primary's `redis_repl_backlog` before routing reads to the new pod.

## Failover (primary down) — controlled MANUAL promotion

**This is manual failover, NOT automatic.** There is no Sentinel, no
self-healing role change: while the primary is down, Celery publishes
fail (the outbox absorbs them as PENDING + retries) until an operator
completes these steps. No automated promotion happens without the
Sentinel approval path in `docs/REDIS-SCALING.md` §8.

⚠ **Durability caveat (read before promoting):** the replicas in this
overlay are EPHEMERAL by design (`--appendonly no`, no PVC). A promoted
replica holds the data set in MEMORY only — step 3 below enables AOF
immediately, but until it gets a PVC (step 4) a crash of the promoted
instance can lose broker-queue data. Transactions, decisions and audit
records are unaffected (they live in PostgreSQL via the outbox).

1. Confirm the primary is really down: `kubectl -n fraud-platform get pods -l component=redis`.
2. Pick a fully-synced replica (highest `master_repl_offset`, link up):
   `kubectl -n fraud-platform exec fraud-platform-redis-replicas-0 -- redis-cli info replication`
3. Promote it AND enable persistence in one pass:
   `kubectl -n fraud-platform exec fraud-platform-redis-replicas-0 -- redis-cli replicaof no one`
   `kubectl -n fraud-platform exec fraud-platform-redis-replicas-0 -- redis-cli config set appendonly yes`
4. Re-point remaining replicas at the promoted one (`redis-cli replicaof
   <promoted-dns> 6379`), then re-point the Service `redis` selector at the
   promoted pod (label-swap patch) so broker traffic resumes. Follow with a
   PVC for the promoted instance before treating it as durable.
5. Recover the old primary LAST: wipe nothing — restart it as a replica
   of the promoted instance only after comparing data divergence
   (`redis-cli info replication`, `dbsize`, and the backup from §Backups).

Durability claims (precise):
* Transactions, decisions, audit records: durable in PostgreSQL
  (outbox + bounded retries + dead-letter audit) — verified by repo tests.
* Broker queue/results: survive primary POD restarts via AOF-on-PVC.
  A PVC/node loss can lose the most recent enqueued tasks (async
  replication ⇒ a replica may lag). Mitigations: §Backups snapshots and,
  if approved later, Sentinel with min-slaves-to-write fencing.

## Backups (before any failover drill)

```bash
kubectl -n fraud-platform exec deploy/fraud-platform-redis -- redis-cli bgsave
kubectl -n fraud-platform cp fraud-platform-redis-<pod>:/data/dump.rdb ./redis-backup-$(date +%F).rdb
```
Store the RDB off-cluster (object storage). Restore = stop writes, place
the RDB on a fresh primary's PVC (or `redis-cli --rdb` import), restart.
AOF remains the live durability path; RDB snapshots bound PVC-loss RPO.

## Rollback

```bash
kubectl -n fraud-platform delete -f deploy/k8s/gke/redis-ha/   # removes replicas + exporters
kubectl -n fraud-platform set env deploy/fraud-platform-api FRAUD_REDIS_READ_URLS-   # if opted in
```

The primary (Deployment `fraud-platform-redis`, PVC `redis-data`, Service
`redis`) was never modified — rollback returns to the exact prior state;
broker data and app behavior were untouched throughout.

## Read capacity status (honest)

The application currently has NO read-heavy Redis paths — the only
direct Redis consumers are the Celery broker/backend (primary-pinned)
and the `/metrics` LLEN/PING probes. Read capacity is therefore
**infrastructure-ready but application-inactive**: `redis-replicas`
exists, nothing routes to it until a justified read path opts in via
`FRAUD_REDIS_READ_URLS`. See `docs/REDIS-SCALING.md` §3 for the rules.

## Cluster-side validation (operator, NOT executed from the repo)

Run the T1–T8 procedure in `docs/REDIS-SCALING.md` §6 after apply:
replication & read-only enforcement, read distribution, broker
isolation from replicas, primary/replica failure + recovery, lag under
load, and persistence restart. Nothing here claims GKE results — those
exist only after the operator runs them and records output.

## NOT included (deliberately)

* No Redis Cluster / Sentinel (see `docs/REDIS-SCALING.md` for the migration
  design + risks IF the platform later needs automated failover).
* No HPA on any Redis component (see Scaling above).
* No changes to the existing 31-redis.yaml, PVCs, Secrets or Services.