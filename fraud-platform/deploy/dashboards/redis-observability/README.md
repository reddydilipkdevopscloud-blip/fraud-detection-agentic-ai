# Redis Observability — dashboard update package

Operator import package that adds a **Redis Observability** section to the
existing **Platform Reliability & Observability** dashboard
(ID `01f1f141b3f016788ef4fe6ee7497536`) in workspace `7474654746348484`.

Authored in the Free Edition dev workspace; **nothing has been applied to the
target workspace yet** — the live update happens only when the operator runs
`apply_pack.py` there. Until that import is performed AND verified, the
dashboard update is PACKAGE-READY, not done.

## Contents

| File | Purpose |
| --- | --- |
| `widget-pack.json` | Declarative pack: telemetry contract, 16 SQL datasets (`redisobs_*`), 12 sections (primary availability, replica availability, replication lag, commands/sec, primary write throughput, memory + utilization, clients, cache hit ratio, evictions, command latency, Celery broker/queue, instance-detail drill-down table) plus permanent header and read-distribution N/A notes |
| `pack_lib.py` | Shared builder/merger (additive + idempotent merge engine) |
| `apply_pack.py` | Operator import: export-by-ID → backup → merge → PATCH → verify; also rollback (`--restore`) |
| `validate_pack.py` | Offline validation (structure, wiring, layout, merge preservation, idempotency, honest-N/A default) |
| `bindings.example.json` | Binding template — every section ships `na` (never fabricate) |
| `verify.sql` | Series-presence checklist to run in the target workspace before flipping any section to `live` |
| `telemetry-view-template.sql` | The `redis_telemetry` view contract (ts, series, role, target, label, value) mapping your GMP export |

## What the update guarantees (and does not)

* **Preserves the existing dashboard exactly**: the merge only (a) adds one
  new page `redis_observability` and (b) adds/replaces datasets named
  `redisobs_*`. Existing datasets, pages, widgets, filters, variables,
  bookmarks, layout, refresh config and the dashboard ID are untouched — the
  script asserts this on every run. No duplicate dashboard is created.
* **Idempotent**: re-running with the same bindings produces the same result
  (replaces the pack's own page/datasets, never duplicates). Applying over a
  dashboard that others edited meanwhile is safe: the export is fresh each
  run and the PATCH is guarded by the exported etag.
* **Never fabricates**: a section without confirmed telemetry renders a text
  widget “N/A — Not Instrumented” with the specific reason — not zeros, not
  empty charts. Replica read distribution is **permanently N/A by design**:
  application read routing to replicas is disabled (`FRAUD_REDIS_READ_URLS`
  unset → no application read clients exist); replica traffic today is
  exporter scrapes and health probes only.

## Widget → telemetry path (the full trace)

Every live widget requires the entire chain below. Break any link and that
section must stay `na`.

```
redis_exporter (oliver006/redis_exporter v1.66.0)
  ├─ primary : Deployment redis-primary-exporter  (deploy/k8s/gke/redis-ha/33-redis-primary-exporter.yaml, :9121)
  └─ replicas: sidecars in StatefulSet fraud-platform-redis-replicas (32-redis-replicas.yaml, :9121)
app gauges : API /metrics (src/fraud_platform/api/metrics.py, C2 key auth)
  ├─ fraud_broker_reachable{broker}      — PRIMARY-scoped broker probe
  ├─ fraud_celery_queue_depth{queue}     — real Redis LLEN
  └─ fraud_redis_replica_reachable{replica} — only when FRAUD_REDIS_READ_URLS is set
        │
        ▼  [LINK 1 — DELIVERED IN-REPO 2026-12-08; operator applies 34-/35- via kubectl]
GKE Managed Prometheus scrape — requires a PodMonitoring / ScrapeConfig CR
  (pod annotations alone DO NOT configure GMP scraping)
  + a NetworkPolicy amendment (delivered in-repo: 35-networkpolicy-redis-exporter.yaml)
        │
        ▼  [LINK 2 — AUTHORED IN-REPO 2026-12-08: gcp_monitoring_to_uc.py; operator deploys/schedules it with real auth]
GMP → Databricks sync (BigQuery export or Cloud Monitoring API pull job)
  landing the samples in a UC table, mapped by:
  telemetry-view-template.sql → <catalog>.<schema>.redis_telemetry
        │
        ▼  [LINK 3 — this package]
Dashboard datasets redisobs_* (query the view, 24h window, per-minute buckets)
        │
        ▼
Widgets on the “Redis Observability” page (primary vs replica labeled;
  broker health explicitly distinguished from replica health)
```

| Widget (section) | Series required | Exporter | Datasets |
| --- | --- | --- | --- |
| Primary availability | `redis_up` (primary) | primary exporter | `redisobs_primary_up_series`, `redisobs_primary_up_latest` |
| Replica availability + count | `redis_up` (replica) and/or `fraud_redis_replica_reachable` | replica sidecars + app | `redisobs_replica_up_series`, `redisobs_replica_up_latest` |
| Replication lag | `redis_master_repl_offset`, `redis_slave_repl_offset` | primary + replicas | `redisobs_replication_lag` |
| Commands per second | `redis_commands_processed_total` | all exporters | `redisobs_commands_rate` |
| Primary write throughput | `redis_commands_total{cmd}` | primary exporter | `redisobs_write_cmds_24h` |
| Memory + utilization | `redis_memory_used_bytes`, `redis_memory_max_bytes` | all exporters | `redisobs_memory_series`, `redisobs_memory_utilization` |
| Connected clients | `redis_connected_clients` | all exporters | `redisobs_clients_series` |
| Cache hit/miss ratio | `redis_keyspace_hits_total`, `redis_keyspace_misses_total` | primary exporter | `redisobs_keyspace_ratio` |
| Evictions | `redis_evicted_keys_total` | all exporters | `redisobs_evictions_series` |
| Command latency | `redis_commands_duration_seconds_total` + `redis_commands_total` | primary exporter | `redisobs_latency_by_cmd` |
| Celery broker + queue depth | `fraud_broker_reachable`, `fraud_celery_queue_depth` | app /metrics | `redisobs_broker_up_latest`, `redisobs_celery_queue_series` |
| Instance detail drill-down | any of the above | all | `redisobs_instance_detail` |
| Replica read distribution | — | — | **N/A permanently** (read routing inactive; probes are not read traffic) |

Series-name caveat: the per-command and replication series names
(`redis_commands_total`, `redis_commands_duration_seconds_total`,
`redis_master_repl_offset`, `redis_slave_repl_offset`) depend on what
redis_exporter v1.66.0 actually emits for your INFO payload — confirm them
with verify.sql before enabling those sections.

## Missing instrumentation (operator-side, honestly listed)

1. **PodMonitoring for the exporters — DELIVERED IN-REPO (2026-12-08).**
   `deploy/k8s/gke/redis-ha/34-podmonitoring-redis-exporters.yaml` selects
   `app.kubernetes.io/component in [redis-metrics, redis-replica]` on port
   `metrics` (path `/metrics`, interval 60s). GKE Managed Prometheus scrapes
   only what a PodMonitoring/ClusterPodMonitoring selects — pod annotations
   alone are not discovered (the base GKE README says the same for the API
   `/metrics`). Operator action: `kubectl apply` the manifest; this package
   does not duplicate it.
   (Scraping the app `/metrics` additionally needs the C2 metrics key — see
   the base GKE README's PodMonitor guidance; that scrape config is not part
   of this package.)
2. **NetworkPolicy for exporter scraping — DELIVERED IN-REPO
   (2026-12-08).**
   `deploy/k8s/gke/redis-ha/35-networkpolicy-redis-exporter.yaml`
   (`allow-gmp-redis-exporter-ingress`) opens TCP 9121 to the GMP namespaces
   for the exporter pods, complementing `70-networkpolicies.yaml`'s
   default-deny, which only admits `api` on port 8000. Operator action:
   `kubectl apply` the manifest; it is additive and touches no existing
   policy.

3. **GMP → Databricks sync — AUTHORED, OPERATOR-DEPLOYED (2026-12-08).**
   The repo now carries `deploy/databricks/telemetry/gcp_monitoring_to_uc.py`
   (authored in the dev workspace; offline-validated only — NOT scheduled or
   deployed, and its TODO-PROD markers list the required auth and paging
   setup). It reads GMP time series and MERGEs samples idempotently into a UC
   table per the `redis_telemetry` contract in
   `telemetry-view-template.sql`. The operator must deploy/schedule it with
   real credentials and run verify.sql before flipping any telemetry section
   to 'live'.
4. **Replica read distribution** — not instrumented by design (see above).
5. `33-redis-primary-exporter.yaml`'s stale trailing comment ("scrape
   annotations + GMP allow-list suffice") — RESOLVED IN-REPO (2026-12-08):
   the comment was corrected in the 32-/33- manifests in the same session
   that delivered 34-/35-; the manifests are otherwise sound and no further
   action is needed.

## Import procedure (target workspace 7474654746348484)

Prerequisites: Python 3.9+, a token with EDIT on the dashboard, and a host
reachable from where you run the script.

1. **Validate the package** (offline, no access needed):
   `python validate_pack.py` → expect `ALL VALIDATION CHECKS PASSED`.
2. **(Optional, recommended first pass) Apply the honest N/A page** — with the
   shipped `bindings.example.json` every section renders N/A. This proves the
   import mechanics safely before any telemetry exists:
   `cp bindings.example.json bindings.json`
   `python apply_pack.py --bindings bindings.json --dry-run --out preview.json`
   (inspect preview.json), then run without `--dry-run`.
3. **Stand up the telemetry chain** (links 1–3 above; PodMonitoring,
   NetworkPolicy amendment, sync + `redis_telemetry` view).
4. **Verify series presence**: run `verify.sql` in a SQL warehouse in the
   target workspace. Record which series exist.
5. **Enable live sections**: edit `bindings.json`, flipping to `live` ONLY the
   sections whose required series appear in verify.sql; re-run
   `python apply_pack.py --bindings bindings.json` (idempotent — replaces the
   N/A page/datasets).
6. **Verify in the UI**: open the dashboard → the new page “Redis
   Observability”; confirm (a) every pre-existing page/widget/filter is
   unchanged, (b) live widgets show real data, (c) N/A widgets name their
   reason, (d) primary-vs-replica and broker-vs-replica labels are correct.
   Publish the dashboard if it was published before.

## Rollback

* Every apply writes `backup-<dashboard-id>-<timestamp>.json` (the exact
  pre-apply export + etag).
* Roll back with `python apply_pack.py --restore backup-<...>.json` — this
  re-PATCHes the captured serialized dashboard, removing the added page and
  datasets and restoring the prior state. Because the restore is a full
  serialized-dashboard replace of the operator's own backup, run it promptly
  after a bad apply (a restore also reverts any unrelated edits made after
  the backup was taken — re-apply the pack afterwards if needed).
* The pack never touches anything outside `redisobs_*` datasets and the
  `redis_observability` page, and never creates a second dashboard.

## Status (explicit)

* **Implemented (this package, verified offline by validate_pack.py)**:
  pack JSON, datasets, widgets (live + N/A variants), merge engine, apply/
  rollback/import scripts, verify checklist, view contract.
* **Package-ready (operator actions in the target workspace)**: applying the
  page, enabling live sections after verify.sql, the telemetry chain items
  1–3 above.
* **Operator-verified (NOT yet claimed)**: nothing. No GKE, GMP, Databricks
  resource, or live dashboard has been touched from this workspace. The
  dashboard update is real only after the import is performed and verified in
  workspace 7474654746348484.
