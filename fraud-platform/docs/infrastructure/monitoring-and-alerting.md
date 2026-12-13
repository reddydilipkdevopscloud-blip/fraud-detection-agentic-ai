# Monitoring and alerting — HA observability (HPA Phase 7)

**Status:** IMPLEMENTED (config additively integrated, unit-tested); runtime
scrape/alert evaluation and dashboard rendering WAITING FOR RUNTIME (needs
the platform Prometheus/Grafana stack and the HA environment on one host).

## Additive changes (nothing existing removed or renamed)

### deploy/prometheus/prometheus.yml
* scrape job `ha-redis-exporters` → `host.docker.internal:9130/:9131`
  (HA Redis exporters);
* scrape job `ha-postgres-exporters` → `host.docker.internal:9132/:9133`
  (HA PostgreSQL exporters, added 2026-12-11).
Same convention as the existing `redis-exporters` job: when the HA
environment is absent, the targets show DOWN and the honest-telemetry
contract (existing header) holds — missing data is visible as missing data,
never fabricated.

### deploy/prometheus/alerts.yml
New alert group `ha-infrastructure` (all names distinct from every existing
alert in the `fraud-platform-sli` group — uniqueness unit-tested):

| Alert | Expression | Metric source |
| --- | --- | --- |
| `PgHaReplicationDown` | `up{job="ha-postgres-exporters"} == 0` (10m) | built-in scrape `up` — TOPOLOGY NOTE: a configured-but-unreachable static target yields up==0, so this alert fires while the platform Prometheus runs WITHOUT the HA environment co-located (the default split topology); expected behaviour, silence/scope when running the stacks separately |
| `PgHaReplicationLagHigh` | `ha_pg_replication_byte_lag > 10485760` (5m) | custom query (below) = `pg_wal_lsn_diff(sent_lsn, replay_lsn)` per streaming replica — SQL executed and verified on real PostgreSQL 18.6 |
| `RedisHaExporterDown` | `up{job="ha-redis-exporters"} == 0` (10m) | built-in scrape `up` — same topology note as PgHaReplicationDown |
| `RedisHaReplicaLinkDown` | `redis_master_link_up{job="ha-redis-exporters"} == 0` (2m) | oliver006/redis_exporter v1.66.0 gauge of INFO `master_link_status` — verify the series at first runtime (labelled accordingly in the dashboard) |

### PostgreSQL exporters (added 2026-12-11)

`deploy/docker/docker-compose.ha.yml` runs two pinned
`prometheuscommunity/postgres_exporter:v0.15.0` services
(`ha-pg-primary-exporter` :9132, `ha-pg-replica-exporter` :9133):
* **Least privilege:** dedicated `ha_monitor` role — LOGIN + `pg_monitor`
  (read-only stats views), NO superuser, NO replication, NO writes — created
  idempotently on the primary by `scripts/bootstrap-replica.sh` (§2b); the
  role definition streams to the replica via WAL, so one role serves both
  exporters. CREATE ROLE + GRANT pg_monitor pattern verified on real
  PostgreSQL 18.6 (2026-12-11).
* **No assumed metric names:** metric names come from the custom query file
  `deploy/docker/postgres-exporter-queries.yml` (`ha_pg_replication_byte_lag`,
  `ha_pg_in_recovery`, `ha_pg_wal_receiver_active`) — both queries' SQL was
  executed and verified against PostgreSQL 18.6. The built-in `pg_up` also
  exists but the rules intentionally use the scrape `up` series.

### deploy/grafana/provisioning/dashboards/ha-infrastructure-dashboard.json
DRAFT HA dashboard (separate file/uid `fraud-platform-ha`; the existing
`fraud-platform-dashboard.json` untouched). See dashboard section below.

## HA Grafana dashboard (draft)
Panels (all Prometheus datasource, convention of the existing dashboard):
1. HA PostgreSQL — primary exporter up (stat, :9132)
2. HA PostgreSQL — replica exporter up (stat, :9133)
3. HA PostgreSQL — replica in recovery, expect 1 (stat, `ha_pg_in_recovery`)
4. HA PostgreSQL — primary in recovery, expect 0 (stat, `ha_pg_in_recovery`)
5. HA PostgreSQL — replica WAL lag in bytes (timeseries,
   `ha_pg_replication_byte_lag`, 10 MiB alert threshold documented)
6. HA exporters — scrape target health, both jobs (timeseries, `up`)
7. HA Redis — primary exporter up (stat, `redis_up` :9130)
8. HA Redis — replica exporter up (stat, `redis_up` :9131)
9. HA Redis — replica master link up (stat, `redis_master_link_up`, labelled
   for first-runtime verification)
10. HA alert rules firing, ha-infrastructure group (stat, `ALERTS`)
11. HA Redis — exporter target up over time (timeseries, `up`)
12. Kafka app telemetry staleness (stat, `time() -
    fraud_kafka_last_consumed_unixtime`) — app-level metric ONLY (consumer
    running against a real broker), clearly NOT broker HA health
13. Text panel: metrics deliberately NOT shown (Kafka broker/ISR — no
    broker exporter; PG per-DB stats — not enabled; backup/restore/failover
    events — file-based evidence) — no fabricated panels.

## Coverage map (honest, by data plane)

| Signal | Source | Status |
| --- | --- | --- |
| Redis HA replication + primary/replica exporter metrics | ha-redis-exporters job + redis_exporter v1.66.0 | CONFIGURED (scrape path wired; runtime DOWN until co-located) |
| PostgreSQL replication lag/state/recovery | ha-postgres-exporters job + postgres_exporter v0.15.0 custom queries (SQL verified on PG 18.6) | CONFIGURED (scrape path wired; runtime DOWN until co-located) |
| Kafka broker availability / ISR | no Kafka broker/JMX exporter in this repo | NOT SHOWN (dashboard text panel explains); broker HA validated by scripts/kafka-topics.sh assertions; app-level Kafka telemetry metric shown, clearly labelled |
| Backup freshness/failure | `manifest.txt` timestamps + `SHA256SUMS` per backup run | file-evidence based; no Prometheus metric emitted (a push gateway/agent is a listed next step) |
| Restore validation | `validate-restore.sh` exit status + per-table counts | file-evidence based (same) |
| Failover events | Sentinel/`pg_promote` drill outputs | drill logs; no event metric (same) |

## Next steps
1. Operator: co-locate the platform Prometheus/Grafana stack and the HA
   compose on one host; confirm `ha-redis-exporters` and
   `ha-postgres-exporters` targets UP; run bootstrap-replica.sh so the
   `ha_monitor` role exists before the PG exporters can authenticate.
2. Operator: review the draft HA dashboard (loads automatically via
   provisioning on next Grafana start; NOT auto-reloaded by this work).
3. Platform owner: decide on backup-freshness/restore/failover metrics
   emission (push gateway vs. file-based check job).

---

# U7.2 (2026-12-11) — Platform Grafana observability layer (four dashboards)

**Status:** IMPLEMENTED and statically validated (JSON/YAML/compose
structure unit-tested; instrumentation behavior unit-tested with fakes).
Runtime rendering in a live Grafana/Prometheus stack remains WAITING FOR
RUNTIME — no container runtime on the authoring compute (same honest
contract as the HA section above).

## Dashboards (deploy/grafana/provisioning/dashboards/)

| File | uid | Panels | Scope |
| --- | --- | --- | --- |
| fraud-platform-dashboard.json | fraud-platform-ops | 14 preserved + 9 new = 23 | Live ops: API availability, PG/worker exporter up, firing alerts (count + by name), host CPU/memory (node_exporter), HTTP p99, overall platform min(up) |
| redis-celery-dashboard.json | fraud-platform-redis-celery | 21 | App Redis plane (exporter now a REAL service), HA Redis plane (:9130/:9131, labelled), Celery tasks/workers (worker :9808 endpoint) |
| kafka-streaming-dashboard.json | fraud-platform-kafka | 17 | App-level client metrics (fraud-workers job) + broker-level (kafka-exporter job), clearly labelled planes |
| langgraph-agent-dashboard.json | fraud-platform-agent-observability | 17 | Agent executions, node durations, tool invocations, LLM requests/latency/tokens, RAG retrievals, review resumes, workflow outcomes |
| ha-infrastructure-dashboard.json | fraud-platform-ha | 13 | UNCHANGED (separate HA plane, deliberately not merged) |

The pre-existing 14 ops panels and their queries are untouched (regression-
tested); only panel 12's stale "N/A — no exporter service" title was
updated because the redis-exporter service now exists.

## Instrumentation (src/fraud_platform/observability/)

* **agent_metrics.py** (`fraud_agent_*` on AGENT_REGISTRY) — wired into
  `investigation/graph.py` (all 6 nodes via `observe_node`; human_approval
  timed=False), `reasoning.py` (LLM ok/degraded/invoke_failed + token
  counts via langchain usage_metadata + retries), `nodes.py` (RAG
  success/empty/error/skipped), `service.py` (executions started/reported/
  failed, workflow duration, outcomes at all 7 resume return sites, review
  resumes by decision).
* **celery_metrics.py** (`fraud_celery_*` on CELERY_REGISTRY) — task
  prerun/postrun signals (bounded status enum started|succeeded|failed|
  retried), worker_ready, heartbeat via celery's `heartbeat_sent` signal
  (there is no `worker_heartbeat` attribute in celery 5.x — verified
  against celery 5.7.0 source), inspect-based workers reachable/online/
  reserved gauges (30s loop, starts only inside a real worker).
* **worker_metrics.py** — read-only GET /metrics on :9808, started by the
  celery worker_init signal; multiprocess mode when
  PROMETHEUS_MULTIPROC_DIR is set (MultiProcessCollector — the correct
  prometheus_client name; the dir is created before children fork), else
  the three in-process registries (celery + kafka + agent).

## Exporters and scrape jobs (all additive)

* **deploy/docker-compose.yml**: `redis-exporter` (oliver006 v1.66.0,
  redis://redis:6379), `postgres-exporter` (prometheuscommunity v0.15.0,
  least-privilege `fraud_monitor` role — LOGIN + pg_monitor ONLY — created
  idempotently on fresh volumes by
  `deploy/docker/postgres-monitor-init.sh`, manual one-time command for
  existing volumes documented in its header), `node-exporter` (v1.8.2,
  host /proc and /sys read-only). All service-internal — NO host ports, so
  nothing can clash with the HA environment's 9130-9133.
* **deploy/docker/docker-compose.kafka-ha.yml**: additive
  `kafka-ha-exporter` sidecar (danielqsj v1.57.0, host :9308, connects
  over the brokers' inter-broker PLAINTEXT :9092 listener — NOT the
  controller port). Broker cluster config untouched.
* **deploy/prometheus/prometheus.yml**: new jobs `postgres-exporters`
  (postgres-exporter:9187), `node-exporters` (node-exporter:9100),
  `fraud-workers` (worker:9808 — the previously-unserved fraud_kafka_*
  client registry plus all fraud_celery_* task telemetry),
  `kafka-exporter` (host.docker.internal:9308). All pre-existing jobs
  unchanged; the stale "deliberately NOT configured" notes that are now
  false were removed.

## Honest N/A (stated on the dashboards, never faked)

* **Redis Sentinel quorum** — oliver006 redis_exporter exposes no sentinel
  metrics; Sentinel itself is not instrumented (noted on the dashboard).
* **Kafka JMX / KRaft controller-quorum internals / broker JVM and
  request latency** — kafka-exporter exposes cluster metadata, partitions,
  ISR, consumer offsets/lag only; the JMX exporter is deliberately not
  configured (the one remaining honest N/A in prometheus.yml).
* **OpenTelemetry tracing** — not configured; cross-component correlation
  is the structured log_event `event_id` trail (stated on the agent
  dashboard).
