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
| `PgHaReplicationDown` | `up{job="ha-postgres-exporters"} == 0` (10m) | built-in scrape `up` — fires only while a target exists but fails; absent (inactive) when the HA environment is not deployed |
| `PgHaReplicationLagHigh` | `ha_pg_replication_byte_lag > 10485760` (5m) | custom query (below) = `pg_wal_lsn_diff(sent_lsn, replay_lsn)` per streaming replica — SQL executed and verified on real PostgreSQL 18.6 |
| `RedisHaExporterDown` | `up{job="ha-redis-exporters"} == 0` (10m) | built-in scrape `up` |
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
