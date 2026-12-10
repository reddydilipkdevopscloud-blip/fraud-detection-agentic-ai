# Monitoring and alerting — HA observability (HPA Phase 7)

**Status:** IMPLEMENTED (config additively integrated, unit-tested); runtime
scrape/alert evaluation WAITING FOR RUNTIME (needs the platform Prometheus
stack and the HA environment on one host).

## Additive changes (nothing existing removed or renamed)

### deploy/prometheus/prometheus.yml
New scrape job `ha-redis-exporters` targeting
`host.docker.internal:9130` and `:9131` — same convention as the existing
`redis-exporters` job: when the HA environment is absent, the targets show
DOWN and the honest-telemetry contract (existing header) holds — missing
data is visible as missing data, never fabricated.

### deploy/prometheus/alerts.yml
New alert group `ha-infrastructure` (all names distinct from every existing
alert in the `fraud-platform-sli` group — uniqueness unit-tested):

| Alert | Expression (summary) | Meaning |
| --- | --- | --- |
| `PgHaReplicationDown` | `pg_up` absent / `pg_replication_lag` absent while the HA environment is expected | HA PostgreSQL replication telemetry missing |
| `PgHaReplicationLagHigh` | byte lag > 10 MiB for 5m | replica falling behind the primary |
| `RedisHaExporterDown` | `up{job="ha-redis-exporters"} == 0 for 10m | HA Redis exporter unreachable |
| `RedisHaReplicaLinkDown` | `redis_instance_info` present but link down (or replica metric absent) | replica lost its master link |

PostgreSQL rules deliberately use the **expected-but-absent** convention
(no postgres_exporter is deployed in this repo yet): until an exporter is
added to the HA compose, these rules fire on absence — documented as
INACTIVE-UNTIL-EXPORTER, they become live the moment a postgres_exporter
scrape job lands.

## Coverage map (honest, by data plane)

| Signal | Source | Status |
| --- | --- | --- |
| Redis HA replication + primary/replica exporter metrics | ha-redis-exporters job + redis_exporter v1.66.0 | CONFIGURED (scrape path wired; runtime DOWN until co-located) |
| PostgreSQL replication lag/state | postgres_exporter (NOT yet in compose) | EXPECTED-BUT-ABSENT alerts only; adding the exporter is a small, listed next step |
| Kafka broker availability / ISR | Kafka metrics are exposed to the app metrics registry when kafka is enabled; no separate JMX exporter in this repo | monitored via app-level metrics + kafka-live tests; per-broker exporter NOT STARTED |
| Backup freshness/failure | `manifest.txt` timestamps + `SHA256SUMS` per backup run | file-evidence based; no Prometheus metric emitted (a push gateway/agent is a listed next step) |
| Restore validation | `validate-restore.sh` exit status + per-table counts | file-evidence based (same) |
| Failover events | Sentinel/`pg_promote` drill outputs | drill logs; no event metric (same) |

## Grafana
No dashboard JSON is added in this pass (the existing Grafana 11.4.0
provisioning is untouched). The scrape jobs above appear automatically in
Explore; a dedicated HA dashboard is a listed next step.

## Next steps
1. Operator: co-locate the platform Prometheus stack and the HA compose on
   one host; confirm `ha-redis-exporters` targets UP.
2. Platform owner: add `postgres_exporter` to docker-compose.ha.yml (then
   `PgHa*` rules go live with no alert-file change).
3. Platform owner: decide on backup-freshness/restore/failover metrics
   emission (push gateway vs. file-based check job) + HA Grafana dashboard.
