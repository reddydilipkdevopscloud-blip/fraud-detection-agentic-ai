# Capacity and cost analysis — HA environments (HPA Phase 7 context)

**Status:** ANALYSIS ONLY (no cloud capacity provisioned — constraint
respected: no MSK, no new EKS nodes, no GKE changes).

## Local dev HA footprint (Docker host, e.g. WSL)

| Environment | Containers | Approx. idle RAM | Notes |
| --- | --- | --- | --- |
| fraud-platform-ha | 2× postgres:16-alpine, 2× redis:7-alpine, 3× redis-sentinel (redis:7-alpine), 2× redis_exporter | ~0.6-1.0 GB total | sentinels ~5 MB each; exporters ~10 MB each; postgres ~100-200 MB each; images share layers with the app stack |
| fraud-platform-kafka-ha | 3× apache/kafka:3.9.0 (JVM, combined mode) | ~1.2-2.1 GB total (~400-700 MB/broker with KRaft defaults) | biggest dev item; stop it when not drilling (`docker compose ... stop`) |

Both are DISPOSABLE (volumes reset by `down -v`); no egress/disk cost beyond
the operator's host. WAL archive volume growth: bounded by retention work —
`archive_command` keeps every segment; clean the `ha-wal-archive` volume or
bound it when drills repeat (deliberate simplicity vs. added cleanup cron —
see backup-and-restore.md retention).

## Production constraints (unchanged, evidenced earlier)

| Path | Blocker | Status |
| --- | --- | --- |
| AWS MSK | Organizations SCP `p-367dpt1b` denies discovery | BLOCKED BY EXTERNAL DEPENDENCY — requires SCP exception from the AWS account owner |
| EKS self-managed Kafka | `fraud-platform-sydney` has a single t3.small worker (2 vCPU / 2 GB) | BLOCKED BY EXTERNAL DEPENDENCY — 3 brokers need >= 3 workers of >= t3.medium class; cost est. below |
| GKE Postgres HA | no operator/managed PG decision | NOT STARTED — Cloud SQL / AlloyDB evaluation recommended before self-managing Postgres on GKE |

### Indicative production sizing (NOT provisioned)
* 3-broker MSK or EKS Kafka: 3 × kafka.m5.large (MSK ~$0.21/h ≈ **$460/mo**
  region-dependent) + storage ~3× 1 TB gp3 ≈ $300/mo — rough order of
  magnitude only; requires SCP exception + quota review before any decision.
* GKE Postgres HA (self-managed, if chosen): 3 × n2-standard-2 + PDs ≈ $280-350/mo;
  managed Cloud SQL HA (2 vCPU/8 GB) ≈ $120-200/mo — managed recommended.

## Recommendation
1. Keep ALL HA validation in the isolated local compose environments — zero
   marginal cloud cost.
2. For production streaming, prefer MSK (managed) over EKS self-managed once
   the SCP exception lands — self-managing 3 brokers on EKS is strictly more
   operational cost.
3. For production Postgres, prefer a managed HA offering (Cloud SQL/AlloyDB)
   over self-managed replication on GKE — the dev streaming pair remains the
   DR/validation reference.
