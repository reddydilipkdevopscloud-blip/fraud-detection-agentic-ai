# PostgreSQL HA — isolated primary + streaming replica (HPA Phase 3)

**Status:** IMPLEMENTED BUT NOT RUNTIME-TESTED (authored + static-validated
here; runtime drills need a Docker host — see the runbook).

## Topology (fraud-platform-ha Compose project only)

| Node | Image | Host port | Role |
| --- | --- | --- | --- |
| pg-ha-primary | postgres:16-alpine | 5433 | primary; `wal_level=replica`, `max_wal_senders=10`, `wal_keep_size=256MB`, `hot_standby=on`, `archive_mode=on` with `archive_command` copying to the shared `ha-wal-archive` volume |
| pg-ha-replica | postgres:16-alpine | 5434 | read-only streaming standby, bootstrapped by `pg_basebackup -R` into an initially-empty volume |

The application PostgreSQL (project `fraud-platform`, port 5432, service
`postgres`) is **never referenced** — isolated project, isolated volumes,
no shared network, no 5432 host binding.

## Replication authentication

* dedicated role `replicator` (LOGIN REPLICATION, scram-sha-256 password) —
  created idempotently by `scripts/bootstrap-replica.sh` via psql `\gexec`
  with `%I`/`%L` quoting (injection-safe);
* `pg_hba.conf` entry appended (once, grep-guarded):
  `host replication replicator 0.0.0.0/0 scram-sha-256` — dev-drill scope
  only (compose-internal network; primary not exposed beyond host port 5433).

## Safety guarantees

* bootstrap **refuses** a non-empty replica datadir without `standby.signal`
  (never re-initializes existing data);
* no-op when already bootstrapped;
* physical replication slot `ha_replica_slot` (`-C -S`) + `wal_keep_size`
  keep WAL available for the replica without unbounded retention;
* WAL archiving is on (physical backup path, see backup-and-restore.md).

## Runbook (Docker-capable host, e.g. WSL)

    cd <repo>/fraud-platform
    docker compose -f deploy/docker/docker-compose.ha.yml up -d pg-ha-primary pg-ha-replica
    scripts/bootstrap-replica.sh
    scripts/replication-status.sh --probe

Expected evidence (what PASS looks like):
* `pg_stat_replication.state = streaming`, non-null byte lag;
* replica `pg_is_in_recovery() = t`, `transaction_read_only = on`;
* `--probe`: inserted row visible on the replica within 30s.

## Promotion drill (failover)

Disposable-primary failure drill (dev): stop `pg-ha-primary`, promote the
replica, then reset the environment deliberately:

    docker compose -f deploy/docker/docker-compose.ha.yml stop pg-ha-primary
    docker compose -f deploy/docker/docker-compose.ha.yml exec -T pg-ha-replica \
      psql -U ha_admin -d fraud_ha -c "SELECT pg_promote();"
    # verify writes on the promoted node (host port 5434), then, when done:
    docker compose -f deploy/docker/docker-compose.ha.yml down -v   # full reset, dev only

`pg_promote()` ends the replica's read-only state (it becomes a writable
primary). Because this drill intentionally diverges the pair, the end state
is DISPOSABLE — `down -v` resets it; never do this against real data.

## Monitoring (postgres_exporter, added 2026-12-11)

Two pinned `prometheuscommunity/postgres_exporter:v0.15.0` services run in
the HA compose — `ha-pg-primary-exporter` (host :9132) and
`ha-pg-replica-exporter` (host :9133). Both authenticate as the dedicated
`ha_monitor` role: LOGIN + `pg_monitor` only (read-only stats views; no
superuser, no replication, no writes), created idempotently on the primary
by `scripts/bootstrap-replica.sh` §2b — the role streams to the replica via
WAL, so both exporters share one account.

Metric names are NOT assumed: `deploy/docker/postgres-exporter-queries.yml`
defines them explicitly —

* `ha_pg_replication_byte_lag{application_name, state, sync_state}` —
  `pg_wal_lsn_diff(sent_lsn, replay_lsn)` per streaming replica (primary
  exporter only; absent while no replica is attached);
* `ha_pg_in_recovery` — 1 on the standby, 0 on the primary;
* `ha_pg_wal_receiver_active` — 1 while the standby streams WAL.

All SQL was executed and verified against real PostgreSQL 18.6 (2026-12-11).
Alert rules consume exactly these names plus the scrape `up` series (see
monitoring-and-alerting.md); the draft HA Grafana dashboard shows lag,
recovery state and exporter health per node. Runtime exporter connectivity
is WAITING FOR RUNTIME — run bootstrap-replica.sh so `ha_monitor` exists
before the exporters can authenticate.

## What is verified where

| Claim | Evidence level |
| --- | --- |
| compose structure, no 5432, guards in scripts, YAML/syntax, exporter service pinning/custom queries/least-privilege role grant | UNIT_TEST (tests/unit/test_ha_infrastructure.py, passing) |
| custom-query SQL validity (parses + expected shapes on real PostgreSQL 18.6) | EXECUTED against embedded PostgreSQL 18.6 (2026-12-11) |
| streaming replication, lag, read-only, data probe | WAITING FOR RUNTIME (runbook above) |
| exporter scrape + live metrics + dashboard rendering | WAITING FOR RUNTIME (HA environment + Prometheus/Grafana co-located) |
| promotion drill | WAITING FOR RUNTIME (disposable reset required after) |
