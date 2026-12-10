#!/usr/bin/env bash
# Bootstrap the fraud-platform-ha PostgreSQL streaming replica.
#
# SAFE BY CONSTRUCTION:
#   * operates ONLY inside the isolated `fraud-platform-ha` Compose project;
#   * REFUSES to touch a non-empty replica data directory (never
#     re-initializes an existing replica or overwrites data);
#   * no-op when the replica is already bootstrapped (standby.signal);
#   * replication role + pg_hba.conf changes on the HA primary are
#     idempotent (grep-before-append, psql \gexec with %I/%L quoting).
#
# Usage (from the fraud-platform/ repository root, on a Docker-capable host):
#   scripts/bootstrap-replica.sh
#
# Environment overrides: HA_COMPOSE_FILE, HA_PG_USER, HA_PG_DB,
# HA_PG_PASSWORD, HA_PG_REPL_USER, HA_PG_REPL_PASSWORD,
# HA_PG_MONITOR_USER, HA_PG_MONITOR_PASSWORD (all dev-drill defaults).
set -euo pipefail

COMPOSE_FILE="${HA_COMPOSE_FILE:-deploy/docker/docker-compose.ha.yml}"
PG_USER="${HA_PG_USER:-ha_admin}"
PG_DB="${HA_PG_DB:-fraud_ha}"
PG_PASSWORD="${HA_PG_PASSWORD:-ha-drill-only}"
REPL_USER="${HA_PG_REPL_USER:-replicator}"
REPL_PASSWORD="${HA_PG_REPL_PASSWORD:-ha-drill-only}"
MON_USER="${HA_PG_MONITOR_USER:-ha_monitor}"
MON_PASSWORD="${HA_PG_MONITOR_PASSWORD:-ha-drill-only}"
PGDATA_DIR="/var/lib/postgresql/data"

say()  { echo "[bootstrap-replica] $*"; }
die()  { echo "[bootstrap-replica] ERROR: $*" >&2; exit 1; }

command -v docker >/dev/null 2>&1 \
  || die "docker not found — run this on a Docker-capable host (e.g. WSL)"

dc() { docker compose -f "$COMPOSE_FILE" "$@"; }

# --- 0) HA primary must be up and accepting connections -------------------
dc exec -T pg-ha-primary pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null \
  || die "pg-ha-primary not ready — start it first: docker compose -f $COMPOSE_FILE up -d pg-ha-primary"

# --- 1) Refuse to bootstrap over existing replica data -------------------
# The replica container idles in a wait-loop until standby.signal exists;
# anything else in PGDATA means pre-existing data we must not overwrite.
if dc exec -T pg-ha-replica test -f "$PGDATA_DIR/standby.signal" 2>/dev/null; then
  say "replica already bootstrapped (standby.signal present) — nothing to do."
  exit 0
fi
if [ -n "$(dc exec -T pg-ha-replica sh -c "ls -A '$PGDATA_DIR' 2>/dev/null | grep -v '^lost\+found$' | head -1")" ]; then
  die "replica PGDATA is non-empty without standby.signal — REFUSING to overwrite existing data. Reset deliberately with: docker compose -f $COMPOSE_FILE down -v"
fi

# --- 2) Replication role (idempotent, injection-safe via \gexec) ---------
say "ensuring replication role '$REPL_USER' on pg-ha-primary ..."
dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 \
  -v ru="$REPL_USER" -v rp="$REPL_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I WITH LOGIN REPLICATION PASSWORD %L', :'ru', :'rp')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'ru') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN REPLICATION PASSWORD %L', :'ru', :'rp')
 WHERE EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'ru') \gexec
SQL

# --- 2b) least-privilege monitoring role for postgres_exporter ----------
# LOGIN + pg_monitor (read-only stats views: pg_stat_replication,
# pg_stat_wal_receiver, pg_is_in_recovery) — NO superuser, NO writes.
# Created on the PRIMARY; the role definition streams to the replica via
# WAL, so ha-pg-replica-exporter authenticates with the same role.
# (GRANT pg_monitor verified against real PostgreSQL 18.6 on 2026-12-11.)
say "ensuring monitoring role '$MON_USER' (LOGIN + pg_monitor) ..."
dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 \
  -v mu="$MON_USER" -v mp="$MON_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L', :'mu', :'mp')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'mu') \gexec
GRANT pg_monitor TO :"mu";
SQL

# --- 3) pg_hba.conf replication entry (idempotent append + reload) ------
HBA_LINE="host replication $REPL_USER 0.0.0.0/0 scram-sha-256"
if ! dc exec -T pg-ha-primary sh -c "grep -qF '$HBA_LINE' '$PGDATA_DIR/pg_hba.conf'"; then
  say "appending replication pg_hba.conf entry ..."
  dc exec -T pg-ha-primary sh -c "printf '%s\n' '$HBA_LINE' >> '$PGDATA_DIR/pg_hba.conf'"
fi
dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -tAc 'SELECT pg_reload_conf();' >/dev/null

# --- 4) pg_basebackup -R (fills the empty replica PGDATA) ----------------
say "running pg_basebackup -R from pg-ha-primary (this copies the cluster + writes standby.signal) ..."
dc exec -T -e PGPASSWORD="$REPL_PASSWORD" pg-ha-replica \
  pg_basebackup -h pg-ha-primary -p 5432 -U "$REPL_USER" \
    -R -X stream -C -S ha_replica_slot -D "$PGDATA_DIR" -P

# The replica wait-loop notices standby.signal within 5s and starts postgres.
say "waiting for the replica to start in recovery mode ..."
ready=0
for _ in $(seq 1 30); do
  if dc exec -T pg-ha-replica pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
[ "$ready" -eq 1 ] || die "replica did not become ready within 60s — check: docker compose -f $COMPOSE_FILE logs pg-ha-replica"

in_recovery=$(dc exec -T pg-ha-replica psql -U "$PG_USER" -d "$PG_DB" -tAc 'SELECT pg_is_in_recovery();' | tr -d '[:space:]')
[ "$in_recovery" = "t" ] || die "replica is up but pg_is_in_recovery() != true — unexpected state, inspect before proceeding."

say "DONE: replica bootstrapped and in recovery. Verify with: scripts/replication-status.sh"
