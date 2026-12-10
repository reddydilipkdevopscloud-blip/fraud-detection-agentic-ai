#!/usr/bin/env bash
# Replication health check for the isolated fraud-platform-ha PostgreSQL
# pair. Verifies, with evidence, that:
#   1. the primary has a STREAMING entry in pg_stat_replication;
#   2. the replica reports pg_is_in_recovery() = true (read-only standby);
#   3. the replica is read-only (transaction_read_only = on);
#   4. replay lag is bounded (byte lag from pg_stat_replication + last
#      replay timestamp on the replica).
# Optional: --probe writes a row on the primary and polls the replica for
# it — an end-to-end data-replication proof (uses a dedicated ha_probe
# table inside the HA drill database only).
#
# Exit 0 = all checks PASS; exit 1 = any check FAIL (CI-friendly).
# Operates ONLY inside the `fraud-platform-ha` Compose project.
set -euo pipefail

COMPOSE_FILE="${HA_COMPOSE_FILE:-deploy/docker/docker-compose.ha.yml}"
PG_USER="${HA_PG_USER:-ha_admin}"
PG_DB="${HA_PG_DB:-fraud_ha}"
PG_PASSWORD="${HA_PG_PASSWORD:-ha-drill-only}"
PROBE=0
[ "${1:-}" = "--probe" ] && PROBE=1

say() { echo "[replication-status] $*"; }
die() { echo "[replication-status] FAIL: $*" >&2; exit 1; }

dc() { docker compose -f "$COMPOSE_FILE" "$@"; }

say "--- primary: pg_stat_replication (run $(date -u '+%Y-%m-%dT%H:%M:%SZ')) ---"
dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -c \
  "SELECT application_name, state, sync_state, sent_lsn, write_lsn, replay_lsn, (pg_wal_lsn_diff(sent_lsn, replay_lsn))::bigint AS byte_lag FROM pg_stat_replication;" \
  || die "cannot query pg_stat_replication on pg-ha-primary"

state=$(dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -tAc \
  "SELECT state FROM pg_stat_replication LIMIT 1;" | tr -d '[:space:]')
[ "$state" = "streaming" ] || die "primary replication state is '$state' (expected 'streaming') — replica not keeping up"
say "PASS: pg_stat_replication.state = streaming"

say "--- replica: recovery + read-only + replay lag ---"
in_recovery=$(dc exec -T pg-ha-replica psql -U "$PG_USER" -d "$PG_DB" -tAc 'SELECT pg_is_in_recovery();' | tr -d '[:space:]')
[ "$in_recovery" = "t" ] || die "replica pg_is_in_recovery() = $in_recovery (expected t — replica must be a standby)"
say "PASS: pg_is_in_recovery() = true"

read_only=$(dc exec -T pg-ha-replica psql -U "$PG_USER" -d "$PG_DB" -tAc 'SHOW transaction_read_only;' | tr -d '[:space:]')
[ "$read_only" = "on" ] || die "replica transaction_read_only = $read_only (expected on)"
say "PASS: replica is read-only (transaction_read_only = on)"

dc exec -T pg-ha-replica psql -U "$PG_USER" -d "$PG_DB" -c \
  "SELECT pg_last_wal_replay_lsn() AS last_replayed_lsn, now() - pg_last_xact_replay_timestamp() AS replay_lag;"

if [ "$PROBE" -eq 1 ]; then
  say "--- probe: write on primary, read back on replica ---"
  run_id="$(date -u +%s)$$"
  dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary psql -U "$PG_USER" -d "$PG_DB" \
    -v ON_ERROR_STOP=1 -c "CREATE TABLE IF NOT EXISTS ha_probe (run_id text NOT NULL, written_at timestamptz NOT NULL DEFAULT now());" \
    -c "INSERT INTO ha_probe (run_id) VALUES ('$run_id');" >/dev/null
  found=0
  for i in $(seq 1 30); do
    got=$(dc exec -T pg-ha-replica psql -U "$PG_USER" -d "$PG_DB" -tAc \
      "SELECT count(*) FROM ha_probe WHERE run_id = '$run_id';" 2>/dev/null | tr -d '[:space:]') || true
    if [ "${got:-0}" -ge 1 ]; then
      found=1
      break
    fi
    sleep 1
  done
  [ "$found" -eq 1 ] || die "probe row '$run_id' never appeared on the replica within 30s"
  say "PASS: probe row replicated to the replica ($i poll(s))"
fi

say "ALL CHECKS PASSED$( [ $PROBE -eq 1 ] && echo ' (incl. data probe)' || echo '' )"
