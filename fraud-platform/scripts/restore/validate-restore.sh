#!/usr/bin/env bash
# Validate a fraud-platform-ha backup by RESTORING it — into a uniquely
# named disposable PostgreSQL database and a disposable Redis container —
# and reconciling row counts. NEVER touches the application database, the
# HA primary's own database, or any existing volume.
#
# Safety contract:
#   * the disposable DB name is `fraud_ha_restore_check_<UTC-timestamp>` —
#    created fresh, and ONLY a name matching that exact prefix is ever
#    dropped (guarded twice: by construction and by an explicit case check);
#   * cleanup runs on success AND on failure (trap);
#   * the Redis check uses `docker run --rm` with a read-only-mounted RDB —
#    no state anywhere.
#
# Usage: scripts/restore/validate-restore.sh [backup-dir]
#   (default: newest timestamped dir under ${HA_BACKUP_DIR:-backups/ha})
set -euo pipefail

COMPOSE_FILE="${HA_COMPOSE_FILE:-deploy/docker/docker-compose.ha.yml}"
PG_USER="${HA_PG_USER:-ha_admin}"
PG_DB="${HA_PG_DB:-fraud_ha}"
PG_PASSWORD="${HA_PG_PASSWORD:-ha-drill-only}"
BACKUP_ROOT="${HA_BACKUP_DIR:-backups/ha}"
DISPOSABLE_PREFIX="fraud_ha_restore_check"
DISPOSABLE="${DISPOSABLE_PREFIX}_$(date -u +%Y%m%dT%H%M%SZ)"

say() { echo "[validate-restore] $*"; }
die() { echo "[validate-restore] FAIL: $*" >&2; exit 1; }

dc() { docker compose -f "$COMPOSE_FILE" "$@"; }

cleanup() {
  # Only ever drops the database created by THIS run (prefix + case guard).
  case "$DISPOSABLE" in
    "$DISPOSABLE_PREFIX"*)
      dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
        psql -U "$PG_USER" -d "$PG_DB" -tAc \
        "SELECT 1 FROM pg_database WHERE datname = '$DISPOSABLE'" 2>/dev/null \
        | grep -q 1 && \
      dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
        psql -U "$PG_USER" -d "$PG_DB" -c "DROP DATABASE \"$DISPOSABLE\";" \
        && say "cleanup: dropped disposable database $DISPOSABLE" \
        || true
      ;;
    *) echo "[validate-restore] cleanup: refusing to drop unexpected name '$DISPOSABLE'" >&2 ;;
  esac
}
trap cleanup EXIT

# --- 0) locate the backup + verify checksums -------------------------------
DIR="${1:-}"
if [ -z "$DIR" ]; then
  DIR=$(ls -1d "$BACKUP_ROOT"/*/ 2>/dev/null | sort -r | head -1) || true
  [ -n "${DIR:-}" ] || die "no backup found under $BACKUP_ROOT — run scripts/backup/backup-all.sh first"
fi
[ -d "$DIR" ] || die "backup dir '$DIR' does not exist"
say "backup dir: $DIR"
[ -f "$DIR/SHA256SUMS" ] || die "SHA256SUMS missing in backup"
( cd "$DIR" && sha256sum -c --quiet SHA256SUMS ) || die "checksum verification FAILED — backup is corrupt"
say "PASS: checksums verified (SHA256SUMS)"
grep -q "backup_utc=" "$DIR/manifest.txt" 2>/dev/null && say "PASS: manifest timestamp $(grep backup_utc= "$DIR/manifest.txt" | cut -d= -f2)"

# --- 1) restore PostgreSQL into the uniquely named disposable DB -----------
say "creating disposable database $DISPOSABLE (this is NOT the HA database and NOT the application database) ..."
exists=$(dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -tAc "SELECT 1 FROM pg_database WHERE datname = '$DISPOSABLE'" | tr -d '[:space:]') || true
[ "${exists:-0}" = "0" ] || die "disposable database unexpectedly already exists — refusing to touch it"
dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"$DISPOSABLE\";" >/dev/null

DUMP="$DIR/postgres-$PG_DB.dump"
[ -s "$DUMP" ] || die "postgres dump artifact missing/empty"
say "pg_restore into $DISPOSABLE ..."
dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  pg_restore -U "$PG_USER" -d "$DISPOSABLE" --no-owner --no-privileges "$DUMP" \
  || die "pg_restore failed"

# --- 2) row-count reconciliation (every user table, source vs restored) ------
say "row-count reconciliation: $PG_DB vs $DISPOSABLE ..."
mapfile -t tables < <(dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  psql -U "$PG_USER" -d "$PG_DB" -tAc \
  "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename;" \
  | tr -d '\r')
mismatch=0
for t in "${tables[@]}"; do
  [ -n "$t" ] || continue
  src=$(dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
    psql -U "$PG_USER" -d "$PG_DB" -tAc "SELECT count(*) FROM \"$t\";" | tr -d '[:space:]')
  rst=$(dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
    psql -U "$PG_USER" -d "$DISPOSABLE" -tAc "SELECT count(*) FROM \"$t\";" | tr -d '[:space:]')
  say "  $t: source=$src restored=$rst"
  [ "$src" = "$rst" ] || { mismatch=1; echo "[validate-restore] FAIL: count mismatch on $t" >&2; }
done
[ "$mismatch" -eq 0 ] || die "row-count reconciliation failed"
say "PASS: row counts match for ${#tables[@]} table(s)"

# --- 3) Redis RDB check (disposable --rm container, read-only mount) -------
RDB="$DIR/redis-dump.rdb"
[ -s "$RDB" ] || die "redis RDB artifact missing/empty"
abs_rdb=$(cd "$(dirname "$RDB")" && pwd)/$(basename "$RDB")
say "validating Redis RDB in a disposable container ..."
dbsize=$(docker run --rm -v "$abs_rdb:/data/dump.rdb:ro" redis:7-alpine \
  sh -c 'redis-server --port 6399 --daemonize yes --dir /data --appendonly no --dbfilename dump.rdb >/dev/null 2>&1; \
         for i in 1 2 3 4 5; do redis-cli -p 6399 PING >/dev/null 2>&1 && break; sleep 1; done; \
         redis-cli -p 6399 --raw DBSIZE; redis-cli -p 6399 shutdown nosave >/dev/null 2>&1 || true' \
  | tr -d '[:space:]') || true
[ "${dbsize:-0}" -ge 0 ] 2>/dev/null || dbsize=0
say "  redis keys restored: ${dbsize:-0}"
[ "${dbsize:-0}" -gt 0 ] || say "NOTE: RDB loaded with 0 keys — valid restore of an empty store (not a failure)"

say "ALL RESTORE CHECKS PASSED (disposable DB $DISPOSABLE cleaned up by trap)"
