#!/usr/bin/env bash
# Backup the ISOLATED fraud-platform-ha environment (PostgreSQL + WAL archive
# + Redis) with checksums, timestamp and non-empty-artifact checks.
#
# Produces under ${HA_BACKUP_DIR:-backups/ha}/<UTC-timestamp>/:
#   postgres-<db>.dump   — pg_dump -Fc (custom format, logical backup)
#   wal_archive/         — snapshot of the primary's /wal_archive (physical
#                          WAL segments produced by archive_command)
#   redis-dump.rdb       — BGSAVE snapshot of the HA primary's RDB
#   SHA256SUMS           — checksums of every artifact (verified on write)
#   manifest.txt         — UTC timestamp, sizes, source containers
# Retention: keeps the newest ${HA_BACKUP_KEEP:-5} timestamped backups.
#
# NEVER touches the application PostgreSQL/Redis: operates only on the
# `fraud-platform-ha` Compose project's containers and volumes.
# NEVER prints credentials; the dump artifacts stay on the operator's host.
set -euo pipefail

COMPOSE_FILE="${HA_COMPOSE_FILE:-deploy/docker/docker-compose.ha.yml}"
PG_USER="${HA_PG_USER:-ha_admin}"
PG_DB="${HA_PG_DB:-fraud_ha}"
PG_PASSWORD="${HA_PG_PASSWORD:-ha-drill-only}"
BACKUP_ROOT="${HA_BACKUP_DIR:-backups/ha}"
KEEP="${HA_BACKUP_KEEP:-5}"

say() { echo "[backup-all] $*"; }
die() { echo "[backup-all] ERROR: $*" >&2; exit 1; }

command -v docker >/dev/null 2>&1 || die "docker not found — run on a Docker-capable host"
dc() { docker compose -f "$COMPOSE_FILE" "$@"; }

TS="$(date -u +%Y%m%dT%H%M%SZ)"
DIR="$BACKUP_ROOT/$TS"
mkdir -p "$DIR"
started="$(date -u +%s)"
say "backup $TS -> $DIR"

# --- 1) PostgreSQL logical backup (pg_dump -Fc, consistent snapshot) -------
say "pg_dump $PG_DB (custom format) ..."
dc exec -T -e PGPASSWORD="$PG_PASSWORD" pg-ha-primary \
  pg_dump -U "$PG_USER" -d "$PG_DB" -Fc > "$DIR/postgres-$PG_DB.dump"
[ -s "$DIR/postgres-$PG_DB.dump" ] || die "pg_dump artifact is empty — refusing to record a backup"

# --- 2) WAL archive snapshot (physical segments from archive_command) ------
say "snapshotting /wal_archive ..."
mkdir -p "$DIR/wal_archive"
dc cp pg-ha-primary:/wal_archive/. "$DIR/wal_archive/" >/dev/null
n_wal=$(find "$DIR/wal_archive" -type f | wc -l)
[ "$n_wal" -ge 1 ] || die "WAL archive snapshot is empty — archiving not working? (archive_mode/archive_command on pg-ha-primary)"

# --- 3) Redis RDB snapshot (BGSAVE on the HA primary, then copy) ----------
say "redis BGSAVE ..."
dc exec -T redis-ha-primary redis-cli BGSAVE >/dev/null
for i in $(seq 1 30); do
  rdb_status=$(dc exec -T redis-ha-primary redis-cli --raw INFO persistence \
    | grep '^rdb_bgsave_in_progress:' | cut -d: -f2 | tr -d '\r\n') || true
  [ "${rdb_status:-1}" = "0" ] && break
  sleep 1
done
[ "${rdb_status:-1}" = "0" ] || die "redis BGSAVE did not finish within 30s"
dc cp redis-ha-primary:/data/dump.rdb "$DIR/redis-dump.rdb" >/dev/null
[ -s "$DIR/redis-dump.rdb" ] || die "redis RDB artifact is empty"

# --- 4) checksums (SHA256SUMS, generated then verified) --------------------
( cd "$DIR" && find . -type f ! -name SHA256SUMS -print0 \
  | xargs -0 sha256sum > SHA256SUMS )
( cd "$DIR" && sha256sum -c --quiet SHA256SUMS ) || die "checksum verification failed"
say "checksums written and verified (SHA256SUMS)"

# --- 5) manifest (UTC timestamp, freshness, sizes) -------------------------
finished="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
{
  echo "backup_utc=$finished"
  echo "compose_project=fraud-platform-ha"
  echo "source=pg-ha-primary redis-ha-primary"
  echo "bytes_postgres_dump=$(stat -c%s "$DIR/postgres-$PG_DB.dump")"
  echo "bytes_redis_rdb=$(stat -c%s "$DIR/redis-dump.rdb")"
  echo "wal_files=$n_wal"
  echo "took_seconds=$(( $(date -u +%s) - started ))"
} > "$DIR/manifest.txt"

# freshness + non-empty final checks
[ "$(date -u -d "$finished" +%s)" -ge "$started" ] || die "manifest timestamp check failed"
for f in "postgres-$PG_DB.dump" redis-dump.rdb manifest.txt SHA256SUMS; do
  [ -s "$DIR/$f" ] || die "artifact $f missing or empty"
done

# --- 6) retention (keep newest $KEEP timestamped dirs, delete older) -------
mapfile -t old < <(ls -1 "$BACKUP_ROOT" 2>/dev/null | grep -E '^[0-9]{8}T[0-9]{6}Z$' | sort -r | tail -n +$((KEEP + 1)) || true)
for d in "${old[@]:-}"; do
  say "retention: removing old backup $BACKUP_ROOT/$d"
  rm -rf "$BACKUP_ROOT/$d"
done

say "DONE: $DIR ($(du -sh "$DIR" | cut -f1)) — validate with scripts/restore/validate-restore.sh $DIR"
