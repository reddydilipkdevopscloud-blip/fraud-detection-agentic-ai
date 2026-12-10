# Backup and restore — validation contract (HPA Phase 6)

**Status:** IMPLEMENTED BUT NOT RUNTIME-TESTED (scripts authored + syntax +
safety-guard unit tests pass; execution needs the Docker host).

## Scripts

* `scripts/backup/backup-all.sh` — produces under
  `${HA_BACKUP_DIR:-backups/ha}/<UTC-timestamp>/`:
  * `postgres-<db>.dump` — logical backup, `pg_dump -Fc` (consistent,
    custom format, single artifact);
  * `wal_archive/` — snapshot of the primary's `/wal_archive` (physical WAL
    segments from `archive_mode`/`archive_command`);
  * `redis-dump.rdb` — `BGSAVE` snapshot of the HA Redis primary;
  * `SHA256SUMS` — checksums of every artifact, **verified immediately
    after writing**;
  * `manifest.txt` — UTC timestamp, byte sizes, WAL file count, duration;
    freshness asserted (timestamp >= backup start).
  * non-empty-artifact checks for every file; retention keeps the newest
    `${HA_BACKUP_KEEP:-5}` timestamped dirs (pattern-guarded deletion only).
* `scripts/restore/validate-restore.sh [backup-dir]` — proves the backup
  restores:
  1. re-verifies `SHA256SUMS` (corruption detection);
  2. restores the PostgreSQL dump into a **uniquely named disposable
     database** `fraud_ha_restore_check_<UTC-timestamp>` on the HA primary —
     never the HA application database, never the app PostgreSQL;
  3. reconciles row counts for **every** public table, source vs restored;
  4. loads the Redis RDB in a disposable `docker run --rm` container
     (read-only mount) and reports the restored key count;
  5. drops ONLY the disposable database it created this run — double-guarded
     (name prefix by construction + explicit `case` check) and cleaned up via
     `trap ... EXIT` on both success and failure.

## Runbook (Docker host)

    # with the fraud-platform-ha environment running:
    scripts/backup/backup-all.sh
    scripts/restore/validate-restore.sh            # newest backup
    scripts/restore/validate-restore.sh backups/ha/<timestamp>   # explicit

## Safety invariants (also pinned by unit tests)

* only the `fraud-platform-ha` Compose project is touched;
* no existing database is ever dropped (only this run's disposable DB name);
* no volume is overwritten (restore writes into a database, not a datadir);
* credentials are never printed — artifacts stay on the operator's host;
* WAL archive validation = the snapshot is non-empty + checksummed; PITR
  replay (restore_command) is NOT claimed — logical-restore validation is
  the verified path here; PITR is documented as a next step (see
  disaster-recovery.md).

## Honest gaps

| Item | Status |
| --- | --- |
| Logical backup + checksums + manifest + retention | IMPLEMENTED, unit-tested guards |
| Restore + row-count reconciliation + guarded cleanup | IMPLEMENTED, unit-tested guards |
| Physical PITR (restore_command, recovery target time) | NOT STARTED — WAL archive is captured; replay drill deliberately deferred (needs a disposable primary clone; next action in disaster-recovery.md) |
| Scheduled backups (cron/GitHub Actions) | NOT STARTED — operator decision (no schedules added anywhere) |
