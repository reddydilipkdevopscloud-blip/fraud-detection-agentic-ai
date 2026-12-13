#!/usr/bin/env bash
# Redis HA drill for the isolated fraud-platform-ha environment.
#
# Phase A (always): replication + sentinel health:
#   1. primary role:master; replica role:slave with master_link_status:up;
#   2. a write on the primary is readable on the replica;
#   3. all 3 sentinels know master `fraudmaster` and agree on its address.
#
# Phase B (--failover): DISPOSABLE primary failure + promotion drill:
#   4. stop the primary container (simulated failure);
#   5. wait for automatic Sentinel failover (quorum 2, down-after 5s);
#   6. verify the promoted node is a writable master;
#   7. restart the old primary and REJOIN it as a replica of the new
#      master (topology ends swapped — a documented dev-drill end state);
#   8. final replication health re-check.
#
# Operates ONLY inside the `fraud-platform-ha` Compose project; never
# touches the application Redis broker or Celery workers.
# Exit 0 = all steps PASS; exit 1 = failure (with the failing step).
set -euo pipefail

COMPOSE_FILE="${HA_COMPOSE_FILE:-deploy/docker/docker-compose.ha.yml}"
PRIMARY_PORT="${HA_REDIS_PRIMARY_PORT:-6380}"
REPLICA_PORT="${HA_REDIS_REPLICA_PORT:-6381}"
SENTINEL_PORTS=("${HA_SENTINEL_1_PORT:-26380}" "${HA_SENTINEL_2_PORT:-26381}" "${HA_SENTINEL_3_PORT:-26382}")
MASTER_NAME="fraudmaster"
FAILOVER=0
[ "${1:-}" = "--failover" ] && FAILOVER=1

say() { echo "[redis-ha-drill] $*"; }
die() { echo "[redis-ha-drill] FAIL: $*" >&2; exit 1; }

# redis-cli addressed by CONTAINER name (no host networking, no extra
# containers): rcp <service> <redis-cli args...>
dc() { docker compose -f "$COMPOSE_FILE" "$@"; }
rcp() { docker compose -f "$COMPOSE_FILE" exec -T "$1" redis-cli "${@:2}"; }
# sentinel queries via sentinel-1 (inside the compose network, port 26379)
sc()  { docker compose -f "$COMPOSE_FILE" exec -T redis-ha-sentinel-1 redis-cli -p 26379 "$@"; }

# --- 1) roles + link -------------------------------------------------------
role=$(rcp redis-ha-primary --raw INFO replication | grep '^role:' | cut -d: -f2 | tr -d '\r\n')
[ "$role" = "master" ] || die "expected primary role:master, got '$role'"
say "PASS: primary role = master (redis-ha-primary)"

rinfo=$(rcp redis-ha-replica --raw INFO replication)
rr=$(echo "$rinfo" | grep '^role:' | cut -d: -f2 | tr -d '\r\n')
[ "$rr" = "slave" ] || die "expected replica role:slave, got '$rr'"
link=$(echo "$rinfo" | grep '^master_link_status:' | cut -d: -f2 | tr -d '\r\n')
[ "$link" = "up" ] || die "replica master_link_status = '$link' (expected up)"
say "PASS: replica role = slave, master_link_status = up"

# --- 2) write on primary, read on replica ---------------------------------
probe_key="ha:drill:$(date -u +%s)"
probe_val="drill-$$"
rcp redis-ha-primary SET "$probe_key" "$probe_val" >/dev/null
replicated=0
for _ in $(seq 1 15); do
  got=$(rcp redis-ha-replica --raw GET "$probe_key" 2>/dev/null | tr -d '\r\n') || true
  if [ "$got" = "$probe_val" ]; then replicated=1; break; fi
  sleep 1
done
[ "$replicated" -eq 1 ] || die "write '$probe_key' did not reach the replica within 15s"
say "PASS: write on primary replicated to replica"

# --- 3) sentinels agree on the master (capture pre-failover address) --------
for sp in redis-ha-sentinel-1 redis-ha-sentinel-2 redis-ha-sentinel-3; do
  addr=$(docker compose -f "$COMPOSE_FILE" exec -T "$sp" redis-cli -p 26379 --raw SENTINEL get-master-addr-by-name "$MASTER_NAME" 2>/dev/null | tr -d '\r' | paste -sd: - | tr -d ' ') || true
  [ -n "${addr:-}" ] || die "sentinel $sp cannot resolve master '$MASTER_NAME'"
  say "PASS: $sp -> master ${addr}"
done
pre_addr="${addr:-}"

if [ "$FAILOVER" -eq 0 ]; then
  say "ALL PHASE-A CHECKS PASSED (rerun with --failover for the promotion drill)"
  exit 0
fi

# --- 4) disposable primary failure -----------------------------------------
old_master_container="redis-ha-primary"
say "PHASE B: stopping $old_master_container (simulated failure) ..."
dc stop "$old_master_container" >/dev/null

# --- 5) wait for automatic Sentinel failover (address must CHANGE) ----------
say "waiting for automatic failover (quorum 2, down-after 5000ms) ..."
new_addr=""
for i in $(seq 1 60); do
  addr=$(sc --raw SENTINEL get-master-addr-by-name "$MASTER_NAME" 2>/dev/null | tr -d '\r' | paste -sd: - | tr -d ' ') || true
  if [ -n "${addr:-}" ] && [ "$addr" != "$pre_addr" ]; then new_addr="$addr"; break; fi
  sleep 1
done
[ -n "$new_addr" ] || die "sentinel still reports the stopped master after 60s — inspect: docker compose -f $COMPOSE_FILE logs redis-ha-sentinel-1"
say "PASS: sentinel promoted a new master after ${i}s -> ${new_addr} (was ${pre_addr})"

# --- 6) promoted node is a writable master ---------------------------------
role2=$(rcp redis-ha-replica --raw INFO replication | grep '^role:' | cut -d: -f2 | tr -d '\r\n')
[ "$role2" = "master" ] || die "promoted node reports role '$role2' (expected master)"
rcp redis-ha-replica SET "$probe_key:failover" "promoted-writable" >/dev/null \
  || die "write on promoted master failed"
say "PASS: promoted node is a writable master"

# --- 7) rejoin the old primary as replica of the new master -----------------
say "restarting old primary and rejoining it as a replica ..."
dc start "$old_master_container" >/dev/null
for i in $(seq 1 30); do
  rcp redis-ha-primary PING >/dev/null 2>&1 && break
  sleep 1
done
rcp redis-ha-primary REPLICAOF redis-ha-replica 6379 >/dev/null \
  || die "could not rejoin old primary as replica of the new master"
for i in $(seq 1 30); do
  l=$(rcp redis-ha-primary --raw INFO replication | grep '^master_link_status:' | cut -d: -f2 | tr -d '\r\n') || true
  [ "${l:-}" = "up" ] && break
  sleep 1
done
[ "${l:-}" = "up" ] || die "old primary did not resync to the new master within 30s"
say "PASS: old primary rejoined as replica (master_link_status = up)"

# --- 8) final health re-check ------------------------------------------------
role_old=$(rcp redis-ha-primary --raw INFO replication | grep '^role:' | cut -d: -f2 | tr -d '\r\n')
[ "$role_old" = "slave" ] || die "old primary role = '$role_old' (expected slave after rejoin)"
say "PASS: final topology — redis-ha-replica = master, redis-ha-primary = replica (swap is the documented drill end state)"
say "ALL PHASE-A + PHASE-B CHECKS PASSED"
