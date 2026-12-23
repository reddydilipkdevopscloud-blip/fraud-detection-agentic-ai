#!/usr/bin/env bash
# ============================================================================
# 08-u8-kafka-postfix-diagnostics.sh - U8-KAFKA-RECOVERY-004
# Read-only live collection of the E1-E15 evidence set defined in
# 07-u8-kafka-postfix-evidence.txt. Post-fix rollout-timeout diagnosis.
#
# Target: account 962988651480 (U8), cluster fraud-platform-sydney,
#         ap-southeast-2, namespace fraud-platform.
#
# SAFETY CONTRACT (enforced by design of the commands below):
#   * READ-ONLY: only get / describe / logs / exec-printenv / quorum-describe.
#   * NO temporary pods, NO pod-creating verbs (run/create/debug are absent).
#   * NO patch, apply, delete, scale, restart, rollout, edit, cp, or attach.
#   * NO PVC/PV mutation, NO cluster-id or broker metadata change.
#   * NO secrets: env dump is SCOPED to five KAFKA_* config keys only.
#   * NO access to old account 523109313332 - the E1 identity gate ABORTS
#     the script if the caller identity is not the U8 account.
#
# Output: 08-u8-kafka-postfix-diagnostics-output.txt (created fresh each run)
# Exit:   0 if all REQUIRED commands succeeded (conditional sections may be
#         skipped with an explicit marker - a skip is a finding, not a failure);
#         nonzero if any required command failed or the identity gate tripped.
# Usage:  bash 08-u8-kafka-postfix-diagnostics.sh
# ============================================================================
set -uo pipefail
NS=fraud-platform
U8_ACCOUNT=962988651480
OLD_ACCOUNT=523109313332
OUT=08-u8-kafka-postfix-diagnostics-output.txt

exec > >(tee "$OUT") 2>&1

FAIL=0
section() { echo; echo "===== $* ===== $(date -u +%Y-%m-%dT%H:%M:%SZ) ====="; }
must() {
  echo "\$ $*"
  "$@"
  local rc=$?
  if [ $rc -ne 0 ]; then
    FAIL=$((FAIL+1)); echo "[REQUIRED-COMMAND-FAILED rc=$rc] $*"
  fi
  return $rc
}
may() {
  echo "\$ $*"
  "$@"
  local rc=$?
  [ $rc -ne 0 ] && echo "(non-fatal, rc=$rc - recorded as a finding, not a failure)"
  return 0
}

section "SCRIPT SELF-HASH"
may sha256sum "$0"

section "START - U8-KAFKA-RECOVERY-004 post-fix diagnostics (UTC: $(date -u +%Y-%m-%dT%H:%M:%SZ))"
echo "Target: account $U8_ACCOUNT | cluster fraud-platform-sydney | ns $NS"
echo "Safety: read-only; no pod creation; no patch/apply/delete/scale/restart; scoped env dump; old account never accessed."

# ---------------------------------------------------------------------------
section "E1 - AWS caller identity + kube context (identity gate)"
# ---------------------------------------------------------------------------
ID_JSON=$(aws sts get-caller-identity --profile fraud-platform-new --output json)
rc=$?
echo "$ID_JSON"
if [ $rc -ne 0 ]; then
  echo "[ABORT] aws sts get-caller-identity failed (rc=$rc) - no evidence collected."; exit 1
fi
if ! printf '%s' "$ID_JSON" | grep -q "\"Account\": \"$U8_ACCOUNT\""; then
  echo "[SAFETY ABORT] caller identity is NOT the U8 account $U8_ACCOUNT - aborting before any cluster query. Old account $OLD_ACCOUNT is never accessed."; exit 2
fi
echo "[GATE PASS] caller identity is the U8 account $U8_ACCOUNT."
must kubectl config current-context

# ---------------------------------------------------------------------------
section "E2 - StatefulSet control state (generation/revisions/policy/replicas)"
# ---------------------------------------------------------------------------
must kubectl -n "$NS" get sts fraud-platform-kafka -o jsonpath='{.metadata.generation} {.status.observedGeneration} updateRev={.status.updateRevision.name} currentRev={.status.currentRevision.name} policy={.spec.podManagementPolicy} desired={.spec.replicas} current={.status.currentReplicas} ready={.status.readyReplicas}{"\n"}'
must kubectl -n "$NS" get sts fraud-platform-kafka -o wide

# ---------------------------------------------------------------------------
section "E3 - Kafka pod states incl. revision hash, termination reasons, node placement"
# ---------------------------------------------------------------------------
must kubectl -n "$NS" get pods -l app.kubernetes.io/component=kafka -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,READY:.status.containerStatuses[0].ready,RESTARTS:.status.containerStatuses[0].restartCount,LAST-REASON:.status.containerStatuses[0].lastState.terminated.reason,EXIT:.status.containerStatuses[0].lastState.terminated.exitCode,REV:.metadata.labels.controller-revision-hash,NODE:.spec.nodeName

# ---------------------------------------------------------------------------
section "E4 - Broker pod describes (events, probes, mounts, securityContext)"
# ---------------------------------------------------------------------------
for i in 0 1 2; do
  must kubectl -n "$NS" describe pod fraud-platform-kafka-$i
done

# ---------------------------------------------------------------------------
section "E5 - Namespace events (sorted by lastTimestamp)"
# ---------------------------------------------------------------------------
must kubectl -n "$NS" get events --sort-by=.lastTimestamp

# ---------------------------------------------------------------------------
section "E6 - Broker logs: current + previous (all three brokers)"
# ---------------------------------------------------------------------------
for i in 0 1 2; do
  echo "--- kafka-$i CURRENT (tail 150) ---"
  must kubectl -n "$NS" logs fraud-platform-kafka-$i --tail=150
  echo "--- kafka-$i PREVIOUS (tail 150; absent if no restart yet) ---"
  may kubectl -n "$NS" logs fraud-platform-kafka-$i --previous --tail=150
done

# ---------------------------------------------------------------------------
section "E7 - Running-pod env (SCOPED to five KAFKA_* config keys; never full env)"
# ---------------------------------------------------------------------------
for i in 0 1 2; do
  PHASE=$(kubectl -n "$NS" get pod fraud-platform-kafka-$i -o jsonpath='{.status.phase}' 2>/dev/null)
  echo "-- kafka-$i phase=${PHASE:-unknown} --"
  if [ "${PHASE:-}" = "Running" ]; then
    must kubectl -n "$NS" exec fraud-platform-kafka-$i -- sh -c 'printenv KAFKA_CONTROLLER_QUORUM_VOTERS KAFKA_CONTROLLER_LISTENER_NAMES KAFKA_LISTENERS KAFKA_LISTENER_SECURITY_PROTOCOL_MAP KAFKA_CLUSTER_ID'
    echo "EXPECTED: voters 0@fraud-platform-kafka-0.kafka-headless:29093,1@fraud-platform-kafka-1.kafka-headless:29093,2@fraud-platform-kafka-2.kafka-headless:29093 | LISTENER_NAMES=CONTROLLER | LISTENERS=PLAINTEXT://:9092,CONTROLLER://:29093 | MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT | CLUSTER_ID=5L6g3nShT-eMCtK--X86sw"
  else
    echo "(SKIP: kafka-$i not Running - running-pod env not collectable; see E13 spec-level check)"
  fi
done

# ---------------------------------------------------------------------------
section "E8 - KRaft quorum + broker registration (only if a broker is Running)"
# ---------------------------------------------------------------------------
RB=$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=kafka -o jsonpath='{.items[?(@.status.phase=="Running")].metadata.name}')
if [ -n "${RB:-}" ]; then
  FIRST="${RB%% *}"; echo "Running broker(s): $RB (probing $FIRST)"
  must kubectl -n "$NS" exec "$FIRST" -- /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
  must kubectl -n "$NS" exec "$FIRST" -- /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --replication
else
  echo "(SKIP: no broker Running - quorum not formed; this is itself a key finding)"
fi

# ---------------------------------------------------------------------------
section "E9 - Services + EndpointSlices (measure; no DNS assumption)"
# ---------------------------------------------------------------------------
must kubectl -n "$NS" get svc,endpointslice -o wide
must kubectl -n "$NS" get endpointslice -l kubernetes.io/service-name=kafka-headless -o yaml
echo "FINDING NOTE: record how many addresses/endpoints kafka-headless carries while pods are not Ready."

# ---------------------------------------------------------------------------
section "E10 - PVC/PV bindings + kafka-0 PV retention check"
# ---------------------------------------------------------------------------
must kubectl -n "$NS" get pvc,pv -o wide
VN=$(kubectl -n "$NS" get pvc data-fraud-platform-kafka-0 -o jsonpath='{.spec.volumeName}')
rc=$?
echo "data-fraud-platform-kafka-0 volumeName = ${VN:-<unset>} (rc=$rc)"
if [ $rc -ne 0 ]; then FAIL=$((FAIL+1)); echo "[REQUIRED-COMMAND-FAILED rc=$rc] pvc volumeName query"; fi
if [ "${VN:-}" = "pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8" ]; then
  echo "[PV RETENTION: MATCH] kafka-0 still binds its original PV pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8"
else
  echo "[PV RETENTION: MISMATCH - recorded as a FINDING, not a script failure] expected pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8, got ${VN:-<unset>}"
fi
echo "--- per-pod volume mounts (from E4 describes; grep excerpt) ---"
for i in 0 1 2; do
  echo "-- kafka-$i --"
  may kubectl -n "$NS" get pod fraud-platform-kafka-$i -o jsonpath='{range .spec.containers[*].volumeMounts[*]}{.name} -> {.mountPath} (ro={.readOnly}){"\n"}{end}'
done

# ---------------------------------------------------------------------------
section "E11 - Exporter: status, pods, logs (downstream-vs-primary evidence)"
# ---------------------------------------------------------------------------
must kubectl -n "$NS" get deploy fraud-platform-kafka-exporter -o wide
must kubectl -n "$NS" get deploy fraud-platform-kafka-exporter -o jsonpath='{.status}{"\n"}'
must kubectl -n "$NS" get pods -l app.kubernetes.io/component=kafka-exporter -o wide
EP=$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=kafka-exporter -o jsonpath='{.items[0].metadata.name}')
if [ -n "${EP:-}" ]; then
  echo "--- exporter pod $EP: describe ---"
  must kubectl -n "$NS" describe pod "$EP"
  echo "--- $EP CURRENT logs (tail 80) ---"
  may kubectl -n "$NS" logs "$EP" --tail=80
  echo "--- $EP PREVIOUS logs (tail 80) ---"
  may kubectl -n "$NS" logs "$EP" --previous --tail=80
else
  echo "(FINDING: no exporter pod found by label - check deployment status above)"
fi

# ---------------------------------------------------------------------------
section "E13 - Live STS spec env vs corrected manifest (spec-level activation)"
# ---------------------------------------------------------------------------
ENVSPEC=$(kubectl -n "$NS" get sts fraud-platform-kafka -o jsonpath='{range .spec.template.spec.containers[0].env[*]}{.name}={.value}{"\n"}{end}')
rc=$?
if [ $rc -ne 0 ]; then
  FAIL=$((FAIL+1)); echo "[REQUIRED-COMMAND-FAILED rc=$rc] sts env extraction"
else
  echo "$ENVSPEC" | grep -E 'QUORUM_VOTERS|LISTENER'
  if ! echo "$ENVSPEC" | grep -q 'KAFKA_CONTROLLER_QUORUM_VOTERS=0@fraud-platform-kafka-0.kafka-headless:29093,1@fraud-platform-kafka-1.kafka-headless:29093,2@fraud-platform-kafka-2.kafka-headless:29093'; then
    echo "[FINDING: live spec voters do NOT match the corrected manifest]"
  else
    echo "[SPEC MATCH] voters 0@/1@/2@ present in live STS spec"
  fi
  if echo "$ENVSPEC" | grep -q 'KAFKA_CONTROLLER_LISTENER_NAME='; then
    echo "[FINDING: singular KAFKA_CONTROLLER_LISTENER_NAME still present in live spec]"
  else
    echo "[SPEC MATCH] plural KAFKA_CONTROLLER_LISTENER_NAMES form (no singular key)"
  fi
fi

# ---------------------------------------------------------------------------
section "E14 - Voter DNS resolution from a Running broker (H1 discriminator; only if Running)"
# ---------------------------------------------------------------------------
if [ -n "${RB:-}" ]; then
  must kubectl -n "$NS" exec "${RB%% *}" -- getent hosts fraud-platform-kafka-0.kafka-headless fraud-platform-kafka-1.kafka-headless fraud-platform-kafka-2.kafka-headless
else
  echo "(SKIP: no broker Running - getent probe unavailable; EndpointSlices in E9 carry the evidence instead)"
fi

# ---------------------------------------------------------------------------
section "E15 - Scheduling sanity: nodes + namespace pods wide"
# ---------------------------------------------------------------------------
must kubectl get nodes
must kubectl -n "$NS" get pods -o wide

# ---------------------------------------------------------------------------
section "END - collection summary"
# ---------------------------------------------------------------------------
echo "Required-command failures: $FAIL"
echo "Conditional skips above are findings, not failures."
echo "Output saved to: $OUT (UTC end: $(date -u +%Y-%m-%dT%H:%M:%SZ))"
if [ "$FAIL" -gt 0 ]; then
  echo "RESULT: FAILED - one or more required diagnostic commands failed; outputs above are still diagnostic."
  exit 1
fi
echo "RESULT: OK - full required evidence set collected; paste $OUT back for adjudication."
exit 0
