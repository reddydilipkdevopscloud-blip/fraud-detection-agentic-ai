#!/usr/bin/env bash
# 46-u8-redis-b1-readonly-volume-inspection.sh (2026-12-23)
# PHASE B1 (APPROVED BY USER, B1 ONLY - B2 IS NOT EXECUTED BY THIS SCRIPT):
# read-only inspection of the redis-data PVC via a TEMPORARY diagnostic pod. APPROVED SCOPE:
#   - Create one temporary pod (fixed name fraud-platform-redis-data-inspect-b1) with the
#     EXISTING PVC redis-data mounted strictly readOnly: true - readOnly at BOTH the PVC
#     volume source AND the container volumeMount (belt and braces). No writable mount.
#   - Verify the mount is READ-ONLY BEFORE any data inspection: (1) kernel /proc/mounts 'ro'
#     flag check, (2) a negative write test on /data that MUST fail; if a write unexpectedly
#     succeeds the script ABORTS before inspecting anything (removing only its own probe file).
#   - Inspect numeric UID/GID and permissions of /data and /data/appendonlydir (ls -ldn/-lan),
#     AOF artifact presence + manifest.aof (read-only cat), and read-only integrity inspection
#     via redis-check-aof / redis-check-rdb with stdin CLOSED so no interactive repair prompt
#     can ever be answered.
#   - HARD PROHIBITIONS (this script performs NONE of these): no chown, no chmod, no fsGroup,
#     no PVC/PV change, no Redis deployment patch or restart, no rollout, no AOF repair or
#     modification, no data deletion. The in-pod script contains zero mutating commands (the
#     only rm -f targets this script's own failed write-probe file, in the abort path only).
#   - The temporary pod is pinned to the node of an existing redis pod (RWO volume: same-node
#     second mount only, avoids Multi-Attach failure), and is DELETED after inspection on BOTH
#     success and failure paths (ERR + EXIT traps), with deletion confirmed.
#   - Post-run invariants verified and asserted: PVC uid/phase/volumeName unchanged, PV name and
#     phase unchanged, Redis deployment uid + full spec unchanged (proves no patch/restart/
#     fsGroup change).
# Identity gates identical to scripts 43/45 (E1/E2): STS caller account must be EXACTLY the
# permitted new account (the old account is never permitted); kubectl context endpoint must
# equal the aws eks describe-cluster fraud-platform-sydney endpoint. No override. Fail closed.
# USAGE: cd to any dir; run: bash 46-u8-redis-b1-readonly-volume-inspection.sh
set -Eeuo pipefail
NS=fraud-platform
K="kubectl -n $NS"
PODNAME=fraud-platform-redis-data-inspect-b1
LOG="$PWD/46-redis-b1-transcript-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$LOG") 2>&1
POD_CREATED=0
cleanup(){
  if [ "$POD_CREATED" = "1" ]; then
    echo "cleanup: deleting temporary diagnostic pod $PODNAME (ignore-not-found, wait)"
    kubectl -n "$NS" delete pod "$PODNAME" --ignore-not-found=true --wait=true >/dev/null 2>&1 || true
  fi
}
trap 'RC=$?; cleanup; echo; echo "##### UNEXPECTED FAILURE (exit $RC) at line $LINENO - stopped; temp pod cleanup attempted. Paste this ENTIRE transcript (or attach: $LOG). #####" >&2; exit $RC' ERR
trap 'cleanup' EXIT
die(){ echo; echo "##### STOP: $* #####"; echo "No further steps executed. Paste this ENTIRE transcript (or attach: $LOG) into the session."; exit 1; }
ok(){ echo "PASS: $*"; }
section(){ echo; echo "========== $* =========="; }

section "STEP 0: PRE-FLIGHT (identity gates - fail closed)"
for exe in kubectl aws jq sha256sum awk; do
  command -v "$exe" >/dev/null 2>&1 || die "preflight: required executable '$exe' not found in PATH - STOP"
done
echo '{"ok":true}' | jq -e '.ok' >/dev/null 2>&1 || die "preflight: jq present but not functional - STOP"
ok "required executables present: kubectl, aws, jq, sha256sum, awk"
AWSACCT=$(aws sts get-caller-identity --profile fraud-platform-new --region ap-southeast-2 --query Account --output text 2>/dev/null) \
  || AWSACCT=$(aws sts get-caller-identity --region ap-southeast-2 --query Account --output text 2>/dev/null) \
  || die "E1: aws sts get-caller-identity FAILED (no usable credentials) - STOP"
[ -n "$AWSACCT" ] || die "E1: STS returned empty account - STOP"
echo "STS caller account: $AWSACCT"
[ "$AWSACCT" = "962988651480" ] || die "E1: caller account is '$AWSACCT' - expected EXACTLY the permitted new account - STOP"
ok "E1: AWS identity verified - new account exactly"
CTX=$(kubectl config current-context 2>/dev/null) || die "E2: cannot read current kubectl context - STOP"
EP_EKS=$(aws eks describe-cluster --name fraud-platform-sydney --region ap-southeast-2 --query cluster.endpoint --output text 2>/dev/null) \
  || die "E2: aws eks describe-cluster fraud-platform-sydney (ap-southeast-2) FAILED - STOP"
{ [ -n "$EP_EKS" ] && [ "$EP_EKS" != "None" ]; } || die "E2: EKS endpoint not returned - STOP"
EP_KUBE=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}' 2>/dev/null) || die "E2: cannot read kube context server endpoint - STOP"
echo "context: $CTX"
echo "kube server endpoint: $EP_KUBE"
echo "eks cluster endpoint: $EP_EKS"
[ "$EP_KUBE" = "$EP_EKS" ] || die "E2: kubectl context does NOT target exactly cluster fraud-platform-sydney (ap-southeast-2) - STOP"
ok "E2: kubectl context targets EXACTLY cluster fraud-platform-sydney (ap-southeast-2)"
[ "$($K auth can-i create pods 2>/dev/null)" = "yes" ] || die "no RBAC to create the temporary diagnostic pod in ns $NS - STOP"
[ "$($K auth can-i delete pods 2>/dev/null)" = "yes" ] || die "no RBAC to delete the temporary diagnostic pod in ns $NS - STOP"
[ "$($K auth can-i get pods 2>/dev/null)" = "yes" ] || die "no RBAC to get pods in ns $NS - STOP"
[ "$($K auth can-i get persistentvolumeclaims 2>/dev/null)" = "yes" ] || die "no RBAC to get pvc in ns $NS - STOP"
ok "RBAC confirmed: create/delete/get pods, get pvc (temporary diagnostic pod only)"

section "STEP 1: PRE-STATE EVIDENCE (read-only) - deployment, pods, PVC/PV invariants"
DEP_J=$($K get deploy fraud-platform-redis -o json) || die "cannot read deployment fraud-platform-redis - STOP"
DEP_UID_BEFORE=$(jq -r '.metadata.uid' <<<"$DEP_J")
DEP_SPEC_BEFORE=$(jq -cS '.spec' <<<"$DEP_J")
DEP_IMG=$(jq -r '.spec.template.spec.containers[0].image' <<<"$DEP_J")
echo "deployment image: $DEP_IMG"
[ "$DEP_IMG" = "redis:7-alpine" ] || die "deployment image is '$DEP_IMG' - expected redis:7-alpine per approved environment facts - STOP"
echo "deployment pod securityContext: $(jq -c '.spec.template.spec.securityContext // null' <<<"$DEP_J")"
echo "deployment container securityContext: $(jq -c '.spec.template.spec.containers[0].securityContext // null' <<<"$DEP_J")"
echo "deployment replicas: $(jq -r '.spec.replicas' <<<"$DEP_J") | ready: $(jq -r '.status.readyReplicas // 0' <<<"$DEP_J")"
PVC_J=$($K get pvc redis-data -o json) || die "cannot read pvc redis-data - STOP"
PVC_UID_BEFORE=$(jq -r '.metadata.uid' <<<"$PVC_J")
PVC_PHASE_BEFORE=$(jq -r '.status.phase' <<<"$PVC_J")
PV_NAME_BEFORE=$(jq -r '.spec.volumeName // empty' <<<"$PVC_J")
[ "$PVC_PHASE_BEFORE" = "Bound" ] || die "pvc redis-data is '$PVC_PHASE_BEFORE' (expected Bound) - STOP"
[ -n "$PV_NAME_BEFORE" ] || die "pvc redis-data has no volumeName - STOP"
PV_PHASE_BEFORE=$(kubectl get pv "$PV_NAME_BEFORE" -o jsonpath='{.status.phase}' 2>/dev/null) || die "cannot read pv $PV_NAME_BEFORE - STOP"
echo "pvc: phase=$PVC_PHASE_BEFORE volumeName=$PV_NAME_BEFORE accessModes=$(jq -c '.spec.accessModes' <<<"$PVC_J") volumeMode=$(jq -r '.spec.volumeMode // "Filesystem"' <<<"$PVC_J")"
echo "pv:  name=$PV_NAME_BEFORE phase=$PV_PHASE_BEFORE reclaimPolicy=$(kubectl get pv "$PV_NAME_BEFORE" -o jsonpath='{.spec.persistentVolumeReclaimPolicy}' 2>/dev/null)"
SEL=$(jq -r '.spec.selector.matchLabels | to_entries | map("\(.key)=\(.value)") | join(",")' <<<"$DEP_J") || die "cannot extract redis pod selector - STOP"
PODS_J=$($K get pods -l "$SEL" -o json) || die "cannot list redis pods - STOP"
echo "redis pods found: $(jq -r '.items | length' <<<"$PODS_J")"
jq -r '.items[] | "redis pod: \(.metadata.name) phase=\(.status.phase) node=\(.spec.nodeName // "<none>") restarts=\(.status.containerStatuses[0].restartCount // 0)"' <<<"$PODS_J"
NODE=$(jq -r '[.items[] | select(.spec.nodeName != null) | .spec.nodeName][0] // empty' <<<"$PODS_J")
[ -n "$NODE" ] || die "B1: no scheduled redis pod found to pin the diagnostic pod to (RWO volume needs same-node mount) - STOP"
echo "diagnostic pod will be pinned to redis pod node: $NODE (read-only second mount on same node - RWO compliant)"

section "STEP 2: BUILD + SELF-VALIDATE THE POD SPEC (readOnly guarantees asserted BEFORE creation)"
INSPECT=$(cat <<'IEOF'
set -u
echo "##### B1 READ-ONLY VOLUME INSPECTION - in-pod script start #####"
echo "=== STEP R0: MOUNT READ-ONLY VERIFICATION (before any data inspection) ==="
MOUNT_LINE=$(grep ' /data ' /proc/mounts || true)
if [ -z "$MOUNT_LINE" ]; then echo "FATAL-B1(R0): no /data mount found in /proc/mounts - aborting before data inspection"; exit 21; fi
echo "/proc/mounts: $MOUNT_LINE"
OPTS=$(echo "$MOUNT_LINE" | cut -d' ' -f4)
case "$OPTS" in
  ro|ro,*) echo "PASS-B1(R0): /data mount options start with 'ro' (kernel-confirmed read-only)";;
  *) echo "FATAL-B1(R0): /data mount options are '$OPTS' - NOT read-only - aborting before data inspection"; exit 22;;
esac
TS=$(date +%Y%m%d%H%M%S)
if touch "/data/.b1-ro-verify-$TS" 2>/dev/null; then
  rm -f "/data/.b1-ro-verify-$TS"
  echo "FATAL-B1(R0): WRITE SUCCEEDED on supposedly read-only /data - mount is WRITABLE - aborting before data inspection (only the just-created probe file was removed)"
  exit 23
fi
echo "PASS-B1(R0): negative write test on /data failed as required - filesystem-level read-only confirmed"
echo "=== STEP R1: in-pod identity (root viewer on a read-only mount - writes impossible) ==="
id
echo "=== STEP R2: /data ownership and permissions (numeric UID/GID) ==="
ls -ldn /data
echo "--- /data contents (numeric) ---"
ls -lan /data
echo "=== STEP R3: /data/appendonlydir ownership and permissions (numeric) ==="
if [ -d /data/appendonlydir ]; then
  echo "appendonlydir: PRESENT"
  ls -ldn /data/appendonlydir
  echo "--- appendonlydir contents (numeric) ---"
  ls -lan /data/appendonlydir
else
  echo "appendonlydir: NOT PRESENT under /data (consistent with the reported startup failure)"
fi
echo "=== STEP R4: AOF artifact presence ==="
if [ -f /data/appendonlydir/manifest.aof ]; then
  echo "--- manifest.aof (read-only cat) ---"
  cat /data/appendonlydir/manifest.aof
else
  echo "manifest.aof: not present"
fi
AOF_COUNT=0
for f in /data/appendonlydir/appendonly.aof.*; do
  [ -e "$f" ] || continue
  AOF_COUNT=$((AOF_COUNT+1))
  echo "AOF artifact: $f  $(ls -ldn "$f" | awk '{print $1, $3":"$4, $5}')"
done
echo "AOF artifacts found: $AOF_COUNT"
echo "=== STEP R5: read-only integrity inspection (stdin closed - no interactive repair can be answered; NO repair attempted) ==="
for f in /data/appendonlydir/appendonly.aof.*.incr.aof; do
  [ -e "$f" ] || continue
  echo "--- redis-check-aof $f ---"
  redis-check-aof "$f" < /dev/null 2>&1
  RC_AOF=$?
  echo "redis-check-aof exit code: $RC_AOF (recorded; NO repair attempted)"
done
for f in /data/appendonlydir/appendonly.aof.*.base.rdb; do
  [ -e "$f" ] || continue
  echo "--- redis-check-rdb $f ---"
  redis-check-rdb "$f" < /dev/null 2>&1
  echo "redis-check-rdb exit code: $? (recorded; NO repair attempted)"
done
echo "##### B1 READ-ONLY INSPECTION COMPLETE - mount was read-only throughout; no modification was possible or attempted #####"
exit 0
IEOF
)
POD_SPEC=$(jq -n --arg ns "$NS" --arg node "$NODE" --arg script "$INSPECT" '{
  apiVersion: "v1",
  kind: "Pod",
  metadata: {name: "fraud-platform-redis-data-inspect-b1", namespace: $ns, labels: {app: "redis-data-inspect-b1"}},
  spec: {
    restartPolicy: "Never",
    nodeName: $node,
    volumes: [{name: "redis-data", persistentVolumeClaim: {claimName: "redis-data", readOnly: true}}],
    containers: [{name: "inspect", image: "redis:7-alpine", command: ["sh", "-c", $script],
      volumeMounts: [{name: "redis-data", mountPath: "/data", readOnly: true}],
      securityContext: {runAsUser: 0, runAsNonRoot: false}}]
  }}')
jq -e '((.spec.volumes | length) == 1) and (.spec.volumes[0].persistentVolumeClaim.claimName == "redis-data") and (.spec.volumes[0].persistentVolumeClaim.readOnly == true) and ((.spec.containers | length) == 1) and ((.spec.containers[0].volumeMounts | length) == 1) and (.spec.containers[0].volumeMounts[0].name == "redis-data") and (.spec.containers[0].volumeMounts[0].mountPath == "/data") and (.spec.containers[0].volumeMounts[0].readOnly == true) and (.spec.restartPolicy == "Never") and (.spec.containers[0].image == "redis:7-alpine") and (.metadata.name == "fraud-platform-redis-data-inspect-b1")' <<<"$POD_SPEC" >/dev/null \
  || die "B1: generated pod spec FAILED self-validation (readOnly guarantees) - pod NOT created - STOP"
ok "pod spec self-validated: exactly ONE volume (redis-data, readOnly: true at PVC source AND volumeMount), restartPolicy Never, no fsGroup anywhere"
echo "--- fully rendered pod spec (for the record) ---"
jq . <<<"$POD_SPEC"

section "STEP 3: CREATE THE TEMPORARY DIAGNOSTIC POD (approved B1 scope; readOnly mount)"
kubectl -n "$NS" create -f - <<<"$POD_SPEC" || die "B1: pod creation failed - STOP"
POD_CREATED=1
ok "temporary diagnostic pod created: $PODNAME (node-pinned: $NODE)"
$K get pod "$PODNAME" -o json | jq -e '(.spec.volumes[0].persistentVolumeClaim.readOnly == true) and (.spec.containers[0].volumeMounts[0].readOnly == true)' >/dev/null \
  || die "B1: pod spec AS ADMITTED BY THE API does not have readOnly: true - aborting (cleanup runs) - STOP"
ok "API-admitted spec confirmed read-only at both PVC source and volumeMount"

section "STEP 4: WAIT FOR POD COMPLETION (max ~200s)"
PHASE="Pending"
i=0
while [ "$i" -lt 40 ]; do
  PHASE=$($K get pod "$PODNAME" -o jsonpath='{.status.phase}' 2>/dev/null || echo "Pending")
  if [ "$PHASE" = "Succeeded" ] || [ "$PHASE" = "Failed" ]; then break; fi
  sleep 5
  i=$((i+1))
done
echo "final pod phase: $PHASE"
EXITC=$($K get pod "$PODNAME" -o json | jq -r '.status.containerStatuses[0].state.terminated.exitCode // "?"')
echo "container exit code: $EXITC"

section "STEP 5: B1 INSPECTION TRANSCRIPT (pod logs - COMPLETE)"
$K logs "$PODNAME" 2>&1 || true
if [ "$PHASE" = "Succeeded" ] && [ "$EXITC" = "0" ]; then
  ok "B1 diagnostic pod completed successfully"
else
  die "B1 diagnostic pod did not complete successfully (phase=$PHASE exit=$EXITC) - transcript above - cleanup runs - STOP"
fi

section "STEP 6: CLEANUP + POST-RUN INVARIANT VERIFICATION"
POD_CREATED=0
cleanup
POD_CREATED=0
if $K get pod "$PODNAME" >/dev/null 2>&1; then
  die "temporary pod $PODNAME STILL PRESENT after deletion - report immediately - STOP"
else
  ok "temporary diagnostic pod $PODNAME confirmed deleted"
fi
PVC_J2=$($K get pvc redis-data -o json) || die "cannot re-read pvc redis-data for invariant check - STOP"
[ "$(jq -r '.metadata.uid' <<<"$PVC_J2")" = "$PVC_UID_BEFORE" ] || die "INVARIANT VIOLATION: pvc uid changed - report immediately - STOP"
[ "$(jq -r '.status.phase' <<<"$PVC_J2")" = "$PVC_PHASE_BEFORE" ] || die "INVARIANT VIOLATION: pvc phase changed - STOP"
[ "$(jq -r '.spec.volumeName' <<<"$PVC_J2")" = "$PV_NAME_BEFORE" ] || die "INVARIANT VIOLATION: pvc volumeName changed - STOP"
PV_PHASE_AFTER=$(kubectl get pv "$PV_NAME_BEFORE" -o jsonpath='{.status.phase}' 2>/dev/null) || die "cannot re-read pv - STOP"
[ "$PV_PHASE_AFTER" = "$PV_PHASE_BEFORE" ] || die "INVARIANT VIOLATION: pv phase changed - STOP"
DEP_J2=$($K get deploy fraud-platform-redis -o json) || die "cannot re-read deployment for invariant check - STOP"
[ "$(jq -r '.metadata.uid' <<<"$DEP_J2")" = "$DEP_UID_BEFORE" ] || die "INVARIANT VIOLATION: redis deployment uid changed - STOP"
[ "$(jq -cS '.spec' <<<"$DEP_J2")" = "$DEP_SPEC_BEFORE" ] || die "INVARIANT VIOLATION: redis deployment spec changed (no patch/restart/fsGroup was authorized) - STOP"
ok "invariants verified: PVC uid/phase/volumeName unchanged; PV name/phase unchanged; Redis deployment uid + spec unchanged (no patch, no restart, no fsGroup change)"
echo "redis pods after B1 (unchanged by B1; crashloop state is pre-existing):"
$K get pods -l "$SEL" -o wide || true
echo
echo "##### PHASE B1 COMPLETE - read-only inspection done, temp pod deleted, invariants held."
echo "##### STOPPING HERE AS INSTRUCTED. PHASE B2 (any ownership fix) IS NOT EXECUTED and"
echo "##### requires separate explicit approval. Paste this ENTIRE transcript (or attach: $LOG). #####"
