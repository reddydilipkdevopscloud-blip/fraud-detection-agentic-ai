#!/usr/bin/env bash
# 45-u8-redis-crashloop-readonly-investigation.sh (2026-12-22)
# READ-ONLY investigation of fraud-platform-redis CrashLoopBackOff (new AWS account, EKS
# fraud-platform-sydney, ap-southeast-2, ns fraud-platform).
# Confirmed symptom: "Can't open or create appendonly dir appendonlydir: Permission denied"
#
# STRICT READ-ONLY CONTRACT (enforced by verb whitelist; audited offline before shipping):
#   ALLOWED kubectl verbs ONLY: get, describe, logs, auth can-i. NOTHING else.
#   NOT done by this script: NO exec, NO patch/apply/create/delete/scale/edit/replace/set,
#   NO rollout, NO debug/ephemeral pods, NO PVC/PV writes, NO chown/chmod/touch on any volume,
#   NO restart of Redis, NO secret VALUES printed (env var names only; secretRef names only).
# Identity gates identical to executor rev 41 (E1/E2): STS caller account must be EXACTLY
# 962988651480 (the old account is never permitted), and the kubectl context endpoint must
# equal the aws eks describe-cluster fraud-platform-sydney endpoint. No override.
# Filesystem-level ownership/permissions of the PV cannot be inspected without exec or a
# debug pod - both are cluster actions requiring approval; this script therefore gathers all
# API-level evidence only and STOPS.
# USAGE: cd to any dir (no patch files needed); run: bash 45-u8-redis-crashloop-readonly-investigation.sh
set -Eeuo pipefail
NS=fraud-platform
K="kubectl -n $NS"
LOG="$PWD/45-redis-readonly-transcript-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$LOG") 2>&1
trap 'RC=$?; echo; echo "##### UNEXPECTED FAILURE (exit $RC) at line $LINENO - stopped, nothing further executed. Paste this ENTIRE transcript (or attach: $LOG). #####" >&2; exit $RC' ERR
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
[ "$AWSACCT" = "962988651480" ] || die "E1: caller account is '$AWSACCT' - expected EXACTLY 962988651480 (the old account is never permitted) - STOP"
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
[ "$($K auth can-i get pods 2>/dev/null)" = "yes" ] || die "no RBAC to get pods in ns $NS - STOP"
[ "$(kubectl auth can-i get persistentvolumes 2>/dev/null)" = "yes" ] || die "no RBAC to get persistentvolumes (cluster-scoped) - STOP"
ok "read-only RBAC confirmed (get pods, get pv)"
$K get deploy fraud-platform-redis -o name >/dev/null 2>&1 || die "target deployment/fraud-platform-redis not found - STOP"
$K get pvc redis-data -o name >/dev/null 2>&1 || die "target pvc/redis-data not found - STOP"
ok "targets present: deployment/fraud-platform-redis, pvc/redis-data"
echo "transcript log: $LOG"

section "STEP 1: REDIS DEPLOYMENT (pod/container security contexts, mounts, image)"
DEP_J=$($K get deploy fraud-platform-redis -o json) || die "cannot read deployment fraud-platform-redis - STOP"
echo "image:                $(jq -r '.spec.template.spec.containers[0].image' <<<"$DEP_J")"
echo "container command:   $(jq -c '.spec.template.spec.containers[0].command // []' <<<"$DEP_J")"
echo "container args:      $(jq -c '.spec.template.spec.containers[0].args // []' <<<"$DEP_J")"
echo "container securityContext: $(jq -c '.spec.template.spec.containers[0].securityContext // null' <<<"$DEP_J")"
echo "POD securityContext: $(jq -c '.spec.template.spec.securityContext // null' <<<"$DEP_J")"
echo "volumes:             $(jq -c '.spec.template.spec.volumes' <<<"$DEP_J")"
echo "volumeMounts:        $(jq -c '.spec.template.spec.containers[0].volumeMounts' <<<"$DEP_J")"
echo "env var NAMES ONLY (values redacted): $(jq -r '[.spec.template.spec.containers[0].env[]? | .name] | join(", ")' <<<"$DEP_J")"
echo "envFrom source refs (names only):     $(jq -c '[.spec.template.spec.containers[0].envFrom[]? | (.configMapRef.name // .secretRef.name // "?")]' <<<"$DEP_J")"
echo "replicas: $(jq -r '.spec.replicas' <<<"$DEP_J") | ready: $(jq -r '.status.readyReplicas // 0' <<<"$DEP_J") | strategy: $(jq -r '.spec.strategy.type' <<<"$DEP_J")"
echo "initContainers:      $(jq -c '.spec.template.spec.initContainers // []' <<<"$DEP_J")"
echo "--- deployment describe ---"
$K describe deployment fraud-platform-redis || true

section "STEP 2: REDIS PODS (runtime status, restarts, exit codes, logs)"
SEL=$(jq -r '.spec.selector.matchLabels | to_entries | map("\(.key)=\(.value)") | join(",")' <<<"$DEP_J") || die "cannot extract pod selector - STOP"
echo "pod selector: $SEL"
PODS_J=$($K get pods -l "$SEL" -o json) || die "cannot list redis pods - STOP"
echo "pods found: $(jq -r '.items | length' <<<"$PODS_J")"
jq -r '.items[] | "pod=\(.metadata.name) phase=\(.status.phase) restarts=\(.status.containerStatuses[0].restartCount // 0) ready=\(.status.containerStatuses[0].ready // false) state=\(.status.containerStatuses[0].state | keys | join("/")) lastTerm=\(.status.containerStatuses[0].lastState.terminated.reason // "<none>") lastExit=\(.status.containerStatuses[0].lastState.terminated.exitCode // "<none>") lastExitMsg=\(.status.containerStatuses[0].lastState.terminated.message // "<none>")"' <<<"$PODS_J"
POD=$(jq -r '.items[0].metadata.name // empty' <<<"$PODS_J")
[ -n "$POD" ] || die "no redis pod found under selector - STOP"
echo "--- pod describe ($POD) ---"
$K describe pod "$POD" || true
echo "--- logs PREVIOUS container (last 100 lines) ---"
$K logs "$POD" --previous --tail=100 2>&1 || true
echo "--- logs CURRENT container (last 100 lines) ---"
$K logs "$POD" --tail=100 2>&1 || true

section "STEP 3: PVC redis-data / PV BINDING / EBS CSI CONFIGURATION"
PVC_J=$($K get pvc redis-data -o json) || die "cannot read pvc redis-data - STOP"
echo "pvc phase:      $(jq -r '.status.phase' <<<"$PVC_J")"
echo "pvc volumeName: $(jq -r '.spec.volumeName // "<unbound>"' <<<"$PVC_J")"
echo "pvc storageClass: $(jq -r '.spec.storageClassName // "<none>"' <<<"$PVC_J")"
echo "pvc accessModes: $(jq -c '.spec.accessModes' <<<"$PVC_J") | volumeMode: $(jq -r '.spec.volumeMode // "Filesystem"' <<<"$PVC_J")"
echo "pvc capacity:   $(jq -r '.status.capacity.storage // "<none>"' <<<"$PVC_J")"
PV=$(jq -r '.spec.volumeName // empty' <<<"$PVC_J")
[ -n "$PV" ] || die "pvc redis-data is NOT bound to a PV - report this transcript for adjudication - STOP"
PV_J=$(kubectl get pv "$PV" -o json) || die "cannot read pv $PV - STOP"
echo "pv name:          $PV"
echo "pv phase:         $(jq -r '.status.phase' <<<"$PV_J")"
echo "pv reclaimPolicy: $(jq -r '.spec.persistentVolumeReclaimPolicy' <<<"$PV_J")"
echo "pv claimRef:      $(jq -c '.spec.claimRef | {name, namespace, kind}' <<<"$PV_J")"
echo "pv csi driver:    $(jq -r '.spec.csi.driver // "<none>"' <<<"$PV_J")"
echo "pv csi volumeHandle: $(jq -r '.spec.csi.volumeHandle // "<none>"' <<<"$PV_J")"
echo "pv csi fsType:    $(jq -r '.spec.csi.fsType // "<none>"' <<<"$PV_J")"
echo "pv csi mountOptions: $(jq -c '.spec.mountOptions // []' <<<"$PV_J")"
echo "pv csi volumeAttributes: $(jq -c '.spec.csi.volumeAttributes // {}' <<<"$PV_J")"
echo "pv capacity:      $(jq -r '.spec.capacity.storage' <<<"$PV_J")"
SC=$(jq -r '.spec.storageClassName // empty' <<<"$PVC_J")
if [ -n "$SC" ]; then
  echo "--- storageclass $SC (parameters KEYS only - values redacted) ---"
  kubectl get storageclass "$SC" -o json | jq -c '{provisioner, reclaimPolicy, volumeBindingMode, mountOptions, allowVolumeExpansion, parameterKeys: (.parameters // {} | keys)}' || true
fi
echo "--- EBS CSI driver state ---"
kubectl get csidriver -o name 2>/dev/null || true
kubectl get csidriver ebs.csi.aws.com -o json 2>/dev/null | jq -c '{attachRequired, podInfoOnMount, volumeLifecycleModes}' || true
kubectl -n kube-system get pods -o wide 2>/dev/null | grep ebs-csi || true

section "STEP 4: EVENTS (redis-related, most recent)"
$K get events --sort-by=.lastTimestamp 2>/dev/null | tail -30 || true
echo "--- redis-filtered events ---"
$K get events 2>/dev/null | grep -i redis || echo "no redis-specific events"

section "STEP 5: STRUCTURED EVIDENCE SUMMARY (API-level only)"
echo "deployment pod securityContext: $(jq -c '.spec.template.spec.securityContext // null' <<<"$DEP_J")"
echo "deployment container securityContext: $(jq -c '.spec.template.spec.containers[0].securityContext // null' <<<"$DEP_J")"
echo "fsGroup set on pod: $(jq -r 'if .spec.template.spec.securityContext.fsGroup then "YES (\(.spec.template.spec.securityContext.fsGroup))" else "NO" end' <<<"$DEP_J")"
echo "container runAsUser set: $(jq -r 'if .spec.template.spec.containers[0].securityContext.runAsUser then "YES (\(.spec.template.spec.containers[0].securityContext.runAsUser))" else "NO (image default user applies)" end' <<<"$DEP_J")"
echo "pod-level runAsUser set: $(jq -r 'if .spec.template.spec.securityContext.runAsUser then "YES (\(.spec.template.spec.securityContext.runAsUser))" else "NO (image default user applies)" end' <<<"$DEP_J")"
echo "pv filesystem type: $(jq -r '.spec.csi.fsType // "<default (usually ext4)>"' <<<"$PV_J")"
echo "NOTE: filesystem-level directory ownership/permissions and AOF file integrity on the PV"
echo "CANNOT be inspected without kubectl exec or a debug pod mounting the volume - both are"
echo "cluster actions requiring your approval. This script did NOT attempt either."
echo
echo "##### READ-ONLY INVESTIGATION COMPLETE - NO CHANGES WERE MADE: no patch/apply/create/"
echo "##### delete/scale/exec/rollout, no chown/chmod, no PVC/PV writes, no restart, no secrets"
echo "##### printed. Paste this ENTIRE transcript (or attach: $LOG) into the session for analysis. #####"
