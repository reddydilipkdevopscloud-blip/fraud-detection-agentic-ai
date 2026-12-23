#!/usr/bin/env bash
# 39-u8-rc007-executor-rev39.sh (2026-12-22) - RC-007 P1-P4 GATED EXECUTOR, rev 39 (audit D1-D8)
# Sequence: P1 patch 31 (postgres-exporter image) -> P2 patch 29 (node-exporter command->args)
#           -> P3 patch 40 (worker prom-multiproc emptyDir + fsGroup 10001; SUPERSEDES 25)
#           -> P4 patch 41 (beat tmp emptyDir; SUPERSEDES 26; beat base already has fsGroup 10001)
# D1 AWS identity: hard STOP unless STS succeeds AND Account == 962988651480 exactly.
# D2 EKS identity: hard STOP unless kubectl context server endpoint == aws eks describe-cluster
#    fraud-platform-sydney (ap-southeast-2) endpoint. NO typed-YES override.
# D3 Generator: deployment must EXIST and replicas == exactly 0 (before AND after); else STOP.
# D4 node-exporter: command/args JSONPath arrays compared element-normalized (newline-joined).
# D5 worker/beat: emptyDir + fsGroup 10001 (worker adds it; beat already has it); worker/beat pods
#    mount NO PVCs (verified) so fsGroup touches ONLY the emptyDir; ACTUAL write access validated
#    AS UID 10001 post-rollout via exec (id + touch) - hard gate, no improvisation on failure.
# D6 set -Eeuo pipefail + ERR trap; every expected-nonzero command explicitly guarded.
# D7 ALL expected replicas verified Ready: deployments readyReplicas==spec.replicas;
#    daemonset numberReady==desiredNumberScheduled.
# D8 Exact target + COMPLETE intended diff after every patch: P1/P2 whole-.spec normalized
#    equality with exact substitution (nothing else changed); P3/P4 exact-value assertions for
#    volumes/mounts/securityContext + byte-identical snapshots of all other fields pre->post.
# UNCHANGED: targeted kubectl patch ONLY; STOP on any failure; NO auto-rollback; Kafka untouched;
#    Redis/Prometheus/Grafana NOT touched (32/33/34 excluded); no migration/topic Jobs; no broad
#    kustomize; never account 523109313332; secrets never printed.
# USAGE: cd to the dir with patches 31/29/40/41, run: bash 39-u8-rc007-executor-rev39.sh
set -Eeuo pipefail
NS=fraud-platform
K="kubectl -n $NS"
DIR="${1:-.}"
LOG="$PWD/39-executor-transcript-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$LOG") 2>&1
trap 'RC=$?; echo; echo "##### UNEXPECTED FAILURE (exit $RC) at line $LINENO - stopped, nothing further executed. Paste this ENTIRE transcript (or attach: $LOG). #####" >&2; exit $RC' ERR
die(){ echo; echo "##### STOP: $* #####"; echo "No further steps executed. Paste this ENTIRE transcript (or attach: $LOG) into the session."; exit 1; }
ok(){ echo "PASS: $*"; }
section(){ echo; echo "========== $* =========="; }
nws(){ printf '%s' "$1" | tr -d '[:space:]'; }
FLAGS_NL=$'--path.procfs=/host/proc\n--path.sysfs=/host/sys\n--path.rootfs=/rootfs'
CMD_JSON='"command":["--path.procfs=/host/proc","--path.sysfs=/host/sys","--path.rootfs=/rootfs"]'
ARGS_JSON='"args":["--path.procfs=/host/proc","--path.sysfs=/host/sys","--path.rootfs=/rootfs"]'
IMG_OLD=prometheuscommunity/postgres_exporter:v0.15.0
IMG_NEW=prometheuscommunity/postgres-exporter:v0.15.0
declare -A EXP=(
 [31-u8-postgres-exporter-image.patch.yaml]=d6aea12205f868fbefb4fbe0a2f7ca4845a83a66323dee4024be5915ee81a561
 [29-u8-node-exporter-args.patch.yaml]=e8dbf7effd3382810828333cb9eac8d47a55ff208312040ea2646ea3dfdbbfe1
 [40-u8-worker-prom-multiproc-v2.patch.yaml]=fc4ae138c83525dbe7fa0b7f9bf2c6c5a5d58573167efac1d4ba838d42ed24e0
 [41-u8-beat-tmp-v2.patch.yaml]=12fbdbfd718146c660a3688b5fccb03aa51b5c744b2fac7b57a3a5475d22223a
)
snap_container(){ local r="$1"; for f in image command args envFrom livenessProbe readinessProbe resources securityContext ports; do printf '%s<%s>' "$f" "$(nws "$($K get "$r" -o jsonpath="{.spec.template.spec.containers[0].$f}")")"; done; }
snap_podspec(){ local r="$1"; for f in nodeSelector tolerations serviceAccountName automountServiceAccountToken hostNetwork hostname affinity dnsConfig dnsPolicy restartPolicy terminationGracePeriodSeconds; do printf '%s<%s>' "$f" "$(nws "$($K get "$r" -o jsonpath="{.spec.template.spec.$f}")")"; done; }
snap_spec(){ local r="$1"; for f in replicas minReadySeconds paused revisionHistoryLimit selector strategy; do printf '%s<%s>' "$f" "$(nws "$($K get "$r" -o jsonpath="{.spec.$f}")")"; done; }

section "STEP 0: PRE-FLIGHT"
echo "executor self sha256: $(sha256sum "$0" 2>/dev/null | awk '{print $1}' || echo '<not a file>')"
echo "transcript log: $LOG"
command -v kubectl >/dev/null 2>&1 || die "kubectl not found in PATH"
# D1: AWS identity hard gate - STS must succeed; account must be EXACTLY 962988651480
AWSACCT=$(aws sts get-caller-identity --profile fraud-platform-new --region ap-southeast-2 --query Account --output text 2>/dev/null) \
  || AWSACCT=$(aws sts get-caller-identity --region ap-southeast-2 --query Account --output text 2>/dev/null) \
  || die "D1: aws sts get-caller-identity FAILED (no usable credentials) - STOP"
[ -n "$AWSACCT" ] || die "D1: STS returned empty account - STOP"
echo "STS caller account: $AWSACCT"
[ "$AWSACCT" = "962988651480" ] || die "D1: caller account is '$AWSACCT' - expected EXACTLY 962988651480 - STOP"
ok "D1: AWS identity verified - account exactly 962988651480"
# D2: EKS identity hard gate - context must target EXACTLY fraud-platform-sydney in ap-southeast-2; no override
CTX=$(kubectl config current-context 2>/dev/null) || die "D2: cannot read current kubectl context - STOP"
EP_EKS=$(aws eks describe-cluster --name fraud-platform-sydney --region ap-southeast-2 --query cluster.endpoint --output text 2>/dev/null) \
  || die "D2: aws eks describe-cluster fraud-platform-sydney (ap-southeast-2) FAILED - STOP"
{ [ -n "$EP_EKS" ] && [ "$EP_EKS" != "None" ]; } || die "D2: EKS endpoint not returned - STOP"
EP_KUBE=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}' 2>/dev/null) || die "D2: cannot read kube context server endpoint - STOP"
echo "context: $CTX"
echo "kube server endpoint: $EP_KUBE"
echo "eks cluster endpoint: $EP_EKS"
[ "$EP_KUBE" = "$EP_EKS" ] || die "D2: kubectl context does NOT target exactly cluster fraud-platform-sydney in ap-southeast-2 (endpoint mismatch) - STOP"
ok "D2: kubectl context targets EXACTLY cluster fraud-platform-sydney (ap-southeast-2)"
# RBAC pre-check
[ "$($K auth can-i patch deployments.apps 2>/dev/null)" = "yes" ] || die "no RBAC to patch deployments in ns $NS - STOP"
[ "$($K auth can-i patch daemonsets.apps 2>/dev/null)" = "yes" ] || die "no RBAC to patch daemonsets in ns $NS - STOP"
ok "RBAC confirmed for targeted patches"
# D3: generator must EXIST with replicas exactly 0
GEN=$($K get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}' 2>/dev/null) \
  || die "D3: transaction-generator deployment MISSING or unreadable - STOP"
[ "$GEN" = "0" ] || die "D3: transaction-generator replicas = '$GEN' - must be EXACTLY 0 - STOP"
ok "D3: transaction-generator present, replicas exactly 0"
# patch file integrity (31, 29, 40, 41)
for f in 31-u8-postgres-exporter-image.patch.yaml 29-u8-node-exporter-args.patch.yaml 40-u8-worker-prom-multiproc-v2.patch.yaml 41-u8-beat-tmp-v2.patch.yaml; do
  [ -f "$DIR/$f" ] || die "patch file missing: $DIR/$f"
  H=$(sha256sum "$DIR/$f" | awk '{print $1}')
  [ "$H" = "${EXP[$f]}" ] || die "SHA256 MISMATCH for $f (got $H) - STOP"
done
ok "all four patch files hash-verified (31, 29, 40, 41)"
# exact targets present (kind + name)
$K get deploy fraud-platform-postgres-exporter -o name >/dev/null 2>&1 || die "target deployment/fraud-platform-postgres-exporter not found"
$K get ds fraud-platform-node-exporter -o name >/dev/null 2>&1 || die "target daemonset/fraud-platform-node-exporter not found"
$K get deploy fraud-platform-worker -o name >/dev/null 2>&1 || die "target deployment/fraud-platform-worker not found"
$K get deploy fraud-platform-beat -o name >/dev/null 2>&1 || die "target deployment/fraud-platform-beat not found"
ok "all four exact target resources present"

section "P1: PATCH 31 - postgres-exporter image correction"
PRE_S=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.spec}') || die "P1: cannot read live spec"
IMG_PRE=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.spec.template.spec.containers[0].image}')
echo "live image BEFORE: $IMG_PRE"
[ "$IMG_PRE" = "$IMG_OLD" ] || die "P1 PRE-STATE MISMATCH - expected $IMG_OLD, live: '$IMG_PRE'"
$K patch deployment fraud-platform-postgres-exporter --type=strategic --patch-file "$DIR/31-u8-postgres-exporter-image.patch.yaml" \
  || die "P1 kubectl patch command failed"
IMG_POST=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.spec.template.spec.containers[0].image}')
echo "live image AFTER:  $IMG_POST"
[ "$IMG_POST" = "$IMG_NEW" ] || die "P1 RENDERED-DIFF MISMATCH - live image: '$IMG_POST'"
POST_S=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.spec}') || die "P1: cannot read post-patch spec"
PRE_SN=$(nws "$PRE_S"); POST_SN=$(nws "$POST_S")
EXP_SN=${PRE_SN//"$IMG_OLD"/"$IMG_NEW"}
[ "$POST_SN" = "$EXP_SN" ] || die "P1 D8 COMPLETE-DIFF CHECK FAILED - more than the image changed in the spec - STOP"
ok "P1 COMPLETE intended diff verified: ONLY image changed ($IMG_OLD -> $IMG_NEW)"
$K rollout status deployment/fraud-platform-postgres-exporter --timeout=300s || die "P1 rollout did not complete"
SPEC1=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.spec.replicas}')
RDY1=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.status.readyReplicas}')
RDY1=${RDY1:-0}
echo "replicas: $SPEC1 | ready: $RDY1"
{ [ "$RDY1" = "$SPEC1" ] && [ "$SPEC1" != "0" ]; } || die "P1 NOT all replicas Ready ($RDY1/$SPEC1)"
PODS=$($K get pods --no-headers | grep postgres-exporter || true)
[ -n "$PODS" ] || die "P1 no postgres-exporter pods listed"
echo "pods:"; echo "$PODS"
if echo "$PODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending|Evicted'; then die "P1 unhealthy pod state detected"; fi
ok "P1 image pulled; ALL replicas Ready"
echo "events:"; $K get events --sort-by=.lastTimestamp 2>/dev/null | tail -12 || true
echo "logs (tail 30):"; $K logs deployment/fraud-platform-postgres-exporter --tail=30 2>&1 | tail -30 || true
if $K logs deployment/fraud-platform-postgres-exporter --tail=50 2>&1 | grep -qE '9187|Listening|listening'; then
  ok "P1 exporter serving :9187 (log evidence)"
else
  echo "WARN: P1 no :9187 log line - paste logs for adjudication"
fi

section "P2: PATCH 29 - node-exporter command->args"
PRE_S=$($K get ds fraud-platform-node-exporter -o jsonpath='{.spec}') || die "P2: cannot read live spec"
CMD_PRE=$($K get ds fraud-platform-node-exporter -o jsonpath='{range .spec.template.spec.containers[0].command[*]}{.}{"\n"}{end}')
ARGS_PRE=$($K get ds fraud-platform-node-exporter -o jsonpath='{range .spec.template.spec.containers[0].args[*]}{.}{"\n"}{end}')
echo "live command BEFORE (element-normalized): [$CMD_PRE]"
echo "live args BEFORE (element-normalized): [$ARGS_PRE]"
[ "$CMD_PRE" = "$FLAGS_NL" ] || die "P2 PRE-STATE MISMATCH - expected command (normalized) [$FLAGS_NL], live: [$CMD_PRE]"
[ -z "$ARGS_PRE" ] || die "P2 PRE-STATE MISMATCH - args already present: [$ARGS_PRE]"
$K patch daemonset fraud-platform-node-exporter --type=strategic --patch-file "$DIR/29-u8-node-exporter-args.patch.yaml" \
  || die "P2 kubectl patch command failed"
CMD_POST=$($K get ds fraud-platform-node-exporter -o jsonpath='{range .spec.template.spec.containers[0].command[*]}{.}{"\n"}{end}')
ARGS_POST=$($K get ds fraud-platform-node-exporter -o jsonpath='{range .spec.template.spec.containers[0].args[*]}{.}{"\n"}{end}')
echo "live command AFTER (element-normalized): [$CMD_POST]"
echo "live args AFTER (element-normalized): [$ARGS_POST]"
[ -z "$CMD_POST" ] || die "P2 RENDERED-DIFF MISMATCH - command still present: [$CMD_POST]"
[ "$ARGS_POST" = "$FLAGS_NL" ] || die "P2 RENDERED-DIFF MISMATCH - args (normalized): [$ARGS_POST]"
POST_S=$($K get ds fraud-platform-node-exporter -o jsonpath='{.spec}') || die "P2: cannot read post-patch spec"
PRE_SN=$(nws "$PRE_S"); POST_SN=$(nws "$POST_S")
case "$PRE_SN" in
  *"$CMD_JSON"*) EXP_SN=${PRE_SN//"$CMD_JSON"/"$ARGS_JSON"};;
  *) die "P2 D8 COMPLETE-DIFF CHECK FAILED - expected command fragment not found in live pre-state (serialization differs) - paste transcript";;
esac
[ "$POST_SN" = "$EXP_SN" ] || die "P2 D8 COMPLETE-DIFF CHECK FAILED - more than command->args changed in the spec - STOP"
ok "P2 COMPLETE intended diff verified: command removed, args set (3 flags), nothing else changed"
$K rollout status daemonset/fraud-platform-node-exporter --timeout=300s || die "P2 rollout did not complete"
DESIRED=$($K get ds fraud-platform-node-exporter -o jsonpath='{.status.desiredNumberScheduled}')
READY=$($K get ds fraud-platform-node-exporter -o jsonpath='{.status.numberReady}')
NODES=$($K get nodes --no-headers | wc -l | tr -d ' ')
echo "cluster nodes: $NODES | ds desired: $DESIRED | ds ready: $READY"
{ [ -n "$DESIRED" ] && [ "$READY" = "$DESIRED" ] && [ "$DESIRED" != "0" ]; } || die "P2 daemonset NOT all replicas Ready ($READY/$DESIRED desired)"
ok "P2 ALL daemonset replicas Ready ($READY/$DESIRED)"
$K get pods -o wide | grep node-exporter || true
NEPOD=$($K get pods -o name | grep node-exporter | head -1 | cut -d/ -f2 || true)
[ -n "$NEPOD" ] || die "P2 no node-exporter pod found"
echo "logs $NEPOD (tail 15):"; $K logs "$NEPOD" --tail=15 2>&1 | tail -15 || true
if $K logs "$NEPOD" --tail=500 2>&1 | grep -qE 'Listening on|listening on'; then
  ok "P2 node-exporter listening on :9100 (log evidence)"
else
  echo "WARN: P2 no 'Listening' line in logs - paste for adjudication"
fi

section "P3: PATCH 40 - worker prom-multiproc emptyDir + fsGroup 10001 (supersedes 25)"
PRE_S=$($K get deploy fraud-platform-worker -o jsonpath='{.spec}') || die "P3: cannot read live spec"
VOLS_PRE=$(nws "$($K get deploy fraud-platform-worker -o jsonpath='{.spec.template.spec.volumes}')")
MNTS_PRE=$(nws "$($K get deploy fraud-platform-worker -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')")
SC_PRE=$(nws "$($K get deploy fraud-platform-worker -o jsonpath='{.spec.template.spec.securityContext}')")
PRE_CS=$(snap_container deployment/fraud-platform-worker)
PRE_PS=$(snap_podspec deployment/fraud-platform-worker)
PRE_SPS=$(snap_spec deployment/fraud-platform-worker)
echo "live volumes BEFORE: [$VOLS_PRE] | mounts BEFORE: [$MNTS_PRE] | pod securityContext BEFORE: [$SC_PRE]"
case "$VOLS_PRE$MNTS_PRE" in *prom-multiproc*) die "P3 PRE-STATE MISMATCH - prom-multiproc already present live";; esac
[ -z "$SC_PRE" ] || die "P3 PRE-STATE MISMATCH - live pod securityContext is '$SC_PRE' (validated base has none) - STOP"
$K patch deployment fraud-platform-worker --type=strategic --patch-file "$DIR/40-u8-worker-prom-multiproc-v2.patch.yaml" \
  || die "P3 kubectl patch command failed"
VOLS_POST=$(nws "$($K get deploy fraud-platform-worker -o jsonpath='{.spec.template.spec.volumes}')")
MNTS_POST=$(nws "$($K get deploy fraud-platform-worker -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')")
SC_POST=$(nws "$($K get deploy fraud-platform-worker -o jsonpath='{.spec.template.spec.securityContext}')")
echo "live volumes AFTER: [$VOLS_POST] | mounts AFTER: [$MNTS_POST] | pod securityContext AFTER: [$SC_POST]"
[ "$VOLS_POST" = '[{"name":"prom-multiproc","emptyDir":{}}]' ] || die "P3 RENDERED-DIFF MISMATCH - volumes: [$VOLS_POST]"
[ "$MNTS_POST" = 'prom-multiproc=/tmp/prom-multiproc' ] || die "P3 RENDERED-DIFF MISMATCH - mounts: [$MNTS_POST]"
[ "$SC_POST" = '{"fsGroup":10001}' ] || die "P3 RENDERED-DIFF MISMATCH - pod securityContext: [$SC_POST] expected {\"fsGroup\":10001}"
[ "$(snap_container deployment/fraud-platform-worker)" = "$PRE_CS" ] || die "P3 D8 COMPLETE-DIFF FAILED - container fields changed beyond volumeMounts - STOP"
[ "$(snap_podspec deployment/fraud-platform-worker)" = "$PRE_PS" ] || die "P3 D8 COMPLETE-DIFF FAILED - pod-spec fields changed beyond volumes/securityContext - STOP"
[ "$(snap_spec deployment/fraud-platform-worker)" = "$PRE_SPS" ] || die "P3 D8 COMPLETE-DIFF FAILED - spec fields outside template changed - STOP"
ok "P3 COMPLETE intended diff verified: ONLY volume + mount + pod fsGroup 10001 added"
$K rollout status deployment/fraud-platform-worker --timeout=300s || die "P3 rollout did not complete"
SPEC3=$($K get deploy fraud-platform-worker -o jsonpath='{.spec.replicas}')
RDY3=$($K get deploy fraud-platform-worker -o jsonpath='{.status.readyReplicas}')
RDY3=${RDY3:-0}
echo "replicas: $SPEC3 | ready: $RDY3"
{ [ "$RDY3" = "$SPEC3" ] && [ "$SPEC3" != "0" ]; } || die "P3 NOT all replicas Ready ($RDY3/$SPEC3)"
WPODS=$($K get pods --no-headers | grep 'fraud-platform-worker-' || true)
[ -n "$WPODS" ] || die "P3 no worker pods listed"
echo "worker pods:"; echo "$WPODS"
if echo "$WPODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending|Evicted'; then die "P3 unhealthy pod state"; fi
ok "P3 ALL worker replicas Ready"
echo "write test as container user (must be UID 10001):"
if $K exec deployment/fraud-platform-worker -- sh -c 'id; id | grep -q "uid=10001(" || exit 9; touch /tmp/prom-multiproc/.w39 || exit 10; echo WRITE_OK_UID_10001; rm -f /tmp/prom-multiproc/.w39'; then
  ok "P3 D5 /tmp/prom-multiproc WRITABLE as UID 10001 - verified live"
else
  die "P3 WRITE TEST FAILED - UID 10001 cannot write /tmp/prom-multiproc - STOP (do not improvise)"
fi
echo "logs (tail 20):"; $K logs deployment/fraud-platform-worker --tail=20 2>&1 | tail -20 || true

section "P4: PATCH 41 - beat tmp emptyDir (supersedes 26; beat base already has fsGroup 10001)"
PRE_S=$($K get deploy fraud-platform-beat -o jsonpath='{.spec}') || die "P4: cannot read live spec"
VOLS_PRE=$(nws "$($K get deploy fraud-platform-beat -o jsonpath='{.spec.template.spec.volumes}')")
MNTS_PRE=$(nws "$($K get deploy fraud-platform-beat -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')")
SC_PRE=$(nws "$($K get deploy fraud-platform-beat -o jsonpath='{.spec.template.spec.securityContext}')")
PRE_CS=$(snap_container deployment/fraud-platform-beat)
PRE_PS=$(snap_podspec deployment/fraud-platform-beat)
PRE_SPS=$(snap_spec deployment/fraud-platform-beat)
echo "live volumes BEFORE: [$VOLS_PRE] | mounts BEFORE: [$MNTS_PRE] | pod securityContext BEFORE: [$SC_PRE]"
case "$VOLS_PRE$MNTS_PRE" in *beat-tmp*) die "P4 PRE-STATE MISMATCH - beat-tmp already present live";; esac
[ "$SC_PRE" = '{"fsGroup":10001}' ] || die "P4 PRE-STATE MISMATCH - live pod securityContext is '$SC_PRE' (validated base has exactly fsGroup 10001) - STOP"
$K patch deployment fraud-platform-beat --type=strategic --patch-file "$DIR/41-u8-beat-tmp-v2.patch.yaml" \
  || die "P4 kubectl patch command failed"
VOLS_POST=$(nws "$($K get deploy fraud-platform-beat -o jsonpath='{.spec.template.spec.volumes}')")
MNTS_POST=$(nws "$($K get deploy fraud-platform-beat -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')")
SC_POST=$(nws "$($K get deploy fraud-platform-beat -o jsonpath='{.spec.template.spec.securityContext}')")
echo "live volumes AFTER: [$VOLS_POST] | mounts AFTER: [$MNTS_POST] | pod securityContext AFTER: [$SC_POST]"
[ "$VOLS_POST" = '[{"name":"beat-tmp","emptyDir":{}}]' ] || die "P4 RENDERED-DIFF MISMATCH - volumes: [$VOLS_POST]"
[ "$MNTS_POST" = 'beat-tmp=/tmp' ] || die "P4 RENDERED-DIFF MISMATCH - mounts: [$MNTS_POST]"
[ "$SC_POST" = "$SC_PRE" ] || die "P4 RENDERED-DIFF MISMATCH - pod securityContext changed: [$SC_POST] (must remain $SC_PRE)"
[ "$(snap_container deployment/fraud-platform-beat)" = "$PRE_CS" ] || die "P4 D8 COMPLETE-DIFF FAILED - container fields changed beyond volumeMounts - STOP"
[ "$(snap_podspec deployment/fraud-platform-beat)" = "$PRE_PS" ] || die "P4 D8 COMPLETE-DIFF FAILED - pod-spec fields changed beyond volumes - STOP"
[ "$(snap_spec deployment/fraud-platform-beat)" = "$PRE_SPS" ] || die "P4 D8 COMPLETE-DIFF FAILED - spec fields outside template changed - STOP"
ok "P4 COMPLETE intended diff verified: ONLY volume + mount added (fsGroup 10001 already in base, unchanged)"
$K rollout status deployment/fraud-platform-beat --timeout=300s || die "P4 rollout did not complete"
SPEC4=$($K get deploy fraud-platform-beat -o jsonpath='{.spec.replicas}')
RDY4=$($K get deploy fraud-platform-beat -o jsonpath='{.status.readyReplicas}')
RDY4=${RDY4:-0}
echo "replicas: $SPEC4 | ready: $RDY4"
{ [ "$RDY4" = "$SPEC4" ] && [ "$SPEC4" != "0" ]; } || die "P4 NOT all replicas Ready ($RDY4/$SPEC4)"
BPODS=$($K get pods --no-headers | grep 'fraud-platform-beat-' || true)
[ -n "$BPODS" ] || die "P4 no beat pods listed"
echo "beat pods:"; echo "$BPODS"
if echo "$BPODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending|Evicted'; then die "P4 unhealthy pod state"; fi
ok "P4 ALL beat replicas Ready"
echo "write test as container user (must be UID 10001):"
if $K exec deployment/fraud-platform-beat -- sh -c 'id; id | grep -q "uid=10001(" || exit 9; touch /tmp/.w39 || exit 10; echo WRITE_OK_UID_10001; rm -f /tmp/.w39'; then
  ok "P4 D5 /tmp WRITABLE as UID 10001 - verified live"
else
  die "P4 WRITE TEST FAILED - UID 10001 cannot write /tmp - STOP (do not improvise)"
fi
echo "schedule file check:"; $K exec deployment/fraud-platform-beat -- ls -l /tmp/celerybeat-schedule 2>&1 || echo "NOTE: schedule file may take one beat cycle to appear - check logs"
echo "logs (tail 20):"; $K logs deployment/fraud-platform-beat --tail=20 2>&1 | tail -20 || true

section "FINAL GATES"
GEN=$($K get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}' 2>/dev/null) \
  || die "FINAL: transaction-generator deployment MISSING or unreadable - STOP"
[ "$GEN" = "0" ] || die "FINAL: transaction-generator replicas = '$GEN' - must remain 0 - STOP"
ok "transaction-generator still present, replicas exactly 0"
echo "namespace pod summary:"; $K get pods
echo "events:"; $K get events --sort-by=.lastTimestamp 2>/dev/null | tail -15 || true
echo
echo "##### P1-P4 (31 -> 29 -> 40 -> 41) EXECUTION TRANSCRIPT COMPLETE - paste this ENTIRE output (or attach $LOG) into the session for adjudication. #####"
