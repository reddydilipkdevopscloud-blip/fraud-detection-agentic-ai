#!/usr/bin/env bash
# 38-u8-rc007-executor-p1-p4.sh (2026-12-22) - RC-007 P1-P4 GATED EXECUTOR, rev 38 (session self-audit)
# Sequence ONLY: P1 patch 31 (postgres-exporter image) -> P2 patch 29 (node-exporter command->args)
#   -> P3 patch 25 (worker prom-multiproc emptyDir) -> P4 patch 26 (beat tmp emptyDir).
# Corrections over rev 37 (self-audit C1-C8; patch files and core gates UNCHANGED):
#   C1 cluster-identity hard gate (wrong-cluster protection; typed YES required if unrecognized)
#   C2 RBAC pre-check (auth can-i patch deployments/daemonsets before any patch)
#   C3 DaemonSet readiness = numberReady vs desiredNumberScheduled (was raw node count)
#   C4 pod selection by fixed deployment-name prefixes (was grep -w / mixed patterns)
#   C5 transcript tee'd to timestamped log file + script self-SHA256 printed at start
#   C6 node-exporter 'Listening on' grep window --tail=500 (was 50, startup line missed)
#   C7 postgres-exporter serving-:9187 log-evidence check (plan requirement, was absent)
#   C8 removed redundant double-grep worker pod display
# UNCHANGED CONTROLS: targeted kubectl patch ONLY; STOP on ANY pre-check / rendered-diff / rollout /
#   pod-health failure - no improvisation, NO automatic rollback (await adjudication). Kafka
#   untouched. Redis / Prometheus / Grafana NOT touched (patches 32/33/34 excluded). Generator
#   replicas 0 (before AND after). No migration/topic Jobs. No broad kustomize. Never account
#   523109313332. Secrets never printed.
# USAGE: place the four patch files in a directory, cd there, run: bash 38-u8-rc007-executor-p1-p4.sh
set -uo pipefail
NS=fraud-platform
K="kubectl -n $NS"
DIR="${1:-.}"
LOG="$PWD/38-executor-transcript-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$LOG") 2>&1
die(){ echo; echo "##### STOP: $* #####"; echo "No further steps executed. Paste this ENTIRE transcript (or attach: $LOG) into the session."; exit 1; }
ok(){ echo "PASS: $*"; }
section(){ echo; echo "========== $* =========="; }

declare -A EXP=(
 [31-u8-postgres-exporter-image.patch.yaml]=d6aea12205f868fbefb4fbe0a2f7ca4845a83a66323dee4024be5915ee81a561
 [29-u8-node-exporter-args.patch.yaml]=e8dbf7effd3382810828333cb9eac8d47a55ff208312040ea2646ea3dfdbbfe1
 [25-u8-worker-prom-multiproc.patch.yaml]=015d2cef38d9fa12a2291b6472c8bbb38218bedffbe290a2c0b2431889164927
 [26-u8-beat-tmp.patch.yaml]=9921c5a6cb8a306c314fceabf0a610a5dbaf4c2af1b82480e00a6c8ee8b96ec5
)
FLAGS="--path.procfs=/host/proc --path.sysfs=/host/sys --path.rootfs=/rootfs"

section "STEP 0: PRE-FLIGHT"
echo "executor self sha256: $(sha256sum "$0" 2>/dev/null | awk '{print $1}' || echo '<not a file>')"
echo "transcript log: $LOG"
command -v kubectl >/dev/null 2>&1 || die "kubectl not found in PATH"
CTX=$(kubectl config current-context 2>/dev/null) || die "cannot read current kubectl context"
CLUSTER=$(kubectl config view --minify -o jsonpath='{.clusters[0].name}' 2>/dev/null)
echo "context: $CTX"
echo "cluster:  ${CLUSTER:-<unavailable>}"
case "$CLUSTER $CTX" in
  *fraud-platform-sydney*) ok "target cluster identity contains fraud-platform-sydney";;
  *) echo "WARN: cluster/context does not contain 'fraud-platform-sydney'."
     printf "Type YES (uppercase) to confirm this is the intended cluster: "
     read -r ANS
     [ "$ANS" = "YES" ] || die "cluster identity NOT confirmed - refusing to proceed";;
esac
AWSOUT=$(aws sts get-caller-identity --profile fraud-platform-new --region ap-southeast-2 2>/dev/null || true)
echo "$AWSOUT" | grep -q 523109313332 && die "OLD ACCOUNT 523109313332 in caller identity"
echo "$AWSOUT" | grep -q 962988651480 && ok "caller account 962988651480" || echo "WARN: could not verify caller account - verify manually before continuing"
$K auth can-i patch deployments.apps >/dev/null 2>&1 || die "no RBAC to patch deployments in ns $NS"
$K auth can-i patch daemonsets.apps >/dev/null 2>&1 || die "no RBAC to patch daemonsets in ns $NS"
ok "RBAC confirmed for targeted patches"
GEN=$($K get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}' 2>/dev/null)
if [ -n "$GEN" ] && [ "$GEN" != "0" ]; then die "transaction-generator replicas = $GEN (must be 0)"; fi
ok "transaction-generator replicas: ${GEN:-<deploy absent>}"
for f in 31-u8-postgres-exporter-image.patch.yaml 29-u8-node-exporter-args.patch.yaml 25-u8-worker-prom-multiproc.patch.yaml 26-u8-beat-tmp.patch.yaml; do
  [ -f "$DIR/$f" ] || die "patch file missing: $DIR/$f"
  H=$(sha256sum "$DIR/$f" | awk '{print $1}')
  [ "$H" = "${EXP[$f]}" ] || die "SHA256 MISMATCH for $f (got $H)"
done
ok "all four patch files hash-verified"
$K get deploy fraud-platform-postgres-exporter -o name >/dev/null 2>&1 || die "target deploy fraud-platform-postgres-exporter not found"
$K get ds fraud-platform-node-exporter -o name >/dev/null 2>&1 || die "target daemonset fraud-platform-node-exporter not found"
$K get deploy fraud-platform-worker -o name >/dev/null 2>&1 || die "target deploy fraud-platform-worker not found"
$K get deploy fraud-platform-beat -o name >/dev/null 2>&1 || die "target deploy fraud-platform-beat not found"
ok "all four live targets present"

section "P1: PATCH 31 - postgres-exporter image correction"
IMG_PRE=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.spec.template.spec.containers[0].image}')
echo "live image BEFORE: $IMG_PRE"
[ "$IMG_PRE" = "prometheuscommunity/postgres_exporter:v0.15.0" ] || die "P1 PRE-STATE MISMATCH - expected underscore image, live shows: $IMG_PRE"
$K patch deployment fraud-platform-postgres-exporter --type=strategic --patch-file "$DIR/31-u8-postgres-exporter-image.patch.yaml" \
  || die "P1 kubectl patch command failed"
IMG_POST=$($K get deploy fraud-platform-postgres-exporter -o jsonpath='{.spec.template.spec.containers[0].image}')
echo "live image AFTER:  $IMG_POST"
[ "$IMG_POST" = "prometheuscommunity/postgres-exporter:v0.15.0" ] || die "P1 RENDERED-DIFF MISMATCH - live image after patch: $IMG_POST"
ok "P1 rendered diff exact (image only; tag v0.15.0 preserved)"
$K rollout status deployment/fraud-platform-postgres-exporter --timeout=300s || die "P1 rollout did not complete"
PODS=$($K get pods --no-headers | grep postgres-exporter)
echo "pods:"; echo "$PODS"
echo "$PODS" | grep -qE '1/1[[:space:]]+Running' || die "P1 no Ready Running pod"
echo "$PODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending|Evicted' && die "P1 unhealthy pod state detected"
ok "P1 image pulled successfully (Ready proves pull)"
echo "events:"; $K get events --sort-by=.lastTimestamp 2>/dev/null | tail -12
echo "logs (tail 30):"; $K logs deployment/fraud-platform-postgres-exporter --tail=30 2>&1 | tail -30
$K logs deployment/fraud-platform-postgres-exporter --tail=50 2>&1 | grep -E '9187|Listening|listening' \
  && ok "P1 exporter serving :9187 (log evidence)" || echo "WARN: P1 no :9187 log line - paste logs for adjudication"

section "P2: PATCH 29 - node-exporter command->args"
CMD_PRE=$($K get ds fraud-platform-node-exporter -o jsonpath='{.spec.template.spec.containers[0].command}')
ARGS_PRE=$($K get ds fraud-platform-node-exporter -o jsonpath='{.spec.template.spec.containers[0].args}')
echo "live command BEFORE: [$CMD_PRE] | args BEFORE: [$ARGS_PRE]"
[ "$CMD_PRE" = "$FLAGS" ] || die "P2 PRE-STATE MISMATCH - expected command=$FLAGS, live: [$CMD_PRE]"
$K patch daemonset fraud-platform-node-exporter --type=strategic --patch-file "$DIR/29-u8-node-exporter-args.patch.yaml" \
  || die "P2 kubectl patch command failed"
CMD_POST=$($K get ds fraud-platform-node-exporter -o jsonpath='{.spec.template.spec.containers[0].command}')
ARGS_POST=$($K get ds fraud-platform-node-exporter -o jsonpath='{.spec.template.spec.containers[0].args}')
echo "live command AFTER: [$CMD_POST] | args AFTER:  [$ARGS_POST]"
[ -z "$CMD_POST" ] || die "P2 RENDERED-DIFF MISMATCH - command still present: [$CMD_POST]"
[ "$ARGS_POST" = "$FLAGS" ] || die "P2 RENDERED-DIFF MISMATCH - args: [$ARGS_POST]"
ok "P2 rendered diff exact (command removed, args set)"
$K rollout status daemonset/fraud-platform-node-exporter --timeout=300s || die "P2 rollout did not complete"
NODES=$($K get nodes --no-headers | wc -l | tr -d ' ')
DESIRED=$($K get ds fraud-platform-node-exporter -o jsonpath='{.status.desiredNumberScheduled}')
READY=$($K get ds fraud-platform-node-exporter -o jsonpath='{.status.numberReady}')
echo "cluster nodes: $NODES | ds desired: $DESIRED | ds ready: $READY"
{ [ -n "$DESIRED" ] && [ "$READY" = "$DESIRED" ] && [ "$DESIRED" != "0" ]; } || die "P2 daemonset not ready (ready=$READY desired=$DESIRED nodes=$NODES)"
$K get pods -o wide | grep node-exporter
NEPOD=$($K get pods -o name | grep node-exporter | head -1 | cut -d/ -f2)
echo "logs $NEPOD (tail 15):"; $K logs "$NEPOD" --tail=15 2>&1 | tail -15
$K logs "$NEPOD" --tail=500 2>&1 | grep -qE 'Listening on|listening on' && ok "P2 node-exporter listening on :9100" || echo "WARN: P2 no 'Listening' line in logs - paste for adjudication"

section "P3: PATCH 25 - worker prom-multiproc emptyDir"
VOLS_PRE=$($K get deploy fraud-platform-worker -o jsonpath='{.spec.template.spec.volumes}')
MNTS_PRE=$($K get deploy fraud-platform-worker -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')
echo "live volumes BEFORE: [$VOLS_PRE] | mounts BEFORE: [$MNTS_PRE]"
echo "$VOLS_PRE$MNTS_PRE" | grep -q prom-multiproc && die "P3 PRE-STATE MISMATCH - prom-multiproc already present live"
$K patch deployment fraud-platform-worker --type=strategic --patch-file "$DIR/25-u8-worker-prom-multiproc.patch.yaml" \
  || die "P3 kubectl patch command failed"
VOLS_POST=$($K get deploy fraud-platform-worker -o jsonpath='{range .spec.template.spec.volumes[*]}{.name} {end}')
MNTS_POST=$($K get deploy fraud-platform-worker -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')
echo "live volumes AFTER: [$VOLS_POST] | mounts AFTER: [$MNTS_POST]"
echo "$VOLS_POST" | grep -q prom-multiproc || die "P3 RENDERED-DIFF MISMATCH - volume missing"
echo "$MNTS_POST" | grep -q 'prom-multiproc=/tmp/prom-multiproc' || die "P3 RENDERED-DIFF MISMATCH - mount missing"
ok "P3 rendered diff exact (emptyDir volume + mount)"
$K rollout status deployment/fraud-platform-worker --timeout=300s || die "P3 rollout did not complete"
WPODS=$($K get pods --no-headers | grep 'fraud-platform-worker-')
echo "worker pods:"; echo "$WPODS"
echo "$WPODS" | grep -qE '1/1[[:space:]]+Running' || die "P3 no Ready Running worker pod"
echo "$WPODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending' && die "P3 unhealthy pod state"
ok "P3 pods healthy"
echo "exec check (read-only):"; $K exec deployment/fraud-platform-worker -- ls -ld /tmp/prom-multiproc 2>&1 || echo "WARN: exec ls failed - paste for adjudication"
echo "logs (tail 20):"; $K logs deployment/fraud-platform-worker --tail=20 2>&1 | tail -20

section "P4: PATCH 26 - beat tmp emptyDir"
VOLS_PRE=$($K get deploy fraud-platform-beat -o jsonpath='{.spec.template.spec.volumes}')
MNTS_PRE=$($K get deploy fraud-platform-beat -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')
echo "live volumes BEFORE: [$VOLS_PRE] | mounts BEFORE: [$MNTS_PRE]"
echo "$VOLS_PRE$MNTS_PRE" | grep -q beat-tmp && die "P4 PRE-STATE MISMATCH - beat-tmp already present live"
$K patch deployment fraud-platform-beat --type=strategic --patch-file "$DIR/26-u8-beat-tmp.patch.yaml" \
  || die "P4 kubectl patch command failed"
VOLS_POST=$($K get deploy fraud-platform-beat -o jsonpath='{range .spec.template.spec.volumes[*]}{.name} {end}')
MNTS_POST=$($K get deploy fraud-platform-beat -o jsonpath='{range .spec.template.spec.containers[0].volumeMounts[*]}{.name}={.mountPath} {end}')
echo "live volumes AFTER: [$VOLS_POST] | mounts AFTER: [$MNTS_POST]"
echo "$VOLS_POST" | grep -q beat-tmp || die "P4 RENDERED-DIFF MISMATCH - volume missing"
echo "$MNTS_POST" | grep -q 'beat-tmp=/tmp' || die "P4 RENDERED-DIFF MISMATCH - mount missing"
ok "P4 rendered diff exact (emptyDir volume + mount)"
$K rollout status deployment/fraud-platform-beat --timeout=300s || die "P4 rollout did not complete"
BPODS=$($K get pods --no-headers | grep 'fraud-platform-beat-')
echo "beat pods:"; echo "$BPODS"
echo "$BPODS" | grep -qE '1/1[[:space:]]+Running' || die "P4 no Ready Running beat pod"
echo "$BPODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending' && die "P4 unhealthy pod state"
ok "P4 pods healthy"
echo "exec check (read-only):"; $K exec deployment/fraud-platform-beat -- ls -l /tmp/celerybeat-schedule 2>&1 || echo "NOTE: schedule file may take one beat cycle to appear - check logs"
echo "logs (tail 20):"; $K logs deployment/fraud-platform-beat --tail=20 2>&1 | tail -20

section "FINAL GATES"
GEN=$($K get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}' 2>/dev/null)
if [ -n "$GEN" ] && [ "$GEN" != "0" ]; then die "transaction-generator replicas = $GEN (must remain 0)"; fi
ok "transaction-generator still 0"
echo "namespace pod summary:"; $K get pods
echo "events:"; $K get events --sort-by=.lastTimestamp 2>/dev/null | tail -15
echo
echo "##### P1-P4 EXECUTION TRANSCRIPT COMPLETE - paste this ENTIRE output (or attach $LOG) into the session for adjudication. #####"
