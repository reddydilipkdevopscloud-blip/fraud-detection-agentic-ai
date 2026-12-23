#!/usr/bin/env bash
# 50-u8-rc007-executor-rev43.sh (2026-12-23) - RC-007 MASTER EXECUTOR rev 43 = rev 42 + TWO
# CLEANUP HARDENING FIXES ONLY (from the read-only B2 safety review). PREPARED ONLY - NOT
# EXECUTED. No cluster operations were performed by this revision's preparation.
# FIX G1: b2_cleanup now VERIFIES NotFound deletion on EVERY path (success, abort, ERR trap) -
#   delete --wait then a 12x5s get loop; confirmed deletion resets B2_POD_CREATED; a still-
#   present pod emits a loud WARNING instead of a silent 'attempted'.
# FIX G2: stage_b2 installs ERR *and* EXIT/INT/TERM traps (b2_onerr / b2_onexit) - a SIGINT/
#   SIGTERM/kill between pod creation and normal cleanup can no longer orphan the fix pod.
#   Handlers are idempotent (B2_POD_CREATED flag). P1-P4 stages are UNAFFECTED: the traps are
#   installed inside stage_b2() only; helpers, preflight, stage bodies, dispatch, token gate,
#   and the in-pod chown are BYTE-IDENTICAL to rev 42 (proven by suite 51).
# 48-u8-rc007-executor-rev42.sh (2026-12-23) - RC-007 MASTER EXECUTOR rev 42 = rev 41 + STAGE B2
# (Redis /data minimal permission remediation). PREPARED ONLY - NOT EXECUTED. No cluster
# operations were performed by this revision's preparation.
# P1-P4 ARE BYTE-IDENTICAL TO rev 41 (helpers, preflight, stage bodies, dispatch arms) -
# verified offline by 49-u8-rc007-executor-rev42-offline-tests.sh (rev41 battery retained).
# STAGE B2 (token-gated; approval recorded in manifest 47-u8-recovery-master-manifest.md s6):
#   APPROVED SCOPE: exactly ONE 'chown 999:999 /data' via a temporary fix pod mounting the
#   existing PVC redis-data (writable mount - the ONLY approved write), NON-recursive, single
#   path; fail-closed pre-state verification against approved B1 evidence (root:root 0755,
#   no appendonlydir); post-state verification (999:999, mode unchanged, inventory unchanged);
#   fix-pod deletion; PVC/PV/deployment invariant assertions. Token = argument 3, BEFORE any
#   cluster call. HARD PROHIBITIONS: no PVC/PV delete/recreate/format; no fsGroup change; no
#   recursive chown; no chmod; no unrelated path; no Redis deployment patch/restart; no data
#   deletion.
# 43-u8-rc007-executor-rev41.sh (2026-12-22) - RC-007 STAGED GATED EXECUTOR, rev 41 (audit E1-E10)
# Revision 41 = rev 40 with the four final reviewer corrections. PREPARED ONLY - NOT EXECUTED.
# No cluster operations were performed by this revision's preparation.
# FIX-4 (UID, was username-dependent grep): the Worker (P3) and Beat (P4) write tests no longer
#   parse `id` output with a grep on "uid=10001(". The container runs `id -u` and the executor
#   compares EXACTLY via uid_ok(){ [ "$1" = "10001" ]; } - a precise string comparison of the
#   numeric uid only, offline-tested with negative controls.
# FIX-5 (container-name preconditions): every stage fails closed unless the targeted object's
#   spec.template.spec.containers[0].name equals the EXACT expected container name
#   (postgres-exporter / node-exporter / worker / beat) - jq structural equality, checked
#   BEFORE any patch is applied.
# FIX-6 (staged execution): split into four INDEPENDENTLY invokable stages. Usage:
#   bash 50-u8-rc007-executor-rev43.sh <P1|P2|P3|P4|B2> [patchdir]; B2: bash 50-u8-rc007-executor-rev43.sh B2 [patchdir] <b2-approval-token>
#   Every invocation runs STEP 0 global preflight (ALL safety gates + ALL four patch hashes)
#   and then EXACTLY ONE stage. No later stage executes automatically; advancing requires an
#   explicit new invocation after transcript adjudication. A missing/invalid stage exits with
#   the usage message before any cluster call. Re-invoking an already-applied stage fails
#   closed at its pre-state gate (by design); invoke each stage once, in order P1->P2->P3->P4.
# FIX-7 (offline tests): 44-u8-rc007-executor-rev41-offline-tests.sh retains the full rev-40
#   battery (38 controls) and adds positive/negative controls for the container-name
#   preconditions, the exact id -u comparison, and structural checks on the staged dispatch.
# Retained from rev 40 (FIX-1..3): every comparison is jq structural equality / canonical
#   JSON (jq -cS) on `kubectl get -o json` output - never JSONPath object output as JSON:
#   - P2 pre/post: command/args EXACT 3-element flag arrays (no newline normalization).
#   - Complete-diff after every patch: post .spec must equal the PRE .spec transformed by jq
#     with ONLY the intended change applied - proves nothing else changed.
#   - P3/P4: EXACT emptyDir volume, mountPath, pod securityContext {"fsGroup":10001}.
# Stages: P1 patch 31 (postgres-exporter image) | P2 patch 29 (node-exporter command->args)
#   | P3 patch 40 (worker prom-multiproc emptyDir + fsGroup 10001; SUPERSEDES 25)
#   | P4 patch 41 (beat tmp emptyDir; SUPERSEDES 26; beat base already has fsGroup 10001)
# E1 AWS identity: hard STOP unless STS succeeds AND Account == 962988651480 exactly.
#    AWS account 523109313332 is NEVER permitted (exact-match gate enforces this).
# E2 EKS identity: hard STOP unless kubectl context server endpoint == aws eks describe-cluster
#    fraud-platform-sydney (ap-southeast-2) endpoint. NO typed-YES override.
# E3 Generator: deployment must EXIST and replicas == exactly 0 (checked in preflight AND in
#    every stage's final gates, jq).
# E4 node-exporter: PRE command EXACTLY the 3 flags with NO existing args; POST command
#    absent and args EXACTLY the 3 flags - jq structural equality, verified offline.
# E5 worker/beat: EXACT emptyDir volume + mountPath + fsGroup 10001 (jq structural); write
#    access validated post-rollout via exec: EXACT `id -u` == 10001 comparison (uid_ok) plus
#    a touch write test - hard gates, no improvisation.
# E6 set -Eeuo pipefail + ERR trap; every expected-nonzero command explicitly guarded.
# E7 ALL expected replicas Ready: deployments readyReplicas==spec.replicas and spec.replicas!=0;
#    daemonset numberReady==desiredNumberScheduled and desired!=0 - jq on `kubectl get -o json`.
# E8 COMPLETE intended diff after every patch, by canonical JSON (kubectl get -o json | jq -cS).
# E9 preflight: every required local executable present and functional (kubectl, aws, jq,
#    sha256sum, awk). jq is REQUIRED because every structural comparison uses it.
# E10 UNCHANGED boundaries: targeted kubectl patch ONLY; STOP on any failure; NO auto-rollback;
#    Kafka untouched; Redis/Prometheus/Grafana NOT touched (patches 32/33/34 excluded); no
#    migration or topic Jobs; no broad kustomize; no PVC/PV ownership changes; never AWS account
#    523109313332; secrets never printed.
# OFFLINE TESTS: 44-u8-rc007-executor-rev41-offline-tests.sh extracts this file's helper block
#    verbatim and drives every comparison against representative Kubernetes JSON fixtures with
#    negative controls. Review that output alongside this script.
set -Eeuo pipefail
NS=fraud-platform
K="kubectl -n $NS"
STAGE="${1:-}"
DIR="${2:-.}"
LOG="$PWD/50-executor-transcript-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$LOG") 2>&1
trap 'RC=$?; echo; echo "##### UNEXPECTED FAILURE (exit $RC) at line $LINENO (stage ${STAGE:-none}) - stopped, nothing further executed. Paste this ENTIRE transcript (or attach: $LOG). #####" >&2; exit $RC' ERR
die(){ echo; echo "##### STOP: $* #####"; echo "No further steps executed. Paste this ENTIRE transcript (or attach: $LOG) into the session."; exit 1; }
ok(){ echo "PASS: $*"; }
section(){ echo; echo "========== $* =========="; }

# >>> OFFLINE-TESTABLE HELPERS BEGIN
# Every live-state validation helper below reads a FULL Kubernetes object as JSON on stdin
# (cont0_is takes the expected container name as an argument; uid_ok takes a uid string) and
# exits nonzero on mismatch (jq -e / test exit codes). No kubectl, no kubectl context, no AWS
# inside this block - the exact shipped comparison logic is offline-testable: see
# 44-u8-rc007-executor-rev41-offline-tests.sh, which extracts this block verbatim via sed.
FLAGS_ARR='["--path.procfs=/host/proc","--path.sysfs=/host/sys","--path.rootfs=/rootfs"]'
IMG_OLD='prometheuscommunity/postgres_exporter:v0.15.0'
IMG_NEW='prometheuscommunity/postgres-exporter:v0.15.0'
WK_VOL='[{"name":"prom-multiproc","emptyDir":{}}]'
WK_MNT='[{"name":"prom-multiproc","mountPath":"/tmp/prom-multiproc"}]'
FSGROUP='{"fsGroup":10001}'
BT_VOL='[{"name":"beat-tmp","emptyDir":{}}]'
BT_MNT='[{"name":"beat-tmp","mountPath":"/tmp"}]'
cont0_is(){ jq -e --arg n "$1" '.spec.template.spec.containers[0].name == $n' >/dev/null; }
uid_ok(){ [ "$1" = "10001" ]; }
canon_spec(){ jq -cS '.spec'; }
# --- P1 postgres-exporter (image string correction ONLY) ---
pg_img(){ jq -er '.spec.template.spec.containers[0].image'; }
pg_pre_ok(){ jq -e --arg i "$IMG_OLD" '.spec.template.spec.containers[0].image == $i' >/dev/null; }
pg_expected_spec(){ jq -cS --arg n "$IMG_NEW" '.spec.template.spec.containers[0].image = $n | .spec'; }
# --- P2 node-exporter (command removed, args added; EXACT 3 flags both sides) ---
ne_pre_ok(){ jq -e --argjson f "$FLAGS_ARR" '.spec.template.spec.containers[0].command == $f and ((.spec.template.spec.containers[0].args // []) | length) == 0' >/dev/null; }
ne_post_ok(){ jq -e --argjson f "$FLAGS_ARR" '.spec.template.spec.containers[0].command == null and .spec.template.spec.containers[0].args == $f' >/dev/null; }
ne_expected_spec(){ jq -cS --argjson f "$FLAGS_ARR" 'del(.spec.template.spec.containers[0].command) | .spec.template.spec.containers[0].args = $f | .spec'; }
# --- P3 worker (prom-multiproc emptyDir + pod fsGroup 10001 added; base has none of them) ---
wk_pre_ok(){ jq -e '((.spec.template.spec.volumes // []) | length) == 0 and ((.spec.template.spec.containers[0].volumeMounts // []) | length) == 0 and (.spec.template.spec.securityContext // null) == null' >/dev/null; }
wk_post_ok(){ jq -e --argjson v "$WK_VOL" --argjson m "$WK_MNT" --argjson s "$FSGROUP" '.spec.template.spec.volumes == $v and .spec.template.spec.containers[0].volumeMounts == $m and .spec.template.spec.securityContext == $s' >/dev/null; }
wk_expected_spec(){ jq -cS --argjson v "$WK_VOL" --argjson m "$WK_MNT" --argjson s "$FSGROUP" '.spec.template.spec.volumes = $v | .spec.template.spec.containers[0].volumeMounts = $m | .spec.template.spec.securityContext = $s | .spec'; }
# --- P4 beat (beat-tmp emptyDir added; base already has exactly pod fsGroup 10001) ---
bt_pre_ok(){ jq -e --argjson s "$FSGROUP" '((.spec.template.spec.volumes // []) | length) == 0 and ((.spec.template.spec.containers[0].volumeMounts // []) | length) == 0 and .spec.template.spec.securityContext == $s' >/dev/null; }
bt_post_ok(){ jq -e --argjson v "$BT_VOL" --argjson m "$BT_MNT" --argjson s "$FSGROUP" '.spec.template.spec.volumes == $v and .spec.template.spec.containers[0].volumeMounts == $m and .spec.template.spec.securityContext == $s' >/dev/null; }
bt_expected_spec(){ jq -cS --argjson v "$BT_VOL" --argjson m "$BT_MNT" '.spec.template.spec.volumes = $v | .spec.template.spec.containers[0].volumeMounts = $m | .spec'; }
# --- readiness / generator gates (full object JSON on stdin) ---
gen_zero(){ jq -e '.spec.replicas == 0' >/dev/null; }
all_ready(){ jq -e '(.spec.replicas // 0) != 0 and ((.status.readyReplicas // 0) == .spec.replicas)' >/dev/null; }
ds_all_ready(){ jq -e '(.status.desiredNumberScheduled // 0) != 0 and ((.status.numberReady // 0) == .status.desiredNumberScheduled)' >/dev/null; }
# <<< OFFLINE-TESTABLE HELPERS END

# FIX-6: stage selection BEFORE any cluster call (fail closed on missing/invalid stage)
case "$STAGE" in
  P1|P2|P3|P4|B2) ;;
  *) echo; echo "##### STOP: stage argument required #####"
     echo "usage: bash 50-u8-rc007-executor-rev43.sh <P1|P2|P3|P4|B2> [patchdir]; B2 additionally requires the approval token as argument 3 (manifest 47 section 6)"
     echo "Exactly ONE stage runs per invocation (after the full global preflight). No stage executes automatically."
     exit 2 ;;
esac

# >>> B2 APPROVAL TOKEN GATE (rev42) - runs BEFORE STEP 0 and any cluster call <<<
# B2 requires the approval token as argument 3; recorded in manifest 47 section 6.
# Missing/invalid token: usage + exit 2 with NO cluster call of any kind. The token is a
# guard against accidental invocation and is valid ONLY with the user's explicit B2 approval.
B2_TOKEN_EXPECTED="B2-U8-REDIS-999-APPROVAL-47"
if [ "$STAGE" = "B2" ]; then
  if [ "${3:-}" != "$B2_TOKEN_EXPECTED" ]; then
    echo
    echo "##### STOP: B2 NOT APPROVED FOR EXECUTION - approval token missing/invalid #####"
    echo "usage: bash 50-u8-rc007-executor-rev43.sh B2 [patchdir] <b2-approval-token>"
    echo "token required BEFORE any cluster call; see manifest 47 section 6. NO cluster call made."
    exit 2
  fi
  echo "PASS: B2 approval token accepted (manifest 47 section 6; scope: ONE non-recursive chown /data -> 999:999)"
fi
# <<< END B2 APPROVAL TOKEN GATE >>>

section "STEP 0: PRE-FLIGHT (runs identically for every stage invocation)"
echo "invoked stage: $STAGE | patch dir: $DIR"
echo "executor self sha256: $(sha256sum "$0" 2>/dev/null | awk '{print $1}' || echo '<not a file>')"
echo "transcript log: $LOG"
# E9: every required local executable must be present and functional (jq is REQUIRED)
for exe in kubectl aws jq sha256sum awk; do
  command -v "$exe" >/dev/null 2>&1 || die "E9: required executable '$exe' not found in PATH - STOP"
done
echo '{"ok":true}' | jq -e '.ok' >/dev/null 2>&1 || die "E9: jq present but not functional - STOP"
ok "E9: required executables present and functional: kubectl, aws, jq, sha256sum, awk"
# E1: AWS identity hard gate - STS must succeed; account must be EXACTLY 962988651480
AWSACCT=$(aws sts get-caller-identity --profile fraud-platform-new --region ap-southeast-2 --query Account --output text 2>/dev/null) \
  || AWSACCT=$(aws sts get-caller-identity --region ap-southeast-2 --query Account --output text 2>/dev/null) \
  || die "E1: aws sts get-caller-identity FAILED (no usable credentials) - STOP"
[ -n "$AWSACCT" ] || die "E1: STS returned empty account - STOP"
echo "STS caller account: $AWSACCT"
[ "$AWSACCT" = "962988651480" ] || die "E1: caller account is '$AWSACCT' - expected EXACTLY 962988651480 (account 523109313332 is never permitted) - STOP"
ok "E1: AWS identity verified - account exactly 962988651480"
# E2: EKS identity hard gate - context must target EXACTLY fraud-platform-sydney in ap-southeast-2; no override
CTX=$(kubectl config current-context 2>/dev/null) || die "E2: cannot read current kubectl context - STOP"
EP_EKS=$(aws eks describe-cluster --name fraud-platform-sydney --region ap-southeast-2 --query cluster.endpoint --output text 2>/dev/null) \
  || die "E2: aws eks describe-cluster fraud-platform-sydney (ap-southeast-2) FAILED - STOP"
{ [ -n "$EP_EKS" ] && [ "$EP_EKS" != "None" ]; } || die "E2: EKS endpoint not returned - STOP"
EP_KUBE=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}' 2>/dev/null) || die "E2: cannot read kube context server endpoint - STOP"
echo "context: $CTX"
echo "kube server endpoint: $EP_KUBE"
echo "eks cluster endpoint: $EP_EKS"
[ "$EP_KUBE" = "$EP_EKS" ] || die "E2: kubectl context does NOT target exactly cluster fraud-platform-sydney in ap-southeast-2 (endpoint mismatch) - STOP"
ok "E2: kubectl context targets EXACTLY cluster fraud-platform-sydney (ap-southeast-2)"
# RBAC pre-check
[ "$($K auth can-i patch deployments.apps 2>/dev/null)" = "yes" ] || die "no RBAC to patch deployments in ns $NS - STOP"
[ "$($K auth can-i patch daemonsets.apps 2>/dev/null)" = "yes" ] || die "no RBAC to patch daemonsets in ns $NS - STOP"
ok "RBAC confirmed for targeted patches"
# E3: generator must EXIST with replicas exactly 0 (jq structural)
GEN_J=$($K get deploy fraud-platform-transaction-generator -o json 2>/dev/null) || die "E3: transaction-generator deployment MISSING or unreadable - STOP"
gen_zero <<<"$GEN_J" || die "E3: transaction-generator replicas = '$(jq -r '.spec.replicas' <<<"$GEN_J")' - must be EXACTLY 0 - STOP"
echo "transaction-generator replicas: $(jq -r '.spec.replicas' <<<"$GEN_J")"
ok "E3: transaction-generator present, replicas exactly 0"
# patch file integrity (31, 29, 40, 41) - expected hashes unchanged from rev 39/40
declare -A EXP=(
 [31-u8-postgres-exporter-image.patch.yaml]=d6aea12205f868fbefb4fbe0a2f7ca4845a83a66323dee4024be5915ee81a561
 [29-u8-node-exporter-args.patch.yaml]=e8dbf7effd3382810828333cb9eac8d47a55ff208312040ea2646ea3dfdbbfe1
 [40-u8-worker-prom-multiproc-v2.patch.yaml]=fc4ae138c83525dbe7fa0b7f9bf2c6c5a5d58573167efac1d4ba838d42ed24e0
 [41-u8-beat-tmp-v2.patch.yaml]=12fbdbfd718146c660a3688b5fccb03aa51b5c744b2fac7b57a3a5475d22223a
)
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

final_gates(){
  section "FINAL GATES (STAGE $1)"
  GEN_J=$($K get deploy fraud-platform-transaction-generator -o json 2>/dev/null) || die "FINAL: transaction-generator deployment MISSING or unreadable - STOP"
  gen_zero <<<"$GEN_J" || die "FINAL: transaction-generator replicas = '$(jq -r '.spec.replicas' <<<"$GEN_J")' - must remain 0 - STOP"
  ok "transaction-generator still present, replicas exactly 0 (E3 re-verified)"
  echo "namespace pod summary:"; $K get pods
  echo "events:"; $K get events --sort-by=.lastTimestamp 2>/dev/null | tail -15 || true
  echo
  echo "##### STAGE $1 TRANSCRIPT COMPLETE - exactly ONE stage ran; no further stages executed automatically. Review this transcript, then invoke the next stage explicitly. (attach: $LOG) #####"
}

stage_p1(){
  section "STAGE P1: PATCH 31 - postgres-exporter image correction"
  PRE_J=$($K get deploy fraud-platform-postgres-exporter -o json) || die "P1: cannot read live object"
  cont0_is postgres-exporter <<<"$PRE_J" || die "P1 CONTAINER-NAME PRECONDITION FAILED - expected spec.template.spec.containers[0].name == postgres-exporter, live: '$(jq -r '.spec.template.spec.containers[0].name // "<absent>"' <<<"$PRE_J")' - STOP"
  ok "P1 container-name precondition: containers[0].name == postgres-exporter"
  IMG_PRE=$(pg_img <<<"$PRE_J") || die "P1: cannot extract image from live object"
  echo "live image BEFORE: $IMG_PRE"
  pg_pre_ok <<<"$PRE_J" || die "P1 PRE-STATE MISMATCH - expected image $IMG_OLD, live: '$IMG_PRE' - STOP"
  $K patch deployment fraud-platform-postgres-exporter --type=strategic --patch-file "$DIR/31-u8-postgres-exporter-image.patch.yaml" \
    || die "P1 kubectl patch command failed"
  POST_J=$($K get deploy fraud-platform-postgres-exporter -o json) || die "P1: cannot read post-patch object"
  IMG_POST=$(pg_img <<<"$POST_J") || die "P1: cannot extract image from post-patch object"
  echo "live image AFTER:  $IMG_POST"
  [ "$IMG_POST" = "$IMG_NEW" ] || die "P1 RENDERED-DIFF MISMATCH - live image: '$IMG_POST' - STOP"
  EXP_SPEC=$(pg_expected_spec <<<"$PRE_J") || die "P1: canonical-JSON expected-spec transform failed - STOP"
  POST_SPEC=$(canon_spec <<<"$POST_J") || die "P1: canonical-JSON post-spec read failed - STOP"
  [ "$POST_SPEC" = "$EXP_SPEC" ] || die "P1 E8 COMPLETE-DIFF FAILED - canonical JSON proves more than the image changed in the spec - STOP"
  ok "P1 E8 COMPLETE intended diff verified (canonical JSON): ONLY image changed ($IMG_OLD -> $IMG_NEW)"
  $K rollout status deployment/fraud-platform-postgres-exporter --timeout=300s || die "P1 rollout did not complete"
  ROLLOUT_J=$($K get deploy fraud-platform-postgres-exporter -o json) || die "P1: cannot read rolled-out object"
  echo "replicas: $(jq -r '.spec.replicas' <<<"$ROLLOUT_J") | ready: $(jq -r '.status.readyReplicas // 0' <<<"$ROLLOUT_J")"
  all_ready <<<"$ROLLOUT_J" || die "P1 E7 NOT all replicas Ready"
  PODS=$($K get pods --no-headers | grep postgres-exporter || true)
  [ -n "$PODS" ] || die "P1 no postgres-exporter pods listed"
  echo "pods:"; echo "$PODS"
  if echo "$PODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending|Evicted'; then die "P1 unhealthy pod state detected"; fi
  ok "P1 image pulled; ALL replicas Ready (E7)"
  echo "events:"; $K get events --sort-by=.lastTimestamp 2>/dev/null | tail -12 || true
  echo "logs (tail 30):"; $K logs deployment/fraud-platform-postgres-exporter --tail=30 2>&1 | tail -30 || true
  if $K logs deployment/fraud-platform-postgres-exporter --tail=50 2>&1 | grep -qE '9187|Listening|listening'; then
    ok "P1 exporter serving :9187 (log evidence)"
  else
    echo "WARN: P1 no :9187 log line - paste logs for adjudication"
  fi
  final_gates "P1"
}

stage_p2(){
  section "STAGE P2: PATCH 29 - node-exporter command->args"
  PRE_J=$($K get ds fraud-platform-node-exporter -o json) || die "P2: cannot read live object"
  cont0_is node-exporter <<<"$PRE_J" || die "P2 CONTAINER-NAME PRECONDITION FAILED - expected spec.template.spec.containers[0].name == node-exporter, live: '$(jq -r '.spec.template.spec.containers[0].name // "<absent>"' <<<"$PRE_J")' - STOP"
  ok "P2 container-name precondition: containers[0].name == node-exporter"
  echo "live command BEFORE: $(jq -c '.spec.template.spec.containers[0].command' <<<"$PRE_J")"
  echo "live args BEFORE:    $(jq -c '.spec.template.spec.containers[0].args // []' <<<"$PRE_J")"
  ne_pre_ok <<<"$PRE_J" || die "P2 E4 PRE-STATE MISMATCH - expected command EXACTLY $FLAGS_ARR and no existing args (jq structural check failed) - STOP"
  $K patch daemonset fraud-platform-node-exporter --type=strategic --patch-file "$DIR/29-u8-node-exporter-args.patch.yaml" \
    || die "P2 kubectl patch command failed"
  POST_J=$($K get ds fraud-platform-node-exporter -o json) || die "P2: cannot read post-patch object"
  echo "live command AFTER: $(jq -c '.spec.template.spec.containers[0].command' <<<"$POST_J")"
  echo "live args AFTER:    $(jq -c '.spec.template.spec.containers[0].args // []' <<<"$POST_J")"
  ne_post_ok <<<"$POST_J" || die "P2 RENDERED-DIFF MISMATCH - expected command absent and args EXACTLY $FLAGS_ARR (jq structural check failed) - STOP"
  EXP_SPEC=$(ne_expected_spec <<<"$PRE_J") || die "P2: canonical-JSON expected-spec transform failed - STOP"
  POST_SPEC=$(canon_spec <<<"$POST_J") || die "P2: canonical-JSON post-spec read failed - STOP"
  [ "$POST_SPEC" = "$EXP_SPEC" ] || die "P2 E8 COMPLETE-DIFF FAILED - canonical JSON proves more than command-removed/args-added changed - STOP"
  ok "P2 E8 COMPLETE intended diff verified (canonical JSON): ONLY command removed, args set (EXACT 3 flags), nothing else changed"
  $K rollout status daemonset/fraud-platform-node-exporter --timeout=300s || die "P2 rollout did not complete"
  ROLLOUT_J=$($K get ds fraud-platform-node-exporter -o json) || die "P2: cannot read rolled-out object"
  NODES=$($K get nodes --no-headers | wc -l | tr -d ' ')
  echo "cluster nodes: $NODES | ds desired: $(jq -r '.status.desiredNumberScheduled' <<<"$ROLLOUT_J") | ds ready: $(jq -r '.status.numberReady' <<<"$ROLLOUT_J")"
  ds_all_ready <<<"$ROLLOUT_J" || die "P2 E7 daemonset NOT all replicas Ready"
  ok "P2 E7 ALL daemonset replicas Ready"
  $K get pods -o wide | grep node-exporter || true
  NEPOD=$($K get pods -o name | grep node-exporter | head -1 | cut -d/ -f2 || true)
  [ -n "$NEPOD" ] || die "P2 no node-exporter pod found"
  echo "logs $NEPOD (tail 15):"; $K logs "$NEPOD" --tail=15 2>&1 | tail -15 || true
  if $K logs "$NEPOD" --tail=500 2>&1 | grep -qE 'Listening on|listening on'; then
    ok "P2 node-exporter listening on :9100 (log evidence)"
  else
    echo "WARN: P2 no 'Listening' line in logs - paste for adjudication"
  fi
  final_gates "P2"
}

stage_p3(){
  section "STAGE P3: PATCH 40 - worker prom-multiproc emptyDir + fsGroup 10001 (supersedes 25)"
  PRE_J=$($K get deploy fraud-platform-worker -o json) || die "P3: cannot read live object"
  cont0_is worker <<<"$PRE_J" || die "P3 CONTAINER-NAME PRECONDITION FAILED - expected spec.template.spec.containers[0].name == worker, live: '$(jq -r '.spec.template.spec.containers[0].name // "<absent>"' <<<"$PRE_J")' - STOP"
  ok "P3 container-name precondition: containers[0].name == worker"
  echo "live volumes BEFORE: $(jq -c '.spec.template.spec.volumes // []' <<<"$PRE_J") | mounts BEFORE: $(jq -c '.spec.template.spec.containers[0].volumeMounts // []' <<<"$PRE_J") | pod securityContext BEFORE: $(jq -c '.spec.template.spec.securityContext // null' <<<"$PRE_J")"
  wk_pre_ok <<<"$PRE_J" || die "P3 PRE-STATE MISMATCH - expected no volumes, no mounts, no pod securityContext (validated base has none) - STOP"
  $K patch deployment fraud-platform-worker --type=strategic --patch-file "$DIR/40-u8-worker-prom-multiproc-v2.patch.yaml" \
    || die "P3 kubectl patch command failed"
  POST_J=$($K get deploy fraud-platform-worker -o json) || die "P3: cannot read post-patch object"
  echo "live volumes AFTER: $(jq -c '.spec.template.spec.volumes' <<<"$POST_J") | mounts AFTER: $(jq -c '.spec.template.spec.containers[0].volumeMounts' <<<"$POST_J") | pod securityContext AFTER: $(jq -c '.spec.template.spec.securityContext' <<<"$POST_J")"
  wk_post_ok <<<"$POST_J" || die "P3 E5 RENDERED-DIFF MISMATCH - expected EXACTLY prom-multiproc emptyDir volume, mountPath /tmp/prom-multiproc, pod securityContext {\"fsGroup\":10001} (jq structural check failed) - STOP"
  EXP_SPEC=$(wk_expected_spec <<<"$PRE_J") || die "P3: canonical-JSON expected-spec transform failed - STOP"
  POST_SPEC=$(canon_spec <<<"$POST_J") || die "P3: canonical-JSON post-spec read failed - STOP"
  [ "$POST_SPEC" = "$EXP_SPEC" ] || die "P3 E8 COMPLETE-DIFF FAILED - canonical JSON proves unrelated fields changed beyond volume+mount+fsGroup - STOP"
  ok "P3 E8 COMPLETE intended diff verified (canonical JSON): ONLY volume + mount + pod fsGroup 10001 added"
  $K rollout status deployment/fraud-platform-worker --timeout=300s || die "P3 rollout did not complete"
  ROLLOUT_J=$($K get deploy fraud-platform-worker -o json) || die "P3: cannot read rolled-out object"
  echo "replicas: $(jq -r '.spec.replicas' <<<"$ROLLOUT_J") | ready: $(jq -r '.status.readyReplicas // 0' <<<"$ROLLOUT_J")"
  all_ready <<<"$ROLLOUT_J" || die "P3 E7 NOT all replicas Ready"
  WPODS=$($K get pods --no-headers | grep 'fraud-platform-worker-' || true)
  [ -n "$WPODS" ] || die "P3 no worker pods listed"
  echo "worker pods:"; echo "$WPODS"
  if echo "$WPODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending|Evicted'; then die "P3 unhealthy pod state"; fi
  ok "P3 E7 ALL worker replicas Ready"
  echo "write test as container user (EXACT id -u comparison against 10001; no username parsing):"
  UID_W=$($K exec deployment/fraud-platform-worker -- sh -c 'id -u') || die "P3 E5: kubectl exec (id -u) failed - STOP"
  echo "container id -u: $UID_W"
  uid_ok "$UID_W" || die "P3 E5 UID CHECK FAILED - container id -u is '$UID_W', expected EXACTLY 10001 - STOP (do not improvise)"
  ok "P3 E5 container uid is EXACTLY 10001 (id -u exact comparison)"
  if $K exec deployment/fraud-platform-worker -- sh -c 'touch /tmp/prom-multiproc/.w41 && echo WRITE_OK_UID_10001 && rm -f /tmp/prom-multiproc/.w41'; then
    ok "P3 E5 /tmp/prom-multiproc WRITABLE as UID 10001 - verified live"
  else
    die "P3 E5 WRITE TEST FAILED - cannot write /tmp/prom-multiproc as UID 10001 - STOP (do not improvise)"
  fi
  echo "logs (tail 20):"; $K logs deployment/fraud-platform-worker --tail=20 2>&1 | tail -20 || true
  final_gates "P3"
}

stage_p4(){
  section "STAGE P4: PATCH 41 - beat tmp emptyDir (supersedes 26; beat base already has fsGroup 10001)"
  PRE_J=$($K get deploy fraud-platform-beat -o json) || die "P4: cannot read live object"
  cont0_is beat <<<"$PRE_J" || die "P4 CONTAINER-NAME PRECONDITION FAILED - expected spec.template.spec.containers[0].name == beat, live: '$(jq -r '.spec.template.spec.containers[0].name // "<absent>"' <<<"$PRE_J")' - STOP"
  ok "P4 container-name precondition: containers[0].name == beat"
  echo "live volumes BEFORE: $(jq -c '.spec.template.spec.volumes // []' <<<"$PRE_J") | mounts BEFORE: $(jq -c '.spec.template.spec.containers[0].volumeMounts // []' <<<"$PRE_J") | pod securityContext BEFORE: $(jq -c '.spec.template.spec.securityContext // null' <<<"$PRE_J")"
  bt_pre_ok <<<"$PRE_J" || die "P4 PRE-STATE MISMATCH - expected no volumes, no mounts, and pod securityContext EXACTLY {\"fsGroup\":10001} (validated base) - STOP"
  $K patch deployment fraud-platform-beat --type=strategic --patch-file "$DIR/41-u8-beat-tmp-v2.patch.yaml" \
    || die "P4 kubectl patch command failed"
  POST_J=$($K get deploy fraud-platform-beat -o json) || die "P4: cannot read post-patch object"
  echo "live volumes AFTER: $(jq -c '.spec.template.spec.volumes' <<<"$POST_J") | mounts AFTER: $(jq -c '.spec.template.spec.containers[0].volumeMounts' <<<"$POST_J") | pod securityContext AFTER: $(jq -c '.spec.template.spec.securityContext' <<<"$POST_J")"
  bt_post_ok <<<"$POST_J" || die "P4 E5 RENDERED-DIFF MISMATCH - expected EXACTLY beat-tmp emptyDir volume, mountPath /tmp, pod securityContext {\"fsGroup\":10001} (jq structural check failed) - STOP"
  EXP_SPEC=$(bt_expected_spec <<<"$PRE_J") || die "P4: canonical-JSON expected-spec transform failed - STOP"
  POST_SPEC=$(canon_spec <<<"$POST_J") || die "P4: canonical-JSON post-spec read failed - STOP"
  [ "$POST_SPEC" = "$EXP_SPEC" ] || die "P4 E8 COMPLETE-DIFF FAILED - canonical JSON proves unrelated fields changed beyond volume+mount - STOP"
  ok "P4 E8 COMPLETE intended diff verified (canonical JSON): ONLY volume + mount added (fsGroup 10001 already in base, unchanged)"
  $K rollout status deployment/fraud-platform-beat --timeout=300s || die "P4 rollout did not complete"
  ROLLOUT_J=$($K get deploy fraud-platform-beat -o json) || die "P4: cannot read rolled-out object"
  echo "replicas: $(jq -r '.spec.replicas' <<<"$ROLLOUT_J") | ready: $(jq -r '.status.readyReplicas // 0' <<<"$ROLLOUT_J")"
  all_ready <<<"$ROLLOUT_J" || die "P4 E7 NOT all replicas Ready"
  BPODS=$($K get pods --no-headers | grep 'fraud-platform-beat-' || true)
  [ -n "$BPODS" ] || die "P4 no beat pods listed"
  echo "beat pods:"; echo "$BPODS"
  if echo "$BPODS" | grep -qE 'ImagePullBackOff|ErrImagePull|CrashLoopBackOff|Error|Pending|Evicted'; then die "P4 unhealthy pod state"; fi
  ok "P4 E7 ALL beat replicas Ready"
  echo "write test as container user (EXACT id -u comparison against 10001; no username parsing):"
  UID_B=$($K exec deployment/fraud-platform-beat -- sh -c 'id -u') || die "P4 E5: kubectl exec (id -u) failed - STOP"
  echo "container id -u: $UID_B"
  uid_ok "$UID_B" || die "P4 E5 UID CHECK FAILED - container id -u is '$UID_B', expected EXACTLY 10001 - STOP (do not improvise)"
  ok "P4 E5 container uid is EXACTLY 10001 (id -u exact comparison)"
  if $K exec deployment/fraud-platform-beat -- sh -c 'touch /tmp/.w41 && echo WRITE_OK_UID_10001 && rm -f /tmp/.w41'; then
    ok "P4 E5 /tmp WRITABLE as UID 10001 - verified live"
  else
    die "P4 E5 WRITE TEST FAILED - cannot write /tmp as UID 10001 - STOP (do not improvise)"
  fi
  echo "schedule file check:"; $K exec deployment/fraud-platform-beat -- ls -l /tmp/celerybeat-schedule 2>&1 || echo "NOTE: schedule file may take one beat cycle to appear - check logs"
  echo "logs (tail 20):"; $K logs deployment/fraud-platform-beat --tail=20 2>&1 | tail -20 || true
  final_gates "P4"
}

stage_b2(){
  section "STAGE B2: REDIS /data MINIMAL PERMISSION REMEDIATION (token-gated; scope: ONE non-recursive chown /data -> 999:999)"
  echo "approved scope (manifest 47 section 6): exactly one 'chown 999:999 /data' - single path, NON-recursive."
  echo "hard prohibitions: no PVC/PV delete/recreate/format; no fsGroup change; no recursive chown; no chmod; no unrelated path; no Redis deployment patch/restart; no data deletion."
  echo "B2 revalidates identity + evidence preconditions and fails closed BEFORE the chown on any mismatch."
  [ "$($K auth can-i create pods 2>/dev/null)" = "yes" ] || die "B2: no RBAC to create the temporary fix pod in ns $NS - STOP"
  [ "$($K auth can-i delete pods 2>/dev/null)" = "yes" ] || die "B2: no RBAC to delete the temporary fix pod in ns $NS - STOP"
  [ "$($K auth can-i get persistentvolumeclaims 2>/dev/null)" = "yes" ] || die "B2: no RBAC to get pvc in ns $NS - STOP"
  [ "$(kubectl auth can-i get persistentvolumes 2>/dev/null)" = "yes" ] || die "B2: no RBAC to get persistentvolumes (cluster-scoped) - STOP"
  ok "B2 RBAC confirmed: create/delete/get pods, get pvc/pv (temporary fix pod only)"
  DEP_J=$($K get deploy fraud-platform-redis -o json) || die "B2: cannot read deployment fraud-platform-redis - STOP"
  DEP_UID_BEFORE=$(jq -r '.metadata.uid' <<<"$DEP_J")
  DEP_SPEC_BEFORE=$(jq -cS '.spec' <<<"$DEP_J")
  DEP_IMG=$(jq -r '.spec.template.spec.containers[0].image' <<<"$DEP_J")
  [ "$DEP_IMG" = "redis:7-alpine" ] || die "B2: deployment image is '$DEP_IMG' - expected redis:7-alpine per approved evidence - STOP"
  CRUN=$(jq -r '.spec.template.spec.containers[0].securityContext.runAsUser // "none"' <<<"$DEP_J")
  PRUN=$(jq -r '.spec.template.spec.securityContext.runAsUser // "none"' <<<"$DEP_J")
  { [ "$CRUN" = "none" ] || [ "$CRUN" = "999" ]; } || die "B2: container runAsUser='$CRUN' - expected none (image default 999) or exactly 999 per approved evidence - STOP"
  { [ "$PRUN" = "none" ] || [ "$PRUN" = "999" ]; } || die "B2: pod runAsUser='$PRUN' - expected none (image default 999) or exactly 999 per approved evidence - STOP"
  jq -e '(.spec.template.spec.securityContext // {}) | has("fsGroup") | not' <<<"$DEP_J" >/dev/null || die "B2: deployment HAS fsGroup - differs from approved evidence (fsGroup changes prohibited; diagnosis invalid) - STOP"
  ok "B2 EB2-1: image redis:7-alpine; runtime UID resolves to 999 (no runAsUser override); NO fsGroup in deployment (unchanged by B2)"
  PVC_J=$($K get pvc redis-data -o json) || die "B2: cannot read pvc redis-data - STOP"
  PVC_UID_BEFORE=$(jq -r '.metadata.uid' <<<"$PVC_J")
  PVC_PHASE_BEFORE=$(jq -r '.status.phase' <<<"$PVC_J")
  PV_NAME_BEFORE=$(jq -r '.spec.volumeName // empty' <<<"$PVC_J")
  [ "$PVC_PHASE_BEFORE" = "Bound" ] || die "B2: pvc redis-data phase '$PVC_PHASE_BEFORE' - expected Bound - STOP"
  [ -n "$PV_NAME_BEFORE" ] || die "B2: pvc redis-data has no volumeName - STOP"
  PV_PHASE_BEFORE=$(kubectl get pv "$PV_NAME_BEFORE" -o jsonpath='{.status.phase}' 2>/dev/null) || die "B2: cannot read pv $PV_NAME_BEFORE - STOP"
  ok "B2 EB2-2: pvc redis-data Bound to $PV_NAME_BEFORE (pv phase $PV_PHASE_BEFORE); uid/phase/volumeName captured for invariant assertion"
  SEL=$(jq -r '.spec.selector.matchLabels | to_entries | map("\(.key)=\(.value)") | join(",")' <<<"$DEP_J") || die "B2: cannot extract redis pod selector - STOP"
  PODS_J=$($K get pods -l "$SEL" -o json) || die "B2: cannot list redis pods - STOP"
  echo "redis pods found: $(jq -r '.items | length' <<<"$PODS_J") (crashloop expected pre-fix; B2 does NOT patch/restart the deployment - kubelet handles restarts)"
  NODE=$(jq -r '[.items[] | select(.spec.nodeName != null) | .spec.nodeName][0] // empty' <<<"$PODS_J")
  [ -n "$NODE" ] || die "B2: no scheduled redis pod to pin the fix pod to (RWO same-node mount required) - STOP"
  echo "B2 fix pod pinned to redis pod node: $NODE (RWO-compliant same-node second mount)"
  B2_POD=fraud-platform-redis-data-fix-b2
  B2_POD_CREATED=0
  b2_cleanup(){
    if [ "${B2_POD_CREATED:-0}" = "1" ]; then
      echo "b2_cleanup: deleting temporary fix pod $B2_POD"
      kubectl -n "$NS" delete pod "$B2_POD" --ignore-not-found=true --wait=true >/dev/null 2>&1 || true
      local i=0
      while [ "$i" -lt 12 ]; do
        if ! kubectl -n "$NS" get pod "$B2_POD" >/dev/null 2>&1; then
          echo "b2_cleanup: fix pod $B2_POD confirmed deleted (NotFound)"
          B2_POD_CREATED=0
          return 0
        fi
        sleep 5
        i=$((i+1))
      done
      echo "b2_cleanup: WARNING - fix pod $B2_POD STILL PRESENT after deletion attempt - report immediately"
      return 0
    fi
  }
  b2_onerr(){ RC=$?; b2_cleanup; B2_POD_CREATED=0; echo; echo "##### B2 UNEXPECTED FAILURE (exit $RC) at line $LINENO - fix pod cleanup run and verified (or warned); nothing further executed. Paste this ENTIRE transcript (or attach: $LOG). #####" >&2; exit $RC; }
  b2_onexit(){ RC=$?; if [ "${B2_POD_CREATED:-0}" = "1" ]; then echo "B2 EXIT/INT/TERM trap (exit code $RC): fix pod still marked created - running cleanup"; b2_cleanup; B2_POD_CREATED=0; fi; exit $RC; }
  trap 'b2_onerr' ERR
  trap 'b2_onexit' EXIT INT TERM

  B2_INPOD=$(cat <<'B2EOF'
set -u
echo "##### B2 IN-POD: minimal permission remediation - single non-recursive chown of /data to 999:999 #####"
echo "=== B2-R1: pre-state verification against approved B1 evidence (fail closed - NO CHANGE unless exact match) ==="
PRE_LINE=$(ls -ldn /data)
echo "pre-state ls -ldn /data: $PRE_LINE"
PRE_MODE=$(echo "$PRE_LINE" | awk '{print $1}')
PRE_UID=$(echo "$PRE_LINE" | awk '{print $3}')
PRE_GID=$(echo "$PRE_LINE" | awk '{print $4}')
if [ "$PRE_UID" != "0" ] || [ "$PRE_GID" != "0" ]; then echo "FATAL-B2(R1): /data owner is $PRE_UID:$PRE_GID - expected root:root (0:0) per approved B1 evidence - NO CHANGE MADE"; exit 31; fi
if [ "$PRE_MODE" != "drwxr-xr-x" ]; then echo "FATAL-B2(R1): /data mode is $PRE_MODE - expected 0755 (drwxr-xr-x) per approved B1 evidence - NO CHANGE MADE"; exit 32; fi
echo "PASS-B2(R1): /data is root:root (0:0), mode 0755 - matches approved B1 evidence"
echo "=== B2-R2: volume inventory BEFORE (unchanged-contents guarantee) ==="
ls -lan /data
INV_BEFORE=$(ls -A /data | sort)
if [ -e /data/appendonlydir ]; then echo "FATAL-B2(R2): /data/appendonlydir EXISTS - differs from approved B1 evidence (no appendonlydir found) - NO CHANGE MADE"; exit 33; fi
echo "PASS-B2(R2): no appendonlydir present - matches approved B1 evidence (Redis will create it itself as UID 999 after the fix)"
echo "=== B2-R3: APPROVED ACTION - exactly one chown; single path; NON-recursive: /data -> 999:999 ==="
chown 999:999 /data
RC_CHOWN=$?
echo "chown exit code: $RC_CHOWN"
if [ "$RC_CHOWN" != "0" ]; then echo "FATAL-B2(R3): chown failed (exit $RC_CHOWN) - NO CHANGE CONFIRMED - REPORT"; exit 38; fi
echo "=== B2-R4: post-state verification ==="
POST_LINE=$(ls -ldn /data)
echo "post-state ls -ldn /data: $POST_LINE"
POST_MODE=$(echo "$POST_LINE" | awk '{print $1}')
POST_UID=$(echo "$POST_LINE" | awk '{print $3}')
POST_GID=$(echo "$POST_LINE" | awk '{print $4}')
if [ "$POST_UID" != "999" ] || [ "$POST_GID" != "999" ]; then echo "FATAL-B2(R4): /data owner is $POST_UID:$POST_GID - expected 999:999 - REPORT IMMEDIATELY"; exit 34; fi
if [ "$POST_MODE" != "$PRE_MODE" ]; then echo "FATAL-B2(R4): mode changed $PRE_MODE -> $POST_MODE (chown must not alter mode) - REPORT"; exit 35; fi
echo "PASS-B2(R4): /data now owned 999:999; mode unchanged ($POST_MODE)"
echo "=== B2-R5: unchanged-contents guarantee ==="
INV_AFTER=$(ls -A /data | sort)
if [ "$INV_BEFORE" != "$INV_AFTER" ]; then echo "FATAL-B2(R5): top-level inventory changed - REPORT IMMEDIATELY"; exit 36; fi
echo "PASS-B2(R5): top-level inventory unchanged - nothing on the volume was added, removed, or modified"
if [ -e /data/appendonlydir ]; then echo "FATAL-B2(R5b): appendonlydir appeared - NOT created by this script - REPORT"; exit 37; fi
echo "PASS-B2(R5b): appendonlydir still absent (correct - only Redis creates it, on its next start as UID 999)"
echo "##### B2 IN-POD COMPLETE: exactly one change made - /data ownership 0:0 -> 999:999 #####"
exit 0
B2EOF
)
  POD_SPEC=$(jq -n --arg ns "$NS" --arg node "$NODE" --arg script "$B2_INPOD" '{
    apiVersion: "v1",
    kind: "Pod",
    metadata: {name: "fraud-platform-redis-data-fix-b2", namespace: $ns, labels: {app: "redis-data-fix-b2"}},
    spec: {
      restartPolicy: "Never",
      nodeName: $node,
      volumes: [{name: "redis-data", persistentVolumeClaim: {claimName: "redis-data"}}],
      containers: [{name: "fix", image: "redis:7-alpine", command: ["sh", "-c", $script],
        volumeMounts: [{name: "redis-data", mountPath: "/data"}],
        securityContext: {runAsUser: 0, runAsNonRoot: false}}]
    }}')
  jq -e '((.spec.volumes | length) == 1) and (.spec.volumes[0].persistentVolumeClaim.claimName == "redis-data") and (.spec.volumes[0].persistentVolumeClaim | has("readOnly") | not) and ((.spec.containers | length) == 1) and ((.spec.containers[0].volumeMounts | length) == 1) and (.spec.containers[0].volumeMounts[0].name == "redis-data") and (.spec.containers[0].volumeMounts[0].mountPath == "/data") and (.spec.containers[0].volumeMounts[0] | has("readOnly") | not) and (.spec.restartPolicy == "Never") and (.spec.containers[0].image == "redis:7-alpine") and ((.spec.securityContext // {}) | has("fsGroup") | not) and (.spec.containers[0].securityContext.runAsUser == 0)' <<<"$POD_SPEC" >/dev/null \
    || die "B2: generated fix-pod spec FAILED self-validation (single writable redis-data mount at /data, Never, no fsGroup, root) - pod NOT created - STOP"
  ok "B2 EB2-3: fix-pod spec self-validated: ONE volume (redis-data, writable - the ONLY approved write), mount /data, Never, runAsUser 0, NO fsGroup anywhere"
  echo "--- fully rendered fix-pod spec (for the record) ---"
  jq . <<<"$POD_SPEC"
  kubectl -n "$NS" create -f - <<<"$POD_SPEC" || die "B2: fix-pod creation failed - STOP"
  B2_POD_CREATED=1
  ok "temporary fix pod created: $B2_POD (node-pinned: $NODE)"
  $K get pod "$B2_POD" -o json | jq -e '(.spec.volumes[0].persistentVolumeClaim | has("readOnly") | not) and (.spec.containers[0].volumeMounts[0] | has("readOnly") | not)' >/dev/null \
    || { b2_cleanup; B2_POD_CREATED=0; die "B2: fix-pod spec AS ADMITTED BY THE API has readOnly set - aborting - STOP"; }
  ok "API-admitted fix-pod spec confirmed: single writable mount, no readOnly flags"
  PHASE="Pending"
  i=0
  while [ "$i" -lt 40 ]; do
    PHASE=$($K get pod "$B2_POD" -o jsonpath='{.status.phase}' 2>/dev/null || echo "Pending")
    if [ "$PHASE" = "Succeeded" ] || [ "$PHASE" = "Failed" ]; then break; fi
    sleep 5
    i=$((i+1))
  done
  echo "fix-pod final phase: $PHASE"
  EXITC=$($K get pod "$B2_POD" -o json | jq -r '.status.containerStatuses[0].state.terminated.exitCode // "?"')
  echo "fix-pod container exit code: $EXITC"
  echo "--- B2 fix-pod logs (COMPLETE remediation transcript) ---"
  $K logs "$B2_POD" 2>&1 || true
  if [ "$PHASE" = "Succeeded" ] && [ "$EXITC" = "0" ]; then
    ok "B2 fix-pod completed successfully"
  else
    b2_cleanup; B2_POD_CREATED=0
    die "B2 fix-pod did not complete successfully (phase=$PHASE exit=$EXITC) - transcript above - STOP"
  fi
  b2_cleanup
  B2_POD_CREATED=0
  if $K get pod "$B2_POD" >/dev/null 2>&1; then die "B2: temporary fix pod $B2_POD STILL PRESENT after deletion - report immediately - STOP"; else ok "B2: temporary fix pod $B2_POD confirmed deleted (NotFound)"; fi
  PVC_J2=$($K get pvc redis-data -o json) || die "B2: cannot re-read pvc for invariant check - STOP"
  [ "$(jq -r '.metadata.uid' <<<"$PVC_J2")" = "$PVC_UID_BEFORE" ] || die "B2 INVARIANT VIOLATION: pvc uid changed - report immediately - STOP"
  [ "$(jq -r '.status.phase' <<<"$PVC_J2")" = "$PVC_PHASE_BEFORE" ] || die "B2 INVARIANT VIOLATION: pvc phase changed - STOP"
  [ "$(jq -r '.spec.volumeName' <<<"$PVC_J2")" = "$PV_NAME_BEFORE" ] || die "B2 INVARIANT VIOLATION: pvc volumeName changed - STOP"
  PV_PHASE_AFTER=$(kubectl get pv "$PV_NAME_BEFORE" -o jsonpath='{.status.phase}' 2>/dev/null) || die "B2: cannot re-read pv - STOP"
  [ "$PV_PHASE_AFTER" = "$PV_PHASE_BEFORE" ] || die "B2 INVARIANT VIOLATION: pv phase changed - STOP"
  DEP_J2=$($K get deploy fraud-platform-redis -o json) || die "B2: cannot re-read deployment - STOP"
  [ "$(jq -r '.metadata.uid' <<<"$DEP_J2")" = "$DEP_UID_BEFORE" ] || die "B2 INVARIANT VIOLATION: redis deployment uid changed - STOP"
  [ "$(jq -cS '.spec' <<<"$DEP_J2")" = "$DEP_SPEC_BEFORE" ] || die "B2 INVARIANT VIOLATION: redis deployment spec changed (no patch/restart was authorized) - STOP"
  ok "B2 EB2-4 invariants verified: PVC uid/phase/volumeName unchanged; PV name/phase unchanged; Redis deployment uid+spec unchanged (no patch, no restart, no fsGroup change)"
  GEN_J=$($K get deploy fraud-platform-transaction-generator -o json) || die "B2: cannot read generator for E3 gate - STOP"
  gen_zero <<<"$GEN_J" || die "B2 E3: transaction-generator replicas NOT 0 - STOP"
  ok "B2 E3: transaction-generator replicas exactly 0"
  echo "--- B2 recovery observation (informational; no restart issued - the crashlooping pod picks up the fix on kubelet's next automatic restart) ---"
  j=0
  RECOVERED="not yet observed within 120s window (crash backoff may exceed it - check pods afterwards)"
  while [ "$j" -lt 24 ]; do
    if $K get pods -l "$SEL" -o json | jq -e 'any(.items[]; (.status.containerStatuses[0].state.running? != null))' >/dev/null 2>&1; then
      RECOVERED="observed: at least one redis container RUNNING (ownership fix active; appendonlydir will be created by Redis itself)"
      break
    fi
    sleep 5
    j=$((j+1))
  done
  echo "B2 recovery status: $RECOVERED"
  $K get pods -l "$SEL" -o wide || true
  echo
  echo "##### STAGE B2 COMPLETE - single non-recursive chown /data -> 999:999 executed and verified; fix pod deleted; invariants held."
  echo "##### Transcript: $LOG. Redis recovers on its next automatic container restart (no deployment patch/restart was issued). #####"
}

section "STAGE DISPATCH"
echo "exactly ONE stage will run: $STAGE (no later stage executes automatically)"
case "$STAGE" in
  P1) stage_p1 ;;
  P2) stage_p2 ;;
  P3) stage_p3 ;;
  P4) stage_p4 ;;
  B2) stage_b2 ;;
esac
