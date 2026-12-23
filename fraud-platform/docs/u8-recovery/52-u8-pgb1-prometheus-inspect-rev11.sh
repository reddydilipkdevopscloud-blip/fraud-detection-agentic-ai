# pg-b1-prometheus-inspect (rev11 FINAL)
# Read-only B1 inspection of existing PVC prometheus-data via exactly ONE temporary
# diagnostic pod, then ownership-safe, SERVER-ENFORCED cleanup on every exit path.
#   - CREATE-only; unique per-run label pgb1-run-id; cleanup flag set BEFORE create
#   - identity (run-ID label + live metadata UID) read from the SAME live pod object
#   - deletion = HTTP DELETE carrying DeleteOptions{preconditions:{uid:<UID>}} via
#     kubectl proxy -> enforced BY THE API SERVER (409 Conflict on UID mismatch);
#     no delete-by-name exists anywhere in this script
#   - preflight BEFORE creation, two separate stages: (a) transport/API reachability
#     and (b) delete AUTHORIZATION (SelfSubjectAccessReview, must be "yes")
#   - cleanup verification is MANDATORY: exit 0 only with exact
#     'Error from server (NotFound)' verified; COMPLETE unreachable otherwise
#   - F1: PVC volume source readOnly:true (belt-and-braces WITH the volumeMount RO)
#   - F2: API-ADMITTED spec verified post-create (PVC-source RO, mount RO + path,
#     claimName, readOnlyRootFilesystem, caps drop ALL, no SA token, node pin)
#     BEFORE any inspection; any failure => inspection classified FAILED and the
#     script proceeds ONLY through the ownership-safe cleanup (EXIT trap)
#   - F4: selector-based consumer discovery derived from the Deployment selector;
#     EXACTLY ONE consumer pod required (zero or multiple => STOP pre-creation)
#   - F3: DELETE 200 response metadata.uid cross-checked vs the precondition UID
#     (evidence-only; never replaces the API-server-enforced precondition)
#   - rev8 controls preserved: explicit errexit-safe captures for every expected-
#     nonzero command (host AND in-pod); rc printed with every classification
#   - rev10: FULL CANONICAL INVARIANTS via jq -S: pre/post snapshots of the PVC
#     (uid + full .spec + status/binding), the bound PV (name + uid + full .spec +
#     status), the Prometheus Deployment and Beat (uid + full canonical .spec);
#     exact string comparison - never selected fields only
#   - rev10: PROTECTED WORKLOADS asserted pre AND post: Redis Deployment 1/1,
#     Worker Deployment 2/2, Kafka StatefulSet fraud-platform-kafka 3/3, generator
#     replicas 0 (E3 + workload gates); Beat captured and compared, never touched
#   - rev10: mount read-only verification BEFORE inspection (/proc/mounts ro flag)
#     + a negative write test on /prometheus that MUST fail specifically
#     'Read-only file system' (EROFS); the probe targets the volume itself, never
#     /tmp or the container root, so no false positive is possible
#   - rev11: review corrections: (1) unique per-run probe path
#     /prometheus/.pgb1-ro-probe-<RUN_ID>; (2) probe pre-existence check - a
#     pre-existing object at the probe path aborts (exit 24) and is NEVER
#     touched or removed; (3) PROBE_MINE tracks whether THIS run created the
#     probe - removal happens ONLY for a probe this run created, and removal
#     is verified (plus a final end-of-run absence check); (4) hidden-entry
#     probes cover two-or-more-dot names (..?*) in addition to single-dot
#     names; (5) the top-level listing uses ls -lnd (entries only - directory
#     contents are NOT recursively listed; wal/ and chunks_head/ keep their
#     own required listings); (6) the final result explicitly distinguishes
#     COMPLETED (all required observations available, in-pod exit 0) /
#     COMPLETED WITH GAPS (UNKNOWN or INACCESSIBLE observations, in-pod exit
#     4, host banner, transcript adjudication) / FAILED (any other outcome)
# NO ownership change, NO chown/chmod, NO recursive op, NO fsGroup, NO deployment
# change, NO app restart, NO B2. The ONLY write attempts anywhere are the mandatory
# negative write test on /prometheus (which must fail EROFS) and, ONLY in its abort
# path, removal of that same just-created probe file (46 precedent). Manifest 47
# withdrawal of 32/33/34 honored.
set -Eeuo pipefail
NS=fraud-platform
PROFILE=fraud-platform-new
REGION=ap-southeast-2
ACCOUNT_MUST=962988651480
ACCOUNT_NEVER=523109313332
CLUSTER=fraud-platform-sydney
DEPLOY=fraud-platform-prometheus
PVC=prometheus-data
POD=pg-b1-prometheus-inspect
RUN_ID="pgb1-$(date +%Y%m%d%H%M%S)-$$-$RANDOM"
LOG="$PWD/pg-b1-prometheus-transcript-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$LOG") 2>&1
B1_POD_CREATED=0
B1_PROXY_PID=0
B1_PROXY_PORT=""
B1_PROXY_OUT=""

# b1_get_pod_state: EXISTS / NOTFOUND (exact 'Error from server (NotFound)' only) / APIERROR
b1_get_pod_state(){
  local GETERR
  if GETERR=$(kubectl -n "$NS" get pod "$POD" 2>&1 >/dev/null); then
    echo "EXISTS"
  elif printf '%s' "$GETERR" | grep -q 'Error from server (NotFound)'; then
    echo "NOTFOUND"
  else
    echo "APIERROR: $GETERR"
  fi
}

# Ownership-safe manual recovery - NEVER delete by pod name alone.
b1_manual_help(){
  echo "--- OWNERSHIP-SAFE MANUAL RECOVERY (never delete by name alone) ---"
  echo "1) Identify: kubectl -n $NS get pod $POD -o jsonpath='run-id={.metadata.labels.pgb1-run-id} uid={.metadata.uid}'"
  echo "2) If run-id is NOT '$RUN_ID', the pod is NOT this run's - do NOT delete it; investigate its owner."
  echo "3) If run-id matches, delete ONLY with the API-server-enforced UID precondition:"
  echo "   start: kubectl proxy --port=8001"
  echo "   then:  curl -X DELETE -H 'Content-Type: application/json' -d '{\"apiVersion\":\"v1\",\"kind\":\"DeleteOptions\",\"preconditions\":{\"uid\":\"<uid from step 1>\"}}' http://127.0.0.1:8001/api/v1/namespaces/$NS/pods/$POD"
  echo "4) Verify: kubectl -n $NS get pod $POD  (expect 'Error from server (NotFound)')"
}

# Local authenticated transport for the preconditioned DELETE (started/stopped bounded).
b1_proxy_start(){
  local i
  B1_PROXY_OUT=$(mktemp) || return 1
  kubectl proxy --port=0 >"$B1_PROXY_OUT" 2>&1 &
  B1_PROXY_PID=$!
  for i in $(seq 1 20); do
    B1_PROXY_PORT=$(grep -oE '127\.0\.0\.1:[0-9]+' "$B1_PROXY_OUT" 2>/dev/null | grep -oE '[0-9]+$') || true
    if [ -n "$B1_PROXY_PORT" ]; then return 0; fi
    kill -0 "$B1_PROXY_PID" 2>/dev/null || break
    sleep 0.5
  done
  echo "WARNING: kubectl proxy failed to start"
  kill "$B1_PROXY_PID" 2>/dev/null || true
  wait "$B1_PROXY_PID" 2>/dev/null || true
  B1_PROXY_PID=0
  rm -f "$B1_PROXY_OUT" 2>/dev/null || true
  B1_PROXY_OUT=""
  return 1
}
b1_proxy_stop(){
  if [ -n "$B1_PROXY_PID" ] && [ "$B1_PROXY_PID" != "0" ]; then
    kill "$B1_PROXY_PID" 2>/dev/null || true
    wait "$B1_PROXY_PID" 2>/dev/null || true
    B1_PROXY_PID=0
  fi
  if [ -n "$B1_PROXY_OUT" ]; then rm -f "$B1_PROXY_OUT" 2>/dev/null || true; fi
  B1_PROXY_OUT=""
}

# b1_delete_pod: OWNERSHIP-SAFE, SERVER-ENFORCED UID-PRECONDITION cleanup.
# Returns 0 ONLY on verified exact NotFound. Never deletes without: exact run-ID
# label match + live UID (same object read) + DeleteOptions.preconditions.uid DELETE.
b1_delete_pod(){
  local i STATE IDENT POD_UID MARKER VERIFIED=0 D_BODY D_CODE
  # 1) Determine state; retry API errors briefly; never act blind.
  STATE=$(b1_get_pod_state)
  for i in $(seq 1 4); do
    case "$STATE" in
      EXISTS|NOTFOUND) break ;;
      *)  echo "NOTE: state check blocked by API-level error (retry $i): $STATE"; sleep 5; STATE=$(b1_get_pod_state) ;;
    esac
  done
  case "$STATE" in
    NOTFOUND) echo "PASS: $POD not present (genuine NotFound) - nothing to delete"; B1_POD_CREATED=0; return 0 ;;
    EXISTS)   : ;;
    *)        echo "WARNING: cannot determine $POD state (API error) - NOT deleting anything - MANUAL VERIFICATION REQUIRED (ownership-safe procedure at transcript end; run marker: $RUN_ID)"; return 1 ;;
  esac
  # 2) Read run-ID label AND metadata UID from the SAME live pod object (guarded).
  if ! IDENT=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='uid={.metadata.uid}|marker={.metadata.labels.pgb1-run-id}'); then
    STATE=$(b1_get_pod_state)
    if [ "$STATE" = "NOTFOUND" ]; then
      echo "PASS: $POD gone before identity read (genuine NotFound on recheck)"; B1_POD_CREATED=0; return 0
    fi
    echo "WARNING: identity read failed and pod state is '$STATE' - NOT deleting - MANUAL VERIFICATION REQUIRED (ownership-safe procedure at transcript end)"; return 1
  fi
  POD_UID="${IDENT%%|*}"; POD_UID="${POD_UID#uid=}"
  MARKER="${IDENT##*|}"; MARKER="${MARKER#marker=}"
  if [ "$MARKER" != "$RUN_ID" ]; then
    STATE=$(b1_get_pod_state)                      # re-check: may have vanished between reads
    if [ "$STATE" = "NOTFOUND" ]; then
      echo "PASS: $POD gone before ownership decision (genuine NotFound on recheck)"; B1_POD_CREATED=0; return 0
    fi
    echo "WARNING: $POD EXISTS but does NOT carry this run's marker (label='${MARKER:-<none>}' vs run='$RUN_ID') - FOREIGN POD - NOT DELETED - MANUAL VERIFICATION REQUIRED"; return 1
  fi
  if [ -z "$POD_UID" ]; then
    echo "WARNING: live UID unavailable for $POD - NOT deleting (precondition cannot be set) - MANUAL VERIFICATION REQUIRED"; return 1
  fi
  echo "PASS: ownership proven - run marker '$RUN_ID' + live UID '$POD_UID' (same object read)"
  # 3) SERVER-ENFORCED UID-preconditioned DELETE: DeleteOptions body via kubectl proxy.
  if ! b1_proxy_start; then
    echo "WARNING: could not start kubectl proxy for preconditioned delete - NOT deleting - MANUAL VERIFICATION REQUIRED (ownership-safe procedure at transcript end)"
    return 1
  fi
  D_BODY=$(mktemp) || D_BODY=""
  D_CODE=$(curl -s -o "${D_BODY:-/dev/null}" -w '%{http_code}' --max-time 95 -X DELETE \
    -H 'Content-Type: application/json' \
    -d "{\"apiVersion\":\"v1\",\"kind\":\"DeleteOptions\",\"preconditions\":{\"uid\":\"$POD_UID\"}}" \
    "http://127.0.0.1:$B1_PROXY_PORT/api/v1/namespaces/$NS/pods/$POD") || D_CODE=000
  b1_proxy_stop
  echo "UID-preconditioned DELETE (preconditions.uid=$POD_UID) HTTP status: $D_CODE"
  if [ "$D_CODE" != "200" ] && [ -n "$D_BODY" ]; then
    echo "--- API response body (adjudication evidence) ---"
    head -c 2000 "$D_BODY" 2>/dev/null || true
    echo
  fi
  if [ "$D_CODE" != "200" ] && [ -z "$D_BODY" ]; then
    echo "(response body not captured: local temp file unavailable - status code above remains authoritative)"
  fi
  case "$D_CODE" in
    200) if [ -n "$D_BODY" ] && [ -s "$D_BODY" ]; then
           D_UID=$(grep -oE '"uid" *: *"[0-9a-fA-F-]{36}"' "$D_BODY" 2>/dev/null | head -1 | grep -oE '[0-9a-fA-F-]{36}') || true
           if [ -n "$D_UID" ]; then
             if [ "$D_UID" = "$POD_UID" ]; then
               echo "PASS: 200 response object uid matches precondition UID ($D_UID) - deletion-identity cross-check (F3)"
             else
               echo "WARNING: 200 response object uid '$D_UID' != precondition uid '$POD_UID' - treating as CLEANUP FAILURE - MANUAL VERIFICATION REQUIRED"
               rm -f "$D_BODY" 2>/dev/null || true
               return 1
             fi
           else
             echo "NOTE: 200 response body captured but uid not extractable - F3 cross-check skipped (precondition enforcement unaffected); proceeding to NotFound verification"
           fi
         else
           echo "NOTE: 200 response body not captured - F3 cross-check unavailable (precondition enforcement unaffected); proceeding to NotFound verification"
         fi
         echo "PASS: API server accepted the delete with UID precondition matched server-side" ;;
    404) echo "NOTE: API returned 404 (already gone) - proceeding to kubectl-based NotFound verification" ;;
    409) echo "WARNING: 409 Conflict - UID precondition REJECTED by the API server (name now held by a DIFFERENT pod) - NOT retrying, NOT deleting - MANUAL VERIFICATION REQUIRED"
         if [ -n "$D_BODY" ]; then rm -f "$D_BODY" 2>/dev/null || true; fi
         return 1 ;;
    *)   echo "WARNING: DELETE transport/API error (HTTP $D_CODE) - NOT treating as success - verifying actual state" ;;
  esac
  if [ -n "$D_BODY" ]; then rm -f "$D_BODY" 2>/dev/null || true; fi
  # 4) Verify deletion - exact NotFound only; API errors never count as success.
  for i in $(seq 1 6); do
    STATE=$(b1_get_pod_state)
    case "$STATE" in
      EXISTS)    sleep 5 ;;
      NOTFOUND)  VERIFIED=1; break ;;
      APIERROR*) echo "NOTE: verification attempt $i blocked by API-level error (NOT counted as NotFound): $STATE"; sleep 5 ;;
    esac
  done
  if [ "$VERIFIED" = "1" ]; then
    echo "PASS: pod $POD deleted - genuine NotFound verified"; B1_POD_CREATED=0; return 0
  fi
  echo "WARNING: pod $POD NOT verified deleted - MANUAL VERIFICATION REQUIRED (ownership-safe procedure at transcript end; run marker: $RUN_ID)"
  return 1
}
on_exit(){
  RC=$?
  CLEANUP_RC=0
  b1_proxy_stop
  if [ "$B1_POD_CREATED" = "1" ]; then b1_delete_pod || CLEANUP_RC=1; fi
  if [ "$B1_POD_CREATED" = "1" ] || [ "$CLEANUP_RC" = "1" ]; then
    echo "##### CLEANUP FAILURE - NOT VERIFIED - MANUAL VERIFICATION REQUIRED #####"
    b1_manual_help
    if [ "$RC" = "0" ]; then RC=1; fi
  fi
  echo
  if [ "$RC" = "0" ]; then
    echo "##### PG-B1 session ended cleanly (exit 0). #####"
  else
    echo "##### STOP (exit $RC) - nothing further executed. Paste this ENTIRE transcript (or attach: $LOG). #####"
  fi
  sleep 1    # let tee drain the transcript's final lines
  exit "$RC"
}
trap on_exit EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
die(){ echo; echo "##### STOP: $* #####"; echo "No further steps executed. Paste this transcript ($LOG)."; exit 1; }
ok(){ echo "PASS: $*"; }
section(){ echo; echo "========== $* =========="; }
echo "Run identity: RUN_ID=$RUN_ID (pod label pgb1-run-id; transcript: $LOG)"

# ---- E0: host tool preflight ----
section "E0 host tools"
for c in aws kubectl curl jq mktemp head date tee grep sed sleep seq wc; do command -v "$c" >/dev/null 2>&1 || die "required host tool missing: $c"; done
echo '{"ok":true}' | jq -e '.ok' >/dev/null 2>&1 || die "jq present but not functional - STOP"
ok "host tools present and functional (jq for canonical invariants; curl for the preconditioned DELETE transport)"

# ---- E1: AWS identity gate (exact match; old account never accessed) ----
section "E1 AWS identity"
ACC=$(aws --profile "$PROFILE" --region "$REGION" sts get-caller-identity --query Account --output text) || die "STS call failed"
[ "$ACC" = "$ACCOUNT_MUST" ] || die "AWS account is '$ACC' - expected exactly $ACCOUNT_MUST"
ok "AWS account = $ACC (old account $ACCOUNT_NEVER never accessed)"

# ---- E2: EKS endpoint equality gate ----
section "E2 EKS identity"
EP_EKS=$(aws --profile "$PROFILE" --region "$REGION" eks describe-cluster --name "$CLUSTER" --query cluster.endpoint --output text) || die "describe-cluster failed"
EP_CTX=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}') || die "kubectl context unreadable"
[ "$EP_EKS" = "$EP_CTX" ] || die "kubectl context ($EP_CTX) != cluster endpoint ($EP_EKS)"
ok "kubectl context matches $CLUSTER endpoint"

# ---- E3: namespace Active + generator-zero gate ----
section "E3 namespace + generator"
PH=$(kubectl get ns "$NS" -o jsonpath='{.status.phase}') || die "namespace read failed"
[ "$PH" = "Active" ] || die "namespace $NS is '$PH', expected Active"
GEN=$(kubectl -n "$NS" get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}') || die "generator deployment not found"
[ "$GEN" = "0" ] || die "transaction-generator replicas = $GEN, must be 0"
ok "namespace Active; generator = 0"

# ---- Pre-invariants: FULL CANONICAL snapshots (jq -S) - PVC / PV / Deployment / Beat ----
section "Pre-invariants (canonical jq -S snapshots: PVC, PV, Deployment, Beat)"
PVC_J=$(kubectl -n "$NS" get pvc "$PVC" -o json) || die "PVC $PVC unreadable - STOP"
PVC_UID_PRE=$(jq -r '.metadata.uid' <<<"$PVC_J") || die "PVC uid extract failed - STOP"
PVNAME=$(jq -r '.spec.volumeName // empty' <<<"$PVC_J") || die "PVC volumeName extract failed - STOP"
[ -n "$PVNAME" ] || die "PVC $PVC has no volumeName (not Bound) - STOP"
PVC_SPEC_PRE=$(jq -cS '.spec' <<<"$PVC_J") || die "PVC canonical .spec capture failed - STOP"
PVC_STAT_PRE=$(jq -cS '{phase: .status.phase, volumeName: .spec.volumeName, capacity: .status.capacity, accessModes: .status.accessModes, volumeMode: .spec.volumeMode}' <<<"$PVC_J") || die "PVC status/binding capture failed - STOP"
PV_J=$(kubectl get pv "$PVNAME" -o json) || die "PV $PVNAME unreadable - STOP"
PV_NAME_PRE=$(jq -r '.metadata.name' <<<"$PV_J") || die "PV name extract failed - STOP"
PV_UID_PRE=$(jq -r '.metadata.uid' <<<"$PV_J") || die "PV uid extract failed - STOP"
PV_SPEC_PRE=$(jq -cS '.spec' <<<"$PV_J") || die "PV canonical .spec capture failed - STOP"
PV_STAT_PRE=$(jq -cS '{phase: .status.phase, volumeMode: .spec.volumeMode}' <<<"$PV_J") || die "PV status capture failed - STOP"
DEP_J=$(kubectl -n "$NS" get deploy "$DEPLOY" -o json) || die "Deployment $DEPLOY unreadable - STOP"
DEP_UID_PRE=$(jq -r '.metadata.uid' <<<"$DEP_J") || die "Deployment uid extract failed - STOP"
DEP_SPEC_PRE=$(jq -cS '.spec' <<<"$DEP_J") || die "Deployment canonical .spec capture failed - STOP"
BEAT_J=$(kubectl -n "$NS" get deploy fraud-platform-beat -o json) || die "Beat deployment fraud-platform-beat unreadable - STOP"
BEAT_UID_PRE=$(jq -r '.metadata.uid' <<<"$BEAT_J") || die "Beat uid extract failed - STOP"
BEAT_SPEC_PRE=$(jq -cS '.spec' <<<"$BEAT_J") || die "Beat canonical .spec capture failed - STOP"
ok "PRE  PVC: uid=$PVC_UID_PRE volumeName=$PVNAME (full canonical .spec + status/binding captured)"
ok "PRE  PV : name=$PV_NAME_PRE uid=$PV_UID_PRE (full canonical .spec + status captured)"
ok "PRE  DEP: uid=$DEP_UID_PRE (full canonical .spec captured)"
ok "PRE  BEAT: uid=$BEAT_UID_PRE (full canonical .spec captured; NOT modified, NOT restarted by this run)"

# ---- Protected workload preconditions (abort BEFORE diagnostic pod creation) ----
section "Protected workloads (pre): Redis 1/1, Worker 2/2, Kafka STS 3/3, generator 0"
wl_deploy(){ # $1=deployment name, $2=required replicas (desired AND ready)
  local J D R
  J=$(kubectl -n "$NS" get deploy "$1" -o json) || die "workload Deployment/$1 unreadable - STOP"
  D=$(jq -r '.spec.replicas // "null"' <<<"$J") || die "workload $1 replicas extract failed - STOP"
  R=$(jq -r '.status.readyReplicas // 0' <<<"$J") || die "workload $1 readyReplicas extract failed - STOP"
  [ "$D" = "$2" ] || die "workload Deployment/$1 desired replicas '$D' != required '$2' - STOP"
  [ "$R" = "$2" ] || die "workload Deployment/$1 ready replicas '$R' != required '$2' - STOP"
  ok "workload Deployment/$1: desired $D, ready $R"
}
wl_sts(){ # $1=statefulset name, $2=required replicas (desired AND ready)
  local J D R
  J=$(kubectl -n "$NS" get statefulset "$1" -o json) || die "workload StatefulSet/$1 unreadable - STOP"
  D=$(jq -r '.spec.replicas // "null"' <<<"$J") || die "workload $1 replicas extract failed - STOP"
  R=$(jq -r '.status.readyReplicas // 0' <<<"$J") || die "workload $1 readyReplicas extract failed - STOP"
  [ "$D" = "$2" ] || die "workload StatefulSet/$1 desired replicas '$D' != required '$2' - STOP"
  [ "$R" = "$2" ] || die "workload StatefulSet/$1 ready replicas '$R' != required '$2' - STOP"
  ok "workload StatefulSet/$1: desired $D, ready $R"
}
wl_deploy fraud-platform-redis 1
wl_deploy fraud-platform-worker 2
wl_sts    fraud-platform-kafka 3
GEN_J=$(kubectl -n "$NS" get deploy fraud-platform-transaction-generator -o json) || die "generator deployment unreadable in workload preconditions - STOP"
jq -e '.spec.replicas == 0' <<<"$GEN_J" >/dev/null || die "generator replicas not 0 in workload preconditions - STOP"
ok "generator: replicas exactly 0 (jq structural; E3 re-asserted)"

# ---- F4: selector-based consumer discovery (EXACTLY ONE) + same-Ready-node (RWO) derivation ----
section "Consumer discovery (deployment selector; exactly one pod required)"
# P1-defect fix (in-place, no revision copy): the jsonpath rendering of
# .spec.selector.matchLabels is version-dependent (Go 'map[k:v ...]' or JSON
# '{"k":"v"}' with braces/quotes) and the sed munging of that produced an INVALID
# selector - P1 stopped at consumer discovery. The selector is now derived
# STRUCTURALLY from the canonical Deployment JSON ($DEP_J, captured and asserted
# in the pre-invariants section) via jq to_entries|map|join, then grammar-
# validated (strict key=value,... character set) and identity-checked against the
# required terms before being passed to kubectl. No checks weakened or removed.
SELMAP=$(jq -cS '.spec.selector.matchLabels // {}' <<<"$DEP_J") || die "deployment $DEPLOY selector extract from canonical JSON failed - STOP"
[ "$SELMAP" != "{}" ] || die "deployment $DEPLOY has an empty selector - STOP"
echo "deployment selector matchLabels (canonical jq -cS): $SELMAP"
SEL=$(jq -r '.spec.selector.matchLabels // {} | to_entries | map("\(.key)=\(.value)") | join(",")' <<<"$DEP_J") || die "selector derivation pipeline failed - STOP"
if printf '%s' "$SEL" | grep -qE '^[A-Za-z0-9./_-]+=[A-Za-z0-9./_-]+(,[A-Za-z0-9./_-]+=[A-Za-z0-9./_-]+)*$'; then :; else die "selector derivation produced an unusable selector ('$SELMAP' -> '$SEL') - not a plain key=value,... string - STOP"; fi
case "$SEL" in
  *app.kubernetes.io/component=prometheus*) : ;;
  *) die "derived selector missing 'app.kubernetes.io/component=prometheus' (selector drift: '$SEL') - STOP" ;;
esac
case "$SEL" in
  *app.kubernetes.io/name=fraud-platform*) : ;;
  *) die "derived selector missing 'app.kubernetes.io/name=fraud-platform' (selector drift: '$SEL') - STOP" ;;
esac
echo "deployment selector (validated, passed to kubectl -l): $SEL"
CP=$(kubectl -n "$NS" get pods -l "$SEL" -o jsonpath='{.items[*].metadata.name}') || die "consumer pod listing failed - STOP"
CPCOUNT=$(printf '%s' "$CP" | wc -w)
CPCOUNT=$((CPCOUNT))
[ "$CPCOUNT" = "1" ] || die "F4: expected EXACTLY ONE matching consumer pod (selector '$SEL'), found $CPCOUNT ('$CP') - STOP before diagnostic pod creation"
CONSUMER="$CP"
NODE=$(kubectl -n "$NS" get pod "$CONSUMER" -o jsonpath='{.spec.nodeName}') || die "consumer pod nodeName read failed"
[ -n "$NODE" ] || die "consumer pod $CONSUMER has no nodeName (unscheduled?) - STOP"
RDY=$(kubectl get node "$NODE" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}') || die "node readiness read failed"
[ "$RDY" = "True" ] || die "node $NODE not Ready"
ok "consumer=$CONSUMER (exactly one, selector-derived) node=$NODE (Ready); diagnostic pod pins this node (RWO same-node rule)"

# ---- Stale-pod guard (ANY existing pod at this name dies before creation) ----
STALE=$(b1_get_pod_state)
case "$STALE" in
  EXISTS)     die "$POD already exists - resolve it first (ownership-safe procedure: check its pgb1-run-id label and live UID; do not delete by name alone), then rerun" ;;
  NOTFOUND)   ok "no stale $POD present (genuine NotFound)" ;;
  APIERROR*)  die "stale-pod guard blocked by API-level error: $STALE" ;;
esac

# ---- Cleanup-method preflight, TWO SEPARATE STAGES, BEFORE any pod creation ----
section "Preflight stage A: delete authorization (SelfSubjectAccessReview)"
CANDEL=$(kubectl auth can-i delete pod -n "$NS" 2>&1) || die "auth can-i check failed ('$CANDEL') - delete authorization cannot be established safely - DIAGNOSTIC POD NOT CREATED"
[ "$CANDEL" = "yes" ] || die "current identity NOT authorized to delete pods in $NS ('$CANDEL') - automated ownership-safe cleanup cannot be relied on - DIAGNOSTIC POD NOT CREATED"
ok "delete authorization confirmed via SelfSubjectAccessReview (yes)"
section "Preflight stage B: transport/API reachability"
command -v curl >/dev/null 2>&1 || die "curl missing - preconditioned DELETE cannot be transported - DIAGNOSTIC POD NOT CREATED"
if ! b1_proxy_start; then
  die "kubectl proxy could not be started - preconditioned DELETE transport unavailable - DIAGNOSTIC POD NOT CREATED"
fi
PREFLIGHT_CODE=$(curl -s -o /dev/null -w '%{http_code}' --max-time 20 "http://127.0.0.1:$B1_PROXY_PORT/api") || PREFLIGHT_CODE=000
b1_proxy_stop
[ "$PREFLIGHT_CODE" = "200" ] || die "API not reachable via kubectl proxy (HTTP $PREFLIGHT_CODE) - DIAGNOSTIC POD NOT CREATED"
ok "transport verified (API reachable, HTTP 200). Preflight complete: authorization + transport established; final guarantee remains the mandatory exact-NotFound verification"

# ---- CREATE (the ONLY cluster write; create-only; carries run marker) ----
section "Create diagnostic pod (PVC readOnly:true at BOTH volume source and mount - kernel EROFS)"
# Flag set BEFORE create: a lost create response after the API persisted OUR pod is
# still cleaned up - but only after cleanup proves ownership (label + live UID).
B1_POD_CREATED=1
kubectl -n "$NS" create -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $POD
  namespace: $NS
  labels:
    pgb1-run-id: $RUN_ID
spec:
  nodeName: $NODE
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
  - name: inspect
    image: prom/prometheus:v3.1.0
    command:
    - sh
    - -c
    - |
      echo '== tool check =='
      for c in sh ls head stat grep touch; do
        if command -v "\$c" >/dev/null 2>&1; then echo "\$c: \$(command -v \$c)"; else echo "\$c: MISSING"; fi
      done
      command -v ls >/dev/null 2>&1 || { echo 'FATAL: ls unavailable - INSPECTION FAILURE (not an empty-directory result)'; exit 1; }
      command -v head >/dev/null 2>&1 || { echo 'FATAL: head unavailable - INSPECTION FAILURE (not an empty-directory result)'; exit 1; }
      command -v grep >/dev/null 2>&1 || { echo 'FATAL: grep unavailable - INSPECTION FAILURE (mount verification impossible)'; exit 1; }
      command -v touch >/dev/null 2>&1 || { echo 'FATAL: touch unavailable - INSPECTION FAILURE (negative write test impossible)'; exit 1; }
      UNKNOWN=0
      INACC=0
      echo '== mount read-only verification (BEFORE any inspection) =='
      if ML="\$(grep ' /prometheus ' /proc/mounts 2>&1)"; then
        echo "\$ML"
        set -- \$ML
        OPTS="\$4"
        case "\$OPTS" in
          ro|ro,*) echo '=> PASS: /prometheus mount options start with ro (kernel-confirmed read-only)' ;;
          *) echo "FATAL: /prometheus mount options are '\$OPTS' - NOT read-only - INSPECTION FAILURE (aborting before any inspection)"; exit 22 ;;
        esac
      else
        echo "FATAL: no /prometheus mount line found in /proc/mounts - INSPECTION FAILURE (aborting before any inspection; capture: \$ML)"
        exit 21
      fi
      echo '== negative write test on /prometheus (MUST fail: volume-level read-only; never /tmp, never container root; unique per-run probe path) =='
      PROBE="/prometheus/.pgb1-ro-probe-$RUN_ID"
      PROBE_MINE=0
      if [ -e "\$PROBE" ] || [ -L "\$PROBE" ]; then
        echo "FATAL: probe path \$PROBE ALREADY EXISTS (pre-existing object - NOT touched, NOT removed - REPORT) - INSPECTION FAILURE (aborting before any inspection)"
        exit 24
      fi
      if WE="\$(touch \"\$PROBE\" 2>&1)"; then
        PROBE_MINE=1
        echo "FATAL: WRITE SUCCEEDED on /prometheus - VOLUME NOT READ-ONLY - INSPECTION FAILURE (aborting; removing only the probe this run just created: \$PROBE)"
        rm -f "\$PROBE" 2>/dev/null || true
        if [ -e "\$PROBE" ] || [ -L "\$PROBE" ]; then echo "WARNING: PROBE REMOVAL FAILED - path remains: \$PROBE - REPORT"; else echo "PASS: probe removed (created by this run, PROBE_MINE=1; removal verified)"; fi
        exit 23
      else
        WRC="\$?"
        echo "write attempt failed as REQUIRED (rc \$WRC): \$WE"
        case "\$WE" in
          *'Read-only file system'*) echo '=> PASS: failure is specifically READ-ONLY FILE SYSTEM (EROFS) - volume-level read-only confirmed (not a /tmp or container-root artifact)' ;;
          *) echo '=> WARNING: write failed for a DIFFERENT reason (see message above) - read-only NOT proven by this write test; the /proc/mounts ro flag above and the API-admitted readOnly spec (F2) remain the authoritative proof' ;;
        esac
        if [ -e "\$PROBE" ] || [ -L "\$PROBE" ]; then
          PROBE_MINE=1
          echo "FATAL: touch reported failure (rc \$WRC) yet \$PROBE EXISTS - the pre-existence check proved absence, so this run created it - VOLUME WRITABLE - INSPECTION FAILURE (aborting; removing only this run's probe)"
          rm -f "\$PROBE" 2>/dev/null || true
          if [ -e "\$PROBE" ] || [ -L "\$PROBE" ]; then echo "WARNING: PROBE REMOVAL FAILED - path remains: \$PROBE - REPORT"; else echo "PASS: probe removed (created by this run, PROBE_MINE=1; removal verified)"; fi
          exit 23
        fi
      fi
      echo '== root =='
      if RL="\$(ls -ln /prometheus 2>&1)"; then
        echo "\$RL"
      else
        echo "\$RL"
        echo '=> root listing returned an error (see message above) - NOT interpreted as empty'
      fi
      if command -v stat >/dev/null 2>&1; then
        if stat -c '%u:%g %a %n' /prometheus 2>&1; then :; else echo 'stat: probe error (see above; ls -ln evidence is authoritative)'; UNKNOWN=\$((UNKNOWN+1)); fi
      else
        echo 'stat: MISSING - ls -ln ownership/mode evidence above is authoritative'
        UNKNOWN=\$((UNKNOWN+1))
      fi
      echo '== top-level (entries only; directory contents NOT listed) =='
      if TL="\$(ls -lnd /prometheus/* 2>&1)"; then TRC=0; else TRC="\$?"; fi
      echo "\$TL"
      if [ "\$TRC" = "0" ]; then
        echo '=> top-level listing succeeded (entries only, no recursion into directory contents)'
      else
        case "\$TL" in
          *"No such file or directory"*) echo '=> glob matched nothing: no top-level entries (directory empty at this level)' ;;
          *"ermission denied"*)          echo '=> ACCESS DENIED listing top level - path INACCESSIBLE - NOT interpreted as empty'; INACC=\$((INACC+1)) ;;
          *)                             echo "=> top-level listing error (rc \$TRC, see above) - NOT interpreted as empty"; UNKNOWN=\$((UNKNOWN+1)) ;;
        esac
      fi
      echo '== hidden top-level probe (single-dot names) =='
      if HTL="\$(ls -lnd /prometheus/.[^.]* 2>&1)"; then HRC=0; else HRC="\$?"; fi
      echo "\$HTL"
      if [ "\$HRC" = "0" ]; then echo '=> hidden top-level entries present (listed above)'
      else
        case "\$HTL" in
          *"No such file or directory"*) echo '=> no hidden top-level entries (single-dot)' ;;
          *"ermission denied"*)          echo '=> ACCESS DENIED on hidden-entry probe - NOT interpreted as empty'; INACC=\$((INACC+1)) ;;
          *)                             echo "=> hidden-entry probe error (rc \$HRC, see above) - NOT interpreted as empty"; UNKNOWN=\$((UNKNOWN+1)) ;;
        esac
      fi
      echo '== hidden top-level probe (two-or-more-dot names) =='
      if HT2="\$(ls -lnd /prometheus/..?* 2>&1)"; then H2RC=0; else H2RC="\$?"; fi
      echo "\$HT2"
      if [ "\$H2RC" = "0" ]; then echo '=> two-or-more-dot hidden top-level entries present (listed above)'
      else
        case "\$HT2" in
          *"No such file or directory"*) echo '=> no two-or-more-dot hidden top-level entries' ;;
          *"ermission denied"*)          echo '=> ACCESS DENIED on two-dot hidden-entry probe - NOT interpreted as empty'; INACC=\$((INACC+1)) ;;
          *)                             echo "=> two-dot hidden-entry probe error (rc \$H2RC, see above) - NOT interpreted as empty"; UNKNOWN=\$((UNKNOWN+1)) ;;
        esac
      fi
      for d in /prometheus/wal /prometheus/chunks_head; do
        echo "== nested \$d =="
        if PL="\$(ls -lnd "\$d" 2>&1)"; then PRC=0; else PRC="\$?"; fi
        echo "\$PL"
        if [ "\$PRC" = "0" ]; then
          echo "=> \$d PRESENT (stat line above); listing first 20 entries:"
          if NTL="\$(ls -ln "\$d" 2>&1 | head -20)"; then NRC=0; else NRC="\$?"; fi
          echo "\$NTL"
          case "\$NTL" in
            *"ermission denied"*) echo "=> ACCESS DENIED listing contents of \$d - path INACCESSIBLE - NOT interpreted as empty"; INACC=\$((INACC+1)) ;;
          esac
        else
          case "\$PL" in
            *"No such file or directory"*) echo "=> \$d NOT PRESENT (explicit: path does not exist)" ;;
            *"ermission denied"*)          echo "=> \$d INACCESSIBLE (permission denied on path probe) - NOT interpreted as absent or empty"; INACC=\$((INACC+1)) ;;
            *)                             echo "=> \$d UNKNOWN (probe rc \$PRC, see above) - NOT interpreted as absent or empty"; UNKNOWN=\$((UNKNOWN+1)) ;;
          esac
        fi
      done
      echo '== probe final state =='
      if [ -e "\$PROBE" ] || [ -L "\$PROBE" ]; then
        echo "WARNING: probe path \$PROBE EXISTS at end - PROBE_MINE=\$PROBE_MINE - NOT removing an object this run did not create - REPORT"
      else
        echo "PASS: probe path \$PROBE confirmed ABSENT at end (this run left nothing behind; pre-existing objects untouched; PROBE_MINE=\$PROBE_MINE)"
      fi
      echo "observation summary: UNKNOWN=\$UNKNOWN INACCESSIBLE=\$INACC"
      echo '== inspect done =='
      if [ "\$UNKNOWN" = "0" ] && [ "\$INACC" = "0" ]; then
        echo '== RESULT: INSPECTION COMPLETED - ALL REQUIRED OBSERVATIONS AVAILABLE =='
        exit 0
      else
        echo "== RESULT: INSPECTION COMPLETED WITH GAPS - UNKNOWN=\$UNKNOWN INACCESSIBLE=\$INACC (adjudicate from transcript) =="
        exit 4
      fi
    securityContext:
      runAsUser: 0
      runAsNonRoot: false
      readOnlyRootFilesystem: true
      capabilities:
        drop: ["ALL"]
    volumeMounts:
    - name: data
      mountPath: /prometheus
      readOnly: true
  volumes:
  - name: data
    persistentVolumeClaim:
      claimName: $PVC
      readOnly: true
YAML
ok "pod created (run marker $RUN_ID)"

# ---- F2: verify the API-ADMITTED pod specification BEFORE any inspection wait ----
section "F2: API-admitted spec verification (any failure => inspection FAILED, cleanup-only path)"
F2_OK=1
f2chk(){
  local v
  if v=$(kubectl -n "$NS" get pod "$POD" -o jsonpath="$1" 2>/dev/null); then
    if [ "$v" = "$2" ]; then echo "F2 PASS: $3 = '$v'"; else echo "F2 FAIL: $3 expected '$2', admitted '$v'"; F2_OK=0; fi
  else
    echo "F2 FAIL: admitted-spec read failed for $3 (kubectl error)"; F2_OK=0
  fi
}
f2chk '{.spec.volumes[0].persistentVolumeClaim.readOnly}'           'true'            'PVC volume source readOnly (F1)'
f2chk '{.spec.volumes[0].persistentVolumeClaim.claimName}'          'prometheus-data' 'PVC claimName'
f2chk '{.spec.containers[0].volumeMounts[0].readOnly}'              'true'            'volumeMount readOnly'
f2chk '{.spec.containers[0].volumeMounts[0].mountPath}'              '/prometheus'     'volumeMount mountPath'
f2chk '{.spec.containers[0].securityContext.readOnlyRootFilesystem}' 'true'           'readOnlyRootFilesystem'
# F2: capabilities drop - STRUCTURAL jq check (kubectl jsonpath renders this field
# inconsistently across kubectl versions: '[ALL]' vs '["ALL"]' - a string compare is
# a false negative); require the EXACT array ["ALL"] - nothing weaker is accepted.
if POD_F2=$(kubectl -n "$NS" get pod "$POD" -o json 2>/dev/null); then
  if jq -e '.spec.containers[0].securityContext.capabilities.drop == ["ALL"]' <<<"$POD_F2" >/dev/null 2>&1; then
    echo 'F2 PASS: capabilities drop = exactly ["ALL"] (structural jq check)'
  else
    echo 'F2 FAIL: capabilities drop expected exactly ["ALL"] (structural jq compare)'; F2_OK=0
  fi
else
  echo 'F2 FAIL: admitted-spec read failed for capabilities drop (kubectl error)'; F2_OK=0
fi
f2chk '{.spec.automountServiceAccountToken}'                        'false'           'automountServiceAccountToken'
f2chk '{.spec.nodeName}'                                             "$NODE"           'node pin (RWO same-node)'
[ "$F2_OK" = "1" ] || die "F2: admitted specification FAILED security verification - INSPECTION CLASSIFIED FAILED - proceeding ONLY through ownership-safe cleanup; never continuing the inspection"
ok "F2: API-admitted spec verified read-only/hardened as designed (8/8 checks)"

# ---- Wait for terminal phase (max 180s) ----
section "Wait for completion"
PHASE=""
for i in $(seq 1 36); do
  PHASE=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.phase}') || true
  if [ "$PHASE" = "Succeeded" ] || [ "$PHASE" = "Failed" ]; then break; fi
  sleep 5
done
[ "$PHASE" = "Succeeded" ] || echo "WARNING: pod phase='${PHASE:-unknown}' (Succeeded = all observations available; Failed/exit 4 = completed with gaps; anything else = failed) - evidence below; cleanup proceeds"

# ---- Output capture ----
section "Pod logs (EVIDENCE - paste this section for adjudication)"
kubectl -n "$NS" logs "$POD" || echo "(no logs captured)"
CS=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}') || true
echo "container exit code: ${CS:-unknown}"

# ---- Cleanup: MANDATORY success condition ----
section "Cleanup (mandatory)"
b1_delete_pod || die "CLEANUP FAILURE - $POD not confirmed deleted (or not ours to delete) - MANUAL VERIFICATION REQUIRED (ownership-safe procedure at transcript end; run marker: $RUN_ID)"

# ---- Post-invariants: FULL CANONICAL comparisons (jq -S) - fail-closed, no COMPLETE on violation ----
section "Post-invariants (canonical jq -S comparisons: PVC, PV, Deployment, Beat)"
PVC_J2=$(kubectl -n "$NS" get pvc "$PVC" -o json) || die "PVC post-invariant read failed (fail-closed - no COMPLETE)"
PVC_UID_POST=$(jq -r '.metadata.uid' <<<"$PVC_J2") || die "PVC uid post extract failed (fail-closed - no COMPLETE)"
PVC_SPEC_POST=$(jq -cS '.spec' <<<"$PVC_J2") || die "PVC canonical .spec post capture failed (fail-closed - no COMPLETE)"
PVC_STAT_POST=$(jq -cS '{phase: .status.phase, volumeName: .spec.volumeName, capacity: .status.capacity, accessModes: .status.accessModes, volumeMode: .spec.volumeMode}' <<<"$PVC_J2") || die "PVC status/binding post capture failed (fail-closed - no COMPLETE)"
PV_J2=$(kubectl get pv "$PVNAME" -o json) || die "PV post-invariant read failed (fail-closed - no COMPLETE)"
PV_NAME_POST=$(jq -r '.metadata.name' <<<"$PV_J2") || die "PV name post extract failed (fail-closed - no COMPLETE)"
PV_UID_POST=$(jq -r '.metadata.uid' <<<"$PV_J2") || die "PV uid post extract failed (fail-closed - no COMPLETE)"
PV_SPEC_POST=$(jq -cS '.spec' <<<"$PV_J2") || die "PV canonical .spec post capture failed (fail-closed - no COMPLETE)"
PV_STAT_POST=$(jq -cS '{phase: .status.phase, volumeMode: .spec.volumeMode}' <<<"$PV_J2") || die "PV status post capture failed (fail-closed - no COMPLETE)"
DEP_J2=$(kubectl -n "$NS" get deploy "$DEPLOY" -o json) || die "Deployment post-invariant read failed (fail-closed - no COMPLETE)"
DEP_UID_POST=$(jq -r '.metadata.uid' <<<"$DEP_J2") || die "Deployment uid post extract failed (fail-closed - no COMPLETE)"
DEP_SPEC_POST=$(jq -cS '.spec' <<<"$DEP_J2") || die "Deployment canonical .spec post capture failed (fail-closed - no COMPLETE)"
BEAT_J2=$(kubectl -n "$NS" get deploy fraud-platform-beat -o json) || die "Beat post-invariant read failed (fail-closed - no COMPLETE)"
BEAT_UID_POST=$(jq -r '.metadata.uid' <<<"$BEAT_J2") || die "Beat uid post extract failed (fail-closed - no COMPLETE)"
BEAT_SPEC_POST=$(jq -cS '.spec' <<<"$BEAT_J2") || die "Beat canonical .spec post capture failed (fail-closed - no COMPLETE)"
[ "$PVC_UID_POST" = "$PVC_UID_PRE" ] || die "PVC INVARIANT CHANGED: uid (pre: $PVC_UID_PRE / post: $PVC_UID_POST)"
[ "$PVC_SPEC_POST" = "$PVC_SPEC_PRE" ] || die "PVC INVARIANT CHANGED: full canonical .spec differs (jq -S compare)"
[ "$PVC_STAT_POST" = "$PVC_STAT_PRE" ] || die "PVC INVARIANT CHANGED: status/binding fields differ (jq -S compare)"
[ "$PV_NAME_POST" = "$PV_NAME_PRE" ] || die "PV INVARIANT CHANGED: name (pre: $PV_NAME_PRE / post: $PV_NAME_POST)"
[ "$PV_UID_POST" = "$PV_UID_PRE" ] || die "PV INVARIANT CHANGED: uid (pre: $PV_UID_PRE / post: $PV_UID_POST)"
[ "$PV_SPEC_POST" = "$PV_SPEC_PRE" ] || die "PV INVARIANT CHANGED: full canonical .spec differs (jq -S compare)"
[ "$PV_STAT_POST" = "$PV_STAT_PRE" ] || die "PV INVARIANT CHANGED: status fields differ (jq -S compare)"
[ "$DEP_UID_POST" = "$DEP_UID_PRE" ] || die "DEPLOYMENT INVARIANT CHANGED: uid (pre: $DEP_UID_PRE / post: $DEP_UID_POST)"
[ "$DEP_SPEC_POST" = "$DEP_SPEC_PRE" ] || die "DEPLOYMENT INVARIANT CHANGED: full canonical .spec differs (no patch/restart was authorized)"
[ "$BEAT_UID_POST" = "$BEAT_UID_PRE" ] || die "BEAT INVARIANT CHANGED: uid (pre: $BEAT_UID_PRE / post: $BEAT_UID_POST)"
[ "$BEAT_SPEC_POST" = "$BEAT_SPEC_PRE" ] || die "BEAT INVARIANT CHANGED: full canonical .spec differs (beat was never touched by this run)"
ok "POST PVC: uid + FULL canonical .spec + status/binding unchanged (exact string compare)"
ok "POST PV : name + uid + FULL canonical .spec + status unchanged (exact string compare)"
ok "POST DEP: uid + FULL canonical .spec unchanged (exact string compare)"
ok "POST BEAT: uid + FULL canonical .spec unchanged (not modified, not restarted)"

# ---- Protected workloads (post) ----
section "Protected workloads (post): Redis 1/1, Worker 2/2, Kafka STS 3/3, generator 0"
wl_deploy fraud-platform-redis 1
wl_deploy fraud-platform-worker 2
wl_sts    fraud-platform-kafka 3
GEN2=$(kubectl -n "$NS" get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}') || die "generator read failed at final gate"
[ "$GEN2" = "0" ] || die "generator replicas = $GEN2 at final gate (must stay 0)"
ok "generator: still replicas exactly 0"

# ---- Result: three explicitly distinguished outcomes ----
if [ "$PHASE" = "Succeeded" ]; then
  echo
  echo "##### PG-B1 PROMETHEUS COMPLETED - ALL REQUIRED OBSERVATIONS AVAILABLE: read-only inspection done (in-pod exit 0; UNKNOWN=0 INACCESSIBLE=0); pod deleted via API-enforced UID precondition + genuine NotFound verified; all invariants verified. #####"
  echo "Paste the transcript (or attach: $LOG) - especially '== root ==', '== top-level ==' and '== RESULT:'."
elif [ "$PHASE" = "Failed" ] && [ "$CS" = "4" ]; then
  echo
  echo "##### PG-B1 PROMETHEUS COMPLETED WITH GAPS: inspection finished but some observations were UNKNOWN or INACCESSIBLE (in-pod exit 4; see 'observation summary' and per-path classifications in the transcript). Cleanup verified; all invariants verified. Paste transcript for adjudication. #####"
else
  echo
  echo "##### PG-B1 INSPECTION FAILED: pod phase='${PHASE:-unknown}' container exit='${CS:-unknown}'. Cleanup verified; invariants verified. Paste transcript. #####"
  exit 1
fi
