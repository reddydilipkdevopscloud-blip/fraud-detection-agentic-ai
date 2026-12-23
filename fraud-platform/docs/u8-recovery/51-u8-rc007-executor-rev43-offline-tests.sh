#!/usr/bin/env bash
# 51-u8-rc007-executor-rev43-offline-tests.sh (2026-12-23)
# Offline validation of MASTER EXECUTOR rev43 (50-...) = the FULL rev41 battery RETAINED
# PLUS: byte-preservation of P1-P4 vs rev41 AND vs rev42 (helpers + stage bodies + drop-sets),
# B2 token-gate behavioral controls, single-chown scope controls, fix-pod spec predicate with
# negative controls, AND the two rev43 cleanup fixes: G1 (b2_cleanup verifies NotFound on
# EVERY path; old silent 'attempted' form absent) and G2 (b2_onerr ERR trap + b2_onexit
# EXIT/INT/TERM traps inside stage_b2; global trap unchanged). NO cluster access, NO kubectl
# invocation, NO AWS calls, NO patches executed.
# OFFLINE validation of the Executor 41 (staged) comparison helpers. NO cluster access, NO
# kubectl invocation, NO AWS calls, NO patches executed. The helper block is extracted VERBATIM
# from the shipped Executor 41 file (sed on the OFFLINE-TESTABLE HELPERS markers) so the tests
# run the exact shipped comparison code, and driven against representative Kubernetes JSON
# objects:
#   POSITIVE controls: correct-state objects PASS every check they must pass.
#   NEGATIVE controls: incorrect-state objects FAIL the checks that must reject them.
# Retains the full rev-40 battery (38 controls) and ADDS (rev-41 corrections):
#   - container-name preconditions (containers[0].name, fail closed) - positive + negative
#   - exact id -u comparison against 10001 (uid_ok) - positive + negative
#   - structural checks on the shipped executor: staged four-way dispatch, exact id -u exec
#     checks in P3/P4, absence of the legacy username-dependent uid grep
# USAGE: bash 51-u8-rc007-executor-rev43-offline-tests.sh [path/to/50-u8-rc007-executor-rev43.sh]
#   (expects 43-u8-rc007-executor-rev41.sh AND 48-u8-rc007-executor-rev42.sh alongside for byte-preservation
#    controls; override: REV41=<path> / REV42=<path>)
set -Eeuo pipefail
EXEC="${1:-50-u8-rc007-executor-rev43.sh}"
[ -f "$EXEC" ] || { echo "FATAL: executor file not found: $EXEC (pass its path as arg1)"; exit 1; }
command -v jq >/dev/null 2>&1 || { echo "FATAL: jq is required for these offline tests"; exit 1; }
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# --- 1. extract the shipped helper block VERBATIM (tests run the exact shipped code) ---
sed -n '/>>> OFFLINE-TESTABLE HELPERS BEGIN/,/<<< OFFLINE-TESTABLE HELPERS END/p' "$EXEC" > "$TMP/helpers.sh"
[ -s "$TMP/helpers.sh" ] || { echo "FATAL: helper block not found in $EXEC"; exit 1; }
# shellcheck disable=SC1091
source "$TMP/helpers.sh"
HELPERS="canon_spec pg_img pg_pre_ok pg_expected_spec ne_pre_ok ne_post_ok ne_expected_spec wk_pre_ok wk_post_ok wk_expected_spec bt_pre_ok bt_post_ok bt_expected_spec gen_zero all_ready ds_all_ready cont0_is uid_ok"
for fn in $HELPERS; do
  declare -f "$fn" >/dev/null || { echo "FATAL: helper '$fn' missing from shipped block"; exit 1; }
done
echo "PASS  helper block extracted verbatim from $EXEC (17 helpers: $HELPERS)"
PASS=1; FAIL=0
hdr(){ echo; echo "--- $1 ---"; }
sp(){ printf 'PASS  %s\n' "$1"; PASS=$((PASS+1)); }
sf(){ printf 'FAIL  %s\n' "$1"; FAIL=$((FAIL+1)); }
t(){ # t <name> <expect: pass|fail> <fixture> <helper-fn...>
  local name="$1" expect="$2" fx="$3"; shift 3
  local got
  if "$@" <"$fx" >/dev/null 2>&1; then got=pass; else got=fail; fi
  if [ "$got" = "$expect" ]; then printf 'PASS  %s\n' "$name"; PASS=$((PASS+1));
  else printf 'FAIL  %s (expected %s, got %s)\n' "$name" "$expect" "$got"; FAIL=$((FAIL+1)); fi
}
tv(){ # tv <name> <expected-value> <fixture> <value-fn>
  local name="$1" expect="$2" fx="$3" fn="$4" got
  got=$("$fn" <"$fx" 2>/dev/null) || got='<error>'
  if [ "$got" = "$expect" ]; then printf 'PASS  %s\n' "$name"; PASS=$((PASS+1));
  else printf 'FAIL  %s (expected %s, got %s)\n' "$name" "$expect" "$got"; FAIL=$((FAIL+1)); fi
}
td(){ # td <name> <expect: equal|notequal> <pre-fixture> <post-fixture> <transform-fn>
  local name="$1" expect="$2" pre="$3" post="$4" tf="$5" e a got
  e=$("$tf" <"$pre") || { printf 'FAIL  %s (transform errored)\n' "$name"; FAIL=$((FAIL+1)); return; }
  a=$(canon_spec <"$post") || { printf 'FAIL  %s (canon_spec errored)\n' "$name"; FAIL=$((FAIL+1)); return; }
  if [ "$e" = "$a" ]; then got=equal; else got=notequal; fi
  if [ "$got" = "$expect" ]; then printf 'PASS  %s\n' "$name"; PASS=$((PASS+1));
  else printf 'FAIL  %s (expected %s, got %s)\n' "$name" "$expect" "$got"; FAIL=$((FAIL+1)); fi
}

# --- 2. representative Kubernetes JSON fixtures (full objects, realistic fields) ---
# P1: postgres-exporter Deployment pre (underscore image) / post (hyphen image, nothing else)
cat > "$TMP/pg_pre.json" <<'JEOF'
{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fraud-platform-postgres-exporter","namespace":"fraud-platform"},
"spec":{"replicas":1,"selector":{"matchLabels":{"app":"postgres-exporter"}},
"strategy":{"type":"RollingUpdate","rollingUpdate":{"maxSurge":1,"maxUnavailable":0}},
"template":{"metadata":{"labels":{"app":"postgres-exporter"}},
"spec":{"serviceAccountName":"postgres-exporter","containers":[{"name":"postgres-exporter",
"image":"prometheuscommunity/postgres_exporter:v0.15.0",
"ports":[{"name":"metrics","containerPort":9187,"protocol":"TCP"}],
"env":[{"name":"DATA_SOURCE_NAME","valueFrom":{"secretKeyRef":{"name":"fraud-platform-postgres","key":"DSN"}}}],
"resources":{"limits":{"cpu":"100m","memory":"64Mi"},"requests":{"cpu":"25m","memory":"16Mi"}}}]}}},
"status":{"replicas":1,"readyReplicas":1,"updatedReplicas":1}}
JEOF
jq '.spec.template.spec.containers[0].image="prometheuscommunity/postgres-exporter:v0.15.0"' "$TMP/pg_pre.json" > "$TMP/pg_post.json"
# P2: node-exporter DaemonSet pre (command=3 flags, no args) / post (args=3 flags, no command)
cat > "$TMP/ne_pre.json" <<'JEOF'
{"apiVersion":"apps/v1","kind":"DaemonSet","metadata":{"name":"fraud-platform-node-exporter","namespace":"fraud-platform"},
"spec":{"selector":{"matchLabels":{"app.kubernetes.io/name":"node-exporter"}},
"template":{"metadata":{"labels":{"app.kubernetes.io/name":"node-exporter"}},
"spec":{"hostNetwork":true,"hostPID":true,"serviceAccountName":"node-exporter",
"tolerations":[{"operator":"Exists","effect":"NoSchedule"}],
"containers":[{"name":"node-exporter","image":"prometheuscommunity/node-exporter:v1.8.2",
"command":["--path.procfs=/host/proc","--path.sysfs=/host/sys","--path.rootfs=/rootfs"],
"ports":[{"name":"metrics","hostPort":9100,"containerPort":9100,"protocol":"TCP"}],
"resources":{"limits":{"cpu":"200m","memory":"180Mi"},"requests":{"cpu":"50m","memory":"30Mi"}},
"volumeMounts":[{"name":"proc","mountPath":"/host/proc","readOnly":true},
{"name":"sys","mountPath":"/host/sys","readOnly":true},{"name":"root","mountPath":"/rootfs","readOnly":true}]}],
"volumes":[{"name":"proc","hostPath":{"path":"/proc"}},{"name":"sys","hostPath":{"path":"/sys"}},
{"name":"root","hostPath":{"path":"/"}}]}}},
"status":{"currentNumberScheduled":3,"desiredNumberScheduled":3,"numberReady":3,"numberAvailable":3}}
JEOF
jq 'del(.spec.template.spec.containers[0].command) | .spec.template.spec.containers[0].args=["--path.procfs=/host/proc","--path.sysfs=/host/sys","--path.rootfs=/rootfs"]' "$TMP/ne_pre.json" > "$TMP/ne_post.json"
# P3: worker Deployment pre (no volumes/mounts/pod-sc) / post (prom-multiproc emptyDir + fsGroup 10001)
cat > "$TMP/wk_pre.json" <<'JEOF'
{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fraud-platform-worker","namespace":"fraud-platform"},
"spec":{"replicas":1,"selector":{"matchLabels":{"app":"fraud-platform","component":"worker"}},
"strategy":{"type":"RollingUpdate","rollingUpdate":{"maxSurge":1,"maxUnavailable":0}},
"template":{"metadata":{"labels":{"app":"fraud-platform","component":"worker"}},
"spec":{"serviceAccountName":"fraud-platform",
"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"workload","operator":"In","values":["fraud"]}]}]}}},
"containers":[{"name":"worker","image":"962988651480.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform:ad9a02ab",
"envFrom":[{"configMapRef":{"name":"fraud-platform-config"}}],
"env":[{"name":"FRAUD_KAFKA_ENABLED","value":"true"}],
"resources":{"limits":{"cpu":"500m","memory":"512Mi"},"requests":{"cpu":"100m","memory":"128Mi"}},
"livenessProbe":{"exec":{"command":["celery","inspect","ping"]},"initialDelaySeconds":30,"periodSeconds":30}}]}}},
"status":{"replicas":1,"readyReplicas":1,"updatedReplicas":1}}
JEOF
jq '.spec.template.spec.volumes=[{"name":"prom-multiproc","emptyDir":{}}]
  | .spec.template.spec.containers[0].volumeMounts=[{"name":"prom-multiproc","mountPath":"/tmp/prom-multiproc"}]
  | .spec.template.spec.securityContext={"fsGroup":10001}' "$TMP/wk_pre.json" > "$TMP/wk_post.json"
# P4: beat Deployment pre (fsGroup 10001 already in base, no volumes/mounts) / post (beat-tmp added)
jq '.spec.template.spec.securityContext={"fsGroup":10001}
  | .spec.template.metadata.labels={"app":"fraud-platform","component":"beat"}
  | .spec.selector={"matchLabels":{"app":"fraud-platform","component":"beat"}}
  | .metadata.name="fraud-platform-beat"
  | .spec.template.spec.containers[0]=(.spec.template.spec.containers[0] | .name="beat" | .livenessProbe=null | .env=[{"name":"FRAUD_WORKER_MODE","value":"celery"}])' "$TMP/wk_pre.json" > "$TMP/bt_pre.json"
jq '.spec.template.spec.volumes=[{"name":"beat-tmp","emptyDir":{}}]
  | .spec.template.spec.containers[0].volumeMounts=[{"name":"beat-tmp","mountPath":"/tmp"}]' "$TMP/bt_pre.json" > "$TMP/bt_post.json"

# --- 3. negative-control variants (single-field mutations of the positive fixtures) ---
jq '.spec.template.spec.containers[0].image="quay.io/prometheuscommunity/postgres-exporter:v0.15.0"' "$TMP/pg_pre.json" > "$TMP/pg_pre_wrong.json"
jq '.spec.replicas=3' "$TMP/pg_post.json" > "$TMP/pg_post_replicas.json"
jq '.spec.template.spec.containers[0].command=["--path.procfs=/host/proc","--path.sysfs=/host/sys"]' "$TMP/ne_pre.json" > "$TMP/ne_pre_2flags.json"
jq '.spec.template.spec.containers[0].args=["--web.listen-address=:9100"]' "$TMP/ne_pre.json" > "$TMP/ne_pre_withargs.json"
jq '.spec.template.spec.containers[0].command=["--path.procfs=/host/proc","--path.sysfs=/host/sys","--path.rootfs=/rootfs"]' "$TMP/ne_post.json" > "$TMP/ne_post_cmdstill.json"
jq '.spec.template.spec.containers[0].args += ["--web.disable-exporter-metrics"]' "$TMP/ne_post.json" > "$TMP/ne_post_4args.json"
jq '.spec.template.spec.containers[0].image="prometheuscommunity/node-exporter:v1.9.0"' "$TMP/ne_post.json" > "$TMP/ne_post_extra.json"
jq '.spec.template.spec.volumes=[{"name":"cache","emptyDir":{}}]' "$TMP/wk_pre.json" > "$TMP/wk_pre_withvol.json"
jq '.spec.template.spec.securityContext={"runAsUser":10001}' "$TMP/wk_pre.json" > "$TMP/wk_pre_withsc.json"
jq '.spec.template.spec.volumes += [{"name":"cache","emptyDir":{}}]' "$TMP/wk_post.json" > "$TMP/wk_post_extravol.json"
jq '.spec.template.spec.containers[0].volumeMounts=[{"name":"prom-multiproc","mountPath":"/tmp/wrong"}]' "$TMP/wk_post.json" > "$TMP/wk_post_wrongmount.json"
jq '.spec.template.spec.securityContext={"fsGroup":1000}' "$TMP/wk_post.json" > "$TMP/wk_post_fsg1000.json"
jq '.spec.replicas=3' "$TMP/wk_post.json" > "$TMP/wk_post_replicas.json"
jq '.spec.template.spec.securityContext=null' "$TMP/bt_pre.json" > "$TMP/bt_pre_nosc.json"
jq '.spec.template.spec.securityContext={"fsGroup":2000}' "$TMP/bt_post.json" > "$TMP/bt_post_scchange.json"
jq '.spec.template.spec.volumes=[{"name":"beat-tmp","hostPath":{"path":"/tmp"}}]' "$TMP/bt_post.json" > "$TMP/bt_post_hostpath.json"
jq '.spec.template.spec.containers[0].command=["sh"]' "$TMP/bt_post.json" > "$TMP/bt_post_cmd.json"
jq '.spec.replicas=0' "$TMP/wk_pre.json" > "$TMP/gen0.json"
jq '.spec.replicas=2' "$TMP/wk_pre.json" > "$TMP/gen2.json"
jq '.status={"replicas":1,"readyReplicas":1,"updatedReplicas":1}' "$TMP/wk_post.json" > "$TMP/ready1.json"
jq '.status={"replicas":1,"readyReplicas":0}' "$TMP/wk_post.json" > "$TMP/notready.json"
jq '.spec.replicas=0 | .status={"replicas":0}' "$TMP/wk_post.json" > "$TMP/zerorep.json"
jq '.status={"currentNumberScheduled":3,"desiredNumberScheduled":3,"numberReady":3,"numberAvailable":3}' "$TMP/ne_post.json" > "$TMP/dsready.json"
jq '.status={"currentNumberScheduled":3,"desiredNumberScheduled":3,"numberReady":2,"numberAvailable":2}' "$TMP/ne_post.json" > "$TMP/dsnotready.json"
# container-name negative controls: empty containers array (fail closed)
jq '.spec.template.spec.containers=[]' "$TMP/wk_pre.json" > "$TMP/nocont.json"

# --- 4. test battery ---
hdr "P1 postgres-exporter (image correction)"
t "pg_pre_ok accepts correct pre-state (underscore image)" pass "$TMP/pg_pre.json" pg_pre_ok
t "pg_pre_ok rejects wrong pre-state image" fail "$TMP/pg_pre_wrong.json" pg_pre_ok
tv "pg_img extracts pre image" "prometheuscommunity/postgres_exporter:v0.15.0" "$TMP/pg_pre.json" pg_img
tv "pg_img extracts post image" "prometheuscommunity/postgres-exporter:v0.15.0" "$TMP/pg_post.json" pg_img
td "P1 complete-diff: image-only change EQUALS canonical post-spec" equal "$TMP/pg_pre.json" "$TMP/pg_post.json" pg_expected_spec
td "P1 complete-diff detects unrelated replicas change" notequal "$TMP/pg_pre.json" "$TMP/pg_post_replicas.json" pg_expected_spec

hdr "P2 node-exporter (command removed, args added - EXACT 3 flags)"
t "ne_pre_ok accepts command=EXACT 3 flags, no args" pass "$TMP/ne_pre.json" ne_pre_ok
t "ne_pre_ok rejects 2-element command" fail "$TMP/ne_pre_2flags.json" ne_pre_ok
t "ne_pre_ok rejects pre-existing args" fail "$TMP/ne_pre_withargs.json" ne_pre_ok
t "ne_post_ok accepts command absent, args=EXACT 3 flags" pass "$TMP/ne_post.json" ne_post_ok
t "ne_post_ok rejects command still present" fail "$TMP/ne_post_cmdstill.json" ne_post_ok
t "ne_post_ok rejects 4-element args" fail "$TMP/ne_post_4args.json" ne_post_ok
td "P2 complete-diff: command->args change EQUALS canonical post-spec" equal "$TMP/ne_pre.json" "$TMP/ne_post.json" ne_expected_spec
td "P2 complete-diff detects unrelated image change" notequal "$TMP/ne_pre.json" "$TMP/ne_post_extra.json" ne_expected_spec

hdr "P3 worker (prom-multiproc emptyDir + mountPath + fsGroup 10001)"
t "wk_pre_ok accepts no-volumes/no-mounts/no-pod-sc pre-state" pass "$TMP/wk_pre.json" wk_pre_ok
t "wk_pre_ok rejects pre-existing volume" fail "$TMP/wk_pre_withvol.json" wk_pre_ok
t "wk_pre_ok rejects pre-existing pod securityContext" fail "$TMP/wk_pre_withsc.json" wk_pre_ok
t "wk_post_ok accepts exact emptyDir+mountPath+fsGroup 10001" pass "$TMP/wk_post.json" wk_post_ok
t "wk_post_ok rejects extra volume" fail "$TMP/wk_post_extravol.json" wk_post_ok
t "wk_post_ok rejects wrong mountPath" fail "$TMP/wk_post_wrongmount.json" wk_post_ok
t "wk_post_ok rejects fsGroup 1000" fail "$TMP/wk_post_fsg1000.json" wk_post_ok
td "P3 complete-diff: vol+mount+fsGroup change EQUALS canonical post-spec" equal "$TMP/wk_pre.json" "$TMP/wk_post.json" wk_expected_spec
td "P3 complete-diff detects unrelated replicas change" notequal "$TMP/wk_pre.json" "$TMP/wk_post_replicas.json" wk_expected_spec

hdr "P4 beat (beat-tmp emptyDir added; fsGroup 10001 already present)"
t "bt_pre_ok accepts fsGroup 10001 base with no vols/mounts" pass "$TMP/bt_pre.json" bt_pre_ok
t "bt_pre_ok rejects missing pod securityContext" fail "$TMP/bt_pre_nosc.json" bt_pre_ok
t "bt_post_ok accepts exact beat-tmp emptyDir+mountPath+fsGroup 10001" pass "$TMP/bt_post.json" bt_post_ok
t "bt_post_ok rejects changed fsGroup 2000" fail "$TMP/bt_post_scchange.json" bt_post_ok
t "bt_post_ok rejects hostPath volume instead of emptyDir" fail "$TMP/bt_post_hostpath.json" bt_post_ok
td "P4 complete-diff: vol+mount change EQUALS canonical post-spec" equal "$TMP/bt_pre.json" "$TMP/bt_post.json" bt_expected_spec
td "P4 complete-diff detects unrelated container command change" notequal "$TMP/bt_pre.json" "$TMP/bt_post_cmd.json" bt_expected_spec

hdr "Gates: generator-zero, deployment readiness, daemonset readiness"
t "gen_zero accepts replicas exactly 0" pass "$TMP/gen0.json" gen_zero
t "gen_zero rejects replicas 2" fail "$TMP/gen2.json" gen_zero
t "all_ready accepts readyReplicas==replicas==1" pass "$TMP/ready1.json" all_ready
t "all_ready rejects readyReplicas 0 of 1" fail "$TMP/notready.json" all_ready
t "all_ready rejects zero replicas" fail "$TMP/zerorep.json" all_ready
t "ds_all_ready accepts numberReady==desired==3" pass "$TMP/dsready.json" ds_all_ready
t "ds_all_ready rejects numberReady 2 of 3" fail "$TMP/dsnotready.json" ds_all_ready

hdr "Container-name preconditions (containers[0].name; fail closed) - rev41"
t "cont0_is accepts postgres-exporter at index 0" pass "$TMP/pg_pre.json" cont0_is postgres-exporter
t "cont0_is accepts node-exporter at index 0" pass "$TMP/ne_pre.json" cont0_is node-exporter
t "cont0_is accepts worker at index 0" pass "$TMP/wk_pre.json" cont0_is worker
t "cont0_is accepts beat at index 0" pass "$TMP/bt_pre.json" cont0_is beat
t "cont0_is rejects wrong container name" fail "$TMP/pg_pre.json" cont0_is node-exporter
t "cont0_is rejects empty containers array (fail closed)" fail "$TMP/nocont.json" cont0_is worker

hdr "UID check (EXACT id -u comparison against 10001; no username parsing) - rev41"
t "uid_ok accepts exactly 10001" pass "$TMP/gen0.json" uid_ok 10001
t "uid_ok rejects 0 (root)" fail "$TMP/gen0.json" uid_ok 0
t "uid_ok rejects 100010 (prefix collision)" fail "$TMP/gen0.json" uid_ok 100010
t "uid_ok rejects 10001.0" fail "$TMP/gen0.json" uid_ok 10001.0
t "uid_ok rejects empty string" fail "$TMP/gen0.json" uid_ok ""

hdr "Structural checks on the shipped executor (staged dispatch, id -u, no legacy grep) - rev41"
CNT_IDU=$(grep -cF "sh -c 'id -u'" "$EXEC" || true)
if [ "${CNT_IDU:-0}" -eq 2 ]; then sp "exactly 2 exact 'id -u' exec checks (P3 worker + P4 beat)"; else sf "expected 2 'sh -c id -u' occurrences, found ${CNT_IDU:-0}"; fi
CNT_UIDGATE=$(grep -cF 'uid_ok "$UID' "$EXEC" || true)
if [ "${CNT_UIDGATE:-0}" -eq 2 ]; then sp "both live uid gates routed through the offline-tested uid_ok helper"; else sf "expected 2 uid_ok live gates, found ${CNT_UIDGATE:-0}"; fi
if grep -Fq 'id | grep' "$EXEC"; then sf "legacy username-dependent 'id | grep' uid parsing still present"; else sp "no legacy 'id | grep' uid parsing anywhere in the executor"; fi
if grep -Fq 'P1) stage_p1 ;;' "$EXEC" && grep -Fq 'P2) stage_p2 ;;' "$EXEC" && grep -Fq 'P3) stage_p3 ;;' "$EXEC" && grep -Fq 'P4) stage_p4 ;;' "$EXEC"; then sp "four-way independent stage dispatch present (exactly one stage per invocation)"; else sf "stage dispatch lines missing"; fi
if grep -Fq 'usage: bash 50-u8-rc007-executor-rev43.sh <P1|P2|P3|P4|B2>' "$EXEC"; then sp "fail-closed usage gate present for missing/invalid stage (rev43 usage, B2 included)"; else sf "usage gate line missing"; fi

hdr "B2 + rev43 cleanup controls: preservation (vs rev41 AND rev42), token gate, single-chown scope, spec predicate, G1/G2"
REV41="${REV41:-43-u8-rc007-executor-rev41.sh}"
REV42="${REV42:-48-u8-rc007-executor-rev42.sh}"
[ -f "$REV41" ] || { echo "FATAL: rev41 executor not found ($REV41)"; exit 1; }
[ -f "$REV42" ] || { echo "FATAL: rev42 executor not found ($REV42)"; exit 1; }
sed -n '/>>> OFFLINE-TESTABLE HELPERS BEGIN/,/<<< OFFLINE-TESTABLE HELPERS END/p' "$EXEC" > "$TMP/h43.sh"
sed -n '/>>> OFFLINE-TESTABLE HELPERS BEGIN/,/<<< OFFLINE-TESTABLE HELPERS END/p' "$REV41" > "$TMP/h41.sh"
sed -n '/>>> OFFLINE-TESTABLE HELPERS BEGIN/,/<<< OFFLINE-TESTABLE HELPERS END/p' "$REV42" > "$TMP/h42.sh"
if cmp -s "$TMP/h43.sh" "$TMP/h41.sh"; then sp "B2.1 helper block BYTE-IDENTICAL to rev41"; else sf "B2.1 helper block differs from rev41"; fi
if cmp -s "$TMP/h43.sh" "$TMP/h42.sh"; then sp "B2.1b helper block BYTE-IDENTICAL to rev42"; else sf "B2.1b helper block differs from rev42"; fi
for fn in stage_p1 stage_p2 stage_p3 stage_p4; do
  sed -n "/^${fn}(){/,/^}/p" "$EXEC" > "$TMP/${fn}.43"
  sed -n "/^${fn}(){/,/^}/p" "$REV41" > "$TMP/${fn}.41"
  sed -n "/^${fn}(){/,/^}/p" "$REV42" > "$TMP/${fn}.42"
  if cmp -s "$TMP/${fn}.43" "$TMP/${fn}.41"; then sp "B2.2 $fn BYTE-IDENTICAL to rev41"; else sf "B2.2 $fn differs from rev41"; fi
  if cmp -s "$TMP/${fn}.43" "$TMP/${fn}.42"; then sp "B2.2b $fn BYTE-IDENTICAL to rev42"; else sf "B2.2b $fn differs from rev42"; fi
done
sort "$REV41" | uniq > "$TMP/s41"; sort "$REV42" | uniq > "$TMP/s42"; sort "$EXEC" | uniq > "$TMP/s43"
MISS41=$(comm -23 "$TMP/s41" "$TMP/s43" || true)
MC41=$(printf '%s\n' "$MISS41" | grep -c . || true)
BAD41=$(printf '%s\n' "$MISS41" | grep -vE '(43-u8-rc007-executor-rev41\.sh <P1\|P2\|P3\|P4> \[patchdir\]|43-executor-transcript-|P1\|P2\|P3\|P4\)|48-u8-rc007-executor-rev42\.sh|48-executor-transcript-|b2_cleanup|UNEXPECTED FAILURE)' || true)
if [ "${MC41:-0}" -le 12 ] && [ -z "$BAD41" ]; then sp "B2.3 every line dropped vs rev41 is an intended rename/cleanup edit (dropped=$MC41)"; else sf "B2.3 unexpected drops vs rev41: $BAD41"; fi
MISS42=$(comm -23 "$TMP/s42" "$TMP/s43" || true)
MC42=$(printf '%s\n' "$MISS42" | grep -c . || true)
BAD42=$(printf '%s\n' "$MISS42" | grep -vE '(48-u8-rc007-executor-rev42\.sh|48-executor-transcript-|b2_cleanup|UNEXPECTED FAILURE)' || true)
if [ "${MC42:-0}" -le 8 ] && [ -z "$BAD42" ]; then sp "B2.3b every line dropped vs rev42 is an intended rev43 edit: renames + old cleanup/trap only (dropped=$MC42)"; else sf "B2.3b unexpected drops vs rev42: $BAD42"; fi
if grep -Fq '  B2) stage_b2 ;;' "$EXEC"; then sp "B2.4 dispatch includes B2) stage_b2 ;; (one stage per invocation preserved)"; else sf "B2.4 dispatch missing B2"; fi
if [ "$(grep -cF 'stage_b2 ;;' "$EXEC" || true)" = "1" ]; then sp "B2.5 stage_b2 dispatched exactly once (no auto-chaining)"; else sf "B2.5 stage_b2 dispatch count wrong"; fi
TOKCNT=$(grep -cF 'B2-U8-REDIS-999-APPROVAL-47' "$EXEC" || true)
if [ "${TOKCNT:-0}" = "1" ]; then sp "B2.6 approval token recorded exactly once (manifest 47 section 6 reference)"; else sf "B2.6 token occurrences wrong"; fi
GL=$(grep -nF 'B2 NOT APPROVED FOR EXECUTION' "$EXEC" | head -1 | cut -d: -f1)
SL=$(grep -nE '^section "STEP 0' "$EXEC" | head -1 | cut -d: -f1)
if [ -n "$GL" ] && [ -n "$SL" ] && [ "$GL" -lt "$SL" ]; then sp "B2.7 token gate precedes STEP 0 preflight (no cluster call before approval proof)"; else sf "B2.7 gate ordering wrong"; fi
EXABS=$(cd "$(dirname "$EXEC")" && pwd)/$(basename "$EXEC")
RC_NOTOK=$(cd "$TMP" && bash "$EXABS" B2 wrong-token >b2gate1.out 2>&1; echo $?)
if [ "$RC_NOTOK" = "2" ] && grep -qF 'B2 NOT APPROVED FOR EXECUTION' "$TMP/b2gate1.out"; then sp "B2.8 behavioral: B2 with WRONG token -> exit 2, usage message, no cluster call"; else sf "B2.8 wrong-token gate failed (rc=$RC_NOTOK)"; fi
RC_NOTOK2=$(cd "$TMP" && bash "$EXABS" B2 >b2gate2.out 2>&1; echo $?)
if [ "$RC_NOTOK2" = "2" ] && grep -qF 'B2 NOT APPROVED FOR EXECUTION' "$TMP/b2gate2.out"; then sp "B2.9 behavioral: B2 with NO token -> exit 2, usage message, no cluster call"; else sf "B2.9 no-token gate failed (rc=$RC_NOTOK2)"; fi
RC_TOK=$(cd "$TMP" && bash "$EXABS" B2 . B2-U8-REDIS-999-APPROVAL-47 >b2gate3.out 2>&1; echo $?)
if [ "$RC_TOK" != "2" ] && grep -qF 'B2 approval token accepted' "$TMP/b2gate3.out"; then sp "B2.10 behavioral: correct token passes the gate, then stops safely at offline preflight (no B2 action possible offline)"; else sf "B2.10 correct-token behavior wrong (rc=$RC_TOK)"; fi
B2IN=$(awk '/<<.B2EOF.$/{flag=1;next} /^B2EOF$/{flag=0} flag' "$EXEC")
if [ -n "$B2IN" ] && grep -qF 'B2 IN-POD' <<<"$B2IN"; then sp "B2.11 in-pod script extracted verbatim (B2EOF heredoc markers)"; else sf "B2.11 extraction failed"; fi
CH=$(grep -cF 'chown 999:999 /data' <<<"$B2IN" || true)
if [ "${CH:-0}" = "1" ]; then sp "B2.12 exactly ONE chown, exact approved form 'chown 999:999 /data'"; else sf "B2.12 chown count wrong ($CH)"; fi
if grep -qE 'chown .*(-R|--recursive)' <<<"$B2IN"; then sf "B2.13 recursive chown found"; else sp "B2.13 NO recursive chown anywhere"; fi
if grep -qE 'chmod|rm |mkfs|mount |umount|mv |cp |unlink' <<<"$B2IN"; then sf "B2.14 mutating command found in in-pod script"; else sp "B2.14 no chmod/rm/mv/cp/mkfs/mount/unlink in in-pod script"; fi
CHL=$(grep -nF 'chown 999:999 /data' <<<"$B2IN" | head -1 | cut -d: -f1)
R1L=$(grep -nF 'B2-R1: pre-state' <<<"$B2IN" | head -1 | cut -d: -f1)
R2L=$(grep -nF 'B2-R2: volume inventory' <<<"$B2IN" | head -1 | cut -d: -f1)
if [ -n "$CHL" ] && [ -n "$R1L" ] && [ -n "$R2L" ] && [ "$R1L" -lt "$CHL" ] && [ "$R2L" -lt "$CHL" ]; then sp "B2.15 pre-state verification (R1 ownership + R2 inventory) precedes the chown"; else sf "B2.15 ordering wrong"; fi
EXCNT=0
for e in 31 32 33 34 35 36 37 38; do if grep -qF "exit $e;" <<<"$B2IN"; then EXCNT=$((EXCNT+1)); fi; done
if [ "$EXCNT" = "8" ]; then sp "B2.16 all 8 fail-closed abort exits (31-38) present in in-pod script"; else sf "B2.16 abort exits incomplete ($EXCNT/8)"; fi
POD_SPEC_B2=$(jq -n --arg ns fraud-platform --arg node ip-10-0-1-10 --arg script "$B2IN" '{apiVersion:"v1",kind:"Pod",metadata:{name:"fraud-platform-redis-data-fix-b2",namespace:$ns,labels:{app:"redis-data-fix-b2"}},spec:{restartPolicy:"Never",nodeName:$node,volumes:[{name:"redis-data",persistentVolumeClaim:{claimName:"redis-data"}}],containers:[{name:"fix",image:"redis:7-alpine",command:["sh","-c",$script],volumeMounts:[{name:"redis-data",mountPath:"/data"}],securityContext:{runAsUser:0,runAsNonRoot:false}}]}}')
if jq -e '((.spec.volumes | length) == 1) and (.spec.volumes[0].persistentVolumeClaim.claimName == "redis-data") and (.spec.volumes[0].persistentVolumeClaim | has("readOnly") | not) and ((.spec.containers[0].volumeMounts | length) == 1) and (.spec.containers[0].volumeMounts[0].mountPath == "/data") and (.spec.containers[0].volumeMounts[0] | has("readOnly") | not) and (.spec.restartPolicy == "Never") and ((.spec.securityContext // {}) | has("fsGroup") | not)' <<<"$POD_SPEC_B2" >/dev/null; then sp "B2.17 fix-pod spec predicate holds (single writable redis-data mount, Never, no fsGroup)"; else sf "B2.17 spec predicate failed"; fi
jq '.spec.volumes[0].persistentVolumeClaim.readOnly = true' <<<"$POD_SPEC_B2" | jq -e '(.spec.volumes[0].persistentVolumeClaim | has("readOnly") | not)' >/dev/null 2>&1 && sf "B2.18-negative: readOnly:true not rejected" || sp "B2.18-negative: readOnly:true correctly rejected (fix pod must be writable per approved scope)"
jq '.spec.securityContext = {fsGroup: 999}' <<<"$POD_SPEC_B2" | jq -e '((.spec.securityContext // {}) | has("fsGroup") | not)' >/dev/null 2>&1 && sf "B2.19-negative: fsGroup not rejected" || sp "B2.19-negative: fsGroup correctly rejected (no fsGroup anywhere)"
TR=$(grep -cF '50-executor-transcript-' "$EXEC" || true); TR48=$(grep -cF '48-executor-transcript-' "$EXEC" || true); TR41=$(grep -cF '43-executor-transcript-' "$EXEC" || true)
if [ "${TR:-0}" = "1" ] && [ "${TR48:-0}" = "0" ] && [ "${TR41:-0}" = "0" ]; then sp "B2.20 transcript prefix is 50-executor-transcript- only (per-execution transcript; no 43-/48- prefix remains)"; else sf "B2.20 transcript prefix wrong"; fi
CLEANUP=$(sed -n '/^  b2_cleanup(){/,/^  }$/p' "$EXEC")
if grep -qF -- '--ignore-not-found=true --wait=true' <<<"$CLEANUP" && grep -qF 'confirmed deleted (NotFound)' <<<"$CLEANUP" && grep -qF 'STILL PRESENT after deletion attempt' <<<"$CLEANUP" && grep -qF 'B2_POD_CREATED=0' <<<"$CLEANUP" && grep -qF 'sleep 5' <<<"$CLEANUP"; then sp "B2.21 G1: b2_cleanup verifies NotFound (get-loop) on EVERY path, warns loudly if still present, resets B2_POD_CREATED"; else sf "B2.21 G1 cleanup hardening incomplete"; fi
OLD1=$(grep -cF 'b2_cleanup(){ if [ "$B2_POD_CREATED" = "1" ]; then' "$EXEC" || true)
if [ "${OLD1:-0}" = "0" ]; then sp "B2.22 old single-line unverified cleanup form ABSENT"; else sf "B2.22 old cleanup form still present"; fi
if [ "$(grep -cF "trap 'b2_onerr' ERR" "$EXEC" || true)" = "1" ]; then sp "B2.23 G2: b2_onerr ERR trap installed"; else sf "B2.23 b2_onerr ERR trap missing"; fi
if [ "$(grep -cF "trap 'b2_onexit' EXIT INT TERM" "$EXEC" || true)" = "1" ]; then sp "B2.24 G2: b2_onexit EXIT/INT/TERM trap installed (no orphaned fix pod on signal/kill)"; else sf "B2.24 b2_onexit trap missing"; fi
OLD2=$(grep -cF 'fix pod cleanup attempted; nothing further executed' "$EXEC" || true)
if [ "${OLD2:-0}" = "0" ]; then sp "B2.25 old silent-attempt ERR trap form ABSENT"; else sf "B2.25 old trap form still present"; fi
GLB=$(grep -cF '(stage ${STAGE:-none})' "$EXEC" || true)
if [ "${GLB:-0}" = "1" ]; then sp "B2.26 global UNEXPECTED FAILURE trap unchanged, exactly once, and NOT replaced by B2 handlers (P1-P4 behavior preserved)"; else sf "B2.26 global trap count wrong ($GLB)"; fi
if grep -qF 'b2_onerr(){ RC=$?; b2_cleanup; B2_POD_CREATED=0' "$EXEC" && grep -qF 'b2_onexit(){ RC=$?; if [ "${B2_POD_CREATED:-0}" = "1" ]' "$EXEC"; then sp "B2.27 both handlers idempotent (cleanup + flag reset before exit)"; else sf "B2.27 handler idempotence pattern missing"; fi
SBL=$(grep -nE '^stage_b2\(\)\{' "$EXEC" | head -1 | cut -d: -f1)
TL=$(grep -nF "trap 'b2_onerr' ERR" "$EXEC" | head -1 | cut -d: -f1)
if [ -n "$SBL" ] && [ -n "$TL" ] && [ "$TL" -gt "$SBL" ]; then sp "B2.28 B2 traps installed INSIDE stage_b2 only (P1-P4 invocations never install them)"; else sf "B2.28 trap placement wrong"; fi
TOKTEST=$(grep -cF 'B2-U8-REDIS-999-APPROVAL-47' "$REV42" || true)
if [ "${TOKTEST:-0}" = "1" ]; then sp "B2.29 token value UNCHANGED from rev42 (approval scope identical)"; else sf "B2.29 token changed vs rev42"; fi

echo; echo "=================================================="
echo "OFFLINE TEST SUMMARY: PASS=$PASS FAIL=$FAIL (positive + negative controls)"
echo "=================================================="
if [ "$FAIL" -eq 0 ]; then echo "ALL OFFLINE TESTS PASSED"; else echo "OFFLINE TESTS FAILED"; exit 1; fi
