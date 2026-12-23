#!/usr/bin/env bash
# 44-u8-rc007-executor-rev41-offline-tests.sh (2026-12-22)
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
# USAGE: bash 44-u8-rc007-executor-rev41-offline-tests.sh [path/to/43-u8-rc007-executor-rev41.sh]
set -Eeuo pipefail
EXEC="${1:-43-u8-rc007-executor-rev41.sh}"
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
if grep -Fq 'usage: bash 43-u8-rc007-executor-rev41.sh <P1|P2|P3|P4>' "$EXEC"; then sp "fail-closed usage gate present for missing/invalid stage"; else sf "usage gate line missing"; fi

echo; echo "=================================================="
echo "OFFLINE TEST SUMMARY: PASS=$PASS FAIL=$FAIL (positive + negative controls)"
echo "=================================================="
if [ "$FAIL" -eq 0 ]; then echo "ALL OFFLINE TESTS PASSED"; else echo "OFFLINE TESTS FAILED"; exit 1; fi
