#!/usr/bin/env bash
# U8 C2 - minimal beat scheduler patch (GATED CHANGE: run only on the go decision)
# Derived from repo deploy/k8s/04-worker-deployment.yaml (U7.4 beat spec) vs live Deployment.
# Applies EXACTLY two changes: pod-level fsGroup 10001 + command ... -s /tmp/celerybeat-schedule.
# Preserves image, envFrom, resources, container securityContext, probes, serviceAccount,
# volumes, replicas: strategic merge only sets the keys provided, and every preserved
# field is explicitly compared before/after (fail-closed).
# NOT a kustomize apply - the stale overlay (old-account ECR pin) is never used.
set -euo pipefail
NS=fraud-platform
D=fraud-platform-beat
BASELINE_CMD='celery -A fraud_platform.worker.celery_entry beat --loglevel=INFO'

# ---------------- P0 identity gates (abort-all) ----------------
ACC=$(aws --profile fraud-platform-new sts get-caller-identity --query Account --output text 2>/dev/null) || ACC=none
CTX=$(kubectl config current-context 2>/dev/null) || CTX=none
echo "account=$ACC  context=$CTX"
[ "$ACC" = "962988651480" ] || { echo "CRITICAL-FAIL: P0 account=$ACC - ABORTING"; exit 1; }
[ "$CTX" = "arn:aws:eks:ap-southeast-2:962988651480:cluster/fraud-platform-sydney" ] || { echo "CRITICAL-FAIL: P0 context=$CTX - ABORTING"; exit 1; }

# ---------------- P1 pre-flight evidence + fail-closed hypothesis checks ----------------
kubectl -n $NS get deploy $D -o json > /tmp/u8-beat-before.json
IMG=$(kubectl -n $NS get deploy $D -o jsonpath='{.spec.template.spec.containers[0].image}')
CMD=$(kubectl -n $NS get deploy $D -o jsonpath='{.spec.template.spec.containers[0].command[*]}')
FSG=$(kubectl -n $NS get deploy $D -o jsonpath='{.spec.template.spec.securityContext.fsGroup}')
RS=$(kubectl -n $NS get deploy $D -o jsonpath='{.spec.replicas}')
echo "BEFORE image=$IMG"
echo "BEFORE command=$CMD"
echo "BEFORE fsGroup=${FSG:-<absent>}"
echo "BEFORE replicas=$RS"
case "$IMG" in
  *ff010def805d80e79cbe32979cf5ae10fac6cb04af88710d40748ecabe13e66d*) : ;;
  *) echo "CRITICAL-FAIL: beat image is not the deployed digest ff010def: $IMG - ABORTING (paste for adjudication)"; exit 1 ;;
esac
[ "$RS" = "1" ] || { echo "CRITICAL-FAIL: beat replicas=$RS (expected 1) - ABORTING"; exit 1; }
[ "${FSG:-}" = "10001" ] && { echo "ABORT: fsGroup 10001 already set - U7.4 hypothesis wrong, nothing patched - paste for adjudication"; exit 1; }
[ "$CMD" = "$BASELINE_CMD" ] || { echo "ABORT: live command differs from repo baseline (no -s flag expected) - paste for adjudication: $CMD"; exit 1; }

# ---------------- THE PATCH (the only mutation; two keys) ----------------
kubectl -n $NS patch deployment $D --type='strategic' -p '{"spec":{"template":{"spec":{"securityContext":{"fsGroup":10001},"containers":[{"name":"beat","command":["celery","-A","fraud_platform.worker.celery_entry","beat","--loglevel=INFO","-s","/tmp/celerybeat-schedule"]}]}}}}'

# ---------------- P2 verify rollout + preservation (fail-closed) ----------------
kubectl -n $NS rollout status deployment/$D --timeout=180s
kubectl -n $NS get deploy $D -o json > /tmp/u8-beat-after.json
python3 - <<'PYEOF'
import json, sys
a = json.load(open("/tmp/u8-beat-before.json"))["spec"]["template"]
b = json.load(open("/tmp/u8-beat-after.json"))["spec"]["template"]
ca, cb = a["spec"]["containers"][0], b["spec"]["containers"][0]
preserved = {
  "image unchanged": ca.get("image") == cb.get("image"),
  "envFrom unchanged": ca.get("envFrom") == cb.get("envFrom"),
  "resources unchanged": ca.get("resources") == cb.get("resources"),
  "container securityContext unchanged": ca.get("securityContext") == cb.get("securityContext"),
  "probes unchanged": (ca.get("livenessProbe"), ca.get("readinessProbe"), ca.get("startupProbe"))
                       == (cb.get("livenessProbe"), cb.get("readinessProbe"), cb.get("startupProbe")),
  "serviceAccountName unchanged": a["spec"].get("serviceAccountName") == b["spec"].get("serviceAccountName"),
  "volumes unchanged": a["spec"].get("volumes") == b["spec"].get("volumes"),
  "replicas unchanged": json.load(open("/tmp/u8-beat-before.json"))["spec"]["replicas"]
                        == json.load(open("/tmp/u8-beat-after.json"))["spec"]["replicas"],
}
changed = {
  "fsGroup now 10001": b["spec"].get("securityContext", {}).get("fsGroup") == 10001,
  "command now carries -s /tmp/celerybeat-schedule":
    cb.get("command") == ["celery","-A","fraud_platform.worker.celery_entry","beat","--loglevel=INFO","-s","/tmp/celerybeat-schedule"],
}
fail = [k for k, v in preserved.items() if not v] + [k for k, v in changed.items() if not v]
for k, v in list(preserved.items()) + list(changed.items()):
    print(("  OK   " if v else "  FAIL ") + k)
sys.exit(1 if fail else 0)
PYEOF
READY=$(kubectl -n $NS get deploy $D -o jsonpath='{.status.readyReplicas}')
echo "beat ready: ${READY:-0}/1"
[ "${READY:-0}" = "1" ] && echo "PASS: beat 1/1 Ready after patch" || { echo "CRITICAL-FAIL: beat ready=${READY:-0} after patch - paste logs below for adjudication"; kubectl -n $NS logs -l app.kubernetes.io/component=beat --previous --tail=30; exit 1; }
kubectl -n $NS get pods -l app.kubernetes.io/component=beat
kubectl -n $NS logs -l app.kubernetes.io/component=beat --tail=15
echo "evidence: /tmp/u8-beat-before.json /tmp/u8-beat-after.json (before/after full Deployment JSON)"
echo "##### U8 C2 BEAT PATCH COMPLETE - paste output for adjudication #####"
