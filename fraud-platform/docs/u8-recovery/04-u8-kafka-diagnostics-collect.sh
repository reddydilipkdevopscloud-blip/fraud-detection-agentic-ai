#!/usr/bin/env bash
# ============================================================================
# 04-u8-kafka-diagnostics-collect.sh - U8-KAFKA-RECOVERY-002
# READ-ONLY diagnostics collector for fraud-platform-sydney (acct 962988651480,
# ap-southeast-2, ns fraud-platform).
# SAFETY: no pod restart/delete, no patch/scale/apply, no PVC/PV writes, no
# secrets printed, no old-account access. The ONLY optional mutation is
# INSPECT_PVCS=1: one temporary busybox pod with READ-ONLY PVC mounts,
# auto-removed at the end (--rm), for data-dir metadata inspection.
# Usage:  bash 04-u8-kafka-diagnostics-collect.sh
#         INSPECT_PVCS=1 bash 04-u8-kafka-diagnostics-collect.sh
# ============================================================================
set -uo pipefail
NS=fraud-platform
TS=$(date -u +%Y%m%dT%H%M%SZ)
OUT="u8-kafka-diag-${TS}"; mkdir -p "$OUT"; R="$OUT/report.txt"

hdr() { { echo; echo "===== $* ====="; } >> "$R"; echo "[collect] $*"; }
run() { { echo; echo "\$ $*"; } >> "$R"; "$@" >> "$R" 2>&1 || echo "(non-fatal)" >> "$R"; }

echo "U8-KAFKA-RECOVERY-002 read-only diagnostics - $TS UTC" > "$R"

hdr "0. Context gates"
run kubectl config current-context
run kubectl -n "$NS" get sts fraud-platform-kafka -o jsonpath='{.spec.podManagementPolicy} {.spec.replicas}{"\n"}'

hdr "1. Broker pod status + termination details"
run kubectl -n "$NS" get pods -o wide -l app.kubernetes.io/component=kafka
for i in 0 1 2; do
  run kubectl -n "$NS" get pod fraud-platform-kafka-$i -o jsonpath='{.metadata.name} restarts={.status.containerStatuses[0].restartCount} lastReason={.status.containerStatuses[0].lastState.terminated.reason} exitCode={.status.containerStatuses[0].lastState.terminated.exitCode} started={.status.containerStatuses[0].lastState.terminated.startedAt} finished={.status.containerStatuses[0].lastState.terminated.finishedAt}{"\n"}'
done

hdr "2. Broker pod describes (events, probes, mounts, securityContext)"
for i in 0 1 2; do run kubectl -n "$NS" describe pod fraud-platform-kafka-$i; done

hdr "3. Broker logs - current + previous (all three)"
for i in 0 1 2; do
  run kubectl -n "$NS" logs fraud-platform-kafka-$i --tail=150
  run kubectl -n "$NS" logs fraud-platform-kafka-$i --previous --tail=150
done

hdr "4. Headless service + endpoints + DNS evidence (KEY for RC2-A)"
run kubectl -n "$NS" get svc kafka-headless kafka -o yaml
run kubectl -n "$NS" get endpoints kafka-headless -o yaml
run kubectl -n "$NS" get endpoints kafka -o yaml

hdr "5. StatefulSet + namespace events"
run kubectl -n "$NS" get events --sort-by=.lastTimestamp --field-selector involvedObject.name=fraud-platform-kafka
run kubectl -n "$NS" get events --sort-by=.lastTimestamp

hdr "6. PVC / PV details (verify kafka-0 PV retention)"
run kubectl -n "$NS" get pvc,pv -o wide
run kubectl -n "$NS" get pvc data-fraud-platform-kafka-0 -o yaml
run kubectl get pv pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8 -o yaml

hdr "7. ConfigMaps (no Secrets are ever read or printed)"
run kubectl -n "$NS" get cm
run kubectl -n "$NS" get cm kafka-topics-script -o yaml

hdr "8. Exporter - describe + logs (SEPARATE failure diagnosis)"
run kubectl -n "$NS" get deploy fraud-platform-kafka-exporter -o yaml
run kubectl -n "$NS" get pods -o wide -l app.kubernetes.io/component=kafka-exporter
P=$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=kafka-exporter -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
[ -z "$P" ] && P=$(kubectl -n "$NS" get pods -o name | grep kafka-exporter | head -1 | cut -d/ -f2)
if [ -n "${P:-}" ]; then
  run kubectl -n "$NS" describe pod "$P"
  run kubectl -n "$NS" logs "$P" --tail=80
  run kubectl -n "$NS" logs "$P" --previous --tail=80
fi

hdr "9. KRaft quorum probe (only if any broker is Running)"
RB=$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=kafka -o jsonpath='{.items[?(@.status.phase=="Running")].metadata.name}')
if [ -n "${RB:-}" ]; then
  run kubectl -n "$NS" exec "${RB%% *}" -- /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
else
  echo "no broker Running - quorum probe skipped (expected under RC2-A)" >> "$R"
fi

if [ "${INSPECT_PVCS:-0}" = "1" ]; then
  hdr "10. OPTIONAL - data-dir metadata via temp READ-ONLY pod (auto-removed)"
  OVR='{"spec":{"containers":[{"name":"diag","image":"busybox:1.36","command":["sh","-c","for d in 0 1 2; do echo == broker-$d ==; ls -la /mnt/$d 2>&1; echo --meta.properties--; cat /mnt/$d/meta.properties 2>&1; done"],"volumeMounts":[{"name":"d0","mountPath":"/mnt/0","readOnly":true},{"name":"d1","mountPath":"/mnt/1","readOnly":true},{"name":"d2","mountPath":"/mnt/2","readOnly":true}]}],"volumes":[{"name":"d0","persistentVolumeClaim":{"claimName":"data-fraud-platform-kafka-0"}},{"name":"d1","persistentVolumeClaim":{"claimName":"data-fraud-platform-kafka-1"}},{"name":"d2","persistentVolumeClaim":{"claimName":"data-fraud-platform-kafka-2"}}],"restartPolicy":"Never"}}'
  run kubectl -n "$NS" run "u8-kafka-diag-$TS" --restart=Never --image=busybox:1.36 --overrides="$OVR" --rm -i
fi

hdr "DONE"
tar czf "$OUT.tar.gz" -C "$OUT" . 2>/dev/null || tar czf "$OUT.tar.gz" "$R"
echo
echo "Collected report: $R"
echo "Bundle           : $OUT.tar.gz"
echo "Paste report.txt (or attach the bundle) back to the assistant for adjudication."
