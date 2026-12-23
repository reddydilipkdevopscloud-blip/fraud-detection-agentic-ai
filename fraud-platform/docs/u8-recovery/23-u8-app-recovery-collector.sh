#!/usr/bin/env bash
# 23-u8-app-recovery-collector.sh - READ-ONLY application-layer evidence collector (2026-12-22)
# Target: EKS fraud-platform-sydney | account 962988651480 | region ap-southeast-2 | ns fraud-platform
# STRICTLY READ-ONLY: kubectl get/describe/logs/jsonpath only. NO apply/patch/delete/scale/rollout/edit.
# NO PVC/PV operations. NO Kafka changes (quorum describe is read-only). NEVER access account 523109313332.
# Secret VALUES are never printed - KEYS only.
set -uo pipefail
NS=fraud-platform
K="kubectl -n $NS"
section(){ echo; echo "===== $1 ====="; }

section "S0 context / account"
kubectl config current-context
aws sts get-caller-identity --profile fraud-platform-new --region ap-southeast-2 2>/dev/null | grep -E '"Account"|"Arn"' || echo "(aws check unavailable - skipped)"

section "S1 deployments: replicas / ready / image"
$K get deploy -o wide
$K get deploy -o jsonpath='{range .items[*]}{.metadata.name}{"  replicas="}{.spec.replicas}{"  ready="}{.status.readyReplicas}{"  image="}{.spec.template.spec.containers[0].image}{"\n"}{end}'

section "S2 pods"
$K get pods -o wide

section "S3 failing / not-ready pods: describe + logs (READ-ONLY)"
for p in $($K get pods --no-headers | awk '{split($2,a,"/"); if (a[1]!=a[2]) print $1}'); do
  echo "--- describe $p (last 40 lines)"; $K describe pod "$p" | tail -40
  echo "--- logs $p (tail 50)"; $K logs "$p" --tail=50 2>&1 | tail -50
  st=$($K get pod "$p" --no-headers | awk '{print $3}')
  if [[ "$st" == *CrashLoop* ]]; then echo "--- previous logs $p (tail 50)"; $K logs "$p" --previous --tail=50 2>&1 | tail -50; fi
done

section "S4 recent events"
$K get events --sort-by=.lastTimestamp 2>/dev/null | tail -40

section "S5 jobs"
$K get jobs

section "S6 services + endpointslices"
$K get svc
$K get endpointslices -o name

section "S7 PVCs (status only - NO changes)"
$K get pvc

section "S8 ingress / nodeport exposure"
$K get ingress 2>/dev/null || echo "no ingress"
$K get svc -o jsonpath='{range .items[*]}{.metadata.name}{": type="}{.spec.type}{" nodePort="}{.spec.ports[0].nodePort}{"\n"}{end}'

section "S9 secret KEYS only (never values)"
for s in fraud-platform-secrets fraud-platform-postgres grafana-admin prometheus-scraper-key; do
  echo "--- $s keys:"
  $K get secret $s -o jsonpath='{.data}' 2>/dev/null | tr ',' '\n' | grep -oE '"[A-Za-z0-9_]+":' | tr -d '":' || echo MISSING
done

section "S10 configmap fraud-platform-config keys"
$K get configmap fraud-platform-config -o jsonpath='{.data}' | tr ',' '\n' | grep -oE '"[A-Za-z0-9_]+":' | tr -d '":'

section "S11 kafka quorum (read-only describe - NO mutation)"
$K exec fraud-platform-kafka-0 -- /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka:9092 describe --status 2>&1 | tail -20

section "S12 hpa / networkpolicies / statefulsets"
$K get hpa 2>/dev/null || echo "no hpa"
$K get networkpolicy
$K get statefulset

echo; echo "COLLECTION COMPLETE - paste this entire output into the session for adjudication."
