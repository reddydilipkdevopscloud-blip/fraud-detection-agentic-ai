#!/usr/bin/env bash
# U7.4 — Production Observability & Reliability DEPLOYMENT (EKS side, WSL).
#
# Stages (dependency order):
#   0 preflight (context gate + state snapshot)
#   1 continuity gate (platform operational + U7.3 OAuth M2M probe, HARD GATE)
#   2 repo durability (write/patch WSL repo so git diff shows every change)
#   3 apply (PDBs, kube-state-metrics, prometheus config+alerts, beat patch,
#     prometheus restart — monitoring plane only, NO app workload restarts)
#   4 observability verify (KSM target scraped + new alert rules loaded)
#   5 bounded synthetic wave (typed YES; ONE bounded wave, default 25 txns)
#   6 e2e verification (read-only psql: kafka_events / transactions /
#     model_predictions / investigations)
#   7 continuous ingestion state (report; optional typed scale-up)
#
# SAFETY CONTRACT (U7.4 execution policy):
#   * NO Databricks endpoint / SP / secret / IAM changes anywhere.
#   * NO app image build — the wave Job reuses the LIVE api image digest.
#   * NO app-plane restarts (beat patch is idempotent vs the live state).
#   * PostgreSQL access is SELECT-only; no Kafka CLI mutations.
#   * Exactly ONE bounded wave (WAVE_TXNS, default 25, capped at 100).
# Report: ~/u74-deployment-report-<ts>.txt
set -euo pipefail

CTX_EXPECTED="fraud-platform-sydney"
NS="fraud-platform"
REPO_DIR="${REPO_DIR:-$HOME/fraud-eks-build/fraud-platform}"
WAVE_TXNS="${WAVE_TXNS:-25}"
if [ "$WAVE_TXNS" -gt 100 ]; then echo "FATAL: WAVE_TXNS capped at 100" >&2; exit 2; fi
TS="$(date -u +%Y%m%dT%H%M%SZ)"
REPORT="$HOME/u74-deployment-report-$TS.txt"
W="$(mktemp -d /tmp/u74-deploy.XXXXXX)"
trap 'rm -rf "$W"' EXIT
say(){ printf '%s\n' "$*" | tee -a "$REPORT"; }
die(){ printf 'FATAL: %s\n' "$*" | tee -a "$REPORT" >&2; exit 1; }

say "== U7.4 DEPLOYMENT START $TS =="

# ---------- stage 0: preflight ----------
say "---- stage 0: preflight ----"
command -v kubectl >/dev/null || die "kubectl not found"
[ -d "$REPO_DIR/deploy" ] || die "repo not found at $REPO_DIR (export REPO_DIR=<path>)"
CTX="$(kubectl config current-context)"
[ "$CTX" = "$CTX_EXPECTED" ] || die "kubectl context is '$CTX' — expected '$CTX_EXPECTED'"
say "context OK ($CTX)"
for d in fraud-platform-api fraud-platform-worker fraud-platform-beat fraud-platform-kafka-consumer; do
  kubectl -n "$NS" get deploy "$d" >/dev/null 2>&1 || die "deployment $d missing"
done
kubectl -n "$NS" get deploy,statefulset,pdb,pvc 2>/dev/null | tee -a "$REPORT" || true

# ---------- stage 1: continuity gate + U7.3 OAuth M2M probe (HARD GATE) ----------
say "---- stage 1: continuity gate (platform stays operational) ----"
for d in fraud-platform-api fraud-platform-worker fraud-platform-beat fraud-platform-kafka-consumer; do
  AV="$(kubectl -n "$NS" get deploy "$d" -o jsonpath='{.status.availableReplicas}')"
  [ "${AV:-0}" -ge 1 ] || die "$d availableReplicas=$AV — restore before deploying"
  say "$d: available=$AV"
done
cat > "$W/token_probe.py" <<'U74PYEOF'
import base64, json, os, sys, urllib.request
HOST_EXPECTED = "https://dbc-24c77984-6ca3.cloud.databricks.com"
CID_EXPECTED = "509f6d0d-2890-4417-abe5-0ce60f5a572c"
host = os.environ.get("DATABRICKS_HOST", "")
cid = os.environ.get("DATABRICKS_CLIENT_ID", "")
secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")
if host != HOST_EXPECTED or cid != CID_EXPECTED or not secret:
    print("M2M_TOKEN_PROBE FAILED env-incomplete")
    sys.exit(1)
basic = base64.b64encode((cid + ":" + secret).encode()).decode()
req = urllib.request.Request(
    HOST_EXPECTED + "/oidc/v1/token",
    data=b"grant_type=client_credentials&scope=all-apis",
    method="POST",
    headers={"Content-Type": "application/x-www-form-urlencoded",
             "Authorization": "Basic " + basic})
try:
    with urllib.request.urlopen(req, timeout=15) as r:
        body = json.loads(r.read().decode())
        ok = r.status == 200 and "access_token" in body
except Exception:
    ok = False
print("M2M_TOKEN_PROBE " + ("OK http-200" if ok else "FAILED"))
sys.exit(0 if ok else 1)
U74PYEOF
kubectl -n "$NS" exec -i deploy/fraud-platform-api -- python - < "$W/token_probe.py" | tee -a "$REPORT" \
  || die "U7.3 OAuth M2M token probe FAILED in api pod — U7.3 integration NOT intact; aborting"
say "U7.3 OAuth M2M integration intact (api pod HTTP 200)"

# ---------- stage 2: repo durability ----------
say "---- stage 2: write U7.4 sources into repo (git diff will show them) ----"
cat > "$REPO_DIR/deploy/prometheus/alerts.yml" <<'U74EOF'
# Prometheus alerting rules for the fraud platform stack.
# HONEST-TELEMETRY CONTRACT: a rule over a series that does not exist in a
# given environment simply never fires (stays inactive). Kafka/broker rules
# activate only when the API actually exposes the series (Kafka enabled with
# a real broker); exporter rules activate only when the exporter target
# exists. No Alertmanager receiver is configured here — wiring notifications
# is an operator decision (never invented).

groups:
  - name: fraud-platform-sli
    interval: 30s
    rules:
      # --- API availability -------------------------------------------------
      - alert: FraudApiDown
        expr: up{job="fraud-api"} == 0
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "fraud-api scrape target is DOWN"
          description: "Prometheus cannot scrape the API /metrics endpoint for 5m — check the C2 metrics key (FRAUD_METRICS_API_KEY) and the api container."

      - alert: FraudApiTargetAbsent
        expr: absent(up{job="fraud-api"})
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "fraud-api target disappeared from Prometheus"
          description: "No 'up' series for fraud-api for 10m — scrape config lost, job removed, or the api container is gone."

      # --- API latency (p95 over the request-duration histogram) -----------
      - alert: FraudApiLatencyP95High
        expr: histogram_quantile(0.95, sum by (le) (rate(fraud_http_request_duration_seconds_bucket[5m]))) > 2
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "API p95 latency above 2s for 10m"

      # --- API error rate (5xx share of requests) ---------------------------
      - alert: FraudApiErrorRateHigh
        expr: sum(rate(fraud_http_requests_total{status=~"5.."}[5m])) / sum(rate(fraud_http_requests_total[5m])) > 0.05
        for: 10m
        labels:
          severity: critical
        annotations:
          summary: "API 5xx error rate above 5% for 10m"

      # --- Redis availability (exporter scrape target) ----------------------
      # Inactive until an exporter container actually exists (the compose
      # stack runs none); on GKE the PodMonitoring handles discovery.
      - alert: RedisExporterDown
        expr: up{job="redis-exporters"} == 0
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Redis exporter scrape target is DOWN"
          description: "The redis-exporters target exists but cannot be scraped. With no exporter deployed there is no 'up' series at all and this rule stays inactive (honest N/A, not DOWN)."

      # --- Prometheus target failures (any job, incl. prometheus itself) ---
      - alert: ScrapeTargetDown
        expr: up == 0
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Prometheus target down: {{ $labels.job }}/{{ $labels.instance }}"

      # --- Celery broker + queue buildup (API-exposed, real Redis LLEN) -----
      - alert: CeleryBrokerDown
        expr: fraud_broker_reachable == 0
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Celery broker (primary Redis) unreachable"

      - alert: CeleryQueueBuildup
        expr: max(fraud_celery_queue_depth) > 500
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "Celery queue depth above 500 for 15m"
          description: "Worker throughput below enqueue rate — scale workers or investigate task failures."

      # --- Kafka lag / DLQ failures (DB-side gauges; ONLY present when the
      # consumer runs against a real broker — otherwise inactive) -----------
      - alert: KafkaDlqSpike
        expr: increase(fraud_kafka_events{outcome="dlq"}[15m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "Kafka DLQ deliveries in the last 15m"
          description: "Consumer routed events to the dead-letter queue — inspect dlq_reason in kafka_events (retry exhaustion or non-retryable 4xx)."

      - alert: KafkaTelemetryStale
        expr: time() - fraud_kafka_last_consumed_unixtime > 900
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "No Kafka event consumed for >15m"
          description: "fraud_kafka_last_consumed_unixtime is stale — consumer stopped, broker unreachable, or genuinely no traffic (verify against real traffic before paging)."

      # --- Model serving (U7.4) ----------------------------------------------
      - alert: FraudModelScoringErrors
        expr: increase(fraud_model_scoring_errors[30m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "Model scoring errors recorded in the last 30m"
          description: "model_predictions rows finalized with status=error — check worker logs, the Databricks endpoint state/ACL, and the fraud_model_scoring_errors dashboard panel."
      - alert: FraudModelLatencyHigh
        expr: fraud_model_latency_ms_avg > 60000
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "Avg model scoring latency above 60s for 15m"
          description: "DB pull-time gauge (avg latency of the last 100 successful predictions) — cold-start-dominated inference or endpoint degradation."
      - alert: KafkaProducerFailures
        expr: increase(fraud_kafka_producer_failures_total[15m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "Kafka producer publish/flush failures in the last 15m"
          description: "Classified validation|transport failures; the producer stops on transport failure — check the transaction-generator and broker reachability."
      - alert: KafkaConsumerLagHigh
        expr: max(kafka_consumergroup_lag) > 1000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Consumer-group lag above 1000 for 10m"
          description: "Broker-side lag from kafka-exporter — consumer throughput below raw-topic production rate; scale the consumer or investigate the sink."
      - alert: WorkerTargetAbsent
        expr: absent(up{job="fraud-workers"})
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "fraud-workers scrape target disappeared from Prometheus"
          description: "No worker metrics endpoint for 5m — worker deployment scaled to zero or the :9808 server is down (the Celery liveness probe fires independently)."

      # --- Kubernetes layer via kube-state-metrics (U7.4) ---------------------
      - alert: KubePodCrashLooping
        expr: kube_pod_container_status_waiting_reason{namespace="fraud-platform",reason="CrashLoopBackOff"} == 1
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Pod {{ $labels.pod }} in CrashLoopBackOff"
          description: "Container {{ $labels.container }} is restart-cycling — check pod logs and events (kubectl describe pod -n fraud-platform)."
      - alert: KubeNodeNotReady
        expr: kube_node_status_condition{condition="Ready",status="false"} == 1
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Node {{ $labels.node }} is NotReady"
          description: "Node readiness lost — EKS node or instance issue; workloads on the node are being rescheduled."

  # --- HA infrastructure (fraud-platform-ha compose project) ------------
  # Same honest-telemetry contract as above: rules over series that do not
  # exist in a given environment stay inactive, never fire, never fabricate.
  # The ha-redis-exporters targets exist only when the isolated HA
  # environment (deploy/docker/docker-compose.ha.yml) runs on the same
  # host as the platform Prometheus stack.
  - name: ha-infrastructure
    interval: 30s
    rules:
      # PostgreSQL replication: exporter reachability (up series exists only
      # while the HA environment runs — absent = inactive, honest N/A) +
      # replication byte lag from the custom query in
      # deploy/docker/postgres-exporter-queries.yml (ha_pg_replication_byte_lag
      # = pg_wal_lsn_diff(sent_lsn, replay_lsn) per streaming replica).
      - alert: PgHaReplicationDown
        expr: up{job="ha-postgres-exporters"} == 0
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "HA PostgreSQL exporter scrape target is DOWN"
          description: "The fraud-platform-ha postgres_exporter (9132 primary / 9133 replica) cannot be scraped. NOTE: a configured-but-unreachable static target yields up==0, so while the platform Prometheus runs WITHOUT the HA environment co-located (the default topology) this alert WILL fire after 10m — treat that as topology-expected, not an outage; silence or scope this alert when running the two stacks separately."

      - alert: PgHaReplicationLagHigh
        expr: ha_pg_replication_byte_lag > 10485760
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "HA PostgreSQL replica lag above 10 MiB for 5m"
          description: "Streaming replica is falling behind the primary (pg_wal_lsn_diff sent vs replayed, custom query ha_pg_replication_byte_lag) — check scripts/replication-status.sh output and pg_stat_replication."

      # Redis HA: exporter reachability + replica master-link health.
      - alert: RedisHaExporterDown
        expr: up{job="ha-redis-exporters"} == 0
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "HA Redis exporter scrape target is DOWN"
          description: "The fraud-platform-ha exporter (9130 primary / 9131 replica) cannot be scraped. NOTE: a configured-but-unreachable static target yields up==0, so while the platform Prometheus runs WITHOUT the HA environment co-located (the default topology) this alert WILL fire after 10m — treat that as topology-expected, not an outage; silence or scope this alert when running the two stacks separately."

      - alert: RedisHaReplicaLinkDown
        expr: redis_master_link_up{job="ha-redis-exporters"} == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "HA Redis replica lost its master link"
          description: "master_link_status is down for 2m — the replica is not syncing from the primary; run scripts/redis-ha-drill.sh Phase A for diagnosis."

U74EOF
cat > "$REPO_DIR/deploy/k8s/eks/17-pdb.yaml" <<'U74EOF'
# U7.4 PodDisruptionBudgets — eviction safety for voluntary node drains
# (EKS managed-node-group updates / spot reclaims). api and worker keep
# >=1 of 2 pods; kafka tolerates ONE broker eviction at a time (RF=3 /
# minISR=2 keeps acks=all writable with 2 in-sync brokers). Beat and the
# kafka-consumer are deliberate singletons — a PDB of minAvailable=1
# would block every drain, so they get none (they self-recover).
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: fraud-platform-api
  namespace: fraud-platform
spec:
  minAvailable: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: fraud-platform
      app.kubernetes.io/component: api
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: fraud-platform-worker
  namespace: fraud-platform
spec:
  minAvailable: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: fraud-platform
      app.kubernetes.io/component: worker
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: fraud-platform-kafka
  namespace: fraud-platform
spec:
  maxUnavailable: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: fraud-platform
      app.kubernetes.io/component: kafka

U74EOF
cat > "$REPO_DIR/deploy/k8s/eks/18-kube-state-metrics.yaml" <<'U74EOF'
# U7.4 kube-state-metrics — Kubernetes object-state telemetry (pod phases,
# restart counts, node readiness) for the KubePodCrashLooping /
# KubeNodeNotReady alert rules and future k8s-layer dashboards. Cluster-
# scoped READ-ONLY RBAC (list/watch on core objects — no secrets access).
apiVersion: v1
kind: ServiceAccount
metadata:
  name: kube-state-metrics
  namespace: fraud-platform
  labels:
    app.kubernetes.io/component: kube-state-metrics
    app.kubernetes.io/part-of: fraud-monitoring
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: fraud-platform-kube-state-metrics
rules:
  - apiGroups: [""]
    resources: ["pods", "nodes", "namespaces", "services", "endpoints", "persistentvolumeclaims", "persistentvolumes", "replicationcontrollers", "resourcequotas", "limitranges"]
    verbs: ["list", "watch"]
  - apiGroups: ["apps"]
    resources: ["deployments", "daemonsets", "replicasets", "statefulsets"]
    verbs: ["list", "watch"]
  - apiGroups: ["batch"]
    resources: ["jobs", "cronjobs"]
    verbs: ["list", "watch"]
  - apiGroups: ["autoscaling"]
    resources: ["horizontalpodautoscalers"]
    verbs: ["list", "watch"]
  - apiGroups: ["policy"]
    resources: ["poddisruptionbudgets"]
    verbs: ["list", "watch"]
  - apiGroups: ["storage.k8s.io"]
    resources: ["storageclasses", "volumeattachments"]
    verbs: ["list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: fraud-platform-kube-state-metrics
subjects:
  - kind: ServiceAccount
    name: kube-state-metrics
    namespace: fraud-platform
roleRef:
  kind: ClusterRole
  name: fraud-platform-kube-state-metrics
  apiGroup: rbac.authorization.k8s.io
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: fraud-platform-kube-state-metrics
  namespace: fraud-platform
  labels:
    app.kubernetes.io/name: fraud-platform
    app.kubernetes.io/component: kube-state-metrics
    app.kubernetes.io/part-of: fraud-monitoring
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: fraud-platform
      app.kubernetes.io/component: kube-state-metrics
  template:
    metadata:
      labels:
        app.kubernetes.io/name: fraud-platform
        app.kubernetes.io/component: kube-state-metrics
        app.kubernetes.io/part-of: fraud-monitoring
    spec:
      serviceAccountName: kube-state-metrics
      automountServiceAccountToken: true
      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
              - matchExpressions:
                  - key: eks.amazonaws.com/nodegroup
                    operator: In
                    values: ["ng-general-2"]
              - matchExpressions:
                  - key: alpha.eksctl.io/nodegroup-name
                    operator: In
                    values: ["ng-general-2"]
      containers:
        - name: kube-state-metrics
          image: registry.k8s.io/kube-state-metrics/kube-state-metrics:v2.13.0
          args:
            - --metric-deployment
            - --metric-statefulset
            - --metric-pod
            - --metric-node
            - --metric-job
            - --metric-pdb
            - --metric-hpa
          ports:
            - containerPort: 8080
              name: http-metrics
          readinessProbe:
            httpGet: { path: /readyz, port: http-metrics }
            initialDelaySeconds: 5
            periodSeconds: 10
          livenessProbe:
            httpGet: { path: /livez, port: http-metrics }
            initialDelaySeconds: 10
            periodSeconds: 30
          resources:
            requests: { cpu: 20m, memory: 50Mi }
            limits: { cpu: 200m, memory: 256Mi }
          securityContext:
            runAsNonRoot: true
            runAsUser: 65534
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: { drop: [ALL] }
---
apiVersion: v1
kind: Service
metadata:
  name: kube-state-metrics
  namespace: fraud-platform
  labels:
    app.kubernetes.io/name: fraud-platform
    app.kubernetes.io/component: kube-state-metrics
    app.kubernetes.io/part-of: fraud-monitoring
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: fraud-platform
      app.kubernetes.io/component: kube-state-metrics
  ports:
    - port: 8080
      targetPort: http-metrics
      name: http-metrics

U74EOF
python3 - "$REPO_DIR" <<'U74PYEOF'
import sys
repo = sys.argv[1]
edits_04 = [
    ('["celery", "-A", "fraud_platform.worker.celery_entry", "beat", "--loglevel=INFO"]',
     '["celery", "-A", "fraud_platform.worker.celery_entry", "beat", "--loglevel=INFO", "-s", "/tmp/celerybeat-schedule"]'),
    ("      terminationGracePeriodSeconds: 30\n      containers:",
     "      terminationGracePeriodSeconds: 30\n"
     "      # U7.4 durable port of the live U7.3 patch: celery PersistentScheduler\n"
     "      # writes /tmp/celerybeat-schedule (writable by uid 10001); fsGroup matches\n"
     "      # the live-applied fix so a future apply -k no longer reverts it.\n"
     "      securityContext:\n        fsGroup: 10001\n      containers:"),
]
edits_13 = [
    ('      - job_name: kafka-exporter\n        static_configs:\n          - targets: ["kafka-exporter:9308"]',
     '      - job_name: kafka-exporter\n        static_configs:\n          - targets: ["kafka-exporter:9308"]\n'
     '\n'
     '      # U7.4 kube-state-metrics: k8s object state (pod phases, restarts,\n'
     '      # node readiness) for the KubePodCrashLooping / KubeNodeNotReady rules.\n'
     '      - job_name: kube-state-metrics\n        static_configs:\n          - targets: ["kube-state-metrics:8080"]'),
    ("        - protocol: TCP\n          port: 9100",
     "        - protocol: TCP\n          port: 9100\n        - protocol: TCP\n          port: 8080"),
    ("# Prometheus scrapes the exporter pods (9121/9187/9308) and node-exporter",
     "# Prometheus scrapes the exporter pods (9121/9187/9308/8080) and node-exporter"),
]
for path, edits in [("/deploy/k8s/04-worker-deployment.yaml", edits_04),
                    ("/deploy/k8s/eks/13-monitoring.yaml", edits_13)]:
    p = repo + path
    s = open(p).read()
    for old, new in edits:
        if new in s:
            print("already patched:", path)
            continue
        n = s.count(old)
        assert n == 1, "%s: anchor found %d times — WSL repo stale, resync from workspace" % (path, n)
        s = s.replace(old, new, 1)
    open(p, "w").write(s)
    print("patched:", path)
U74PYEOF
say "repo sources updated (alerts.yml, 17-pdb, 18-kube-state-metrics, 04-worker, 13-monitoring)"

# ---------- stage 3: apply (monitoring plane + beat durability only) ----------
say "---- stage 3: apply U7.4 objects ----"
kubectl apply -f "$REPO_DIR/deploy/k8s/eks/17-pdb.yaml" | tee -a "$REPORT"
kubectl apply -f "$REPO_DIR/deploy/k8s/eks/18-kube-state-metrics.yaml" | tee -a "$REPORT"
kubectl apply -f "$REPO_DIR/deploy/k8s/eks/13-monitoring.yaml" | tee -a "$REPORT"
kubectl -n "$NS" create configmap prometheus-alerts \
  --from-file=alerts.yml="$REPO_DIR/deploy/prometheus/alerts.yml" \
  --dry-run=client -o yaml | kubectl apply -n "$NS" -f - | tee -a "$REPORT"
kubectl -n "$NS" patch deployment fraud-platform-beat --type=strategic -p \
  '{"spec":{"template":{"spec":{"securityContext":{"fsGroup":10001},"containers":[{"name":"beat","command":["celery","-A","fraud_platform.worker.celery_entry","beat","--loglevel=INFO","-s","/tmp/celerybeat-schedule"]}]}}}}' \
  | tee -a "$REPORT"
say "beat patch applied (idempotent: no-op while the live fix is already in place)"
kubectl -n "$NS" rollout restart deployment/fraud-platform-prometheus | tee -a "$REPORT"
kubectl -n "$NS" rollout status deployment/fraud-platform-prometheus --timeout=180s | tee -a "$REPORT"

# ---------- stage 4: observability verify ----------
say "---- stage 4: verify observability ----"
kubectl -n "$NS" rollout status deployment/fraud-platform-kube-state-metrics --timeout=180s | tee -a "$REPORT"
PROBE="u74-probe-$TS"
kubectl -n "$NS" run "$PROBE" --rm -i --restart=Never \
  --image=busybox:1.36 --labels="app.kubernetes.io/name=fraud-platform" --command -- \
  sh -c 'wget -qO- http://prometheus:9090/api/v1/targets; echo; wget -qO- http://prometheus:9090/api/v1/rules' \
  </dev/null > "$W/prom.json" 2>&1 || true
kubectl -n "$NS" delete pod "$PROBE" --ignore-not-found >/dev/null 2>&1 || true
grep -q 'kube-state-metrics' "$W/prom.json" || die "prometheus does not list the kube-state-metrics target"
for rule in FraudModelScoringErrors FraudModelLatencyHigh KafkaProducerFailures KafkaConsumerLagHigh WorkerTargetAbsent KubePodCrashLooping KubeNodeNotReady; do
  grep -q "\"$rule\"" "$W/prom.json" || die "alert rule $rule not loaded by prometheus"
done
say "kube-state-metrics target scraped; all 7 new alert rules loaded"

# ---------- stage 5: bounded synthetic wave (typed gate) ----------
say "---- stage 5: bounded synthetic wave ($WAVE_TXNS transactions, run-id U74W) ----"
read -r -p "Type YES to publish ONE bounded wave of $WAVE_TXNS synthetic transactions: " ANS
[ "$ANS" = "YES" ] || die "aborted before wave (nothing was published)"
IMG="$(kubectl -n "$NS" get deploy fraud-platform-api -o jsonpath='{.spec.template.spec.containers[0].image}')"
say "wave Job image = live api image ($IMG) — no new image built"
kubectl -n "$NS" delete job u74-verify-wave --ignore-not-found >/dev/null
cat > "$W/wave-job.yaml" <<U74EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: u74-verify-wave
  namespace: fraud-platform
spec:
  backoffLimit: 1
  activeDeadlineSeconds: 300
  template:
    metadata:
      labels:
        app.kubernetes.io/name: fraud-platform
        app.kubernetes.io/component: transaction-generator
    spec:
      serviceAccountName: fraud-platform
      automountServiceAccountToken: false
      restartPolicy: Never
      containers:
        - name: wave
          image: "$IMG"
          command: ["python", "-m", "fraud_platform.kafka.produce",
                    "--source", "synthetic", "--run-id", "U74W",
                    "--max-transactions", "$WAVE_TXNS", "--wave-size", "$WAVE_TXNS",
                    "--rate", "low", "--metrics-port", "0"]
          env:
            - name: FRAUD_KAFKA_ENABLED
              value: "true"
          envFrom:
            - configMapRef: { name: fraud-platform-config }
            - secretRef: { name: fraud-platform-secrets }
U74EOF
kubectl apply -f "$W/wave-job.yaml" | tee -a "$REPORT"
if kubectl -n "$NS" wait --for=condition=complete job/u74-verify-wave --timeout=300s; then
  kubectl -n "$NS" logs job/u74-verify-wave | tee -a "$REPORT"
  say "wave published OK"
else
  kubectl -n "$NS" logs job/u74-verify-wave | tee -a "$REPORT" || true
  die "wave Job failed — diagnose before continuing"
fi

# ---------- stage 6: e2e verification (read-only psql) ----------
say "---- stage 6: e2e verification (SELECT-only) ----"
q(){ kubectl -n "$NS" exec fraud-platform-postgres-0 -- sh -c "PGPASSWORD=\"\$POSTGRES_PASSWORD\" psql -h 127.0.0.1 -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -F'|' -c \"$1\"" 2>/dev/null; }
say "polling model_predictions (covers beat 5s dispatch + serving cold start, up to 360s)..."
OK=0; ERR=0
for i in $(seq 1 72); do
  OK="$(q "SELECT count(*) FROM model_predictions WHERE transaction_ref LIKE 'U74W%' AND provider='serving' AND status='ok'")"
  ERR="$(q "SELECT count(*) FROM model_predictions WHERE transaction_ref LIKE 'U74W%' AND status='error'")"
  [ "${OK:-0}" -ge 1 ] && break
  sleep 5
done
say "kafka_events outcomes (U74W):"
q "SELECT outcome, count(*) FROM kafka_events WHERE transaction_id LIKE 'U74W%' GROUP BY 1" | tee -a "$REPORT"
DLQ="$(q "SELECT count(*) FROM kafka_events WHERE transaction_id LIKE 'U74W%' AND outcome='dlq'")"
ING="$(q "SELECT count(*) FROM kafka_events WHERE transaction_id LIKE 'U74W%' AND outcome='ingested'")"
TX="$(q "SELECT count(*) FROM transactions WHERE transaction_id LIKE 'U74W%'")"
say "transactions(U74W)=$TX ingested=${ING:-0} dlq=${DLQ:-0} serving_ok=${OK:-0} scoring_errors=${ERR:-0}"
say "transactions status / risk_band distribution:"
q "SELECT status, risk_band, count(*) FROM transactions WHERE transaction_id LIKE 'U74W%' GROUP BY 1,2" | tee -a "$REPORT"
say "investigations (U74W):"
q "SELECT i.status, count(*) FROM investigations i JOIN transactions t ON t.id=i.transaction_id WHERE t.transaction_id LIKE 'U74W%' GROUP BY 1" | tee -a "$REPORT" || true
say "model_predictions summary (U74W):"
q "SELECT provider, status, model_name, model_version, count(*) FROM model_predictions WHERE transaction_ref LIKE 'U74W%' GROUP BY 1,2,3,4" | tee -a "$REPORT"
VERDICT=PASS
[ "${DLQ:-1}" = "0" ] || VERDICT=FAIL
[ "${TX:-0}" -ge 1 ] || VERDICT=FAIL
[ "${ING:-0}" -ge 1 ] || VERDICT=FAIL
[ "${OK:-0}" -ge 1 ] || VERDICT=FAIL
[ "${ERR:-0}" = "0" ] || VERDICT=FAIL

# ---------- stage 7: continuous ingestion state ----------
say "---- stage 7: continuous ingestion state ----"
GEN="$(kubectl -n "$NS" get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}' 2>/dev/null || echo missing)"
if [ "$GEN" = "missing" ]; then
  say "transaction-generator NOT deployed — continuous ingestion relies on external producers (consumer is running)"
elif [ "$GEN" -ge 1 ]; then
  say "transaction-generator RUNNING ($GEN replica) — continuous Kafka ingestion ACTIVE"
else
  read -r -p "transaction-generator is scaled to 0. Type YES to scale to 1 (enable continuous ingestion): " GANS
  if [ "$GANS" = "YES" ]; then
    kubectl -n "$NS" scale deployment/fraud-platform-transaction-generator --replicas=1 | tee -a "$REPORT"
    say "generator scaled to 1 — continuous Kafka ingestion ACTIVE"
  else
    say "generator left at 0 — bounded mode only"
  fi
fi
say "final availability snapshot:"
kubectl -n "$NS" get deploy,statefulset,pdb 2>/dev/null | tee -a "$REPORT" || true
say "== U7.4 DEPLOYMENT $VERDICT ($TS) — report saved: $REPORT =="
