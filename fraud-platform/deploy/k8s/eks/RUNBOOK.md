# Fraud Platform — EKS Deployment Runbook
## Cluster `fraud-platform-sydney` (ap-southeast-2) · namespace `fraud-platform`

Run every command in your AWS-credentialed terminal (CloudShell or local
shell with `kubectl`+`aws` configured). This runbook is incremental: each
stage has a verification gate — do NOT proceed past a failed gate.

Manifests live in `deploy/k8s/eks/` of this repo (branch
`kafka/real-broker-path`, currently untracked files). `kubectl apply -k
deploy/k8s/eks` builds the overlay: base manifests + ECR image digest pin +
ng-general-2 node affinity + redis PVC storageClassName. The migrate Job
is NEVER applied from a hand-written spec — it comes from the kustomize
build (Stage 6), which is the single source of truth for its definition.

Image (already pushed — never rebuilt by this runbook):
`523109313332.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform@sha256:ad9a02abcc58dc59c8ed611457dc289e6a5bafa46bc113aff3c5e38095f723d8`

---

## Stage 0 — Preflight gates

### 0.1 Cluster context and current state

```bash
kubectl config current-context          # MUST be fraud-platform-sydney
kubectl get ns fraud-platform           # exists
kubectl get deploy,pvc -n fraud-platform # shows api/worker/beat + redis-data Pending
```

### 0.2 metrics-server (HPA dependency — EKS does NOT install it)

The base HPA scales on CPU resource metrics, which require metrics-server:

```bash
kubectl get deployment metrics-server -n kube-system
# If absent, install it (EKS docs pattern):
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
kubectl get apiservice v1beta1.metrics.k8s.io
# GATE: True (Available). Until this is Available the HPA cannot scale.
```

### 0.3 StorageClass + EBS CSI (prerequisite for the Redis fix and all PVCs)

```bash
kubectl get storageclass
# GATE: a `gp3` class exists with provisioner ebs.csi.aws.com.
# (If gp3 is missing, edit deploy/k8s/eks/*.yaml `storageClassName: gp3`
#  to your existing class name BEFORE applying, or create gp3:
#  https://docs.aws.amazon.com/eks/latest/userguide/ebs-csi.html)
kubectl get pods -n kube-system -l app.kubernetes.io/name=aws-ebs-csi-driver
# GATE: ebs-csi-controller pods Running/Ready
```

### 0.4 Nodegroups, labels, capacity and scheduling

```bash
kubectl get nodes -L eks.amazonaws.com/nodegroup,alpha.eksctl.io/nodegroup-name
kubectl get nodes -o custom-columns='NAME:.metadata.name,EXTERNAL_IP:.status.addresses[?(@.type=="ExternalIP")].address,CPU:.status.allocatable.cpu,MEM:.status.allocatable.memory'
```

**Capacity math (steady-state pod requests):**

| Component | CPU req | Mem req |
| --- | --- | --- |
| api ×2 | 500m | 1024Mi |
| worker ×2 | 500m | 1024Mi |
| beat ×1 | 100m | 256Mi |
| redis | 100m | 128Mi |
| postgres | 250m | 512Mi |
| kafka ×3 | 600m | 2304Mi |
| kafka-exporter | 50m | 64Mi |
| prometheus | 200m | 512Mi |
| grafana | 100m | 256Mi |
| redis/postgres exporters | 100m | 128Mi |
| node-exporter (per node) | 30m | 50Mi |
| **Total (3 nodes)** | **≈2.65 vCPU** | **≈6.4GiB** |

(+ ~200m transient while the migrate/topics Jobs run.)

Per m7i-flex.large node: allocatable ≈1930m / ≈6.1Gi; after aws-node,
kube-proxy, ebs-csi-node the realistic usable budget is
**≈1.6–1.75 vCPU / ≈5.3–5.6Gi per node**.

| ng-general-2 size | Verdict |
| --- | --- |
| 1 node | **FAILS** — CPU AND memory both exceed a single node |
| 2 nodes | Schedules (~73% CPU) BUT Kafka brokers pack 2/1: losing the 2-broker node loses the KRaft quorum (2 of 3 voters required) |
| **3 nodes (recommended)** | ~49% CPU / ~37% memory; brokers 1/1/1 (topologySpread + anti-affinity); any single node loss leaves quorum + minISR=2 intact; HPA→6 api replicas still fits |

**GATE: scale ng-general-2 to 3 nodes** (2 = degraded-availability fallback,
explicitly acknowledged):

```bash
aws eks update-nodegroup-config --cluster-name fraud-platform-sydney \
  --nodegroup-name ng-general-2 --region ap-southeast-2 \
  --scaling-config minSize=3,desiredSize=3,maxSize=4
kubectl get nodes -w   # wait for the 3rd node Ready before Stage 2
```

### 0.5 ECR pull check (nodes need ECR read on the node role — EKS managed
nodegroups have it by default):

```bash
kubectl run ecr-pull-check -n fraud-platform --restart=Never --rm -i \
  --image=523109313332.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform@sha256:ad9a02abcc58dc59c8ed611457dc289e6a5bafa46bc113aff3c5e38095f723d8 \
  --command -- python -c "import fraud_platform; print('ECR pull OK')"
```

### 0.6 Ingress connectivity mode (decide now, used in Stage 8)

Check whether nodes have external IPs (public subnets) or not:

```bash
kubectl get nodes -o wide
# EXTERNAL-IP = <none> -> nodes are in private subnets (eksctl default).
```

- Public-IP nodes + SG open on 30080 → NodePort access from the internet.
- Private-IP nodes → use **in-VPC access**: curl the node's internal IP
  from ANY VPC-attached host (bastion, VPN-connected workstation, CI
  runner): `curl http://<node-private-ip>:30080/health`. See Stage 8
  for the tunnel/NLB upgrade paths.

---

## Stage 1 — Park the broken deployments (HPA-aware)

They cannot start anyway (missing `fraud-platform-secrets`). If an HPA
object exists, `kubectl scale --replicas=0` will be REVERTED by the HPA
(minReplicas=2) — delete it first; Stage 6 re-creates it from the overlay:

```bash
kubectl get hpa -n fraud-platform
kubectl delete hpa fraud-platform-api -n fraud-platform --ignore-not-found
kubectl scale deploy/fraud-platform-api deploy/fraud-platform-worker \
  deploy/fraud-platform-beat -n fraud-platform --replicas=0
```

## Stage 2 — Fix Redis persistent storage (no data at risk: PVC is Pending)

```bash
kubectl patch pvc redis-data -n fraud-platform \
  -p '{"spec":{"storageClassName":"gp3"}}'
kubectl get pvc redis-data -n fraud-platform -w   # GATE: Bound
```

(If the patch is rejected as immutable, the PVC never bound — no data to
lose: `kubectl delete pvc redis-data -n fraud-platform`; the Stage 6
`apply -k` recreates it declaratively with `storageClassName: gp3` from
the overlay patch.)

```bash
kubectl get pods -n fraud-platform -l app.kubernetes.io/component=redis
# GATE: fraud-platform-redis-* Running 1/1
```

## Stage 3 — Create the Secrets (generated values, never printed, never committed)

```bash
PG_PASS=$(openssl rand -hex 24)      # application DB password
MON_PASS=$(openssl rand -hex 24)     # fraud_monitor exporter password
ING_KEY=$(openssl rand -hex 24)      # ingestion API key
REV_KEY=$(openssl rand -hex 24)      # reviewer API key (identity: reviewer-client)
MET_KEY=$(openssl rand -hex 24)      # /metrics scraper key (also used by Prometheus)
GF_PASS=$(openssl rand -hex 24)      # Grafana admin password

kubectl create secret generic fraud-platform-postgres -n fraud-platform \
  --from-literal=POSTGRES_USER=fraud \
  --from-literal=POSTGRES_PASSWORD="$PG_PASS" \
  --from-literal=POSTGRES_DB=fraud-platform \
  --from-literal=FRAUD_PG_MONITOR_USER=fraud_monitor \
  --from-literal=FRAUD_PG_MONITOR_PASSWORD="$MON_PASS"

kubectl create secret generic fraud-platform-secrets -n fraud-platform \
  --from-literal=FRAUD_DATABASE_URL="postgresql+psycopg://fraud:${PG_PASS}@postgres:5432/fraud-platform" \
  --from-literal=FRAUD_API_KEYS="$ING_KEY" \
  --from-literal=FRAUD_REVIEWER_API_KEYS="$REV_KEY" \
  --from-literal=FRAUD_METRICS_API_KEYS="$MET_KEY"

kubectl create secret generic prometheus-scraper-key -n fraud-platform \
  --from-literal=metrics-key="$MET_KEY"

kubectl create secret generic grafana-admin -n fraud-platform \
  --from-literal=GF_SECURITY_ADMIN_USER=admin \
  --from-literal=GF_SECURITY_ADMIN_PASSWORD="$GF_PASS"

# Databricks access (serving/LLM/RAG) — supply real values when prompted;
# they are read silently and never echoed:
read -s -p "DATABRICKS_HOST (https://...): " DBX_HOST && echo
read -s -p "DATABRICKS_TOKEN: " DBX_TOKEN && echo
kubectl patch secret fraud-platform-secrets -n fraud-platform \
  -p "{\"stringData\":{\"DATABRICKS_HOST\":\"${DBX_HOST}\",\"DATABRICKS_TOKEN\":\"${DBX_TOKEN}\"}}"
unset PG_PASS MON_PASS ING_KEY REV_KEY MET_KEY GF_PASS DBX_HOST DBX_TOKEN
```

**Scoring decision (operator, documented):** the ConfigMap ships
`FRAUD_SCORING_PROVIDER=serving`, which fails closed until the
`fraud-detection-serving` endpoint exists. For a mock-scoring bring-up
(dev-only, explicit override) run:

```bash
kubectl patch configmap fraud-platform-config -n fraud-platform \
  -p '{"data":{"FRAUD_SCORING_PROVIDER":"mock","FRAUD_ALLOW_MOCK_IN_PRODUCTION":"true"}}'
```

Store the generated keys in your secret manager now (kubectl never shows
them again in plaintext).

## Stage 4 — PostgreSQL

```bash
kubectl apply -f deploy/k8s/eks/10-postgres.yaml
kubectl rollout status statefulset/fraud-platform-postgres -n fraud-platform --timeout=300s
kubectl exec -n fraud-platform statefulset/fraud-platform-postgres -- \
  pg_isready -U fraud -d fraud-platform    # GATE: accepting connections
```

## Stage 5 — Kafka (3-broker KRaft) + topics

```bash
kubectl apply -f deploy/k8s/eks/11-kafka.yaml
kubectl rollout status statefulset/fraud-platform-kafka -n fraud-platform --timeout=600s
# GATE: 3/3 Ready — verify the brokers landed one per node:
kubectl get pods -n fraud-platform -l app.kubernetes.io/component=kafka \
  -o wide   # GATE: three DISTINCT host nodes (topologySpread did its job)
kubectl apply -f deploy/k8s/eks/12-kafka-topics.yaml
kubectl wait --for=condition=complete job/fraud-platform-kafka-topics \
  -n fraud-platform --timeout=300s
kubectl logs job/fraud-platform-kafka-topics -n fraud-platform
# GATE: "ALL TOPICS CREATED AND VALIDATED" + 3 quorum voters in the output
```

## Stage 6 — Apply the overlay: migrations + app + monitoring + ingress

The migrate Job is applied EXACTLY as the kustomize build renders it
(base 05 + patches: wait-for-postgres initContainer, ng-general-2
affinity, pinned ECR digest). Kubernetes Jobs are immutable, so:

* **First time / every release:** `kubectl delete job
  fraud-platform-migrate --ignore-not-found` then `apply -k` recreates it.
* **No-op re-applies:** while the completed Job still exists, `apply -k`
  sees an identical spec and changes nothing.
* **After its TTL cleanup** (1h) a later `apply -k` simply recreates it —
  `alembic upgrade head` is idempotent (no-op on an up-to-date schema).

Ordering is preserved: the migrate Job's initContainer blocks until
PostgreSQL accepts connections; app deployments start in the same apply
and self-heal — the API stays NotReady (its `/ready` probes the DB) and
Celery tasks retry until the schema lands, typically under a minute.

```bash
kubectl delete job fraud-platform-migrate -n fraud-platform --ignore-not-found
kubectl apply -k deploy/k8s/eks
kubectl wait --for=condition=complete job/fraud-platform-migrate \
  -n fraud-platform --timeout=600s
kubectl logs job/fraud-platform-migrate -n fraud-platform | tail -5
# GATE: Complete; alembic head applied (no error tail)

kubectl rollout status deploy/fraud-platform-api    -n fraud-platform --timeout=600s
kubectl rollout status deploy/fraud-platform-worker -n fraud-platform --timeout=600s
kubectl rollout status deploy/fraud-platform-beat   -n fraud-platform --timeout=600s
kubectl rollout status deploy/fraud-platform-prometheus -n fraud-platform --timeout=600s
kubectl rollout status deploy/fraud-platform-grafana   -n fraud-platform --timeout=600s
# GATE: all Available
kubectl get hpa -n fraud-platform    # re-created by the overlay, metrics now flow
kubectl get deploy,pods -n fraud-platform
```

## Stage 7 — Application access (ingress-nginx)

The Ingress (class `nginx`) needs the ingress-nginx controller. NodePort
install (no cloud LB, no IAM changes):

```bash
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
helm install ingress-nginx ingress-nginx/ingress-nginx \
  -n ingress-nginx --create-namespace \
  --set controller.service.type=NodePort \
  --set controller.service.nodePorts.http=30080
```

**Connectivity (per the Stage 0.6 finding):**

```bash
kubectl get nodes -o wide
```

* **Nodes have EXTERNAL-IP** → open 30080/tcp in the node security group
  (EKS cluster SG), then `http://<EXTERNAL-IP>:30080/health` from anywhere.
* **Nodes have `<none>` (private subnets)** → in-VPC access, from any
  host inside the VPC (bastion, VPN workstation, CI runner):
  `curl http://<node-PRIVATE-IP>:30080/health` — still open 30080/tcp in
  the node SG (source: VPC CIDR). From your laptop via SSH tunnel:
  `ssh -L 30080:<node-private-ip>:30080 <bastion>` then
  `curl http://localhost:30080/health`.
* **Public/NLB upgrade path (later):** install aws-load-balancer-controller
  (needs cluster OIDC provider + IAM role), switch the ingress-nginx
  service to `type: LoadBalancer` — a separate AWS-side change, never
  done by this runbook.

For a real hostname: create DNS, then
`kubectl patch ingress fraud-platform -n fraud-platform -p '{"spec":{"rules":[{"host":"<your-host>"}]}}'`.

## Stage 8 — End-to-end verification battery

```bash
# API health + dependency-aware readiness (DB round-trip)
kubectl exec -n fraud-platform deploy/fraud-platform-api -- \
  python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8000/health',timeout=4).status)"
kubectl exec -n fraud-platform deploy/fraud-platform-api -- \
  python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8000/ready',timeout=4).status)"

# Celery: worker answers ping; beat schedule firing
kubectl exec -n fraud-platform deploy/fraud-platform-worker -- \
  celery -A fraud_platform.worker.celery_entry inspect ping --timeout 10
kubectl logs -n fraud-platform deploy/fraud-platform-beat --tail=20

# Redis AOF broker: queue round-trip
kubectl exec -n fraud-platform deploy/fraud-platform-redis -- redis-cli ping
kubectl exec -n fraud-platform deploy/fraud-platform-redis -- redis-cli info persistence | grep -i aof

# Prometheus targets: everything UP except intentionally-absent planes
kubectl exec -n fraud-platform deploy/fraud-platform-prometheus -- \
  wget -qO- http://localhost:9090/api/v1/targets | grep -o '"health":"up"' | wc -l
# expected UP: prometheus, fraud-api, fraud-workers×2, node-exporters×N,
#               redis-exporters, postgres-exporters, kafka-exporter

# Grafana: health + datasource uid (alert rules bind to uid 'prometheus')
kubectl exec -n fraud-platform deploy/fraud-platform-grafana -- \
  wget -qO- http://localhost:3000/api/health
kubectl exec -n fraud-platform deploy/fraud-platform-grafana -- \
  grep -A2 'uid:' /etc/grafana/provisioning/datasources/prometheus.yml

# HPA has live metrics (requires metrics-server from Stage 0.2)
kubectl get hpa -n fraud-platform
```

**Functional smoke (decision pipeline through Postgres):** POST a
transaction with the ingestion key you stored in Stage 3, then check the
outbox table filled and `fraud_celery_queue_depth` on /metrics. The API
key is in your secret manager (never re-printed here).

---

## Component → manifest map

| Component | Manifest | Status after runbook |
| --- | --- | --- |
| FastAPI api ×2 (+HPA) | base 03 + 14 (image/affinity via overlay) | deployed |
| PostgreSQL 16 (PVC gp3 10Gi) | eks/10-postgres.yaml | deployed |
| Redis 7 AOF (PVC fix) | base 09 + overlay storageClassName patch | fixed |
| Celery worker ×2 (+:9808 metrics) | base 04 + overlay patches | deployed |
| Celery beat ×1 | base 04 | deployed |
| Alembic migrate Job | base 05, applied ONLY via `apply -k` (Stage 6) | runs per release |
| Kafka 3× KRaft 3.9.0 + 6 topics | eks/11-kafka.yaml, eks/12-kafka-topics.yaml | deployed |
| fraud_monitor role (pg_monitor only) | eks/10-postgres.yaml ConfigMap init | created on fresh pgdata |
| Prometheus + alerts + exporters | eks/13-monitoring.yaml + generators | deployed |
| Grafana + 5 dashboards + alerting | eks/13-monitoring.yaml + generators | deployed |
| Ingress (nginx) + access | eks/14-ingress-eks.yaml + Stage 7 | deployed |

## Honesty notes (do not gloss over)

* `FRAUD_KAFKA_ENABLED` stays **false** by default (mirrors the code
  default). The Kafka runtime (consumer, platform-event-bridge) has no
  production entrypoint in the image today — it is exercised by tests
  and live-validation tooling. Brokers + topics are deployed and
  validated (Stage 5 gates); enabling app-side wiring is a separate,
  later decision. The Grafana kafka dashboard will show empty series
  until that wiring exists — absent series, never fabricated.
* The single ECR image is reused for api/worker/beat/migrate — no
  rebuild, per instruction. A new image is only demonstrably necessary
  if a source change must ship; then rebuild from `fraud-platform/`
  (Dockerfile at deploy/Dockerfile) and update ONLY the `images:` digest
  in deploy/k8s/eks/kustomization.yaml.
* Kafka scheduling: the spread is a PREFERENCE (ScheduleAnyway). Verify
  the one-broker-per-node GATE in Stage 5. On a 2-node ng-general-2 the
  brokers pack 2/1 and the 2-broker node is a quorum single point of
  loss — 3 nodes is the recommended steady state.
* Postgres has NO backup mechanism (compose parity — none exists there
  either). Add an EBS snapshot policy or pg_dump CronJob before real
  traffic; a single PVC is a single copy in a single AZ.
* The Grafana datasource uid (`prometheus`) is added in the EKS-local
  `grafana-datasource-eks.yaml`; the repo's own provisioning file is
  unchanged pending separate approval to upstream the uid there.
* `kubectl exec` is the primary verification transport: the namespace's
  default-deny NetworkPolicy may block `kubectl port-forward` traffic
  under the VPC CNI. Browser access to Grafana needs the in-VPC path
  (Stage 7 pattern) or an explicit NetworkPolicy addition.
* Nothing in this runbook deletes the namespace, nodegroups, or existing
  resources. The only deletes are `--ignore-not-found` on the migrate
  Job (standard immutable-Job re-run pattern) and the api HPA object
  (immediately re-created by the Stage 6 overlay apply).

## Files in this overlay (untracked — commit/push only with authorization)

* deploy/k8s/eks/kustomization.yaml
* deploy/k8s/eks/grafana-datasource-eks.yaml
* deploy/k8s/eks/10-postgres.yaml
* deploy/k8s/eks/11-kafka.yaml
* deploy/k8s/eks/12-kafka-topics.yaml
* deploy/k8s/eks/13-monitoring.yaml
* deploy/k8s/eks/14-ingress-eks.yaml
* deploy/k8s/eks/RUNBOOK.md (this file)
