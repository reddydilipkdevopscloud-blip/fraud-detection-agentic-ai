# U8.2 - Application Deployment Plan (static inventory + WSL execution) (2026-12-22)

## 1. Component inventory (from workspace manifests, read this session)
| Component | Manifest | Replicas | Probes | Resources (req/lim) | Notes |
| --- | --- | --- | --- | --- | --- |
| fraud-platform-api (Deployment + svc :80->8000) | k8s/03-api-deployment.yaml | 2 | liveness /health; startup /health (150s); readiness /ready (dependency-aware) | 250m/512Mi; 1/1Gi | topologySpread zones; RollingUpdate maxUnavailable 0; hardened secctx; envFrom config+secret |
| fraud-platform-worker | k8s/04-worker-deployment.yaml | 2 | celery inspect ping | 250m/512Mi; 1/1Gi | --concurrency=2; Tgps 60; kustomize adds metrics port 9808 + PROMETHEUS_MULTIPROC_DIR |
| fraud-platform-beat | k8s/04-worker-deployment.yaml | 1 (Recreate) | none (scheduler) | 100m/256Mi; 500m/512Mi | fsGroup 10001; /tmp/celerybeat-schedule; schedules dispatch_outbox 5s, process_investigations 15s |
| fraud-platform-kafka-consumer | eks/16-kafka-consumer.yaml | 1 | liveness+startup /healthz :9810 | 250m/512Mi; 1/1Gi | python -m fraud_platform.kafka.consume; FRAUD_KAFKA_ENABLED=true scoped to this pod only; NPs allow API:8000 + prometheus:9810 |
| fraud-platform-migrate (Job) | k8s/05-migrate-job.yaml | - | - | - | alembic; kustomize adds wait-for-postgres init |
| redis | k8s/09-redis.yaml | - | - | - | celery broker/result backend |
| transaction-generator | eks/15-transaction-generator.yaml | 0 (must stay scaled to 0) | - | - | smoke/load only |
| monitoring (prometheus/grafana) | eks/13-monitoring.yaml | - | - | - | + 17-pdb, 18-kube-state-metrics, exporter |
| ingress | eks/14-ingress-eks.yaml | - | - | - | NodePort 30080 edge |
All four app components share ONE image (fraud-platform) - only commands differ; kustomize
overrides `fraud-platform:latest` with the pinned digest. Affinity to ng-general-2 is applied by
kustomize patches for api/worker/beat/migrate (both label forms).

## 2. BLOCKER - image pin (A1) is stale in the workspace copy
kustomization.yaml images section currently pins:
  newName: 523109313332.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform
  digest: sha256:ad9a02ab... (U7.8-era)
This is the OLD account (never to be accessed) and predates U8. REQUIRED before any apply:
  1. Confirm the U8 ECR image + digest from the I4 build/push (aws ecr describe-images --repository-name fraud-platform --query 'imageDetails[?imageTags!=`[]`].{tags:imageTags,digest:imageDigest}' --region ap-southeast-2 --profile fraud-platform-new  -- account 962988651480 only).
  2. Edit kustomization.yaml: newName: 962988651480.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform, digest: sha256:<U8 DIGEST>.
  3. kubectl apply -k dry-run=server first (below).

## 3. ConfigMaps and Secrets (references verified statically; live existence = WSL check)
Every component consumes envFrom: configMapRef fraud-platform-config + secretRef
fraud-platform-secrets. fraud-platform-config (01-configmap.yaml) provides: SCORING_PROVIDER=serving,
MODEL_SERVING_ENDPOINT=fraud-detection-serving, broker/result redis://, queue fraud.transactions,
CHECKPOINT_BACKEND=postgres, RAG_INDEX_NAME=fraud_detection.rag.fraud_detectionrag,
RAG_NUM_RESULTS=5, LLM_MODEL_ENDPOINT=databricks-meta-llama-3-3-70b-instruct, thresholds
0.20/0.60, policy demo-v1; kustomize adds FRAUD_KAFKA_ENABLED=false (platform pods) and
FRAUD_KAFKA_BOOTSTRAP_SERVERS=kafka:9092. Secrets expected in fraud-platform-secrets (keys only,
NEVER values): FRAUD_DATABASE_URL, FRAUD_API_KEYS, DATABRICKS_HOST, DATABRICKS_TOKEN (+ PG secret
fraud-platform-postgres for the DB pod). Verify EXISTENCE + KEYS only:
  kubectl -n fraud-platform get secret fraud-platform-secrets -o jsonpath='{{.data}}' | tr ',' '\n' | cut -d'"' -f2
  # expect the key NAMES above; print no values.

## 4. WSL execution sequence (approval-gated at apply steps)
Step 1 (read-only live inventory - answers "deployed vs missing"):
  kubectl -n fraud-platform get deploy,sts,pods,svc -o wide
  kubectl -n fraud-platform get job
Expected per user status: postgres, kafka (sts), exporter, monitoring present; api/worker/beat/
kafka-consumer/migrate ABSENT (to be deployed now).
Step 2: A1 re-pin (section 2) + fix resources list: `- 12-kafka-topics.yaml` -> `- 12-kafka-topics-fixed.yaml`.
Step 3: A2 secrets presence check (section 3) - stop if any key missing (credential step is
human/user-supplied; never pasted into chat).
Step 4 (dry-run): kubectl apply -k deploy/k8s/eks --dry-run=server
  # expect: only api/worker/beat/kafka-consumer/migrate/redis/monitoring/ingress created;
  # kafka STS + topics Job unchanged or fixed-manifest Job replaces stale one.
Step 5 (apply, approval): kubectl apply -k deploy/k8s/eks
Step 6 (migrate): kubectl -n fraud-platform wait --for=condition=complete job/fraud-platform-migrate --timeout=600s; logs must show alembic -> 0005 (or current head).
Step 7 (rollouts):
  kubectl -n fraud-platform rollout status deploy/fraud-platform-api --timeout=600s        # 2/2
  kubectl -n fraud-platform rollout status deploy/fraud-platform-worker --timeout=600s     # 2/2
  kubectl -n fraud-platform rollout status deploy/fraud-platform-beat --timeout=600s       # 1/1
  kubectl -n fraud-platform rollout status deploy/fraud-platform-kafka-consumer --timeout=600s  # 1/1
Step 8 (generator stays OFF): kubectl -n fraud-platform scale deploy/fraud-transaction-generator --replicas=0

## 5. Per-component verification gates
| Gate | Command / evidence |
| --- | --- |
| API probes | pods Ready (readiness /ready dependency-aware = PG+redis reachable) |
| Worker | liveness celery inspect ping passes; no CRITICAL in logs |
| Beat | exactly 1 Running; beat schedule logs tick (dispatch_outbox every 5s) |
| Kafka consumer | /healthz OK; logs show group fraud-transaction-consumer joined, no broker errors |
| PG connectivity | migrate job complete + api /ready |
| Kafka bootstrap | consumer logs: bootstrap kafka:9092 connected (U8.1 topics deployed + verified 2026-12-22) |
| Databricks auth | api logs show serving client init WITHOUT auth errors (no tokens in logs) |
| Node affinity | get pods -o wide: all app pods on ng-general-2 nodes |
| Image | get deploy -o jsonpath on image: must show 962988651480...@sha256:<U8 DIGEST> |

## 6. Acceptance criteria
Deployments 2/2, 2/2, 1/1, 1/1 all Ready on ng-general-2; migrate job Complete; secrets exist
(keys verified, values never exposed); image digest = U8 ECR; no CrashLoop; ingress NodePort
30080 reachable in-cluster. Paste rollout outputs + pod list as evidence.

## 7. Rollback
kubectl -n fraud-platform delete deploy/fraud-platform-api fraud-platform-worker fraud-platform-beat
fraud-platform-kafka-consumer job/fraud-platform-migrate --ignore-not-found (app-layer only;
PG/Kafka/monitoring untouched). Redis may remain. No PVC/PV involved.
\n

---
## UPDATE 2026-12-22 (second pass - U8.1 COMPLETE + decisions + A1-A4 package)
* U8.1 CLOSED: Job fraud-platform-kafka-topics completed; six topics independently listed - 33
  partitions, RF=3, all partitions led, ISR>=2; KRaft quorum 3 voters, max follower lag 0
  (user-verified evidence). Do NOT recreate topics or re-run the topic Job (a re-apply via the
  overlay is idempotent only).
* Decisions recorded: (1) U8.4 initial validation uses the EKS-side LangGraph agent
  (CHECKPOINT_BACKEND=postgres); (2) Databricks remains responsible for model serving + Vector
  Search; (3) the unavailable Databricks App is NOT redeployed at this stage; (4) all ECR
  references corrected to 962988651480.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform;
  (5) overlay references the verified 12-kafka-topics-fixed.yaml.
* A1-A4 deliverables (all read-back byte-exact): 15-u8-overlay-corrected.yaml (ed7727360093c170151322c6e8c48a6b6b898c4dfc4fc8eebc0813f508ba7a71), 15-u8-kafka-11-corrected.yaml (dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505), 16-u8-secret-readiness.md (db4a4d489526750672f247ce2f5ff335a38c0a3207f59582b4e9255292d5853b), 17-u8-predeployment-validation.md (bef204c496595458544409a02dcfab92e53f043f7c5c71284d3bd94446d1edd8), 18-u8-application-rollout-runbook.md (8c9bf728425a9ca42ae173273ac7615245f33d6db73792cf1eedba3138011cc1).
* The 15-kafka correction is REQUIRED before apply -k: the workspace overlay references
  11-kafka.yaml, whose repo copy is still the broken ORIGINAL; applying it would revert the
  recovered STS (voter ids 1/2/3) and CrashLoop the cluster. The corrected file = applied 06
  manifest + durable kafka-headless publishNotReadyAddresses:true.
* Remaining A4 inputs: fill the fail-closed digest placeholder with the verified U8 ECR digest
  (aws ecr describe-images; if no image, run I4 build+push first), then render gates + dry-run +
  approval per docs 17-18.
