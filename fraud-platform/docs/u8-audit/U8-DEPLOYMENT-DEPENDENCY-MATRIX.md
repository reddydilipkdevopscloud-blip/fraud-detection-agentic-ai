# U8 — Deployment Dependency Matrix

**Audit date:** 2026-12-24 · **Scope:** READ-ONLY deployment readiness audit (Workstream C)
**Environment:** EKS `fraud-platform-sydney` (ap-southeast-2, account 962988651480, k8s v1.37.3, ns `fraud-platform`, 4/4 nodes Ready)
**Sources:** workspace repo trees `fraud-eks-build/fraud-platform` + `fraud-u6-rebuild/fraud-platform`, recovery record `u8-kafka-recovery/` (incl. corrected overlay v4 + rollout runbook doc 18), verified live-state records Dec 22–24. No cluster access was used from this audit session.

---

## 1. Startup sequence (dependency-ordered)

| # | Stage | Manifest(s) | Depends on | Gate before next step |
| --- | --- | --- | --- | --- |
| 0 | Cluster + nodegroup | eksctl (stack `eksctl-fraud-platform-sydney-*`) | IAM operator profile `fraud-platform-new` (Tier A policy), VPC, OIDC provider | STS account == 962988651480; ng-general-2 (m7i-flex.large) min 3 nodes Ready (Kafka quorum needs ≥3) |
| 1 | Add-ons | EBS CSI (IRSA), metrics-server, ingress-nginx (Helm, NodePort 30080) | Cluster | gp3 StorageClass exists; HPA has metrics source; ALB/NLB path decided |
| 2 | Secrets (4) | RUNBOOK.md Stage 3 (manual, values never committed) | Namespace `fraud-platform` (exists; deliberately NOT re-applied — istio-injection label hazard) | All key NAMES present: `fraud-platform-secrets` (7 keys incl. `DATABRICKS_CLIENT_ID`/`DATABRICKS_CLIENT_SECRET` M2M pair — NOT `DATABRICKS_TOKEN`), `fraud-platform-postgres`, `grafana-admin`, `prometheus-scraper-key` |
| 3 | Image | ECR `962988651480.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform` | Build+push (I4); digest captured | `aws ecr describe-images` returns the digest; overlay placeholder filled. **Live worker verified digest: sha256:5ac6f5d6298f811cad12544b414601cda7470bad31501c78b6ea632e04497574** |
| 4 | PostgreSQL | `10-postgres.yaml` (StatefulSet, standalone apply) | Secrets (fraud-platform-postgres), gp3 PVC 10Gi | `pg_isready`; monitor role init on FRESH volume only (`postgres-monitor-init` CM runs only when pgdata empty) |
| 5 | Kafka brokers | `11-kafka.yaml` — **MUST be the corrected copy** (`15-u8-kafka-11-corrected.yaml`, sha256 dd2b736a…) | gp3 PVCs ×3 (10Gi, lost+found init), nodegroup ≥3 nodes | 3/3 brokers Ready; KRaft quorum 3 voters (JSON objects on CurrentVoters line), leader elected, max follower lag 0 |
| 6 | Kafka topics | `12-kafka-topics-fixed.yaml` (once; NEVER re-run — see P0-3) | Brokers healthy | 6 topics / 33 partitions, RF=3, ISR≥2, all led (verified complete 2026-12-22 — no rerun) |
| 7 | Redis | `09-redis.yaml` (base) + gp3 PVC patch | Secrets not needed; /data writable by uid 999 (fsGroup or one-time chown B2) | `redis-cli ping` → PONG; AOF enabled |
| 8 | Migrations | `05-migrate-job.yaml` — **ONLY when a NEW alembic revision exists** | PG reachable (wait-for-postgres init gate) | Schema at head. **Live = 0005_kafka_events, verified — rerun PROHIBITED** |
| 9 | App deployments | `03-api`, `04-worker` + `04-beat`, `16-kafka-consumer` (overlay) | PG, Redis, Secrets, image digest, Databricks plane reachable | api 2/2, worker 2/2, beat 1/1, consumer 1/1; api `/ready` 200; worker `celery inspect ping`; consumer group ACTIVE (not merely pod Ready) |
| 10 | Transaction generator | `15-transaction-generator.yaml` | Kafka, image, config+secret env | **replicas = 0 at all times unless a test explicitly enables it** (manifest default is 1 — overlay F10 patch pins 0) |
| 11 | Monitoring | `13-monitoring.yaml`, `17-pdb.yaml` (standalone), `18-kube-state-metrics.yaml` (standalone, FIXED v2.13 file), `prometheus-alerts`/`grafana-*` CMs | NetPols, `prometheus-scraper-key`, `grafana-admin`, writable PVC mounts (uid 65534 / 472) | Prometheus targets ALL UP (13 incl. kube-state-metrics); Grafana `/api/health`; PDBs present |
| 12 | Exposure | `14-ingress-eks.yaml` (nginx, no host, no TLS) + HPA | ingress-nginx NodePort 30080 | Reachability check; real hostname + TLS = pending decisions |
| 13 | E2E gates | 10-txn smoke (Phase C, approval-gated) → 20k load (U8.6, approval-gated) | 9–12 green + consumer active + beat fixed | 10/10 rows, DLQ=0, lag 0; then 20000/20000 batches |

## 2. Per-service dependency map

| Service | Kind / replicas | Needs at runtime | Provides |
| --- | --- | --- | --- |
| **PostgreSQL** `fraud-platform-postgres` | STS 1 (postgres:16-alpine, gp3 10Gi) | gp3/EBS CSI; secrets (user/pass/db/monitor) | Audit/transaction store; alembic schema; LangGraph HITL checkpoints (`FRAUD_CHECKPOINT_BACKEND=postgres`); monitor role for exporter |
| **Redis** `fraud-platform-redis` | Deploy 1, Recreate (redis:7-alpine, AOF, PVC 1Gi) | /data writable by 999 | Celery broker (`redis://redis:6379/0`) + result backend (`/1`) |
| **Kafka** `fraud-platform-kafka` | STS 3, KRaft (apache/kafka:3.9.0, cluster id 5L6g3nShT…, RF=3/minISR=2, Parallel mgmt, publishNotReadyAddresses) | 3 nodes (1/1/1 spread), PVCs | 6 topics; bootstrap `kafka:9092`; consumer group `fraud-transaction-consumer` |
| **Fraud API** `fraud-platform-api` | Deploy 2, Rolling (uvicorn :8000) | PG (FRAUD_DATABASE_URL), Redis, Databricks **Model Serving** via M2M OAuth (client 509f6d0d…, SP fraud-platform-eks, CAN_QUERY), Vector Search, API keys | `/v1/transactions` ingestion; `/health` `/ready`; `/metrics` (C2 bearer) |
| **Worker** `fraud-platform-worker` | Deploy 2 (celery --concurrency=2) | Redis broker/backend, PG, serving, VS, checkpoint store | scoring/decision pipeline; `:9808` metrics (prom-multiproc dir) |
| **Celery Beat** `fraud-platform-beat` | Deploy 1, Recreate | Redis, PG, **writable schedule file** (`-s /tmp/celerybeat-schedule` + fsGroup 10001 + tmp volume — live predates fix, 0/1) | periodic task schedule |
| **Kafka consumer** `fraud-platform-kafka-consumer` | Deploy 1, Rolling maxUnavailable 0 | Kafka (FRAUD_KAFKA_ENABLED=true scoped), **API :8000** (HttpApiTransactionSink POST /v1/transactions), PG, secrets | drains raw topic → pipeline; `:9810` metrics; DLQ publisher |
| **Transaction generator** `fraud-platform-transaction-generator` | Deploy 1 (**desired 0**), Recreate | Kafka (enabled true), config+secret, /tmp cursor emptyDir | synthetic PaySim traffic 25tps; `:9810` metrics |
| **Databricks serving** `fraud-detection-serving` | Endpoint (id 7dd7f5f952bd4cc79bd184ba4b713169), model `fraud_detection.ml_models.fraud_random_forest` v1, scale-to-zero | UC SP token exchange (M2M) | fraud scoring; **cold start 60–120s after idle** (expected, not a fault) |
| **Vector Search** `fraud-rag-vs-endpoint` + index `fraud_detection.rag.fraud_detectionrag` | Endpoint ONLINE, HYBRID index 5030 rows | Databricks plane | RAG retrieval (`FRAUD_RAG_NUM_RESULTS=5`) |
| **Databricks agent app** `fraud-detection-agent` | App RUNNING (deployment 01f1febb…, Lakebase `fraud-agent-checkpoints` production branch + read replica) | Lakebase PG | LangGraph agent plane, M2M scope `fraud-agent-caller` |
| **Prometheus** | Deploy 1 + PVC 10Gi + SA/Role (pod discovery) | writable /prometheus (uid 65534), scraper key, netpol allows | 13 scrape targets incl. KSM; 21 alert rules (2 groups) |
| **Grafana** | Deploy 1, Recreate + PVC 5Gi (uid 472) | Prometheus :9090, `grafana-admin`, writable /var/lib/grafana | 5 provisioned dashboards + alerting |
| **kube-state-metrics** | Deploy 1 (v2.13.0, ClusterRole read-only, no secrets) | FIXED manifest (`--resources=…`, /readyz on :8081) | KubePodCrashLooping / KubeNodeNotReady rules |
| **node-exporter** | DS (v1.8.2, hostPath /proc /sys /) | nodes | per-node utilization |

## 3. Cross-plane boundary

* EKS pods never hold AWS credentials; Databricks access is OAuth M2M client credentials in `fraud-platform-secrets` (never a PAT; never `DATABRICKS_TOKEN`).
* The Databricks plane (serving, VS, agent app, Lakebase, telemetry job 34256837434147 — currently PAUSED) is account-independent and verified healthy (Dec 23); it is NOT a deployment dependency to rebuild, only a connectivity dependency for EKS pods.

## 4. Shutdown / roll-back order (mirror)

Generator → consumer → beat → worker → api → monitoring (Grafana→Prometheus→KSM) → Redis → Kafka (never delete STS/PVCs) → Postgres (never delete STS/PVCs). PVCs and StatefulSets are never deleted in any rollback; Deployment specs restore from snapshots (runbook doc 18 §6).
