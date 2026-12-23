# U8 — Deployment Readiness Report

**Audit date:** 2026-12-24 · **Workstream C: READ-ONLY deployment readiness audit**
**Environment:** AWS account 962988651480 · ap-southeast-2 · EKS `fraud-platform-sydney` · k8s v1.37.3 · ns `fraud-platform` · 4/4 nodes Ready · Genie handles live deployment; this audit is independent and read-only.

**Method:** No cluster, AWS, or Databricks access from this session. All findings come from direct reads of the workspace repository copies (`fraud-eks-build/fraud-platform` — newest build tree; `fraud-u6-rebuild/fraud-platform` — git tree), the U8 recovery record (`u8-kafka-recovery/`, 52 artifacts incl. the corrected overlay v4 and rollout runbook), and cross-checks against user-verified live-state records from Dec 22–24. No source, cluster, AWS, Databricks, or secret object was modified; no scripts were executed; secret values were never read (key names and non-secret identifiers only).

---

## 1. Repository audit

* **Three sources of truth coexist:** the build tree (has U7.2–U7.4 files: 15-transaction-generator, 16-kafka-consumer, 12-kafka-topics-**fixed**, 17-pdb, 18-kube-state-metrics), the git tree (stops at 14; missing all U7.2+ overlay files), and the WSL repo `~/fraud-kafka-u73-feature-build` (where the live deploy lineage actually ran). The authoritative *corrected* artifacts (overlay v4, corrected 11-kafka, fixed topics file) live only in `u8-kafka-recovery/`.
* **Overlay structure (build tree):** base `deploy/k8s/00–09` + EKS overlay `10–16` via kustomize. Deliberate exclusions: 00-namespace (istio-injection label hazard), 02-secrets template, 08-ingress-hpa (superseded by 14-ingress-eks). `17-pdb` and `18-kube-state-metrics` are standalone-apply files, NOT in the resources list.
* **Dockerfile:** one multi-role image (python:3.12-slim, uid 10001, HEALTHCHECK, CMD = uvicorn api) — api/worker/beat/migrate/generator/consumer differ only by command. Third-party images compose-verbatim pinned by tag.
* **ConfigMaps:** `fraud-platform-config` (17 keys: environment, log level, scoring provider=serving, endpoint names, redis broker/backend URLs, queue name, checkpoint backend=postgres, RAG index + num results, LLM endpoint name, policy thresholds). Prometheus/Grafana content is generated into CMs (alerts, datasource, 5 dashboards, alerting).
* **Secrets:** 4 Secrets created by RUNBOOK (never committed): `fraud-platform-secrets` (7 keys — DB URL, API/reviewer/metrics key lists, DATABRICKS_HOST, **DATABRICKS_CLIENT_ID/CLIENT_SECRET** M2M pair), `fraud-platform-postgres`, `grafana-admin`, `prometheus-scraper-key`. Template 02 is stale (still `DATABRICKS_TOKEN`).
* **Services/PVCs/SAs:** ClusterIP services for api, postgres, redis, kafka + headless, exporters, prometheus, grafana, KSM. PVCs: pgdata 10Gi, kafka data ×3 10Gi, redis-data 1Gi, prometheus-data 10Gi, grafana-data 5Gi — all gp3. SAs: `fraud-platform` (zero permissions by design, token automount disabled on app workloads — migrate Job is the exception), `prometheus` (namespaced pod reader), `kube-state-metrics` (read-only ClusterRole, no secrets access).
* **Verdict:** manifests are complete and internally coherent for the DEPLOYED system, but the repo overlay does NOT represent the live cluster (P0-1..P0-4 in the Issues log). The repo cannot currently reproduce the deployment.

## 2. Image audit

| Workload | Repo image reference | Assessment |
| --- | --- | --- |
| Fraud API | `fraud-platform:latest` → kustomize images transformer → **523109313332…@sha256:ad9a02ab…** | OLD account + stale digest. Live: new-account ECR; worker verified `sha256:5ac6f5d6…` (Dec 23 rollout); api/beat live digests to be re-captured by battery A1. |
| Worker | same image | Same pin; live worker re-deployed worker-only on `5ac6f5d6` incl. worker metrics fix. |
| Celery Beat | same image | Same pin; live 0/1 (P1-1). |
| Kafka Consumer | same image | Same pin; live 1/1 (group membership unverified — P1-5). |
| Transaction Generator | same image | Same pin; **must stay replicas 0** — manifest default is 1 (P0-4/F10). |
| Infra/monitoring | postgres:16-alpine, redis:7-alpine, apache/kafka:3.9.0, prom/prometheus:v3.1.0, grafana 11.4.0, exporters, node-exporter v1.8.2, KSM v2.13.0 | tag-pinned, no old-account references. Repo `13-monitoring.yaml` still carries the underscore `postgres_exporter` image and `command:`-form node-exporter — both superseded by live RC-007 patches (P1-6, P1-3). |

**No `962988651480` reference exists anywhere in the repo files; the old account appears only in the two kustomizations and twice in RUNBOOK.md.** The only apply-ready overlay (v4, in the recovery folder) has the new account URI but an unfilled digest placeholder.

## 3. Configuration audit

* **PostgreSQL:** StatefulSet 1, postgres:16-alpine, PGDATA subdirectory (lost+found avoidance), gp3 10Gi, credentials from `fraud-platform-postgres` incl. least-privilege `fraud_monitor` role (pg_monitor only, init on fresh volumes only), pg_isready probes, netpol allow 5432 from ns pods. **No backup mechanism** (P2-8). Schema verified at head `0005_kafka_events` — migrate Job must never re-run unless a new revision exists.
* **Redis:** 7-alpine, AOF on, PVC redis-data 1Gi gp3, uid 999, netpol allow 6379. `/data` mount-root ownership is the standing crashloop risk (P1-7).
* **Kafka:** 3-broker KRaft (fixed cluster id, RF=3/minISR=2, auto-create disabled, 512m heap, per-broker 10Gi gp3, lost+found rmdir init, topology spread 1/1/1, exporter v1.57.0). **Corrected manifest required** (P0-2): Parallel pod management, publishNotReadyAddresses, voter ids 0/1/2, plural listener env. Topics complete and verified — never re-run the topics Job (P0-3).
* **Databricks Model Serving:** `FRAUD_SCORING_PROVIDER=serving` + endpoint `fraud-detection-serving` (verified READY Dec 23, id 7dd7f5f9…, model `fraud_detection.ml_models.fraud_random_forest` v1, scale-to-zero). EKS auth = **M2M OAuth client credentials** (client id 509f6d0d…, SP fraud-platform-eks, CAN_QUERY) — secrets template still says PAT token (P2-6). Cold start 60–120s after idle is expected behavior.
* **Databricks Vector Search / RAG:** endpoint `fraud-rag-vs-endpoint` ONLINE; index `fraud_detection.rag.fraud_detectionrag` HYBRID, 5030 rows; config `FRAUD_RAG_INDEX_NAME` + `FRAUD_RAG_NUM_RESULTS=5` (read-only queries).
* **LangGraph:** `FRAUD_CHECKPOINT_BACKEND=postgres` (durable HITL checkpoints; worker runs the graph, api resumes on review decisions); Databricks agent app `fraud-detection-agent` RUNNING on Lakebase `fraud-agent-checkpoints` (primary + read replica healthy).
* **Kafka knobs:** `FRAUD_KAFKA_ENABLED=false` platform-wide in ConfigMap; overridden to `true` ONLY on generator + consumer via explicit env. Bootstrap `kafka:9092`.

## 4. Security audit

* **RBAC/IAM:** least-privilege by construction — app SA has an empty, unbound Role (no K8s API access; dead object P2-10); Prometheus has a namespaced get/list/watch on pods/services/endpoints; KSM has read-only ClusterRole with no secrets access. No IRSA for app workloads; pods reach Databricks via OAuth M2M, not AWS credentials. Old account 523109313332 never accessed (standing rule).
* **Container securityContexts:** fully hardened — api, generator, consumer, KSM (uid 10001/65534, non-root, no privilege escalation, drop ALL, seccomp RuntimeDefault, read-only rootfs, tmp emptyDir). Partial — worker/beat (no drop/seccomp/RO-rootfs), kafka (uid 1000 + fsGroup 1000, no APE), redis (uid 999). Absent — prometheus, grafana, redis/pg/kafka exporters. Postgres runs root-entrypoint by documented design. Migrate Job has none + token automount not disabled (P2-1, P2-10).
* **NetworkPolicies:** namespace-wide default-deny ingress with explicit allows (api ← ingress-nginx/consumer/Prometheus; redis/postgres/kafka ← ns pods; exporters/workers/streaming ← Prometheus). **No egress policies** (P2-3). Base-level Istio/nginx ingress ambiguity is deliberately defused by the overlay exclusions (P2-11).
* **Secret management:** manual runbook creation with openssl-generated values, never committed, never printed; scraper key = one of the metrics keys; Kafka PLAINTEXT (no Kafka secrets by design). No vault/sealed-secrets/sops layer (acceptable for this stage, P3-class). Template drift vs M2M contract is P2-6.

## 5. Readiness verdict

| Area | Live state | Repo-redeployable? |
| --- | --- | --- |
| PostgreSQL + schema | 1/1, head 0005 | Yes (10-postgres self-contained) |
| Kafka + topics | 3/3 quorum healthy, topics verified | **Only with corrected 11-kafka** (P0-2); topics never re-run (P0-3) |
| Redis | 1/1 (verify /data perms P1-7) | Yes, with ownership remediation |
| Fraud API | 2/2, /ready OK (Dec 23) | Only after overlay re-pin (P0-1) |
| Workers | 2/2 on 5ac6f5d6 | Only after overlay re-pin |
| Celery Beat | **0/1 — P1-1** | Repo base carries the fix; live patch gated (C2) |
| Kafka consumer | 1/1 (group active? P1-5) | Only after overlay re-pin |
| Generator | 0 (correct) | Repin + keep F10 pin 0 (P0-4) |
| Monitoring | Prometheus UP 12/12 targets (KSM target missing — P1-3/P1-4); Grafana crashloop (P1-2); KSM crashloop (fixed file pending apply) | Partially — repo monitoring files are pre-RC-007 state (P1-6) |
| Databricks plane | Serving READY, VS ONLINE, agent app RUNNING, Lakebase healthy | Account-independent — not a rebuild dependency |

## 6. Final acceptance

1. **What is deployment-ready:** the live core platform — Postgres, Kafka (3/3 + verified topics), Redis, API 2/2, workers 2/2 (new-account digest), consumer 1/1, exporters, PDBs, network policies, the full Databricks plane, and a complete (if scattered) manifest set with the corrected overlay v4 + gated rollout runbook ready to use.
2. **What is missing:** beat fix (P1-1), Grafana (P1-2), KSM re-apply + Prometheus CM (P1-3/P1-4), consumer-group confirmation (P1-5), the overlay re-pin to the new account/digest (P0-1), corrected 11-kafka placement (P0-2), and repo/overlay reconciliation of the RC-007 monitoring fixes (P1-6). Ingress TLS/hostname and PG backups remain open decisions.
3. **What can break deployment:** any `kubectl apply -k` from either repo tree (P0-1 image reversion + P0-2 Kafka crashloop + P0-3 broken topics Job + P0-4 migrate-Job/generator re-introduction); applying u74-deployment.sh (P2-5 stale KSM heredoc); re-running the migrate or topics Jobs; scaling the generator above 0 without a test run-id.
4. **What Genie needs to know:** NEVER `apply -k` from the repo kustomization until re-pinned to 962988651480 + a verified digest; corrected Kafka manifest must be placed over 11-kafka.yaml before any overlay flow; 17/18 apply standalone (`-f`); the fixed KSM file (sha 7bcf5879…) still needs its live re-apply; generator stays 0; Databricks cold start 60–120s is expected; EKS auth is M2M OAuth (not tokens); all live remediations are staged, gated, and approval-based — see the Remediation Checklist.
5. **What can be worked on independently (no cluster interaction):** all P2/P3 repo housekeeping — overlay re-pin preparation, 13-monitoring image sync, secrets-template correction, u74 script refresh, RUNBOOK rewrite, securityContext hardening drafts, and consolidation of the three repo trees. These change no cluster, AWS, or Databricks state.

**Companion documents:** [U8-DEPLOYMENT-DEPENDENCY-MATRIX.md](#file-309133738636484) · [U8-DEPLOYMENT-ISSUES.md](#file-309133738636483) · [U8-REMEDIATION-CHECKLIST.md](#file-309133738636486)
