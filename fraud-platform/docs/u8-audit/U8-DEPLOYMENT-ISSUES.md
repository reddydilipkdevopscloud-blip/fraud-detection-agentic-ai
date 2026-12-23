# U8 — Deployment Issues Log

**Audit date:** 2026-12-24 · **READ-ONLY audit** — nothing was modified, deployed, restarted, or executed. All findings verified by direct file reads (repo trees `fraud-eks-build`, `fraud-u6-rebuild`, record folder `u8-kafka-recovery`) and cross-checked against verified live-state records (Dec 22–24).

Classification: **P0** deployment blocker · **P1** critical · **P2** improvement · **P3** optional.

---

## P0 — Deployment blockers (a fresh `kubectl apply -k` from the repo as-is would fail or destroy the recovered cluster)

| ID | Issue | Evidence | Impact |
| --- | --- | --- | --- |
| P0-1 | **kustomization.yaml pins the OLD AWS account + a stale digest** in BOTH repo trees: `newName: 523109313332.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform`, `digest: sha256:ad9a02ab…`. No reference to `962988651480` or the live digest `5ac6f5d6…` exists in any repo file. RUNBOOK.md pins the same old URI twice. | kustomization.yaml (both trees) images block; RUNBOOK.md header + Stage 0.5 | `apply -k` reverts every app workload image to an unreachable/old-account ECR digest → ImagePullBackOff cluster-wide. Standing rule: **NEVER `apply -k` until re-pinned.** |
| P0-2 | **11-kafka.yaml is still the broken RC-006 original** in both trees: `KAFKA_CONTROLLER_QUORUM_VOTERS=1@/2@/3@` (mismatches ordinal-derived NODE_ID 0/1/2), singular `KAFKA_CONTROLLER_LISTENER_NAME`, `podManagementPolicy: OrderedReady` (fresh 3-voter quorum deadlock), kafka-headless missing `publishNotReadyAddresses: true`. Corrected copy exists (`u8-kafka-recovery/15-u8-kafka-11-corrected.yaml`, sha256 dd2b736a…) but is NOT placed over the repo file. | Direct read of both 11-kafka.yaml copies vs corrected file | Applying the overlay would revert the live recovered StatefulSet → full Kafka crashloop, quorum loss, minISR=2 unsatisfiable. Per standing user directive: reported as hazard only; repo file not modified. |
| P0-3 | **12-kafka-topics.yaml (original) has two latent defects and is the file referenced by both kustomizations**: (a) quorum gate greps `VoterId` rows that never appear in Kafka 3.9 `--status` output → Job dies "expected >= 3 voters, saw 0"; (b) the `scripts` ConfigMap volume is **not mounted** in the Job container. The fixed copy `12-kafka-topics-fixed.yaml` (CurrentVoters JSON counting, volume mounted) exists but is referenced by no overlay. Additionally, topics are ALREADY created + verified (6 topics/33 partitions/RF=3/ISR≥2, 2026-12-22) — a re-run is prohibited (TTL deletion → re-apply recreates and reruns the Job; surviving Job spec is immutable → apply fails). Corrected overlay v3+ removed the topics Job from resources entirely. | Both 12-kafka-topics* files read in full; corrected overlay v4 header | Topics Job must never be re-applied; the repo overlay as-is would deploy a Job that cannot succeed. |
| P0-4 | **Overlay drift — the repo kustomization does not represent the deployed system.** Corrected overlay v4 (`15-u8-overlay-corrected.yaml`) differs from both repo kustomizations: new account + `<U8-APP-DIGEST-REPLACE-BEFORE-APPLY>` placeholder; **excludes** the migrate Job (schema verified at head `0005_kafka_events`; rerun prohibited) and the topics Job; **adds** F2 worker prom-multiproc emptyDir, F3 beat tmp, F4 fsGroup (redis 999/prometheus 65534/grafana 472), F6 node-exporter command→args, **F10 generator replicas pinned 0** (manifest default is 1). Repo kustomization would re-introduce the migrate Job and run the generator at 25tps uncontrolled. | Corrected overlay v4 read in full; repo kustomizations read in full | Repo cannot currently reproduce the live cluster; every apply must go through the corrected-overlay + pre-placement flow (runbook doc 18 §0 preconditions). |

## P1 — Critical (live incidents or reversion hazards pending gated fixes)

| ID | Issue | Evidence | Impact |
| --- | --- | --- | --- |
| P1-1 | **Beat 0/1 live** — live spec predates the U7.4 durable fix (no `-s /tmp/celerybeat-schedule`, no fsGroup 10001) → relative `celerybeat-schedule` resolves to root-owned `/app` → EACCES crash. Repo base 04-worker-deployment.yaml carries the full fix (flag + fsGroup). C2 patch `u8-beat-patch.sh` (sha256 f1ec92c3…) delivered, **NOT executed** (gated on R2 evidence + user go). | Live evidence Dec 23 (A6 pending); repo base read | No scheduled tasks until patched; blocks Phase C smoke. |
| P1-2 | **Grafana CrashLoopBackOff** — `/var/lib/grafana` PVC mount root `root:root 0755` vs image uid 472; **plus live Deployment selector drifts from repo 13-monitoring.yaml** (immutable `spec.selector` — B1 inspection script must adapt to the LIVE selector, not the repo's). G2 single non-recursive `chown 472:472` gated on B1 rev3 inspection. | Dec 23 G1 adjudication; repo file read | No dashboards/alert UI until fixed. |
| P1-3 | **Prometheus prometheus-config ConfigMap is STALE live** — matches the intermediate revision (has fraud-kafka-streaming job, lacks kube-state-metrics job). Repo 13-monitoring.yaml is current (KSM job present, synced Dec 24). Operator runbook delivered (apply CM → rollout restart prometheus → verify 13 targets), **NOT executed**. | Dec 24 KSM-scrape-fix session; live 12/12 targets UP, KSM target absent | KSM metrics (KubePodCrashLooping / KubeNodeNotReady) invisible even after KSM is fixed. |
| P1-4 | **kube-state-metrics live CrashLoopBackOff** — the version applied used v2.13-invalid flags (`--metric-*` booleans) + readiness on wrong port. FIXED file exists in BOTH workspace copies (args `--resources=deployments,statefulsets,pods,nodes,jobs,poddisruptionbudgets,horizontalpodautoscalers`, telemetry port 8081, sha256 7bcf5879…) with dry-run command issued; **NOT re-applied live**. Also still absent from both kustomization resource lists (applied standalone by design). | Dec 24 KSM diagnosis session; 18-kube-state-metrics.yaml read | KSM down; two critical alert rules cannot fire. |
| P1-5 | **Consumer group membership unverified** — Phase A A5 returned MALFORMED lag evidence; candidate cause: banner `Consumer group … has no active members` (pod Ready ≠ Kafka consumer loop alive). R1 discriminator evidence pending (`--describe --group --state/--members`, logs). | Dec 23 adjudication | If confirmed, the pipeline silently stops draining `fraud.transactions.raw`; blocks Phase C and 20k. |
| P1-6 | **New reversion hazard found by this audit: overlay v4 lacks a postgres-exporter image fix.** Live postgres-exporter was patched (RC-007 P1) from `prometheuscommunity/postgres_exporter:v0.15.0` (underscore) to `prometheuscommunity/postgres-exporter:v0.15.0` (hyphen); repo 13-monitoring.yaml still carries the **underscore** form and corrected overlay v4 contains **no** patch for it. Even a correctly re-pinned overlay apply would revert this live fix. | 13-monitoring.yaml line 356 read this audit; v4 patch list read in full; RC-007 executor IMG_OLD/IMG_NEW record | Future apply -k re-breaks postgres-exporter (the exact failure P1 already remediated once). |
| P1-7 | **Redis /data ownership risk** — PVC `redis-data` mount root `root:root 0755` vs uid 999; B2 remediation (exactly one non-recursive `chown 999:999 /data` via temp fix pod) approved in scope within rev42 executor, execution state not re-verified this audit. Live Redis was 1/1 in the last verified inventory. | RC-007 rev42 header; 45/46 investigation scripts | Redis crashloop risk on pod recreation with a fresh mount ownership state. |

## P2 — Improvements

| ID | Issue | Evidence |
| --- | --- | --- |
| P2-1 | Container securityContext gaps: worker & beat lack `capabilities.drop[ALL]`, `seccompProfile`, `readOnlyRootFilesystem`; redis lacks them too plus any pod fsGroup; prometheus & grafana have NO securityContext in repo; redis/postgres/kafka exporters have none. (api, generator, consumer, kafka broker, KSM are fully hardened.) | Base 03/04/09 + 13 reads |
| P2-2 | Probes: worker missing readiness + startup probes; beat has NO probes of any kind; redis no startup probe. | Base 04/09 reads |
| P2-3 | No egress NetworkPolicies anywhere — egress unrestricted (comment in 07 claims it is "allowed" only by absence). | 07-networkpolicy read |
| P2-4 | Ingress exposure is dev-grade: no TLS, no pinned host (wildcard), NodePort 30080; real hostname/TLS pending DNS decision. | 14-ingress-eks.yaml read |
| P2-5 | `u74-deployment.sh` embeds the OLD broken KSM heredoc (per-resource booleans, single port) — re-running the script would overwrite the FIXED 18-kube-state-metrics.yaml on disk. | u74 script read (Stage 2 heredoc) vs fixed file |
| P2-6 | `02-secrets.template.yaml` is stale vs the live auth contract: lists `DATABRICKS_TOKEN`; live uses `DATABRICKS_CLIENT_ID`/`DATABRICKS_CLIENT_SECRET` (M2M OAuth, doc 16 F5). Template must not drive readiness checks. | Template + doc 16 reads |
| P2-7 | Demo/dev leftovers in shipped config: `FRAUD_POLICY_VERSION=demo-v1` in the production ConfigMap; `.env.example` defaults `FRAUD_SCORING_PROVIDER=mock`; RUNBOOK documents a dev-only `FRAUD_ALLOW_MOCK_IN_PRODUCTION` escape hatch. | 01-configmap / .env.example reads |
| P2-8 | PostgreSQL has **no backup mechanism** (RUNBOOK honesty note) — synthetic + review data only, but review threads are durable state. | RUNBOOK read |
| P2-9 | RUNBOOK.md is stale for U8: documents the old-account digest twice, instructs `apply -k` with the migrate Job flow, and installs metrics-server from a `/releases/latest/` URL. | RUNBOOK read |
| P2-10 | Dead RBAC object: Role `fraud-platform-none` (empty rules) defined but never bound. Migrate Job is the only workload without `automountServiceAccountToken: false` and without any securityContext. | 06-rbac / 05-migrate reads |
| P2-11 | Postgres probes hardcode `-U fraud -d fraud-platform` — couples manifests to runbook secret values; `10-istio-gateway.yaml` is referenced by the namespace manifest but absent; dual nginx/Istio ingress story unresolved (deliberately excluded from overlay). | 10-postgres / 00-namespace reads |
| P2-12 | Source-of-truth fragmentation: three trees (build tree `fraud-eks-build` — newest; git tree `fraud-u6-rebuild` — missing 15/16/17/18/12-fixed entirely; WSL repo `~/fraud-kafka-u73-feature-build`) plus the recovery folder holding the authoritative corrected artifacts. | Directory inventories this audit |
| P2-13 | Databricks telemetry sync job (34256837434147) remains PAUSED — platform telemetry not flowing to UC (U7.7 state; resume is a separate decision). | Verified live records Dec 23 |

## P3 — Optional

| ID | Issue | Evidence |
| --- | --- | --- |
| P3-1 | Third-party images are tag-pinned, not digest-pinned (postgres:16-alpine, redis:7-alpine, apache/kafka:3.9.0, prom/grafana/exporter tags, busybox:1.36) — supply-chain/rate-limit exposure; consider digest pinning or ECR pull-through mirrors. | All manifest reads |
| P3-2 | Grafana datasource `uid: prometheus` exists only in the EKS-local copy; upstreaming to the repo datasource file pending (noted in file header). | grafana-datasource-eks.yaml read |
| P3-3 | HPA lacks stabilization/behavior fields; custom-metrics scaling deferred (Phase 11 comment). | 14-ingress-eks.yaml read |
| P3-4 | No Alertmanager receiver / notification channel configured for the 21 alert rules. | alerts.yml read |
| P3-5 | postgres-exporter `DATA_SOURCE_URI` uses `sslmode=disable` (in-cluster by design; note for any future external scrape). | 13-monitoring read |
| P3-6 | `11-kafka.yaml` header comment still describes the kafka runtime as having "NO production entrypoint in the image today" — stale vs the U7.2 producer/consumer entrypoints deployed by 15/16. | 11-kafka.yaml header comment read |

---

**Counts:** P0 ×4 · P1 ×7 · P2 ×13 · P3 ×6.

No secret values were read, printed, or stored at any point in this audit. Key NAMES and non-secret identifiers (hostnames, client IDs, digests, cluster IDs) only.
