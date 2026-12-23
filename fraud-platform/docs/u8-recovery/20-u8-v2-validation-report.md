# U8 v2 Package - Targeted Validation Report (2026-12-22, validation-only; zero cluster operations)

## 1. Scope and method
Six artifacts reviewed: 15-u8-overlay-corrected.yaml (v2 at review start -> v3 after correction),
15-u8-kafka-11-corrected.yaml, 16-u8-secret-readiness.md, 17-u8-predeployment-validation.md,
18-u8-application-rollout-runbook.md, 19-u8-a1-a4-corrections-change-report.md.
Method: every JSON Patch operation in the overlay was mechanically applied to the PARSED base
manifests (01-configmap, 03-api, 04-worker [worker+beat], 09-redis, 13-monitoring, 15-generator,
16-kafka-consumer) with strict RFC 6902 semantics (add on an existing key REPLACES), then the
kustomize images transformer (matches by IMAGE name) and namespace transform were applied, and the
rendered result was deep-diffed against the original. No kubectl/kustomize binary exists in the
session - the rendering is a semantic simulation of patches/images/namespace (configMapGenerator
outputs are not patch-safety-relevant; their file sources were previously verified present).
Reproduce full rendered bytes WSL-side: kubectl kustomize deploy/k8s/eks --load-restrictor LoadRestrictionsNone.

## 2. Check results
| # | Check | Verdict |
| --- | --- | --- |
| 1 | Worker volumeMounts add: base ABSENT -> created [prom-multiproc]; no existing mount lost | PASS |
| 2 | Worker volumes add: base ABSENT -> created [prom-multiproc emptyDir] | PASS |
| 3 | Worker env add: base env ABSENT (envFrom only; envFrom path untouched) -> created [PROMETHEUS_MULTIPROC_DIR=/tmp/prom-multiproc] | PASS |
| 4 | Worker ports add (9808): base ports ABSENT -> created | PASS |
| 5 | Beat volumeMounts/volumes add: base ABSENT -> created [beat-tmp @ /tmp]; existing pod fsGroup 10001 preserved | PASS |
| 6 | Redis pod securityContext add: base ABSENT -> created {fsGroup: 999}; container securityContext (runAsUser 999) untouched | PASS |
| 7 | Prometheus pod securityContext add: base ABSENT -> {fsGroup: 65534} | PASS |
| 8 | Grafana pod securityContext add: base ABSENT -> {fsGroup: 472} | PASS |
| 9 | Generator replicas replace 1->0: the ONLY replace op; intended (F10) | PASS |
| 10 | Affinity adds (api/worker/beat/generator/consumer): affinity key ABSENT in ALL five base pod templates -> created; api topologySpreadConstraints preserved | PASS |
| 11 | ConfigMap patch: per-key /data/FRAUD_KAFKA_ENABLED + /data/FRAUD_KAFKA_BOOTSTRAP_SERVERS; ALL existing data keys preserved | PASS |
| 12 | redis-data PVC +spec.storageClassName: gp3: base key ABSENT; patch carried from the previous-account overlay (PRESERVED per objective); LIVE immutability gate added (doc 17 s3.5) | PASS w/ GATE |
| 13 | Images transformer: matches image name 'fraud-platform' -> api/worker/beat/kafka-consumer/transaction-generator containers rewritten to 962988651480...@sha256:<placeholder>; kafka (apache/kafka:3.9.0), postgres, redis, prometheus, grafana, exporters, node-exporter, busybox init images UNTOUCHED | PASS |
| 14 | No patch targets the Kafka STS, postgres, or any Databricks-plane resource (14 patches: 5 affinity, worker port+env, worker mounts, config keys, redis-data PVC, 3 fsGroup, beat mounts, generator replicas) | PASS |
| 15 | migrate Job absent from overlay (F8; schema at 0005_kafka_events) | PASS |
| 16 | Topics Job behavior in apply scope | FAIL -> CORRECTED (overlay v3; see s4) |
| 17 | Rollback correctness (v2 section 6) | FAIL -> CORRECTED (doc 18 s6; see s5) |
| 18 | Digest placeholder retained as explicit blocker; no invented value | PASS |
| 19 | Broker-2 blocker retained; no invented status | PASS |

## 3. Exact original -> rendered comparisons (per-path; only changed paths listed)
* ConfigMap fraud-platform-config: + data/FRAUD_KAFKA_BOOTSTRAP_SERVERS=kafka:9092, + data/FRAUD_KAFKA_ENABLED=false. All other keys byte-identical.
* Deployment fraud-platform-api: + spec.template.spec.affinity (nodeAffinity ng-general-2, both label forms); containers[api].image fraud-platform:latest -> 962988651480.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform@sha256:<placeholder>. topologySpreadConstraints, env, probes, resources, securityContext, Service: UNCHANGED.
* Deployment fraud-platform-worker: image rewrite; + containers[worker].ports[9808]; + containers[worker].env[PROMETHEUS_MULTIPROC_DIR]; + volumeMounts[prom-multiproc @ /tmp/prom-multiproc]; + volumes[prom-multiproc emptyDir]. command, probes, resources, securityContext, envFrom: UNCHANGED.
* Deployment fraud-platform-beat: image rewrite; + volumeMounts[beat-tmp @ /tmp]; + volumes[beat-tmp emptyDir]. pod fsGroup 10001, command, Recreate strategy: UNCHANGED.
* Deployment fraud-platform-kafka-consumer: + affinity; image rewrite. All else UNCHANGED.
* Deployment fraud-platform-transaction-generator: spec.replicas 1 -> 0; + affinity; image rewrite. All else UNCHANGED.
* Deployment fraud-platform-redis: + pod securityContext {fsGroup: 999}. PVC redis-data: + spec.storageClassName: gp3. Container securityContext/volumes/strategy: UNCHANGED.
* Deployment fraud-platform-prometheus: + pod securityContext {fsGroup: 65534}.
* Deployment fraud-platform-grafana: + pod securityContext {fsGroup: 472}.
* UNTOUCHED everywhere: kafka STS/Services (11-kafka = live-applied 06 + publishNotReadyAddresses only; cluster id/voters/listeners/PVC definitions byte-preserved), postgres, redis-exporter, postgres-exporter, node-exporter DaemonSet, all NetworkPolicies, Roles/Bindings, Services, prometheus-data/grafana-data PVCs (already gp3).

## 4. Topics Job handling (revised - F2 of this review)
The completed Job fraud-platform-kafka-topics is TTL-managed (ttlSecondsAfterFinished 3600) and its
live existence could not be confirmed from the session. Both in-scope outcomes were defective:
(a) if the Job object was TTL-deleted, kubectl apply -k would RECREATE it and RERUN create-topics.sh
(violates the no-rerun directive; idempotent but forbidden); (b) if it still exists, Job
spec.template is IMMUTABLE and any field drift fails the apply for that object. CORRECTION (overlay
v3): 12-kafka-topics-fixed.yaml removed from resources (the FILE is unchanged and stays in the
repo); topics are now verified READ-ONLY (doc 18 s2.5): kafka-topics.sh --describe via broker exec;
expect the six topics, RF=3, ISR>=2, all partitions led. The Job is NOT recreated, NOT rerun.

## 5. Corrected rollback (doc 18 s6, replaces the v2 delete-only rollback)
Deterministic spec-restoring procedure: (6.0) MANDATORY pre-apply snapshot of every existing
Deployment spec (kubectl get deploy -o yaml -> /tmp/u8-rollback, plus an inventory list); (6.1)
rollback = re-apply the snapshots (restores previous image refs, replicas, env, mounts, volumes,
securityContext INCLUDING absence of the new fsGroup), then delete ONLY Deployments that did not
exist pre-apply, then enforce generator replicas=0, then verify all PVCs Bound with unchanged
ages/names, kafka STS untouched, ingress untouched; (6.2) hard prohibitions: never delete
StatefulSet/PVC/PV, never touch Secrets, never re-run migration or topics Job, never restart/scale
Kafka, no public exposure; (6.3) rollout undo listed as template-level alternative only.

## 6. Changed files and exact SHA256 (all read-back byte-exact)
| File | SHA256 | Change in this pass |
| --- | --- | --- |
| 15-u8-overlay-corrected.yaml (v3) | 43d9a4dfbfb3c8004eefc7ce30b80207baabeaff7da93c261b0d9acc2a8c32e3 | ONE resource line removed (topics out of apply scope) + header note |
| 17-u8-predeployment-validation.md | dcbf624d202f78610b7d0b4b4b60ceeecef2d2c336c2043a9960856ab2f61c1f | v3 hash; Job-count gate 0; PVC + snapshot gates (s3.5) |
| 18-u8-application-rollout-runbook.md | 107d6acaea75426932e3c1b74739f71224efdb15def73a929d4519f0349cdc46 | v3 hash; s2.5 topics validation-only; s6 rollback rewrite; preconditions |
| 19-u8-a1-a4-corrections-change-report.md | a6c3e34e6468daa8dae73afffdf8e284890ae1e890bd33595c0c735c4bdd6398 | validation-pass addendum |
| 20-u8-v2-validation-report.md | (this file - see upload hash) | NEW |
Unchanged: 15-u8-kafka-11-corrected.yaml (dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505), 16-u8-secret-readiness.md (8117389ce394d2902a9fece264a9fb15018102e738b559799e2bcf0a2f0e2da6), 12-kafka-topics-fixed.yaml (00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172).

## 7. Final deployment readiness verdict
CONFIGURATION: VALIDATED - no existing configuration is overwritten or lost by any overlay patch;
the images transformer is correctly scoped; Kafka cluster id, voter IDs, listeners and PVC
definitions are byte-preserved (no patch targets the STS; corrected 11-kafka = live-applied 06
plus the kafka-headless publishNotReadyAddresses field only); no migrations, secrets, images or
source code touched; old account 523109313332 never accessed; ZERO cluster operations performed.
DEPLOYMENT READINESS: NOT READY - unresolved blockers (unchanged, not invented):
1. U8 app image digest in account 962988651480 / ap-southeast-2 (ECR) - fail-closed placeholder retained.
2. Broker 2 failing - read-only evidence required; all three brokers must be Ready before apply.
3. Pre-apply gates pending WSL execution: redis-data storageClassName == gp3 check; rollback
   snapshots; A2 secret key checks (OAuth trio); render + server dry-run with
   --load-restrictor LoadRestrictionsNone; explicit approval.
