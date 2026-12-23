# U8 A1-A4 Targeted Correction - Change Report (2026-12-22)

## 1. Findings and resolutions
| # | Finding | Resolution |
| --- | --- | --- |
| F1 | Digest placeholder | RETAINED - ECR (account 962988651480, ap-southeast-2) unreachable from the session; zero U8 digest records in the workspace. Explicit blocker; capture command in doc 17 s4; I4 build+push fallback. |
| F2 | Worker prom-multiproc | emptyDir volume prom-multiproc mounted at /tmp/prom-multiproc (directory exists + writable); existing container env PRESERVED (base env verified EMPTY - the add-op creates the list; PROMETHEUS_MULTIPROC_DIR + port 9808 intact). |
| F3 | Beat celerybeat-schedule | /tmp emptyDir added to beat; existing pod fsGroup 10001 makes /tmp/celerybeat-schedule writable. |
| F4 | Redis/Prometheus/Grafana PVC write perms | pod-level fsGroup added: redis 999, prometheus 65534, grafana 472 - kubelet chowns EXISTING PVCs (redis-data, prometheus-data, grafana-data) at mount; NO PVC/PV deleted, reformatted or recreated. |
| F5 | Databricks Secret contract | Reconciled to the actual OAuth implementation: DATABRICKS_HOST + DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET (M2M; EKS SP already CAN_QUERY on the serving endpoint). DATABRICKS_TOKEN assumption REMOVED; repo template flagged stale. |
| F6 | Kustomize LoadRestrictionsNone | Added to every render, dry-run and apply command in docs 17-18 (resources live outside the overlay root). |
| F7 | Kafka STS vs failing broker 2 | Expected STS rollout on apply: NONE (11-kafka = live-applied spec; only kafka-headless shows configured). Broker-2 failing = NEW pre-apply read-only gate (doc 17 s6, doc 18 s0.5); all PVCs/data preserved; no restart/scale/PVC op without adjudication. |
| F8 | Migration already complete | fraud-platform-migrate Job + BOTH its kustomize patches REMOVED from the overlay (resources 14->13; patch multiset verified). No recreate, no rerun; re-introduce only for a NEW revision. |
| F9 | Topics manifest path | 12-kafka-topics-fixed.yaml re-verified PRESENT at the overlay-referenced path (eks/12-kafka-topics-fixed.yaml, sha256 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172). |
| F10 | Generator replicas 0 | Pinned to 0 via overlay patch (base manifest default was 1). No smoke or load tests executed or planned without separate approval. |

## 2. Artifact hashes (exact, read-back byte-exact)
| File | SHA256 | Change |
| --- | --- | --- |
| 15-u8-overlay-corrected.yaml (v2) | 3ee5239a8a4b3d249d417d518b3e73ada27c7cc06e9f79c8dec7a45b7b4143e3 | v1 ed772736... superseded |
| 15-u8-kafka-11-corrected.yaml | dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505 | UNCHANGED (re-verified) |
| 12-kafka-topics-fixed.yaml (repo) | 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172 | UNCHANGED (re-verified at overlay path) |
| 16-u8-secret-readiness.md | 8117389ce394d2902a9fece264a9fb15018102e738b559799e2bcf0a2f0e2da6 | v2 - OAuth contract (F5) |
| 17-u8-predeployment-validation.md | 771e4ab2311cddcad23f8dacab55992a96446649d1f79919b42aa5f34c143c95 | v2 - LoadRestrictionsNone, gates, broker-2 |
| 18-u8-application-rollout-runbook.md | e3b6845382bab16071f7369de0f3dd0b18833de507a6e91b28d8665465102df5 | v2 - apply flags, no-migrate, generator 0 |
Docs 10-14 (U8.1 COMPLETE pass, 2026-12-22) unchanged by this correction.

## 3. Unresolved blockers
1. U8 app image digest (F1) - must be captured from ECR (WSL) or image built+pushed (I4) before any apply.
2. Broker 2 failing (F7) - read-only evidence required; all three brokers must be Ready before apply.
3. Session has no ECR/EKS access (structural) - A2/A4 evidence collection is WSL-side only.

## 4. Safe, ordered recovery procedure (no step executed in this pass)
1. WSL: place 15-overlay v2 over deploy/k8s/eks/kustomization.yaml and 15-kafka over 11-kafka.yaml;
   sha256sum must equal 3ee5239a8a4b3d24... and dd2b736aaa03652f...; confirm 12-kafka-topics-fixed.yaml (00e32449df4e7904...).
2. Capture the U8 digest (aws ecr describe-images, profile fraud-platform-new); if empty run I4
   build+push first; fill digest; re-run render gates.
3. Broker-2 read-only diagnostics -> session adjudication -> 3/3 brokers Ready gate.
4. A2 keys-only secret checks (doc 16 v2 - the OAuth trio must be present).
5. Render + duplicate gates + server dry-run - ALL with --load-restrictor LoadRestrictionsNone.
6. EXPLICIT APPROVAL -> apply per doc 18 v2 -> seven rollout waits -> verification gates.
7. U8.3/U8.4 gates -> U8.5 smoke (separate approval) -> telemetry resume decision -> final report.

## 5. Session confirmations (this correction pass)
No kubectl apply, restart, scale, secret change, PVC/PV operation, public exposure, or old-account
(523109313332) access. All writes were workspace files only, uploaded raw with byte-exact
read-back verification. All YAML corrections verified by strict-parse structural checks against
the base manifests (worker/beat env + mounts, redis/monitoring securityContexts, generator
replicas, overlay patch multiset).
\n

---
## VALIDATION PASS ADDENDUM (2026-12-22, same day)
* 15-u8-overlay-corrected.yaml v3 = sha256 43d9a4dfbfb3c8004eefc7ce30b80207baabeaff7da93c261b0d9acc2a8c32e3
  (supersedes v2 3ee5239a...; ONE change: 12-kafka-topics-fixed.yaml removed from resources - topics
  Job removed from apply scope; read-only verification procedure added to docs 17/18; full JSON-Patch
  safety audit: NO add op overwrote any existing key; see 20-u8-v2-validation-report.md).
* Docs 17 (PVC storageClassName gate + rollback-snapshot gate) and 18 (section 2.5 topics
  validation-only + section 6 rollback rewrite) revised - hashes in report 20.
