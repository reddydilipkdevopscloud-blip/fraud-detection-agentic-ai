# U8 A3 v2 - Pre-deployment Validation (2026-12-22, ten-finding correction pass)

## 1. Corrected artifacts (read-back byte-exact)
| File | SHA256 | Status |
| --- | --- | --- |
| 15-u8-overlay-corrected.yaml (v4) | 3e6ca7dcc84cbebf62fa3b52f75d7bf46847bf843ee41c0cc2cc29e28e9dcb48 | v4 (validation pass): topics Job removed from apply scope; save over deploy/k8s/eks/kustomization.yaml |
| 15-u8-kafka-11-corrected.yaml | dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505 | UNCHANGED; save over deploy/k8s/eks/11-kafka.yaml |
| 12-kafka-topics-fixed.yaml (repo) | 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172 | re-verified present at the overlay-referenced path eks/12-kafka-topics-fixed.yaml (F9) |

## 2. Static validation performed in-session (2026-12-22)
* Overlay v2 parses as a valid Kustomization (apiVersion kustomize.config.k8s.io/v1beta1, kind
  Kustomization, top-level namespace fraud-platform). resources = 13 (migrate Job REMOVED, F8).
* Patch-target multiset EXACTLY equals v1-minus-migrate plus six new targets (worker vol, beat tmp,
  redis fsGroup, prometheus fsGroup, grafana fsGroup, generator replicas) - all v1 patches
  (api/worker/beat affinity, worker 9808 + MULTIPROC env, config kafka-disable, generator/consumer
  affinity, redis-data PVC patch) preserved.
* Zero old-account refs; U8 ECR appears exactly once (images transformer); digest = FAIL-CLOSED
  placeholder <U8-APP-DIGEST-REPLACE-BEFORE-APPLY> (F1 blocker retained).
* F2: worker container base env is EMPTY (envFrom only) -> the env add-op CREATES the list
  (PROMETHEUS_MULTIPROC_DIR) without clobbering anything; port 9808 patch intact; NEW emptyDir
  prom-multiproc mounted at /tmp/prom-multiproc (directory now exists and is writable).
* F3: beat gains a /tmp emptyDir; existing pod fsGroup 10001 makes /tmp/celerybeat-schedule writable.
* F4: pod-level fsGroup added redis 999 / prometheus 65534 / grafana 472 - kubelet chowns the
  EXISTING PVCs (redis-data, prometheus-data, grafana-data) at mount time; NO PVC/PV deletion or
  reformat; the v1 redis-data PVC patch is preserved.
* F10: transaction-generator pinned replicas 0 (base manifest default is 1 - corrected at source).
* F7: 11-kafka corrected file = live-applied 06 manifest + kafka-headless publishNotReadyAddresses
  -> apply produces NO StatefulSet rollout (spec identical); only the headless Service reports
  configured. Expected app-layer rollouts on apply: api/worker/beat/kafka-consumer (image digest
  change), redis/prometheus/grafana (fsGroup), generator (replicas 1->0).
* Forbidden-pattern scan on executable lines: CLEAN (no apply/restart/scale/PVC ops in any artifact).

## 3. WSL render gates (F6: LoadRestrictionsNone is REQUIRED - resources live outside the overlay root)
    kubectl kustomize deploy/k8s/eks --load-restrictor LoadRestrictionsNone > /tmp/u8-render.yaml
    grep -c '962988651480.dkr.ecr' /tmp/u8-render.yaml                     # >= 5
    grep -c '523109313332' /tmp/u8-render.yaml                             # 0
    grep -c 'publishNotReadyAddresses: true' /tmp/u8-render.yaml            # 1
    grep -c 'kind: Job' /tmp/u8-render.yaml                                # 0 (NO Job at all: topics out of apply scope in v3; NO migrate)
    grep -cE 'fsGroup: (999|65534|472)' /tmp/u8-render.yaml                 # 3
    grep -n 'prom-multiproc' /tmp/u8-render.yaml                           # volume + mount present
    grep -B1 -A2 'celerybeat-schedule' /tmp/u8-render.yaml                  # beat /tmp emptyDir mount
    kubectl -n fraud-platform get -f /tmp/u8-render.yaml -o jsonpath=...  # or: grep 'replicas: 0' on the generator Deployment
    awk '/^kind: |^  name: |^    name: /' /tmp/u8-render.yaml | sort | uniq -d   # expect empty

## 3.5 Additional pre-apply gates (validation pass 2026-12-22)
* PVC immutability gate: the overlay sets redis-data spec.storageClassName: gp3 (carried from the
  previous-account overlay - preserved). spec.storageClassName is IMMUTABLE on a bound PVC. Verify:
      kubectl -n fraud-platform get pvc redis-data -o jsonpath='{.spec.storageClassName}'
  MUST print gp3. If it prints anything else (different default storage class), STOP - do NOT edit
  the PVC; adjudicate the overlay patch before apply. prometheus-data / grafana-data already carry
  gp3 explicitly in their base manifests (no gate needed).
* Rollback snapshot gate (MANDATORY, immediately before apply): capture the EXACT current specs -
      mkdir -p /tmp/u8-rollback && kubectl -n fraud-platform get deploy -o name > /tmp/u8-rollback/deploy-inventory.txt
      for d in $(kubectl -n fraud-platform get deploy -o name | cut -d/ -f2); do kubectl -n fraud-platform get deploy $d -o yaml > /tmp/u8-rollback/$d.yaml; done
  These snapshots are the rollback mechanism (runbook 18 section 6 restores FROM them).

## 4. Digest fill (F1 - THE BLOCKER; ECR unreachable from the session)
    aws ecr describe-images --repository-name fraud-platform --region ap-southeast-2 \
      --profile fraud-platform-new --query 'imageDetails[?imageTags!=`[]`].{d:imageDigest,t:imageTags}'
If empty -> the U8 app image was never pushed: run the I4 build+push stage FIRST, then fill
kustomization.yaml digest: sha256:<captured> and re-run section 3 gates.

## 5. Server dry-run (F6)
    kubectl apply -k deploy/k8s/eks --load-restrictor LoadRestrictionsNone --dry-run=server
Expected classes: created/configured for app deployments + redis/prometheus/grafana (fsGroup) +
generator (replicas->0) + headless svc (configured); unchanged for kafka STS, postgres, PVCs;
NO Job of any kind in the render (v3: topics removed from apply scope; NO migrate). ANY kafka StatefulSet change beyond unchanged = STOP and paste output.

## 6. Broker-2 pre-apply gate (F7 - NEW BLOCKER; broker 2 currently failing)
Read-only, before any apply: get pods (fraud-platform-kafka-0/1/2), describe pod fraud-platform-kafka-2, logs fraud-platform-kafka-2 --tail=100 (and --previous),
get pvc (all Bound), quorum describe from a Ready broker. GATE: all three brokers Ready. Paste
evidence to the session for adjudication. NEVER restart/delete pods or touch PVC/PV without
explicit approval. All Kafka PVCs and data must be preserved.

## 7. Unresolved blockers
1. U8 image digest not confirmed (F1) - fill after ECR capture.
2. Broker 2 failing (F7) - diagnosis evidence required pre-apply.
3. Session has no ECR/EKS access (structural) - all A2/A4 evidence collection is WSL-side.
