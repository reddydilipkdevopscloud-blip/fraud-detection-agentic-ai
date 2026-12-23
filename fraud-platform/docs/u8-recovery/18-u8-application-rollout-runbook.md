# U8 A4 v2 - Application Rollout Runbook (EXACT commands; DO NOT EXECUTE until validated + approved) (2026-12-22, ten-finding correction)

## 0. Hard preconditions (all must pass BEFORE Step 1)
[ ] Files placed in ~/fraud-kafka-u73-feature-build/deploy/k8s/eks/ and hash-verified:
    kustomization.yaml = 15-u8-overlay-corrected.yaml v4 (sha256 3e6ca7dcc84cbebf62fa3b52f75d7bf46847bf843ee41c0cc2cc29e28e9dcb48)
    11-kafka.yaml = 15-u8-kafka-11-corrected.yaml (sha256 dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505)
    12-kafka-topics-fixed.yaml present (sha256 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172)
[ ] Digest placeholder REPLACED with verified U8 ECR digest (doc 17 section 4)
[ ] Render gates ALL pass with --load-restrictor LoadRestrictionsNone (doc 17 section 3)
[ ] Secret KEYS verified per doc 16 v2 - incl. DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET
[ ] Broker-2 gate passed: kafka-0/1/2 ALL Ready (doc 17 section 6)
[ ] Dry-run classes acceptable (doc 17 section 5)
[ ] PVC gate passed: redis-data spec.storageClassName == gp3 (doc 17 section 3.5)
[ ] Rollback snapshots captured to /tmp/u8-rollback (doc 17 section 3.5)
[ ] EXPLICIT APPROVAL recorded in-thread

## 0.5 Broker-2 read-only gate (F7) - repeat if not already done
    kubectl -n fraud-platform get pods -l app.kubernetes.io/component=kafka -o wide
    kubectl -n fraud-platform describe pod fraud-platform-kafka-2 | tail -40   # NOTE: pod names are fraud-platform-kafka-N
    kubectl -n fraud-platform logs fraud-platform-kafka-2 --tail=100
    kubectl -n fraud-platform logs fraud-platform-kafka-2 --previous --tail=100   # crash evidence
    kubectl -n fraud-platform get pvc | grep -E 'kafka|redis-data|prometheus-data|grafana-data'   # all Bound, ages preserved
If broker 2 is failing: STOP, paste evidence to the session for adjudication. No restart, no scale,
no PVC/PV operation without approval. All Kafka PVCs and data are preserved as-is.

## 1. Deploy (single command; F6: LoadRestrictionsNone REQUIRED)
    kubectl apply -k deploy/k8s/eks --load-restrictor LoadRestrictionsNone | tee /tmp/u8-apply.txt
Expected output classes: app deployments (api/worker/beat/kafka-consumer) created or configured
(image digest change -> rollouts follow); redis/prometheus/grafana configured (fsGroup -> rollout
follows); transaction-generator configured with replicas 0; kafka-headless configured; kafka STS
and postgres UNCHANGED (NO StatefulSet rollout - F7); NO topics Job in the apply (v3: topics removed from apply scope - read-only verification
procedure in section 2.5; the manifest file stays in the repo unchanged) and NO fraud-platform-
migrate Job (F8 - migration verified COMPLETE at revision 0005_kafka_events; do NOT recreate or
rerun; re-introduce the migrate Job only when a NEW alembic revision exists).

## 2. Migration - NOT RUN (F8)
Schema is verified at head 0005_kafka_events (user-confirmed evidence 2026-12-22). Optional
read-only confirmation only. The migrate Job is EXCLUDED from the overlay by design.

## 2.5 Topics - read-only validation ONLY (do NOT recreate or rerun the Job)
U8.1 is COMPLETE (six topics, 33 partitions, RF=3, all partitions led, ISR>=2 - user-verified
2026-12-22). The topics manifest (12-kafka-topics-fixed.yaml) is REMOVED from the overlay apply
scope (v3): the completed Job is TTL-managed (ttlSecondsAfterFinished 3600) - if the object was
TTL-deleted a re-apply would recreate and RERUN it; if it still exists, Job spec.template is
immutable and any drift fails the apply. After the A4 rollouts, verify topics read-only:
    kubectl -n fraud-platform exec fraud-platform-kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka:9092 --describe
Expected: fraud.transactions.raw / .validated, fraud.predictions.completed,
fraud.investigations.triggered, fraud.decisions.completed (6 partitions each),
fraud.transactions.dlq (3 partitions); every topic RF=3, ISR>=2, every partition led.
NO topic creation, NO Job rerun - if any topic is missing, STOP and adjudicate in-thread.

## 3. Rollouts
    kubectl -n fraud-platform rollout status deploy/fraud-platform-api --timeout=600s            # 2/2
    kubectl -n fraud-platform rollout status deploy/fraud-platform-worker --timeout=600s         # 2/2
    kubectl -n fraud-platform rollout status deploy/fraud-platform-beat --timeout=600s           # 1/1
    kubectl -n fraud-platform rollout status deploy/fraud-platform-kafka-consumer --timeout=600s  # 1/1
    kubectl -n fraud-platform rollout status deploy/fraud-platform-redis --timeout=300s          # 1/1
    kubectl -n fraud-platform rollout status deploy/fraud-platform-prometheus --timeout=300s    # 1/1
    kubectl -n fraud-platform rollout status deploy/fraud-platform-grafana --timeout=300s       # 1/1
NOTE: redis uses strategy Recreate - during its fsGroup rollout the broker is briefly down and
api/worker/beat will log transient broker errors, then self-recover. Expected one-time.

## 4. Post-rollout verification gates (paste evidence back)
    kubectl -n fraud-platform get pods -o wide          # app pods Running/Ready on ng-general-2
    kubectl -n fraud-platform get deploy -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.template.spec.containers[0].image}{"\n"}{end}'   # all = 962988651480...@sha256:<filled>
    kubectl -n fraud-platform get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}'   # 0  (F10)
    kubectl -n fraud-platform get jobs                  # NO fraud-platform-migrate (F8)
    kubectl -n fraud-platform get pvc                   # redis-data/prometheus-data/grafana-data + kafka PVCs all Bound, SAME names/ages (no recreation)
    kubectl -n fraud-platform exec deploy/fraud-platform-redis -- redis-cli ping   # PONG (F4: AOF writable)
    kubectl -n fraud-platform exec deploy/fraud-platform-redis -- redis-cli info persistence | grep aof
    kubectl -n fraud-platform exec deploy/fraud-platform-worker -- ls -ld /tmp/prom-multiproc   # writable by uid 10001 (F2)
    kubectl -n fraud-platform logs deploy/fraud-platform-api | grep -iE 'serving|databricks|oauth|ready' | tail -20   # OAuth client init OK; NO 401/403 (F5 contract)
    kubectl -n fraud-platform logs deploy/fraud-platform-kafka-consumer | tail -20  # group joined, kafka:9092, lag 0
    kubectl -n fraud-platform exec deploy/fraud-platform-api -- curl -s http://localhost:8000/ready   # 200
    kubectl -n fraud-platform get statefulset fraud-platform-kafka -o jsonpath='{.status}'   # unchanged; brokers 3/3 Ready (F7)

## 5. Containment rules during rollout
No kafka STS restart/scale; no PVC/PV operations; generator stays replicas 0; no new public
exposure; any rollout stalled >600s -> STOP and paste output - no pod deletion without adjudication.

## 6. Rollback (deterministic, spec-restoring; NEVER deletes or recreates data)
### 6.0 Pre-apply snapshot (MANDATORY - captured at doc 17 section 3.5, immediately before apply)
/tmp/u8-rollback/*.yaml holds the EXACT previous Deployment specifications (image refs, replicas,
env, mounts, volumes, securityContext - including the ABSENCE of the new fsGroup entries), plus
deploy-inventory.txt of what existed pre-apply.
### 6.1 Rollback procedure
1. Restore every pre-existing Deployment to its exact previous spec (pods roll; PVCs and
   StatefulSets are NOT touched - data persists):
       for f in /tmp/u8-rollback/*.yaml; do kubectl apply -f "$f"; done
2. Delete ONLY Deployments that did NOT exist pre-apply (fresh A4 creations - no previous spec):
       kubectl -n fraud-platform get deploy -o name   # compare vs /tmp/u8-rollback/deploy-inventory.txt
       kubectl -n fraud-platform delete deploy <only-a-new-one> --ignore-not-found
3. Generator must END at replicas 0 even if the snapshot predates the pin:
       kubectl -n fraud-platform get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}'
       kubectl -n fraud-platform scale deploy fraud-platform-transaction-generator --replicas=0   # ONLY if not 0
4. Verify: app pods Running; ALL PVCs (redis-data, prometheus-data, grafana-data, every kafka
   PVC) Bound with unchanged ages/names; kafka STS untouched (3/3); ingress untouched (no public
   exposure); no new Jobs created.
### 6.2 Hard prohibitions during rollback
NEVER: delete statefulset/pvc/pv; apply any other revision of 11-kafka.yaml; touch Secrets; re-run
migration or the topics Job; scale/restart Kafka; expose anything publicly. Kafka, Postgres,
Redis and monitoring DATA are never deleted or recreated by this procedure.
### 6.3 Per-deployment alternative (template-level only)
    kubectl -n fraud-platform rollout undo deploy/<name>
restores the previous pod-template revision (image, env, mounts, fsGroup) but NOT non-template
fields such as replicas - prefer 6.1 snapshots as the primary mechanism.

## 7. Completion evidence for U8.2
Apply output + all rollout outputs (2/2, 2/2, 1/1, 1/1, 1/1, 1/1, 1/1) + pods -o wide + image
jsonpath + generator-replicas + pvc listing + redis PONG + worker /tmp/prom-multiproc listing +
api OAuth log excerpt + consumer lag. Session adjudicates against doc 12 gates and marks U8.2
COMPLETE; then U8.3/U8.4 gates (doc 13), U8.5 smoke (doc 14, separate approval), U8.6 plan-only.
