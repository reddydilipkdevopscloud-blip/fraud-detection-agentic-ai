# RC-006 - Kafka-2 CrashLoopBackOff: Root Cause and Minimal Correction (2026-12-22)

## 1. Evidence (live, user-collected)
- Boot error (kafka-2): controller.listener.names must contain at least one value appearing in the
  'listeners' configuration
- kafka-2 container env: KAFKA_PROCESS_ROLES=broker,controller; KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:29093;
  KAFKA_CONTROLLER_LISTENER_NAME=CONTROLLER (SINGULAR); KAFKA_CONTROLLER_QUORUM_VOTERS=1@fraud-platform-kafka-0.kafka-headless:29093,2@fraud-platform-kafka-1.kafka-headless:29093,3@fraud-platform-kafka-2.kafka-headless:29093
- Pods: kafka-0 1/1 Running, kafka-1 1/1 Running (both 24 restarts 7h ago, age 8h);
  kafka-2 0/1 CrashLoopBackOff, 79 restarts, age 6h29m.

## 2. Root cause - two layers
### 2.1 Immediate: the singular env var cannot configure controller.listener.names
The apache/kafka:3.9.0 image converts KAFKA_* env vars to broker properties (strip KAFKA_, lowercase,
'_' -> '.'). The KRaft property is controller.listener.names - PLURAL. There is no controller.listener.name
property in the Kafka 3.9 broker ConfigDef, so the singular env var is a no-op and
controller.listener.names stays unset; in combined broker+controller mode this fails validation at boot
with exactly the observed message. Live proof: kafka-0 and kafka-1 run the SAME image with
KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER (plural) and are Ready. Definitive read-only cross-check: E1 below.
### 2.2 Underlying: the live STS template was reverted to the broken original manifest
The pasted kafka-2 env equals the repo's ORIGINAL eks/11-kafka.yaml byte-for-byte (repo file sha256
2f5e325b7061bda3983300fa573fd5661defa089b9ac888beb6d6954915f86e9: singular var + voters 1@/2@/3@).
The corrected manifest (15-u8-kafka-11-corrected.yaml, sha256 dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505)
uses plural + voters 0@/1@/2@ - the config kafka-0/1 demonstrably run (with the hostname-derived
NODE_ID wrapper, the 1@/2@/3@ voter set cannot even boot: node ids would mismatch). Sequence of events:
the STS template was reverted to the repo original (identify the source - E5) -> the StatefulSet rolling
update (OrderedReady, highest ordinal first) recreated kafka-2 with the broken template 6h29m ago ->
kafka-2 crash-loops -> the rollout waits for kafka-2 Ready and has stalled, leaving kafka-0/1 running the
previously-applied corrected revision. This explains every observation: only broker 2 failing, its younger
pod age, and its reverted env.
WARNING: while the template is reverted, ANY restart or recreation of kafka-0/1 would also come back
broken; and any apply from the repo without placing the corrected file re-reverts the STS.

## 3. The minimal correction (file 21, JSON6902, TWO ops)
- op 1: replace /spec/template/spec/containers/0/env/3/name -> KAFKA_CONTROLLER_LISTENER_NAMES
  (in-place rename of the singular entry; env POSITION preserved)
- op 2: replace /spec/template/spec/containers/0/env/2/value -> 0@fraud-platform-kafka-0.kafka-headless:29093,1@fraud-platform-kafka-1.kafka-headless:29093,2@fraud-platform-kafka-2.kafka-headless:29093
Mechanical equivalence proof (in-session, parsed objects): after the two ops, the broken STS's ENTIRE pod
template equals the corrected manifest's template; residual difference = spec.podManagementPolicy ONLY
(OrderedReady live vs Parallel in the file) - INTENTIONALLY untouched: OrderedReady is the safer
sequential recovery mode, and converging it later via the corrected file triggers NO pod roll
(pod template identical => same ControllerRevision hash => no restarts).
Why the in-place rename matters: restoring the exact corrected template content (same env positions)
should match the previously-applied corrected revision hash, so the controller replaces ONLY kafka-2
(ordinal 2 is not on the update revision; kafka-0/1 already are) instead of rolling healthy brokers.
### Preservation proof (requirement 3) - verified identical between manifests and untouched by the patch:
cluster ID (KAFKA_CLUSTER_ID env entry + meta.properties on the broker PVs), node IDs (hostname wrapper
NODE_ID="${HOSTNAME##*-}", command byte-identical), quorum voter set = the healthy quorum's exact set,
listener ports 9092/29093, advertised listeners (set by the identical command wrapper), all replication
env entries (OFFSETS/TRANSACTION_STATE_LOG_REPLICATION_FACTOR, MIN_ISR, DEFAULT_REPLICATION_FACTOR,
MIN_INSYNC_REPLICAS, NUM_PARTITIONS), volumeClaimTemplates, replicas, selector, serviceName,
updateStrategy, volumes, image apache/kafka:3.9.0, heap opts. No PVC/PV operations. No data reformatting.

## 4. Pre-approval evidence (ALL read-only, WSL, paste outputs before any approval)
E1 live proof of the working config the patch restores:
    kubectl -n fraud-platform exec fraud-platform-kafka-0 -- env | grep -E 'KAFKA_(CONTROLLER|PROCESS|LISTENERS)'
  expect: KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER (plural) + voters 0@/1@/2@ + ROLES broker,controller.
E2 live STS env layout (index check for the patch):
    kubectl -n fraud-platform get statefulset fraud-platform-kafka -o jsonpath='{range .spec.template.spec.containers[0].env[*]}{.name}{"\n"}{end}'
  env[2] MUST be KAFKA_CONTROLLER_QUORUM_VOTERS and env[3] MUST be KAFKA_CONTROLLER_LISTENER_NAME;
  if the layout differs, STOP - use the fallback patch in section 6.
E3 data claims intact: kubectl -n fraud-platform get pvc | grep kafka   (all Bound, incl. kafka-2's)
E4 hash-verify the placed patch file: sha256sum 21-u8-kafka2-sts-correction.yaml
  == aa88b4558a12894a0205280494e62938bc7eebbbe20eba724334c341fa7d8883
E5 identify the reversion source (prevents recurrence): WSL history | grep -n 'kubectl apply';
  and kubectl -n fraud-platform get deploy   (inventory - if a full apply -k ran ~7h ago, verify the
  transaction-generator is NOT at replicas 1 and no unexpected app deployments appeared)

## 5. Recovery sequence - REQUIRES EXPLICIT IN-THREAD APPROVAL; nothing runs before it
R1 (repo hygiene FIRST, prevents re-reversion): place 15-u8-kafka-11-corrected.yaml over
    deploy/k8s/eks/11-kafka.yaml in the WSL repo; sha256sum == dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505.
    Do NOT apply the file yet.
R2 (the fix): kubectl -n fraud-platform patch statefulset fraud-platform-kafka --type=json \
      --patch-file 21-u8-kafka2-sts-correction.yaml
    expect: statefulset.apps/fraud-platform-kafka patched
R3 (watch): kubectl -n fraud-platform rollout status statefulset/fraud-platform-kafka --timeout=15m
    expected: only kafka-2 is deleted and recreated (STS controller updates ordinal 2; kafka-0/1 already
    match the restored template). If the controller does not act within ~2 min:
    kubectl -n fraud-platform delete pod fraud-platform-kafka-2   (POD delete only - never the STS, never PVCs)
R4 (verify): kubectl -n fraud-platform get pods -l app.kubernetes.io/component=kafka   (3/3 Running 1/1);
    kubectl -n fraud-platform exec fraud-platform-kafka-0 -- /opt/kafka/bin/kafka-metadata-quorum.sh \
      --bootstrap-server kafka:9092 describe --status   (3 voters, leader, MaxFollowerLag 0);
    kubectl -n fraud-platform logs fraud-platform-kafka-2 --tail=50   (clean, no controller.listener error).
    All green => broker-2 blocker CLOSED; readiness gates resume (digest pin, A2 secrets, render, approval).
R5 (later, optional, NO pod roll): kubectl apply -f deploy/k8s/eks/11-kafka.yaml  (now the corrected file)
    to converge podManagementPolicy -> Parallel and make the kafka-headless publishNotReadyAddresses:true
    durable in git (already live via the RC-005 patch). Pod template unchanged => no restarts.

## 6. Fallback patch (ONLY if E2 shows a different env layout; name-keyed, position-independent)
    kubectl -n fraud-platform patch statefulset fraud-platform-kafka --type=strategic --patch-file <file with:>
    spec:
      template:
        spec:
          containers:
          - name: kafka
            env:
            - name: KAFKA_CONTROLLER_LISTENER_NAME
              $patch: delete
            - name: KAFKA_CONTROLLER_LISTENER_NAMES
              value: CONTROLLER
            - name: KAFKA_CONTROLLER_QUORUM_VOTERS
              value: "0@fraud-platform-kafka-0.kafka-headless:29093,1@fraud-platform-kafka-1.kafka-headless:29093,2@fraud-platform-kafka-2.kafka-headless:29093"
    Difference: if env positions shift, the template hash differs and kafka-0/1 may be restarted once,
    sequentially (OrderedReady; quorum majority 2/3 preserved at every step; PVCs and data intact).

## 7. Prohibitions (unchanged)
No STS deletion/recreation; no PVC/PV operations; no data reformatting; no topic or migration changes; no
secrets touched; nothing applied from this session; account 523109313332 never accessed; no public exposure.

## 8. Artifact hashes
- 21-u8-kafka2-sts-correction.yaml (patch, 2 ops): aa88b4558a12894a0205280494e62938bc7eebbbe20eba724334c341fa7d8883
- 15-u8-kafka-11-corrected.yaml (correction source of truth): dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505
- repo eks/11-kafka.yaml (broken original = what the live STS was reverted to): 2f5e325b7061bda3983300fa573fd5661defa089b9ac888beb6d6954915f86e9
- this report: (computed at upload)
