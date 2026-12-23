# U8-KAFKA-RECOVERY-005 - Kafka DNS Bootstrap Root-Cause Review (READ-ONLY)

Cluster: fraud-platform-sydney (ap-southeast-2, account 962988651480, ns fraud-platform)
Subject: three Kafka brokers (KRaft, node ids 0/1/2, cluster 5L6g3nShT-eMCtK--X86sw) remain
         CrashLoopBackOff after the corrected manifest (06-11-kafka-kraft-fixed.yaml,
         sha256 c2ba200cc81bcaa79a0615f6ba00f823b7b49c86aba92825db6a546d61c4dea2, applied).
Review date: 2026-12-22. Posture: READ-ONLY. Nothing was deployed, patched, restarted,
scaled, deleted, or modified anywhere by this review.

## 1. Live evidence and timestamps

| # | Evidence | Value | Source | Date |
| --- | --- | --- | --- | --- |
| L1 | Running-pod env KAFKA_CONTROLLER_QUORUM_VOTERS | IDs 0,1,2 corrected and ACTIVE | user, live pods, U8 EKS | 2026-12-22 |
| L2 | Running-pod env KAFKA_CONTROLLER_LISTENER_NAMES | CONTROLLER (plural form) ACTIVE | user, live pods, U8 EKS | 2026-12-22 |
| L3 | Broker pods fraud-platform-kafka-{0,1,2} | all CrashLoopBackOff | user, live cluster | 2026-12-22 |
| L4 | Broker logs | UnknownHostException for peers fraud-platform-kafka-1.kafka-headless, fraud-platform-kafka-2.kafka-headless (persists post-fix) | user, broker logs | 2026-12-22 |
| L5 | EndpointSlice for kafka-headless | contains ALL THREE pod IPs; every endpoint reports ready: false AND serving: false | user, EndpointSlice | 2026-12-22 |
| L6 | kafka-0 PV | original PV pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8 Bound (preserved) | user, live cluster | 2026-12-22 |
| L7 | Session capability | this session has NO EKS access (probe 2026-12-21: no aws/kubectl/eksctl, no ~/.aws, no ~/.kube, 0 AWS env vars) - live runtime evidence above was collected by the user | session | 2026-12-21 |

## 2. Current kafka-headless Service configuration

Established from the hash-verified applied manifest (06 artifact; server-side dry-run reported
the headless Service UNCHANGED by that apply, so live spec == manifest), statically parsed:

  kind: Service; name: kafka-headless; ns: fraud-platform
  clusterIP: None (headless); type: ClusterIP (default)
  selector: app.kubernetes.io/name: fraud-platform, app.kubernetes.io/component: kafka
  ports: plaintext 9092
  spec.publishNotReadyAddresses: ABSENT -> defaults to FALSE          <-- the defect
  (kafka client-facing Service is separate, ClusterIP-backed, unaffected by this review)

Optional one-command live confirmation (read-only):
  kubectl -n fraud-platform get svc kafka-headless -o yaml

## 3. Selector / StatefulSet wiring (verified)

* Service selector == StatefulSet pod template labels EXACTLY
  (app.kubernetes.io/name: fraud-platform + app.kubernetes.io/component: kafka) -> matches
  all three brokers. Live corroboration (L5): the EndpointSlice HOLDS all three pod IPs - an
  unmatched selector would produce an EMPTY slice, so selector matching is proven twice.
* StatefulSet spec.serviceName = kafka-headless (verified) -> the governing headless Service
  for pod DNS identities is exactly the one lacking publishNotReadyAddresses.

## 4. Full DNS names expected (broker N in 0,1,2)

  voter short name : fraud-platform-kafka-N.kafka-headless            (via pod resolv.conf
                      search: fraud-platform.svc.cluster.local svc.cluster.local cluster.local)
  full FQDN        : fraud-platform-kafka-N.kafka-headless.fraud-platform.svc.cluster.local
  advertised       : PLAINTEXT://fraud-platform-kafka-N.kafka-headless.fraud-platform.svc.cluster.local:9092
  exporter names   : same fraud-platform-kafka-N.kafka-headless:9092 (KAFKA_SERVERS env)
Cluster domain assumed cluster.local (EKS default); confirm read-only via
  kubectl -n kube-system get cm coredns -o yaml   (Corefile 'kubernetes <domain>' line).
The logs' UnknownHostException on SHORT names shows the search path works; the failure is
endpoint publication, not domain or CoreDNS misconfiguration.

## 5. CoreDNS / EndpointSlice review - is DNS really the (only) cause?

CoreDNS is behaving CORRECTLY: for a headless Service with publishNotReadyAddresses=false,
A records are served only for endpoints whose Ready condition is true. L5 shows three
endpoints present with ready:false/serving:false -> names return NXDOMAIN while the IPs sit
unpublished in the slice. That is a Service-configuration effect, not a CoreDNS fault.

Alternatives are eliminated by the same evidence set, so DNS is not merely A cause but THE
remaining blocker: (a) configuration - L1/L2 prove both RC3 fixes active, yet crashes
persist; (b) storage - no PermissionDenied in logs, kafka-0 PV Bound (L6); (c) scheduling -
all three pods hold node IPs (L5); (d) probes - liveness termination is the kill mechanism
applied to never-Ready brokers, a consequence, not the cause.

## 6. Root-cause assessment (CONFIRMED - reintroduction condition met)

spec.publishNotReadyAddresses is ABSENT (defaults false) on kafka-headless, creating a KRaft
bootstrap circularity: each broker must resolve the three voter/peer FQDNs to elect a 2-of-3
controller quorum; those DNS records publish only once the owning pod is Ready; pods become
Ready only after startup completes; startup cannot complete without quorum. All three
brokers therefore fail identically (L4) and are liveness-killed into CrashLoopBackOff (L3).
This was flagged as hypothesis H1 in 07-u8-kafka-postfix-live-diagnosis.md and gated behind
"new evidence"; L1-L5 are exactly that evidence (corrected config active + persistent
UnknownHostException + all-three endpoints not ready), so the hypothesis is now confirmed.
The old 523109313332 cluster never showed this - consistent with a live-only Service patch
there (same unrecorded-drift pattern as podManagementPolicy, node IDs, exporter tag).

## 7. Exact minimal YAML patch - JUSTIFIED (NOT EXECUTED; approval-gated)

  kubectl -n fraud-platform patch svc kafka-headless -p '{"spec":{"publishNotReadyAddresses":true}}'

Why this is the minimal safe correction:
* ONE boolean field on ONE Service. No pod restart/delete/scale, no STS/ConfigMap/Secret
  change, no PVC/PV interaction, no data path, no cluster-id/metadata change.
* Effect is DNS publication only, and immediate.
* It is the standard bootstrap pattern for quorum systems (e.g. Strimzi sets it on Kafka
  headless services); no acceptable smaller change exists that unblocks the circle - the
  only alternatives (deleting pods to force re-resolution, removing probes) are either
  against the safety rules or riskier STS changes, and neither fixes the publication gap.
Recovery needs NO manual restart: brokers self-recover on their next CrashLoop backoff
retry (<= ~5 min). Pod deletion is NOT required and NOT recommended.

## 8. Expected DNS behavior before and after

BEFORE (now): fraud-platform-kafka-N.kafka-headless(.fraud-platform.svc.cluster.local) ->
NXDOMAIN (EndpointSlice holds the IPs but CoreDNS withholds not-ready records) -> broker
logs UnknownHostException -> no quorum -> never Ready.
AFTER the patch: CoreDNS publishes A records for all kafka-headless endpoints regardless of
readiness -> the three broker FQDNs resolve to pod IPs -> voters reachable -> 2-of-3 quorum
elects -> brokers complete startup -> readiness passes -> endpoints flip ready:true (already
Ready endpoints publish regardless, so the field stops mattering once stable) -> rollout
completes 3/3 on distinct nodes. Exporter (same names) will resolve brokers and may log
connection refusals until they are Ready - informational and self-clearing.

## 9. Rollback

  kubectl -n fraud-platform patch svc kafka-headless -p '{"spec":{"publishNotReadyAddresses":false}}'

Restores the exact prior DNS publication behavior for not-ready endpoints; no restart, no
data impact; safe at any time (Ready brokers' records are published regardless of the field).

## 10. Explicit confirmations (this review)

* NO deployment, apply, patch, restart, delete, or scale of any resource was performed.
* NO PVC/PV or storage modification; all Kafka PVCs and PVs (including kafka-0's original
  PV pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8) are preserved untouched.
* NO secrets, tokens, or credentials printed.
* NO access to or modification of old AWS account 523109313332.
* Session actions were read-only: reads of hash-verified workspace artifacts and generation
  of this report file.

## 11. Post-patch verification gates (when the patch is approved and applied from WSL)

1. kubectl -n fraud-platform get endpointslice -l kubernetes.io/service-name=kafka-headless
   (records now publishable while ready:false)
2. Broker logs: next backoff cycle starts WITHOUT UnknownHostException
3. kubectl -n fraud-platform rollout status statefulset/fraud-platform-kafka --timeout=600s
   -> 3/3 Ready, 3 distinct nodes (get pods -o wide)
4. kubectl ... exec <broker> -- /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server
   localhost:9092 describe --status -> 3 voters (ids 0,1,2), leader elected
5. Exporter -> Running; PVCs remain Bound; kafka-0 PV still pvc-6f8b1604-...
6. Durable follow-up (separate approval): add publishNotReadyAddresses: true to the
   kafka-headless Service in deploy/k8s/eks/11-kafka.yaml so the drift is closed at source.
