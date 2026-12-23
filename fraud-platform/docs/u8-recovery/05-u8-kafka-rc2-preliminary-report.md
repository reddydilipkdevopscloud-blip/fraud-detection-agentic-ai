# U8-KAFKA-RECOVERY-002 - Preliminary Root-Cause Report (RC2)
Cluster fraud-platform-sydney - ap-southeast-2 - account 962988651480 - ns fraud-platform
State date: 2026-12-21. Status: PRELIMINARY - to be finalized with live log evidence
(collected by 04-u8-kafka-diagnostics-collect.sh; session cannot reach EKS - re-probed:
no aws/kubectl/eksctl, no ~/.aws, no ~/.kube, 0 AWS env vars).

## Verified current state (user-provided, D2 executed)
- StatefulSet policy: Parallel (D2 applied); replicas 3.
- ALL THREE brokers (fraud-platform-kafka-0/1/2): CrashLoopBackOff.
- All 3 PVCs Bound; kafka-0 PV retained: pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8.
- Exporter: CrashLoopBackOff (previously ImagePullBackOff; now pulls from U8 ECR mirror).

## RC2-A (PRIMARY, static-verified): headless-Service DNS circular deadlock
kafka-headless (the StatefulSet DNS) has NO publishNotReadyAddresses: true - verified
in BOTH the repo manifest and the D2-applied 01-11-kafka-fixed.yaml. Kubernetes EXCLUDES
not-ready pods from headless-service DNS. Mechanism:
1. Each broker must resolve the 3 KRaft voter hostnames
   (fraud-platform-kafka-{0,1,2}.kafka-headless.fraud-platform.svc) to elect a 2-of-3
   controller quorum; only after quorum does the broker finish startup and pass readiness.
2. Those DNS names publish ONLY once the owning pod is Ready.
3. Pods become Ready only after quorum forms. -> Perfect circular deadlock, identical on
   all three brokers; liveness probe (60s init / 30s period / threshold 5) kills each
   container ~210s per cycle -> CrashLoopBackOff x3.
4. D1's UnknownHostException (fraud-platform-kafka-1.kafka-headless) was the same
   mechanism; under OrderedReady it additionally masked pod-nonexistence.
5. The old 523109313332 cluster evidently ran with a live-only Service patch - the same
   unrecorded-drift pattern as podManagementPolicy and the beat /tmp fix.

Predicted log evidence (to be confirmed from collector output):
- ALL THREE brokers' --previous logs: UnknownHostException on voter hostnames; NO
  PermissionDenied, NO InconsistentClusterIdException.
- kubectl get endpoints kafka-headless: empty subsets while all 3 pods hold IPs.
- Exporter --previous logs: dial/resolve failure on kafka-0/1/2.kafka-headless:9092,
  fatal exit (kafka-exporter v1.12.0 exits on initial connect failure).

## RC2-B (secondary, expected RULED OUT by logs): fresh-PVC permissions
If kafka-1/2 (fresh volumes) showed PermissionDenied writing meta.properties while
kafka-0 (retained, initialized in D1 era) did not, fsGroup 1000 would not be applying.
Same container-securityContext on all three makes this unlikely; log evidence decides.

## Exporter (separate, dependent): connection-fatal crash
Image now pulls from the U8 ECR mirror (mirror fix verified earlier). The crash is the
expected fatal connect on unresolvable broker DNS - it self-recoverS once RC2-A is fixed.
If its logs show flag/config errors instead, it is an independent defect - evidence decides.

## Smallest safe corrective action (RECOMMENDED ONLY - not applied; diagnostics were read-only)
One field on the headless Service, no pod/STS/PVC interaction, no restart required:
  kubectl -n fraud-platform patch svc kafka-headless -p '{"spec":{"publishNotReadyAddresses":true}}'
Then endpoints include not-ready pods -> DNS publishes -> on each broker's next
crash-loop retry (backoff <= ~5 min) voters resolve -> quorum elects -> all three become
Ready on their own. Optional expedite (needs explicit approval; deletes ONE pod at a
time to skip backoff): kubectl -n fraud-platform delete pod fraud-platform-kafka-0
Durable fix after confirmation: add publishNotReadyAddresses: true to the
kafka-headless Service in deploy/k8s/eks/11-kafka.yaml (artifact 06, to be produced
after log confirmation).

## Verification plan (post-patch gates)
1. kubectl -n fraud-platform get endpoints kafka-headless  -> 3 addresses while pods not-ready
2. Broker --previous logs stop showing UnknownHostException; next cycle Running
3. kubectl -n fraud-platform rollout status sts/fraud-platform-kafka --timeout=600s -> 3/3 Ready
4. get pods -o wide -> 3 brokers on 3 DISTINCT nodes (ng-general-2, m7i-flex.large)
5. metadata-quorum describe --status -> 3 voters, leader elected
6. rollout status deploy/fraud-platform-kafka-exporter -> Running (self-recovery)
7. PVCs remain Bound; kafka-0 PV still pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8
8. Then D3 (topics, FIXED manifest) if not yet applied, and the U8 validation track.

## Resource list (affected)
- sts/fraud-platform-kafka + pods fraud-platform-kafka-{0,1,2} (all CrashLoopBackOff)
- svc/kafka-headless (missing publishNotReadyAddresses - the defect)
- deploy/fraud-platform-kafka-exporter + pod (CrashLoopBackOff, dependent failure)
- pvc data-fraud-platform-kafka-{0,1,2} (Bound - healthy, no data risk)
- pv pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8 (kafka-0, retained - verified)
