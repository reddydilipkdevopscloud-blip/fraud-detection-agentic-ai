# U8-KAFKA-RECOVERY-004 - Post-Fix Live Diagnosis Report

Cluster: fraud-platform-sydney (ap-southeast-2, account 962988651480, ns fraud-platform)
Subject: fraud-platform-kafka STS unavailable after applying 06-11-kafka-kraft-fixed.yaml
Generated: 2026-12-21, Databricks session (compute 1221-164820-9wzhdn63-v2n).

## 1. Executive verdict - EXACT CURRENT BLOCKER

**NOT YET DETERMINABLE from available evidence.** The single verified live
runtime observation is the 600s rollout timeout (V4). The session that produced
this report has zero EKS access (live probe: no aws/kubectl/eksctl, no ~/.aws,
no ~/.kube, 0 AWS env vars), so no broker log, probe state, event, or endpoint
has been observed post-fix. Per the investigation rules, no diagnosis is
invented. What IS established:

* The two confirmed RC3 defects (voters 1/2/3 vs node ids 0/1/2; singular
  controller-listener env) are corrected in the APPLIED SPEC - hash-verified
  artifact, WSL-verified checksum, server dry-run 6/6, 4-line diff proof (V1-V6).
* The blocker is therefore NOT a reappearance of the old spec defects; it is
  either (a) the corrected pods failing for a NEW reason, or (b) the rollout
  not having reached the corrected pods, or (c) a residual bootstrap dependency
  that the node-id fix does not address. Distinguishing these requires exactly
  the E1-E15 evidence set in 07-u8-kafka-postfix-evidence.txt.

## 2. Evidence table (broker-level)

| Broker | Observed error | Source | Timestamp |
| --- | --- | --- | --- |
| fraud-platform-kafka-0 | NOT COLLECTED - pending E3/E6 | - | - |
| fraud-platform-kafka-1 | NOT COLLECTED - pending E3/E6 | - | - |
| fraud-platform-kafka-2 | NOT COLLECTED - pending E3/E6 | - | - |
| Cluster-level | rollout status timed out after 600s; 0/3 Ready | user WSL (V4) | 2026-12-21 |

## 3. Are both KRaft fixes active in RUNNING pods? - UNVERIFIED (pending)
Method: E2 (generation==observedGeneration, updateRevision), E3 (per-pod
controller-revision-hash), E7 (scoped printenv of the five config keys in a
Running pod; expected values listed in the evidence file), E13 (live STS env).
The spec is proven correct; pod-level activation is exactly what the evidence
run must show.

## 4. Has quorum formed? - UNKNOWN (pending E8)
If any broker is Running: kafka-metadata-quorum describe --status must show
3 voters with node ids 0,1,2 and a leader. Zero Running brokers with the new
env would itself be the key finding.

## 5. PVC/PV preservation - STATICALLY GUARANTEED, LIVE CONFIRMATION PENDING
The applied diff touches no storage field (V5: volumeClaimTemplates, mounts,
securityContext parsed-identical). No PVC/PV was formatted, deleted, or
replaced by the manifest. Live confirmation that data-fraud-platform-kafka-0
still binds pvc-6f8b1604-98f5-4b30-8334-3db66c9829a8: E10 (jsonpath volumeName)
+ per-pod mount status + optional read-only meta.properties check (node.id
0/1/2, cluster.id 5L6g3nShT-eMCtK--X86sw).

## 6. Exporter: primary or downstream? - LIKELY DOWNSTREAM, PENDING E11
Pre-fix analysis: exporter image now pulls from the U8 ECR mirror (that defect
is fixed) and its crash was connection-fatal while brokers were unavailable.
If the corrected brokers come Ready and the exporter follows, it was
downstream. If its logs show flag/config/parse errors instead, it is primary.
No claim is made until E11 logs exist.

## 7. Root-cause classification - CANDIDATES (ranked, each with its discriminating evidence)
H1 - NETWORKING (bootstrap circularity): voter hostnames may be unresolvable
     while no broker is Ready (kafka-headless still lacks publishNotReadyAddresses,
     V7 - by directive). NOT asserted; TEST: new-revision broker logs still show
     UnknownHostException on voter DNS (E6) AND kafka-headless endpointslices
     carry no addresses while pods exist (E9) AND getent fails from a Running
     broker (E14). If instead logs show the broker starting (no DNS errors),
     H1 is eliminated by this new evidence.
H2 - STORAGE (fresh-PVC permissions): PermissionDenied on /var/lib/kafka/data
     in kafka-1/2 logs (E6), kafka-0 unaffected (retained initialized volume).
H3 - PROBES (liveness kills slow startup): termination reason "Liveness probe"
     (E3/E4) with logs showing in-progress KRaft format/quorum wait, not errors.
H4 - ROLLOUT (not yet at corrected pods): E2 generation!=observedGeneration or
     pod revision-hash != updateRevision - pods still crash-looping on the OLD
     env; then the timeout is purely a timing artifact of the crash backoff.
H5 - SCHEDULING: Pending/unschedulable pods, <3 schedulable nodes (E3/E15).
Classification field left OPEN until the discriminating evidence arrives.

## 8. Recommended next action (exact commands, risk-classified)

ACTION A (RECOMMENDED NOW): run the E1-E15 read-only collection from WSL
  (commands verbatim in 07-u8-kafka-postfix-evidence.txt; bash 04-collector
  optionally bundles). RISK: none - pure reads; optional INSPECT_PVCS=1 creates
  one temporary read-only pod (skip for strict zero-creation).

Decision tree AFTER evidence (nothing below is approved or executed now):
  * H4 -> no corrective mutation at all; re-run (read-only)
    `kubectl -n fraud-platform rollout status statefulset/fraud-platform-kafka --timeout=600s`
    and wait out the crash backoff. RISK: none.
  * H1 confirmed -> candidate smallest fix (REQUIRES EXPLICIT APPROVAL; NOT applied):
    `kubectl -n fraud-platform patch svc kafka-headless -p '{"spec":{"publishNotReadyAddresses":true}}'`
    RISK: LOW - one Service field; no pod restart, no STS change, no data path;
    brokers self-recover on their next backoff retry. (Raised only because the
    directive permits reintroduction WITH new evidence - E9/E14 would be that
    evidence.)
  * H2 -> candidate fix is a storage/fsGroup change - MEDIUM RISK (touches pod
    spec); must be reviewed against EBS CSI fsGroup behavior first; NOT proposed
    as a command until H2 is proven.
  * H3 -> candidate fix is probe thresholds in the STS - MEDIUM RISK (STS spec
    change, rolling restart implied); propose exact patch only if E4/E6 prove H3.
  * H5 -> node-group scaling - MEDIUM RISK, infra change, approval-gated.

## 9. Operations that MUST NOT be performed (unchanged, restated)
* No apply/patch of any Kubernetes resource (including the H1 candidate).
* No restart, delete, scale, or replacement of pods/STS/Deployments.
* No delete/recreate/detach/format/modify of any PVC/PV; no change to cluster
  ID or broker metadata.
* No Service or NetworkPolicy modification.
* No access to account 523109313332 (old account) for any purpose.
* No printing of secrets/tokens/passwords; no full-pod-env dumps.
* No transaction generators or high-volume tests.

## 10. Sufficiency statement
The evidence currently in hand (V1-V8) is INSUFFICIENT to name the exact
current blocker. The complete missing-evidence list with exact commands is
Section 3 of 07-u8-kafka-postfix-evidence.txt (E1-E15). The diagnosis will be
finalized the moment those outputs are supplied; no conclusion in this report
depends on an unverified assumption.
