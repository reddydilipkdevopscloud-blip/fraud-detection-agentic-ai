# U8.1 - Kafka Topics Deployment Plan (2026-12-22)\n\n> **STATUS UPDATE 2026-12-22: U8.1 COMPLETE** - Job fraud-platform-kafka-topics completed; six topics independently listed (33 partitions, RF=3, all partitions led, ISR>=2); KRaft quorum 3 voters, max follower lag 0 (user-verified). This document is RETAINED as the record; do NOT re-apply or re-run the topic Job.\n
Source manifest: deploy/k8s/eks/12-kafka-topics-fixed.yaml (canonical fix).
SHA256 re-verified this session: 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172 == expected 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172. PASS.

## 1. Static verification (session, 2026-12-22, from the byte-verified file)
Job fraud-platform-kafka-topics (batch/v1): image apache/kafka:3.9.0, command
/bin/bash /scripts/create-topics.sh, env KAFKA_BOOTSTRAP=kafka:9092, backoffLimit 3,
ttlSecondsAfterFinished 3600, affinity pinned to ng-general-2 (both label forms),
resources 100m/256Mi -> 500m/512Mi, restartPolicy Never.
**volumeMounts PRESENT** (scripts -> /scripts, readOnly) with the scripts ConfigMap volume
(kafka-topics-script, defaultMode 0555) - the ORIGINAL manifest's missing-mount defect is
confirmed fixed.
Quorum check: kafka-metadata-quorum.sh describe --status; voter count parsed from the
CurrentVoters JSON array (Kafka 3.9 format) - the ORIGINAL's broken VoterId grep is confirmed
fixed; fail-closed on missing/malformed/under-populated line; requires >= 3 voters.

| Topic | Partitions | RF | min.insync.replicas | retention.ms |
| --- | --- | --- | --- | --- |
| fraud.transactions.raw | 6 | 3 | 2 | 604800000 |
| fraud.transactions.validated | 6 | 3 | 2 | 259200000 |
| fraud.predictions.completed | 6 | 3 | 2 | 604800000 |
| fraud.investigations.triggered | 6 | 3 | 2 | 1209600000 |
| fraud.decisions.completed | 6 | 3 | 2 | 1209600000 |
| fraud.transactions.dlq | 3 | 3 | 2 | 2592000000 |
All six verified in the script's TOPICS catalogue (name:partitions:retention, RF=3, MIN_ISR=2
constants; per-topic describe validation asserts partition count, leader != -1, ISR >= 2).

## 2. Bootstrap address kafka:9092 -> valid Service (static)
11-kafka.yaml (applied, RC-005-verified) defines the client-facing Service `kafka`
(ClusterIP-backed, port 9092 name plaintext) plus kafka-headless (pod DNS, 29093 controller).
`kafka:9092` therefore resolves via kube-dns to kafka.fraud-platform.svc.cluster.local:9092 ->
valid Service. The Job needs only broker reachability (not pod DNS), so headless readiness
semantics do not affect it.

## 3. Pre-flight (WSL, read-only - run BEFORE applying)
kubectl -n fraud-platform get svc kafka -o wide
  # expect: ClusterIP, port 9092/tcp
kubectl -n fraud-platform get endpoints kafka
  # expect: 3 addresses (broker pods), all Ready now that brokers are 3/3
kubectl -n fraud-platform exec fraud-platform-kafka-0 -- getent hosts kafka
  # expect: resolves to the kafka Service ClusterIP
kubectl -n fraud-platform exec fraud-platform-kafka-0 --
  /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
  # expect: CurrentVoters ids 0,1,2; leader 2; MaxFollowerLag 0 (user already confirmed)

## 4. Apply sequence (WSL; approval-gated; safe operations only)
cd ~/fraud-kafka-u73-feature-build/deploy/k8s/eks
sha256sum 12-kafka-topics-fixed.yaml
  # MUST be 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172
kubectl -n fraud-platform delete job fraud-platform-kafka-topics --ignore-not-found
  # clears a stale failed Job only; touches no PVC/PV/Kafka storage
kubectl -n fraud-platform apply -f 12-kafka-topics-fixed.yaml
kubectl -n fraud-platform wait --for=condition=complete job/fraud-platform-kafka-topics --timeout=600s

## 5. Acceptance criteria (evidence to paste back)
kubectl -n fraud-platform logs job/fraud-platform-kafka-topics | grep -E 'PASS|ALL TOPICS'
  # expect: "PASS: KRaft quorum healthy with 3 voters" + 6x "PASS: <topic> - N/N partitions
  # led, ISR >= 2 everywhere" + "ALL TOPICS CREATED AND VALIDATED (RF=3, min.insync.replicas=2)"
kubectl -n fraud-platform exec fraud-platform-kafka-0 --
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe
  # expect: all six topics, six/six partitions with leaders and ISR 3,2 or 3,3

## 6. Rollback / failure handling
Topic creation is idempotent (--if-not-exists) and additive; rollback = delete the Job only.
No topic deletion is performed by this manifest. If the Job fails: paste pod logs; the script
fail-closes with a specific die() message (quorum, partitions, leaderless, ISR) naming the
exact gate that failed.

## 7. Kustomization follow-up (required before A4 full apply)
The EKS overlay still lists `- 12-kafka-topics.yaml` (ORIGINAL, two latent defects). Change to
`- 12-kafka-topics-fixed.yaml` before the first `kubectl apply -k`, or the standalone apply in
section 4 will be reverted by the next overlay apply. (Session can generate this one-line patch
artifact on request.)

## 8. Confirmations
Nothing was executed against EKS by the session. No PVC/PV touched. Topics will be created, not
deleted. Old account untouched.


---
## UPDATE 2026-12-22 (second pass - U8.1 COMPLETE + decisions + A1-A4 package)
* U8.1 CLOSED: Job fraud-platform-kafka-topics completed; six topics independently listed - 33
  partitions, RF=3, all partitions led, ISR>=2; KRaft quorum 3 voters, max follower lag 0
  (user-verified evidence). Do NOT recreate topics or re-run the topic Job (a re-apply via the
  overlay is idempotent only).
* Decisions recorded: (1) U8.4 initial validation uses the EKS-side LangGraph agent
  (CHECKPOINT_BACKEND=postgres); (2) Databricks remains responsible for model serving + Vector
  Search; (3) the unavailable Databricks App is NOT redeployed at this stage; (4) all ECR
  references corrected to 962988651480.dkr.ecr.ap-southeast-2.amazonaws.com/fraud-platform;
  (5) overlay references the verified 12-kafka-topics-fixed.yaml.
* A1-A4 deliverables (all read-back byte-exact): 15-u8-overlay-corrected.yaml (ed7727360093c170151322c6e8c48a6b6b898c4dfc4fc8eebc0813f508ba7a71), 15-u8-kafka-11-corrected.yaml (dd2b736aaa03652fbb2355bd490f0d5e391bf8b1af8262206ac71b75a92bf505), 16-u8-secret-readiness.md (db4a4d489526750672f247ce2f5ff335a38c0a3207f59582b4e9255292d5853b), 17-u8-predeployment-validation.md (bef204c496595458544409a02dcfab92e53f043f7c5c71284d3bd94446d1edd8), 18-u8-application-rollout-runbook.md (8c9bf728425a9ca42ae173273ac7615245f33d6db73792cf1eedba3138011cc1).
* The 15-kafka correction is REQUIRED before apply -k: the workspace overlay references
  11-kafka.yaml, whose repo copy is still the broken ORIGINAL; applying it would revert the
  recovered STS (voter ids 1/2/3) and CrashLoop the cluster. The corrected file = applied 06
  manifest + durable kafka-headless publishNotReadyAddresses:true.
* Remaining A4 inputs: fill the fail-closed digest placeholder with the verified U8 ECR digest
  (aws ecr describe-images; if no image, run I4 build+push first), then render gates + dry-run +
  approval per docs 17-18.
