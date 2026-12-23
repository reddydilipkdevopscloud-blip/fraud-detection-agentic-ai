# U8.5 + U8.6 - E2E Smoke (10 txns) and 20k Load-Test Plans (2026-12-22)
GATES: U8.5 executes ONLY after U8.1-U8.4 readiness all PASS. U8.6 NEVER executes without
explicit, separate approval. No uncontrolled transaction generation at any point.

## 1. U8.5 - Controlled 10-transaction smoke test
Run-id pattern: U8-SMOKE-10R-<UTC timestamp> (record it; all evidence keys on it).
Preconditions (must ALL be true immediately before starting):
  [x] U8.1: six topics CONFIRMED 2026-12-22 (Job complete; 33 partitions, RF=3; all led, ISR>=2; quorum lag 0)
  [ ] U8.2: api 2/2, worker 2/2, beat 1/1, kafka-consumer 1/1 Ready; migrate Complete
  [ ] U8.3: api logs clean of auth errors; secret keys present
  [ ] U8.4: VS index reachable (retrieval config loads); app decision path armed
  [ ] transaction-generator scaled to 0; consumer lag 0; DLQ empty
Execution:
  cd ~/fraud-kafka-u73-feature-build
  # one-shot generator Job for exactly 10 transactions at 1 TPS, run-id tagged U8-SMOKE-10R-<ts>
  # (use the A6 smoke Job definition; the standing deployment stays scaled 0)
  kubectl -n fraud-platform apply -f <smoke-job.yaml> && kubectl -n fraud-platform wait --for=condition=complete job/<smoke-job> --timeout=300s
End-to-end gate checklist (all 10 txns):
| Gate | Evidence command (WSL) | Expected |
| --- | --- | --- |
| Ingestion + Kafka publication | consumer logs / kafka-console-consumer on fraud.transactions.raw (bounded) | 10 events published |
| Consumer processing | consumer logs: batch committed, 0 DLQ | 10 consumed, lag 0 |
| DB persistence | psql via PG pod: transactions count for run-id window | 10 rows |
| Fraud prediction | model_predictions rows | 10, provider='databricks' (varchar(16)), latency recorded (first may be ~60-120s cold start) |
| Investigation/decision flow | investigations + decisions rows; beat logs show dispatch/process ticks | 10 decisions, policy_version demo-v1, thresholds applied |
| API response | api logs: 10x POST /v1/transactions 2xx | 10/10 |
| Logs/metrics/monitoring | Grafana dashboards (fraud-platform, kafka-streaming, langgraph-agent); prometheus targets up | panels populated |
Session-side adjudication: paste the evidence outputs; session additionally verifies UC-side
retrieval/ops rows for the run-id (todo 3) and reconciles counts.
Pass criteria: 10/10 through every gate; zero DLQ; zero errors; final lag 0.
Rollback/containment: none required (additive data only); if any gate fails, STOP - do not
generate more transactions; paste failing gate output.

## 2. U8.6 - 20,000-transaction load test (PLAN ONLY - explicit approval required)
Pattern: 20 batches x 1000 transactions at 10 TPS (U7.8 orchestrator shape). Run-ids
U78-LOAD-B<NN>-<ts>. Orchestrator: 04-u78-load-20k.sh; readiness battery: u78-readiness-battery.sh
(both in the WSL repo; gates: lag stop 5000, drain 500, batch deadline 600s).
| Dimension | Plan / threshold |
| --- | --- |
| Rate + batches | 10 TPS sustained; 20 sequential batches; per-batch deadline 600s |
| Kafka partition distribution | 6 partitions; verify even-ish spread via consumer group describe per batch |
| Consumer lag | stop gate 5000 during batch; drain <500 within drain window between batches; exporter scrape interval respected |
| API latency + error rate | p50/p95 from api logs + prometheus; error rate 0 tolerated at 10 TPS |
| DB performance | PG pod CPU/mem + insert throughput; no lock/timeout errors in worker logs |
| Model-serving latency | cold start amortized (min 0/max 4 scale-to-zero: expect one warm-up; then per-request latency from model_predictions) |
| Resource utilization | node + pod utilization via kube-state-metrics/prometheus; watch ng-general-2 saturation (4 nodes) |
| Data integrity + reconciliation | per batch: 1000 published = 1000 consumed = 1000 PG rows; cumulative 20000; DLQ 0; final lag 0; session cross-checks UC-side counts by run-id |
Preconditions: U8.5 passed; separate explicit approval recorded in-thread; telemetry resume
decision made; monitoring dashboards live; generator still scaled 0 until orchestrator starts.
STOP conditions: any batch deadline miss, lag > 5000 sustained, error rate > 0 sustained,
DLQ > 0, node memory pressure - then halt generation (orchestrator stop), preserve evidence.

## 3. Confirmations
No smoke or load test executed by the session. No transaction generation started. No EKS
mutation. Old account untouched. Plans only.
\n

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
