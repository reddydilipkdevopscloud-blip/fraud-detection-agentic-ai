# U8-FRAUD-PLATFORM-DEPLOYMENT - Milestone Status Matrix (2026-12-22)
Environment: EKS fraud-platform-sydney (ap-southeast-2, account 962988651480, ns fraud-platform);
Databricks workspace dbc-24c77984-6ca3 (org 7474654746348484); repo fraud-kafka-u73-feature-build (WSL).
Old account 523109313332: NEVER accessed or modified (standing rule).

## 1. Session boundary (unchanged, re-verified 2026-12-21)
This session has NO AWS/EKS access (no aws/kubectl/eksctl, no ~/.aws, no ~/.kube, 0 AWS env vars).
All EKS execution = user WSL. All Databricks-plane verification = session tools (executed live below).

## 2. Live evidence collected this session (Databricks plane, 2026-12-22)
| Check | Result |
| --- | --- |
| Serving endpoint fraud-detection-serving (id d1eba43cab1846ee808b62b4666b8727) | READY; config NOT_UPDATING; NOT_SUSPENDED |
| Endpoint ACLs | principals present: EKS SP 509f6d0d-2890-4417-abe5-0ce60f5a572c, app SP 64a989f9-1691-4503-a0bc-48b0e81baa7c, user, admins (CAN_QUERY per U7.7 grant record) |
| UC model fraud_detection.ml_models.fraud_random_forest | present (v1 entity fraud_random_forest-1, run ab0be6a6...) |
| Databricks app fraud-detection-agent | **UNAVAILABLE; deployments list EMPTY** (was RUNNING in U7.6/U7.7 - needs user decision, see 4.1) |
| Lakebase project fraud-agent-checkpoints (branch production) | endpoints primary + read-replica-1 both listed |
| Vector Search | endpoint fraud-rag-vs-endpoint (STANDARD) present |
| RAG backing table fraud_detection.rag.fraud_detectionrag | present; type FOREIGN "Managed Vector Index with Delta Sync"; embedding column __db_chunk_text_vector (array<float>) present |
| Telemetry job 34256837434147 "Fraud Platform Live Telemetry Sync" | still PAUSED (cron 0 */5 * * * ?) |

## 3. User-confirmed EKS status (received 2026-12-22)
Cluster active; 4 worker nodes Ready; PostgreSQL running; Kafka 3-broker KRaft running
(quorum 3 voters, leader ID 2, max follower lag 0); kafka exporter running; kafka-headless
patched publishNotReadyAddresses:true. Six topics defined in manifest but creation NOT confirmed.

## 4. Findings / gaps (each blocks a milestone until resolved)
1. **Databricks app UNAVAILABLE, zero deployments** (U8.4). Either it was stopped deliberately
   during U8 (needs confirmation) or the deployment was lost. Decision required: restore it
   (redeploy from Git source) or scope U8.4 to the EKS-side agent only. Lakebase endpoints
   (primary + read-replica-1) are healthy, so restoring only needs the app redeploy.
2. **kustomization.yaml still pins the OLD-account ECR** (523109313332... digest ad9a02ab...) -
   A1 re-pin NOT done in the workspace copy; WSL repo must be checked and re-pinned to
   962988651480... with a digest that exists in the U8 ECR (I4 output). Blocks U8.2 apply.
3. **kustomization resources reference 12-kafka-topics.yaml (the ORIGINAL, two latent defects),
   not 12-kafka-topics-fixed.yaml.** Any full `apply -k` would deploy the broken Job. Fix the
   reference before A4, or apply the fixed file standalone for U8.1 (recommended sequence below).
4. RESOLVED 2026-12-22: U8.1 topics DEPLOYED + user-verified (Job complete; 6 topics; 33 partitions; RF=3; all partitions led, ISR>=2; quorum 3 voters, max follower lag 0).
5. App workloads (api/worker/beat/kafka-consumer) deployment state on U8 unknown - presumed
   NOT deployed (user status lists only PG/Kafka/exporter) - verify live in WSL (doc 12).

## 5. Milestone matrix
| Milestone | Status | Next action | Owner |
| --- | --- | --- | --- |
| U8.1 Kafka topics | **COMPLETE (user-verified 2026-12-22): Job completed; 6 topics, 33 partitions, RF=3, all led, ISR>=2; quorum 3 voters, max lag 0** | none - do NOT recreate topics or rerun the Job | closed |
| U8.2 App deployment | Manifests inventoried (static); live state unknown; image pin stale | WSL: inspect live, A1 re-pin, A2 secrets, A4 apply (doc 12) | user WSL + approval |
| U8.3 Databricks serving | Endpoint READY + ACLs verified live (session); EKS-side auth config unverified | WSL: secret presence + connectivity gates (doc 13) | session (done) + user WSL |
| U8.4 RAG/Agent | Databricks side verified live EXCEPT app UNAVAILABLE; EKS agent unverified | user decision on app; WSL retrieval/agent gates (doc 13) | blocked (4.1) + user WSL |
| U8.5 10-txn smoke | Plan prepared | readiness checks then Job (doc 14) | user WSL (approval-gated) |
| U8.6 20k load | Plan prepared | NOTHING executed - explicit approval required (doc 14) | blocked (approval) |

## 6. Genie responsibility matrix (per milestone)
U8.1: DONE(session)=manifest verification incl. re-hash 00e32449df4e79040234642e3ab95491f615bafe945e61f3efd0ecddf7df8172, bootstrap-vs-Service static check,
quorum-check and script-mount validation; EXECUTABLE(session)=none beyond docs (no kubectl);
WSL=pre-flight gets + apply + wait + logs; APPROVAL=apply execution; BLOCKED=none (Kafka 3/3
Ready per user status); EVIDENCE=Job complete + 6 describe outputs showing per-topic partitions,
RF=3, ISR>=2.
U8.2: DONE(session)=static manifest inventory (03/04/16/kustomization/01-configmap) + stale-pin
finding; EXECUTABLE=session can generate corrected kustomization patch artifact on request;
WSL=all live inspection + A1/A2/A4; APPROVAL=A4 apply + any image build/push; BLOCKED=A1 re-pin
digest (I4 output) and U8.1 completion; EVIDENCE=rollouts 2/2+2/2+1/1+1/1, pods Ready, migrate
job complete, secret KEYS present (names only), api /ready 200.
U8.3: DONE(session)=live endpoint/ACL/model verification (this doc, section 2); EXECUTABLE=
session re-verification post-deploy; WSL=secret presence check, connectivity evidence in api
logs; APPROVAL=secret value provisioning (user-supplied DATABRICKS_TOKEN - never printed);
BLOCKED=U8.2 deploy; EVIDENCE=successful scored prediction from EKS pod via endpoint.
U8.4: DONE(session)=VS endpoint + index backing table + Lakebase + telemetry-paused verification;
EXECUTABLE=session can query UC retrieval/ops tables for smoke evidence; WSL=RAG/agent gates;
APPROVAL=app redeploy decision (4.1), telemetry resume; BLOCKED=app UNAVAILABLE, U8.2/U8.3;
EVIDENCE=retrieval query hits + agent decision rows + correct provider=databricks predictions.
U8.5: DONE=session=plan + gates (doc 14); WSL=execute after readiness; APPROVAL=execution;
BLOCKED=U8.1-U8.4 readiness; EVIDENCE=10/10 end-to-end rows + zero DLQ + lag 0.
U8.6: DONE=session=plan (doc 14); WSL=execute ONLY on explicit approval; APPROVAL=mandatory,
not to be inferred; BLOCKED=U8.5 pass + approval; EVIDENCE=20 batches reconciled 20000/20000.

## 7. Dependency-ordered path to full U8 deployment
D3 topics COMPLETE (user-verified 2026-12-22) -> A1 corrected files delivered (docs 15) -> A2 secrets
presence check -> A4 apply -k (api/worker/beat/consumer/migrate/monitoring) -> component
readiness gates (doc 12) -> U8.3/U8.4 gates (doc 13) -> U8.5 smoke (doc 14) -> [approval]
U8.6 20k -> telemetry resume decision -> U8 validation final report (todo 3).

## 8. Confirmations
Read-only session: only Databricks-plane GET calls + workspace file reads + generation of this
document set. No deployment, patch, restart, scale, PVC/PV change, secret exposure, or
old-account access performed. No test (smoke/20k) executed.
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
