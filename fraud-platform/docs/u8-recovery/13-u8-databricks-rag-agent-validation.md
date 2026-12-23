# U8.3 + U8.4 - Databricks Serving / RAG / Agent Validation (2026-12-22)

## 1. U8.3 - Model serving (Databricks plane: verified LIVE this session)
| Check | Evidence (2026-12-22) |
| --- | --- |
| Endpoint state | fraud-detection-serving READY, NOT_UPDATING, NOT_SUSPENDED (id d1eba43cab1846ee808b62b4666b8727) |
| Entity | fraud_random_forest-1 = fraud_detection.ml_models.fraud_random_forest v1 (run ab0be6a6e87d434f86ba32fe183862f1); UC model present |
| Scaling | scale-to-zero min 0 / max 4 (U7.6 record; config_version 1) - cold starts expected |
| SP authentication | Endpoint ACLs verified: EKS SP 509f6d0d-... and app SP 64a989f9-... CAN_QUERY (principals confirmed on the ACL today; grants from U7.7 stand) |
| Workspace connectivity | host dbc-24c77984-6ca3.cloud.databricks.com:443 public - EKS egress via NAT (same architecture that worked from the old account EKS) |
| Request/response schema | Scoring provider=serving, endpoint name from ConfigMap; known-good reference: U7.7 thread review-f2a87f878589 prediction pk df0a9516-8f33-5fc7-9c84-9da0193ba081 (provider "databricks", label output, latency incl. cold start) and U7.8 Phase 4 thread review-76230d861292 (latency 76,690.6ms cold start) |
| Error handling / timeouts | app-side httpx client (timeout + transport config from app source); serving scale-to-zero means first request may wait for provisioning - smoke must treat <120s first-prediction latency as acceptable cold start, subsequent <10s |

EKS-side (WSL, after U8.2 deploy):
1. Secret KEYS DATABRICKS_HOST + DATABRICKS_TOKEN present in fraud-platform-secrets (names only - never print).
2. kubectl -n fraud-platform logs deploy/fraud-platform-api | grep -iE 'serving|databricks' -> client init
   with endpoint fraud-detection-serving, no 401/403.
3. Readiness /ready 200 on both api pods (dependency-aware probe includes serving config load).
4. One scored request through the API stack occurs in U8.5 smoke - THAT is the end-to-end auth+network proof
   (do not hand-craft requests outside the smoke run).

## 2. U8.4 - RAG (Databricks plane: verified LIVE this session)
| Check | Evidence (2026-12-22) |
| --- | --- |
| Vector Search endpoint | fraud-rag-vs-endpoint (STANDARD) present |
| Index | fraud_detection.rag.fraud_detectionrag - backing table verified: Managed Vector Index with Delta Sync, columns chunk_id/source/chunk_index/chunk_text/character_count + embedding column __db_chunk_text_vector (array<float>) |
| App config alignment | ConfigMap FRAUD_RAG_INDEX_NAME=fraud_detection.rag.fraud_detectionrag, FRAUD_RAG_NUM_RESULTS=5 - matches the verified index |
| Retrieval logging / observability | UC ops/telemetry tables exist (session can query them for smoke evidence); Live Telemetry Sync job 34256837434147 still PAUSED - resume is a separate approval decision AFTER U8.5 |
EKS-side (WSL, post-deploy): api logs must show retrieval query successes (5 results) during smoke;
session will verify retrieval rows in UC tables against the smoke run-id.

## 3. U8.4 - Agent
| Piece | State |
| --- | --- |
| LangGraph agent on EKS | ConfigMap: CHECKPOINT_BACKEND=postgres (checkpoints in PG, not Lakebase, for the EKS app); agent runs inside api/worker containers (same image) |
| Fraud prediction tool | scoring provider=serving -> agent tool calls the endpoint (U8.3) |
| Agent-to-serving integration | same httpx client + token; validated end-to-end in U8.5 |
| Databricks app fraud-detection-agent | **UNAVAILABLE - deployments list EMPTY (found live today)**. Was RUNNING in U7.6/U7.7 (option-B app: agent HTTP surface + Lakebase checkpoint writer, ep-lively-rain-d8mz58sn). DECISION REQUIRED: restore (redeploy) or scope U8.4 to EKS-only. Lakebase endpoints (primary + read-replica-1) are healthy, so restoring only needs the app redeploy. |
| Error handling / response correctness | validated by smoke gates: decision rows with policy_version demo-v1, provider "databricks" (varchar(16) constraint), thresholds 0.20/0.60 applied |

## 4. Missing dependencies / blockers
1. Databricks app redeploy decision (above) - the only Databricks-plane gap.
2. U8.2 app deployment (EKS agent pieces not yet live).
3. U8.1 topics (consumer + pipeline need the six topics).
4. Telemetry resume (post-smoke approval).

## 5. Acceptance criteria (evidence)
U8.3: smoke prediction rows in app model_predictions with provider="databricks" + endpoint id
match + latency recorded; api logs show no auth/network errors.
U8.4: retrieval query evidence (UC query rows for the smoke run); LangGraph decision +
investigation rows in PG for each smoke transaction; (if restored) Databricks app RUNNING +
Lakebase checkpoint write evidence.

## 6. Safety
No tokens/credentials printed anywhere (ACL principals are IDs, not secrets). No Databricks
config changed by the session. Old AWS account untouched.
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
