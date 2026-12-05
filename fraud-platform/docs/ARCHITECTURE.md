# Architecture

Real-time fraud detection with human-in-the-loop review. Every stage
fail-closed; every state transition audited.

## Flow

1. **Simulator** (`simulator/`) streams PaySim rows over HTTP with
   deterministic ids, retries and pacing (`--tps`).
2. **Ingestion** (`api/`) — POST /v1/transactions. Idempotent on
   `transaction_id` (unique index + IntegrityError race guard).
   One atomic commit writes transaction + audit event + outbox row.
3. **Dispatcher** (`worker/dispatcher.py`) claims PENDING outbox rows
   with `FOR UPDATE SKIP LOCKED` (concurrent-safe), publishes to Redis,
   marks DISPATCHED in the same transaction. Attempts capped; rows
   exceeding the cap park FAILED with an audit event (never dropped).
4. **Celery worker** (`worker/celery_entry.py`) runs the pipeline per
   transaction: score → decide → route. At-least-once delivery; the
   pipeline is idempotent (a transaction that left RECEIVED is skipped).
5. **Scoring** (`scoring/`) — Databricks Model Serving client with
   backoff + circuit breaker, or a deterministic mock for dev/tests.
   Mock is hard-blocked when environment=production unless explicitly
   overridden. 15-field contract identical to the training pipeline.
6. **Decision engine** (`decision/`) — versioned policy demo-v1
   (0.20/0.60 boundaries). Fail-closed: scoring failure → HOLD, never
   approval. label=1 never auto-clears regardless of probability.
7. **Investigation** (`investigation/`) — 6-node LangGraph workflow:
   context analysis → deterministic red-flag patterns → RAG evidence
   (Vector Search over 43 fraud-policy docs) → LLM evidence correlation
   (Llama 3.3 70B, structured output, never raises) → report with
   citation filtering (fabricated chunk ids dropped) → **interrupt**
   for a human. Durable PostgreSQL checkpoints: the workflow pauses at
   the interrupt and ANY process can resume it on a human decision.
8. **Human review** (`api/routers/reviews.py`, `dashboard/`) — queue,
   case detail (report, evidence, audit trail), decision POST
   (APPROVE/DECLINE/ESCALATE). First decision stands (UNIQUE + 409 on
   duplicates). Humans hold final authority; the AI recommendation is
   advisory only.

## Safety guardrails

* LLM proposes; deterministic `derive_recommendation` decides. CLEAR
  requires label 0 + no indicators + successful retrieval + cited
  evidence + consistent alignment. Confidence caps: degraded 0.3,
  no-evidence 0.5, weak-alignment 0.6.
* Retrieval errors set `retrieval_status=error` → CLEAR impossible.
* Outbox/audit/status transitions are single-transaction atomic.
* Auth is fail-closed: no configured keys → 503, missing header → 401,
  unknown key → 403 (constant-time compare).

## Storage

Six tables: transactions, outbox_messages, investigations, decisions,
audit_events, model_predictions (see `models/entities.py`, Alembic
0001/0002). LangGraph checkpoint tables (checkpoints,
checkpoint_blobs, checkpoint_writes) are created by PostgresSaver
.setup() and are not Alembic-managed.

## Databricks touchpoints

* Model Serving endpoint `fraud-detection-serving` (re-creation
  pending approval; serving mode fails closed until then).
* LLM `databricks-meta-llama-3-3-70b-instruct` via ChatDatabricks.
* Vector Search index `fraud_detection.rag.fraud_detectionrag`
  (read-only hybrid, qwen3 embeddings, 5,030 chunks) — never modified.
