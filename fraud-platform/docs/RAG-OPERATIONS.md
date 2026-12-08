# RAG Operations — incremental ingestion, index health, evaluation (U4)

**Status: authored in the dev repo. Offline validation recorded in
IMPLEMENTATION_TRACKER.md's 2026-12-08 U1–U5 entry. NOT DEPLOYED,
NOT RUN — no documents ingested, no index modified, no evaluation
scores produced.** Covers `docs/MLOPS-UPGRADE-AUDIT.md` §4 gaps.

## What was delivered

| Artifact | Covers (audit gap) |
| --- | --- |
| `deploy/databricks/pipeline3/rag_operations.py` | Content-hash document registry (versioned, dedup, deletion tracking, never rewrites history) in a new additive `ragops` schema; bounded incremental scan (unchanged docs = zero work); quarantine table; chunk-size/overlap + embedding-model config tracked per registry row; read-only index health check via SDK; representative question set that ships **ungraded** — hits/latency measured and persisted append-only only on a real run |

## Operator import (prod workspace 7474654746348484 only)

1. Resolve the `TODO-PROD` widgets (source volume, chunk config, and
   the real fraud-team question set — the five shipped are structural
   question-TYPE examples only).
2. **Confirm the index's sync mode from the prod config** (Delta-sync
   vs direct access) — this determines how new/changed/deleted
   documents propagate. Until confirmed, the notebook records intent
   in the registry only and does not push content to the index.
3. Import as a notebook, run the registry + health sections; wire the
   evaluation section to a schedule once the question set is real.

## Verified references (from the audit)

* Index `fraud_detection.rag.fraud_detectionrag` (hybrid,
  `databricks-qwen3-embedding-0-6b`, 5,030 chunks / 43 documents),
  endpoint `fraud-rag-vs-endpoint` — read-only from the dev repo;
  this notebook is the operator-side write path.

## Rollback

```sql
DROP SCHEMA fraud_detection.ragops CASCADE;  -- registry + eval runs
                                            -- only; index untouched
```

## Non-negotiables honoured

* The dev-repo application's read-only RAG contract is unchanged.
* No fabricated retrieval metrics — the question set ships ungraded;
  scores exist only after a real prod run.
* Additive only; incremental only; history never rewritten.
