# Pipeline 3 — RAG operations integration acceptance

**Date:** 2026-12-08 · dev workspace, schema `workspace.fraud_platform_dev_ragops`.

## Verdict: PARTIAL — registry/dedup/versioning logic PASS on dev; Vector Search index sync + retrieval eval = PRODUCTION HANDOVER REQUIRED

## Executed evidence (registry logic, real run on a controlled 3-doc volume)

The scan + registry logic of `deploy/databricks/pipeline3/rag_operations.py`
(sections 1-3, dev-bound) ran on /Volumes/workspace/fraud_platform_dev/testdata/rag_docs:

* **scan 1** (3 new docs): 3 new → registered v1 each (uuid5 doc_id, sha256
  content hash).
* **scan 2** (unchanged): 0 new / 0 changed / 0 deleted — content-hash dedup
  proven; unchanged re-runs add ZERO work.
* **scan 3** (doc-b rewritten, doc-c deleted): 1 changed → doc-b version
  bumped to v2 with the new hash; 1 deleted → doc-c soft-deleted
  (`deleted_at` stamped, history preserved — never silently dropped).
* **scan 4** (stable again): 0/0/0.
* **Oversized gate**: with the 10MB hashing bound overridden to 64 bytes
  (flag-logic test, clearly labeled), a 200-byte doc was correctly flagged
  for manual split.

## Defect found & fixed (fixed in the notebook itself)

* **Changed/deleted docs were detected but NEVER persisted** — section 3
  only INSERTed new docs, so version bumps and deletions would be re-reported
  forever and the registry would never reflect them. Fixed: version-bump
  UPDATEs for changed docs + soft-delete UPDATEs for deleted docs, with a
  comment recording the finding.

## What cannot run in dev (handover)

Sections 4-5 need the PROD Vector Search index
`fraud_detection.rag.fraud_detectionrag` + endpoint `fraud-rag-vs-endpoint`
(exist only in 7474654746348484; no VS endpoint may be created here — paid
infrastructure is prohibited, and the prod index must never be recreated).
Index propagation stays TODO-PROD by design until the index's sync mode
(Delta-sync vs direct) is confirmed from the prod config. The 5-question
retrieval evaluation set ships UNGRADED — scores exist only after a real
prod run; none are invented.

## Operator acceptance (handover)

Authorization: prod workspace owner (index read + ragops schema create).
Import the notebook, set widgets (source_volume of the 43 policy docs,
index/endpoint names, chunk config), run: expect first scan to register the
corpus, second scan 0/0/0; then confirm sync mode and enable propagation;
then run the retrieval eval and review `fraud_detection.ragops.retrieval_eval_runs`.
Rollback: `DROP SCHEMA fraud_detection.ragops CASCADE` — the index itself is
never modified by this notebook (write path is the documented sync only).
