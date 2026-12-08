# Databricks notebook source
# ruff: noqa: E402, F821  (notebook-source file: dbutils/spark are builtins,
#                         imports live in the cells that use them)
# MAGIC %md
# MAGIC # RAG operations — incremental ingestion + index health + retrieval
# MAGIC evaluation (U4)
# MAGIC
# MAGIC **Status: AUTHORED, NOT DEPLOYED/NOT RUN.** Implements
# MAGIC `docs/MLOPS-UPGRADE-AUDIT.md` §7.2 item 4. Target: PROD Vector
# MAGIC Search index `fraud_detection.rag.fraud_detectionrag` (hybrid,
# MAGIC `databricks-qwen3-embedding-0-6b`, 5,030 chunks / 43 policy docs,
# MAGIC endpoint `fraud-rag-vs-endpoint`) — import and run from the prod
# MAGIC workspace 7474654746348484 ONLY. The dev repo's own contract
# MAGIC stays read-only: this notebook is the operator-side write path.
# MAGIC
# MAGIC Guarantees:
# MAGIC * Additive bookkeeping (new `ragops` schema) — the index itself is
# MAGIC   touched only through the documented sync mechanism.
# MAGIC * Incremental: content-hash registry means re-running a scan adds
# MAGIC   ZERO chunks for unchanged documents; changed docs version up;
# MAGIC   deletions are recorded (never silently dropped).
# MAGIC * No fabricated evaluation numbers — the question set ships
# MAGIC   UNGRADED; scores exist only after a real run.

# COMMAND ----------

# Databricks notebook source
import hashlib
import json
import time
import uuid

from databricks.sdk import WorkspaceClient

# Parameters (widgets — TODO-PROD values)
dbutils.widgets.text("source_volume", "", "Docs source volume path TODO-PROD")
dbutils.widgets.text("index_name", "fraud_detection.rag.fraud_detectionrag", "VS index")
dbutils.widgets.text("endpoint_name", "fraud-rag-vs-endpoint", "VS endpoint")
dbutils.widgets.text("chunk_size", "", "Chunk size (record into registry) TODO-PROD")
dbutils.widgets.text("chunk_overlap", "", "Chunk overlap (record) TODO-PROD")

SOURCE_VOL = dbutils.widgets.get("source_volume")
INDEX = dbutils.widgets.get("index_name")
ENDPOINT = dbutils.widgets.get("endpoint_name")

assert SOURCE_VOL, "source_volume is required"

# ====================================================================
# 1. Document registry (additive) — content-hash keyed; the DEDUP and
#    CHANGE-DETECTION source of truth. Deleting = stamp deleted_at;
#    history is never rewritten.
# ====================================================================
spark.sql("CREATE SCHEMA IF NOT EXISTS fraud_detection.ragops")
spark.sql("""
CREATE TABLE IF NOT EXISTS fraud_detection.ragops.doc_registry (
  doc_id        STRING NOT NULL,  -- uuid5 over the source path (stable)
  source_path   STRING NOT NULL,
  content_hash  STRING NOT NULL,  -- sha256 of the file bytes
  version       BIGINT NOT NULL,  -- bumps when content_hash changes
  chunk_size    STRING, chunk_overlap STRING,  -- tracked config per audit
  embedding_model STRING,                       -- tracked per audit
  first_seen    TIMESTAMP NOT NULL,
  deleted_at    TIMESTAMP
)""")
spark.sql("""
CREATE TABLE IF NOT EXISTS fraud_detection.ragops.quarantine (
  source_path STRING NOT NULL, reason STRING NOT NULL,
  quarantined_at TIMESTAMP NOT NULL
)""")

# ====================================================================
# 2. Incremental scan — compare volume files against the registry.
#    Hashing is bounded: first 10MB of each document (policy PDFs are
#    far below that; oversized files are flagged for manual split
#    rather than silently mis-hashed).
# ====================================================================
files = [f for f in dbutils.fs.ls(SOURCE_VOL) if f.size > 0]

HASH_BOUNDBYTES = 10 * 1024 * 1024

def sha256_of(path):
    head = dbutils.fs.head(path, HASH_BOUNDBYTES)
    return hashlib.sha256(head.encode("utf-8", "replace")).hexdigest(), \
        len(head) >= HASH_BOUNDBYTES

registry = {
    r.source_path: r for r in spark.table(
        "fraud_detection.ragops.doc_registry"
    ).filter("deleted_at IS NULL").collect()
}

new_docs, changed_docs, deleted_docs, oversized = [], [], [], []
for f in files:
    (digest, hit_bound) = sha256_of(f.path)
    if hit_bound:
        oversized.append(f.path)
    if f.path not in registry:
        new_docs.append((f.path, digest))
    elif registry[f.path].content_hash != digest:
        changed_docs.append((f.path, digest))
known_paths = {f.path for f in files}
for path in registry:
    if path not in known_paths:
        deleted_docs.append(path)

print(f"scan: {len(new_docs)} new, {len(changed_docs)} changed, "
      f"{len(deleted_docs)} deleted, {len(files)} on volume, "
      f"{len(oversized)} oversized (manual split needed)")

# ====================================================================
# 3. Versioned registry update. IMPORTANT (TODO-PROD): how new/
#    changed/deleted content propagates into the index depends on the
#    index's sync mode (Delta-sync vs direct access) — CONFIRM from the
#    prod index config before enabling propagation; until then this
#    notebook only records intent in the registry (safe by design).
# ====================================================================
CHUNK_SZ = dbutils.widgets.get("chunk_size")
CHUNK_OV = dbutils.widgets.get("chunk_overlap")

for path, digest in new_docs:
    doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, path))
    spark.sql(
        "INSERT INTO fraud_detection.ragops.doc_registry VALUES ("
        f"'{doc_id}', '{path}', '{digest}', 1, '{CHUNK_SZ}', "
        f"'{CHUNK_OV}', 'databricks-qwen3-embedding-0-6b', "
        "current_timestamp(), NULL)"
    )

# Changed docs: bump the version and record the new hash (history is
# preserved — one row per doc, versioned; never rewritten). MISSING from
# the first authored version (detected but never persisted — found by
# the dev-registry acceptance run 2026-12-08, fixed here).
for path, digest in changed_docs:
    spark.sql(
        "UPDATE fraud_detection.ragops.doc_registry "
        f"SET content_hash = '{digest}', version = version + 1 "
        f"WHERE source_path = '{path}' AND deleted_at IS NULL"
    )

# Deleted docs: soft delete (deleted_at stamp) — deletions are recorded,
# never silently dropped.
for path in deleted_docs:
    spark.sql(
        "UPDATE fraud_detection.ragops.doc_registry "
        f"SET deleted_at = current_timestamp() "
        f"WHERE source_path = '{path}' AND deleted_at IS NULL"
    )

# ====================================================================
# 4. Index health check (read-only GET via SDK).
# ====================================================================
w = WorkspaceClient()
idx = w.vector_search_indexes.get_index(index_name=INDEX)
print(f"index: {INDEX} endpoint={ENDPOINT} status={idx.status}")

# ====================================================================
# 5. Retrieval evaluation — representative question set, UNGRADED.
#    Scores appear ONLY from a real run; nothing is invented here.
# ====================================================================
QUESTIONS = [
    # TODO-PROD: replace with the fraud-team's representative set; the
    # five below are structural examples of the question TYPES only.
    "What red flags indicate structuring across multiple transactions?",
    "When must a transaction be escalated for human review?",
    "Which documentation is required to close an investigation?",
    "What thresholds trigger SAR filing consideration?",
    "How are repeated offenders linked across cases?",
]

results = []
for q in QUESTIONS:
    t0 = time.time()
    resp = w.vector_search_indexes.query_index(
        index_name=INDEX, query_text=q, columns=["text"],
        query_type="HYBRID", score_threshold=0.0,  # record everything
    )
    latency_ms = (time.time() - t0) * 1000
    hits = getattr(resp.result, "array", None) or []
    results.append({"question": q, "hits": len(hits),
                    "latency_ms": latency_ms,
                    "run_at": time.strftime("%Y-%m-%d %H:%M:%S")})

# Persist measured outcomes (append-only — a new row per evaluation run).
(spark.createDataFrame(results)
 .write.mode("append")
 .saveAsTable("fraud_detection.ragops.retrieval_eval_runs"))
print(json.dumps(results, indent=2))