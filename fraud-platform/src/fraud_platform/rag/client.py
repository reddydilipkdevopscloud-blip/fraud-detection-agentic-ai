"""Vector Search RAG client (Phase 8).

Queries the EXISTING index fraud_detection.rag.fraud_detectionrag
(backed by the existing fraud-rag-vs-endpoint serverless endpoint)
via the Databricks SDK. The index is hybrid (qwen3-embedding-0-6b) —
query_text triggers the hybrid path server-side. No resources are
created or modified; read-only queries only.

Errors PROPAGATE — the investigation workflow's rag_evidence_retrieval
catch converts them into retrieval_status="error", which the
deterministic guardrail treats as insufficient evidence (never CLEAR).
No document content is ever logged — latency + status only."""

from __future__ import annotations

import time

from ..common.config import Settings, get_settings
from ..common.logging import log_event

# Positional contract with the index: rows come back as arrays in
# this column order.
RAG_COLUMNS = ["chunk_id", "source", "chunk_text"]


def make_rag_retriever(client=None, settings: Settings | None = None):
    """Build a retriever(query) -> {"documents", "sources"} callable.

    client: an object exposing .vector_search_indexes.query_index(...)
    (the Databricks SDK WorkspaceClient shape; tests inject a fake)."""
    settings = settings or get_settings()

    if client is None:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()

    index_name = settings.rag_index_name
    num_results = settings.rag_num_results

    def retrieve(query: str) -> dict:
        started = time.perf_counter()
        try:
            response = client.vector_search_indexes.query_index(
                index_name=index_name,
                query_text=query,
                columns=RAG_COLUMNS,
                num_results=num_results,
            )
        except Exception as exc:
            log_event(
                "rag_retrieval",
                status="error",
                latency_ms=round((time.perf_counter() - started) * 1000, 1),
                error=type(exc).__name__,
            )
            raise

        result = response.as_dict() if hasattr(response, "as_dict") else response
        rows = result.get("result", {}).get("data_array") or []

        documents = [
            {
                "chunk_id": row[0],
                "source": row[1],
                "chunk_text": row[2],
            }
            for row in rows
            if len(row) >= 3
        ]
        sources = list({doc["source"] for doc in documents})

        log_event(
            "rag_retrieval",
            status="ok",
            latency_ms=round((time.perf_counter() - started) * 1000, 1),
            documents=len(documents),
        )
        return {"documents": documents, "sources": sources}

    return retrieve
