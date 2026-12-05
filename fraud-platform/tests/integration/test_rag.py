"""Integration test: live read-only RAG smoke (Phase 8).

Queries the EXISTING Vector Search index fraud_detection.rag.fraud_detectionrag
(43 fraud-policy docs) — no resource is created, modified, or deleted;
read-only hybrid queries against an existing serverless endpoint.
Skipped automatically if the workspace/index is unreachable."""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.integration

QUERY = "origin account drained to zero by a large transfer — red flags?"


def _workspace_client():
    """WorkspaceClient or None. Auth is unavailable inside some
    execution contexts (e.g. subprocess pytest runs on serverless
    compute with no notebook runtime) — skip, don't fail, there."""
    try:
        from databricks.sdk import WorkspaceClient

        return WorkspaceClient()
    except Exception:
        return None


class TestLiveVectorSearchSmoke:
    def test_real_index_returns_documents(self):
        from fraud_platform.common.config import Settings
        from fraud_platform.rag.client import RAG_COLUMNS, make_rag_retriever

        client = _workspace_client()
        if client is None:
            pytest.skip("no workspace auth in this environment")

        settings = Settings(rag_num_results=3)

        # Verify the index exists (read-only metadata lookup) before querying
        index = client.vector_search_indexes.get_index(
            index_name=settings.rag_index_name
        )
        assert index.name == settings.rag_index_name

        retriever = make_rag_retriever(client, settings=settings)
        out = retriever(QUERY)

        assert out["documents"], "expected at least one retrieved chunk"
        first = out["documents"][0]
        assert set(first.keys()) == set(RAG_COLUMNS)
        assert first["chunk_text"], "chunk text must be populated"
        assert out["sources"], "sources must be derived"
        # Documents carry real identifiers usable as citations
        assert all(d["chunk_id"] for d in out["documents"])
