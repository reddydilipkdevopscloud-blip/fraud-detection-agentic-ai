"""Unit tests: RAG client with a fake Vector Search client (no network)."""

from __future__ import annotations

import pytest

from fraud_platform.common.config import Settings
from fraud_platform.rag.client import RAG_COLUMNS, make_rag_retriever


class FakeResponse:
    def __init__(self, rows):
        self._rows = rows

    def as_dict(self):
        return {"result": {"data_array": self._rows}}


class FakeVectorSearchIndexes:
    def __init__(self, rows=None, error=None):
        self.rows = rows or []
        self.error = error
        self.calls = []

    def query_index(self, **kwargs):
        self.calls.append(kwargs)
        if self.error:
            raise self.error
        return FakeResponse(self.rows)


class FakeClient:
    def __init__(self, rows=None, error=None):
        self.vector_search_indexes = FakeVectorSearchIndexes(rows, error)


SETTINGS = Settings(rag_index_name="fake.index", rag_num_results=3)

ROWS = [
    ["c1", "fraud-guide.pdf", "Balance drains are suspicious."],
    ["c2", "fraud-guide.pdf", "Large transfers to empty destinations."],
    ["c3", "policy.docx", "Escalate when the model predicts fraud."],
]


class TestMakeRagRetriever:
    def test_maps_rows_to_documents_and_unique_sources(self):
        client = FakeClient(rows=ROWS)
        retriever = make_rag_retriever(client, settings=SETTINGS)

        out = retriever("balance drain fraud")

        assert len(out["documents"]) == 3
        assert out["documents"][0] == {
            "chunk_id": "c1",
            "source": "fraud-guide.pdf",
            "chunk_text": "Balance drains are suspicious.",
        }
        # unique sources (two chunks share one source)
        assert sorted(out["sources"]) == ["fraud-guide.pdf", "policy.docx"]

    def test_passes_index_columns_and_limit(self):
        client = FakeClient(rows=ROWS)
        retriever = make_rag_retriever(client, settings=SETTINGS)

        retriever("query")

        call = client.vector_search_indexes.calls[0]
        assert call["index_name"] == "fake.index"
        assert call["num_results"] == 3
        assert call["columns"] == RAG_COLUMNS
        assert call["query_text"] == "query"

    def test_empty_index_returns_empty_documents(self):
        retriever = make_rag_retriever(FakeClient(rows=[]), settings=SETTINGS)
        out = retriever("anything")
        assert out == {"documents": [], "sources": []}

    def test_short_rows_are_skipped_not_crashing(self):
        client = FakeClient(rows=[["c1", "only-two"], ROWS[0]])
        out = make_rag_retriever(client, settings=SETTINGS)("q")
        assert len(out["documents"]) == 1
        assert out["documents"][0]["chunk_id"] == "c1"

    def test_plain_dict_response_object_supported(self):
        class DictClient(FakeClient):
            def __init__(self):
                super().__init__()
                class Plain:
                    pass
                plain = Plain()
                plain.vector_search_indexes = type(
                    "P",
                    (),
                    {"query_index": staticmethod(lambda **kw: {"result": {"data_array": ROWS}})},
                )()
                self.vector_search_indexes = plain.vector_search_indexes

        out = make_rag_retriever(DictClient(), settings=SETTINGS)("q")
        assert len(out["documents"]) == 3

    def test_errors_propagate_for_workflow_degradation(self):
        retriever = make_rag_retriever(
            FakeClient(error=RuntimeError("endpoint unavailable")),
            settings=SETTINGS,
        )
        with pytest.raises(RuntimeError, match="endpoint unavailable"):
            retriever("q")

    def test_default_settings_target_real_existing_index(self):
        """Production default must point at the real read-only index."""
        s = Settings()
        assert s.rag_index_name == "fraud_detection.rag.fraud_detectionrag"
        assert s.rag_num_results >= 3
