"""RAG retrieval against the existing Databricks Vector Search index.

Queries fraud_detection.rag.fraud_detectionrag (existing index, must
not be re-created) and returns retrieved documents plus their unique
source filenames.
"""

from config import (
    VECTOR_SEARCH_INDEX,
    RAG_NUM_RESULTS,
    RAG_COLUMNS,
    get_workspace_client,
)


def retrieve_documents(question: str) -> dict:
    """Query the Vector Search index and return documents + sources.

    Returns a dict with:
      - "documents": list of {chunk_id, source, chunk_text}
      - "sources":    unique list of source filenames
    """
    # Observability: retrieval latency + status only — no content logged
    import time as _time
    from observability import log_tool_call

    started = _time.perf_counter()
    try:
        response = get_workspace_client().vector_search_indexes.query_index(
            index_name=VECTOR_SEARCH_INDEX,
            query_text=question,
            columns=RAG_COLUMNS,
            num_results=RAG_NUM_RESULTS,
        )
        log_tool_call(
            "rag_retrieval",
            (_time.perf_counter() - started) * 1000.0,
            status="success",
        )
    except Exception as e:
        log_tool_call(
            "rag_retrieval",
            (_time.perf_counter() - started) * 1000.0,
            status="error",
            error=type(e).__name__,
        )
        raise

    result = (
        response.as_dict()
        if hasattr(response, "as_dict")
        else response
    )

    rows = result.get("result", {}).get("data_array") or []

    documents = [
        {
            "chunk_id": row[0],
            "source": row[1],
            "chunk_text": row[2],
        }
        for row in rows
    ]

    sources = list({
        doc["source"] for doc in documents
    })

    return {
        "documents": documents,
        "sources": sources,
    }
