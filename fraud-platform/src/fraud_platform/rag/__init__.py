"""RAG evidence retrieval (Phase 8) — Databricks Vector Search."""

from .client import RAG_COLUMNS, make_rag_retriever

__all__ = ["RAG_COLUMNS", "make_rag_retriever"]
