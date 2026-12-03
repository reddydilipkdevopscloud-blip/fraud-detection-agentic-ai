"""Agentic Fraud Investigation subgraph (LangGraph).

A drop-in investigation node for the existing fraud intelligence
agent. Receives a transaction + the EXISTING fraud model's prediction,
analyzes characteristics, identifies suspicious patterns deterministically,
retrieves evidence via the EXISTING RAG retriever, correlates everything
with Llama 3.3 70B (strict-JSON structured output), and emits a fully
validated InvestigationReport with a guardrail-derived recommendation:
CLEAR / INVESTIGATE / ESCALATE.

The agent never approves or rejects a transaction and never claims
fraud is confirmed without supporting evidence.

Key entry points:
    build_investigation_subgraph(llm_factory=None, retriever=None)
        Compile the subgraph; inject fakes for unit tests.
    get_investigation_subgraph()
        Compiled singleton wired to the existing llm.get_llm() and
        rag_retriever.retrieve_documents.
    run_investigation(transaction, model_prediction, ...)
        Standalone convenience invocation.
"""

from .graph import (
    build_investigation_subgraph,
    get_investigation_subgraph,
    run_investigation,
)
from .schemas import (
    CorrelationResult,
    EvidenceReference,
    InvestigationReport,
    ModelPrediction,
    RiskIndicator,
    TransactionDetails,
    parse_model_prediction,
)
from .state import InvestigationState

__all__ = [
    "build_investigation_subgraph",
    "get_investigation_subgraph",
    "run_investigation",
    "InvestigationState",
    "InvestigationReport",
    "CorrelationResult",
    "ModelPrediction",
    "RiskIndicator",
    "EvidenceReference",
    "TransactionDetails",
    "parse_model_prediction",
]
