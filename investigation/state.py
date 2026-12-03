"""State contract for the investigation subgraph.

InvestigationState is a SUPERSET of the existing FraudAgentState keys
(messages / question / documents / sources / answer — see
agent_state.py) plus investigation-only keys, all optional
(total=False). Because the shared keys match, the compiled subgraph can
be added as a node to the existing supervisor/agent graph: shared keys
sync in both directions, and unknown parent keys are simply preserved.

INPUT keys (integration contract):
    transaction            dict of the 7 raw PaySim fields
    transaction_reference  str
    model_prediction       dict {label: 0|1, ...} or raw serving string
    provided_evidence      list of {chunk_id, source, chunk_text}
                          (optional — evidence already retrieved by the
                          parent graph; the subgraph will not re-retrieve)

OUTPUT keys (integration contract):
    investigation_report   InvestigationReport.model_dump() (validated)
    recommended_action     "CLEAR" | "INVESTIGATE" | "ESCALATE"
    requires_human_review  bool
    documents / sources    evidence retrieved by the subgraph (shared keys,
                          so the parent graph sees them too)
    answer                 one-paragraph investigation summary
"""

from typing import Annotated, Any, TypedDict

from langgraph.graph.message import add_messages


class InvestigationState(TypedDict, total=False):
    """Superset of FraudAgentState + investigation keys."""

    # --- keys shared with FraudAgentState (integration contract) ---
    messages: Annotated[list, add_messages]
    question: str
    documents: list
    sources: list
    answer: str

    # --- subgraph inputs ---
    transaction: dict
    transaction_reference: str
    model_prediction: dict
    prediction_status: str  # ok | missing | parse_error (from parent handoff)
    provided_evidence: list

    # --- subgraph working keys ---
    investigation_id: str
    transaction_context: dict
    validation_error: str
    risk_indicators: list
    rag_query: str
    retrieval_status: str  # success | empty | error | provided | skipped
    rag_documents: list
    correlation: dict
    degraded: bool
    investigation_error: str

    # --- subgraph outputs ---
    investigation_report: dict
    recommended_action: str
    requires_human_review: bool
