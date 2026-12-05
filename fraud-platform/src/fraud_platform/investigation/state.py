"""State contract for the investigation workflow (Phase 7).

TypedDict with all keys optional (total=False): each node returns a
partial update. Adapted from the proven fraud_agent investigation
state contract for the fraud-platform worker/API integration.

INPUT keys (set by the service when a PENDING investigations row is
claimed):
    investigation_id / thread_id  from the investigations row
    transaction_id                business id (e.g. TX-WORKER-2)
    transaction                   dict of the 7 raw PaySim fields
    model_prediction              dict {label, score, model_name, ...}
    prediction_status             ok | missing | parse_error

OUTPUT keys (consumed by the service):
    investigation_report          InvestigationReport.model_dump()
    recommended_action            CLEAR | INVESTIGATE | ESCALATE
    requires_human_review         bool
    human_decision                APPROVE | DECLINE | ESCALATE (HITL)
    reviewer_comments             str
"""

from typing import TypedDict


class WorkflowState(TypedDict, total=False):
    # --- inputs (from the investigations row + transaction) ---
    investigation_id: str
    thread_id: str
    transaction_id: str
    transaction: dict
    transaction_reference: str
    model_prediction: dict
    prediction_status: str

    # --- working keys ---
    transaction_context: dict
    validation_error: str
    risk_indicators: list
    rag_query: str
    retrieval_status: str  # success | empty | error | provided | skipped
    rag_documents: list
    sources: list
    correlation: dict
    degraded: bool
    investigation_error: str

    # --- outputs ---
    investigation_report: dict
    recommended_action: str
    requires_human_review: bool
    review_payload: dict

    # --- HITL (set by the resume Command, never by the graph) ---
    human_decision: str
    reviewer_comments: str
