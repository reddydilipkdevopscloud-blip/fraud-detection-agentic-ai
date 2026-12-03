"""Pydantic schemas for the fraud investigation subgraph.

Every structured output of the investigation agent is validated against
a model in this file. The module is pure (no network, no Databricks
imports) so it can be exercised in isolated unit tests.

Nothing here re-implements the fraud prediction or RAG retrieval — the
subgraph CONSUMES the existing prediction as an input (ModelPrediction)
and the existing retrieval results as evidence.
"""

from __future__ import annotations

import re
import uuid
from typing import List, Literal, Optional

from pydantic import BaseModel, Field, field_validator

RecommendedAction = Literal["CLEAR", "INVESTIGATE", "ESCALATE"]
Severity = Literal["LOW", "MEDIUM", "HIGH"]
EvidenceAlignment = Literal["consistent", "contradictory", "insufficient"]

#: Raw transaction fields — identical contract to the existing
#: fraud_prediction tool (7 raw PaySim fields). The allowed type values
#: live in the existing config.VALID_TRANSACTION_TYPES and are NOT
#: duplicated here.
RAW_TRANSACTION_FIELDS = (
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
)


class TransactionDetails(BaseModel):
    """The 7 raw PaySim transaction fields, exactly as consumed by the
    existing fraud prediction tool. The subgraph analyses the
    transaction; it never re-runs the prediction itself."""

    step: float = Field(..., ge=0)
    type: str
    amount: float = Field(..., ge=0)
    oldbalanceOrg: float = Field(..., ge=0)
    newbalanceOrig: float = Field(..., ge=0)
    oldbalanceDest: float = Field(..., ge=0)
    newbalanceDest: float = Field(..., ge=0)

    @field_validator("type")
    @classmethod
    def _normalize_type(cls, value: str) -> str:
        normalized = value.strip().upper()
        if not normalized:
            raise ValueError("transaction type must not be empty")
        return normalized


class ModelPrediction(BaseModel):
    """The existing fraud model's prediction for the transaction
    (INPUT to the subgraph — never produced by it).

    label is None only when the prediction is unavailable/invalid; the
    agent never invents a label.
    """

    label: Optional[int] = None
    score: Optional[float] = Field(None, ge=0.0, le=1.0)
    model_name: Optional[str] = None
    raw_response: Optional[str] = Field(None, max_length=300)

    @field_validator("label")
    @classmethod
    def _binary_label(cls, value):
        if value is None:
            return None
        value = int(value)
        if value not in (0, 1):
            raise ValueError(
                f"model prediction label must be 0 or 1, got {value}"
            )
        return value


class RiskIndicator(BaseModel):
    """A suspicious-pattern finding. `basis` must carry the computed
    metric value(s) that triggered the rule, so no indicator can be
    asserted without supporting numbers."""

    indicator: str
    severity: Severity
    basis: str


class EvidenceReference(BaseModel):
    """A citation of one retrieved knowledge chunk."""

    chunk_id: str
    source: str
    relevance: str


class CorrelationResult(BaseModel):
    """Structured LLM output of the evidence-correlation node.

    This is the LLM's PROPOSAL only — the final recommended_action is
    always derived by the deterministic guardrail in reasoning.py.
    """

    evidence_alignment: EvidenceAlignment
    supporting_evidence: List[EvidenceReference] = Field(default_factory=list)
    missing_information: List[str] = Field(default_factory=list)
    reasoning_notes: str = ""
    proposed_action: RecommendedAction
    confidence: float = Field(..., ge=0.0, le=1.0)


class InvestigationReport(BaseModel):
    """Final structured investigation report (13 core fields +
    operational extras). All fields are validated; evidence references
    are filtered against actually-retrieved chunk_ids before this model
    is built, so fabricated citations cannot survive."""

    investigation_id: str
    transaction_reference: str
    model_prediction: ModelPrediction
    risk_indicators: List[RiskIndicator] = Field(default_factory=list)
    supporting_evidence: List[EvidenceReference] = Field(default_factory=list)
    evidence_sources: List[str] = Field(default_factory=list)
    missing_information: List[str] = Field(default_factory=list)
    investigation_summary: str
    reasoning: str
    confidence: float = Field(..., ge=0.0, le=1.0)
    recommended_action: RecommendedAction
    requires_human_review: bool

    # --- operational extras (beyond the 13-field core contract) ---
    degraded: bool = False
    retrieval_status: str = "success"

    # --- Phase 2B additive fields (optional, defaulted — backward
    # compatible with all pre-existing reports and tests) ---
    # ok | missing (no prediction available) | parse_error
    prediction_status: str = "ok"
    # Bounded, safe reason when the investigation ran degraded (e.g.
    # a validation-error string); never raw responses or data.
    degradation_reason: Optional[str] = None


# ---------------------------------------------------------------------
# Parsing the existing prediction tool's raw output
# ---------------------------------------------------------------------

_PREDICTIONS_RE = re.compile(r"predictions=\[\s*([0-9.eE+-]+)\s*\]")
_MODEL_NAME_RE = re.compile(r"[\"']([^\"']+)[\"']")


def parse_model_prediction(raw: str) -> ModelPrediction:
    """Parse the raw text returned by the existing fraud prediction tool.

    fraud_tools.fraud_prediction returns str(QueryEndpointResponse), whose
    text form looks like:
        predictions=[1.0] ... 'fraud_random_forest-1'
    """
    match = _PREDICTIONS_RE.search(raw or "")
    if not match:
        raise ValueError("no predictions=[...] found in raw model response")
    label = int(float(match.group(1)))
    if label not in (0, 1):
        raise ValueError(f"non-binary model prediction: {label}")
    name = _MODEL_NAME_RE.search(raw)
    return ModelPrediction(
        label=label,
        model_name=name.group(1) if name else None,
        raw_response=(raw or "")[:300],
    )


def new_investigation_id() -> str:
    """Fresh investigation identifier (inv-<hex16>)."""
    return f"inv-{uuid.uuid4().hex[:16]}"
