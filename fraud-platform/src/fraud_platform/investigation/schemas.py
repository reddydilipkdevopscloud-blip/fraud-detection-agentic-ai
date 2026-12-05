"""Pydantic schemas for the investigation workflow (Phase 7).

Adapted from the proven fraud_agent/investigation schemas (reference —
never modified). Every structured output is validated against a model
here. The module is pure (no network, no Databricks imports) so unit
tests run fully isolated.

The workflow CONSUMES the platform's ScoringResult prediction as input —
it never re-runs the model itself.
"""

from __future__ import annotations

from typing import List, Literal, Optional

from pydantic import BaseModel, Field, field_validator

RecommendedAction = Literal["CLEAR", "INVESTIGATE", "ESCALATE"]
Severity = Literal["LOW", "MEDIUM", "HIGH"]
EvidenceAlignment = Literal["consistent", "contradictory", "insufficient"]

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
    """The 7 raw PaySim transaction fields (ingestion contract)."""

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
    """The fraud model's prediction (INPUT — from model_predictions table
    / ScoringResult). label is None only when unavailable; the workflow
    never invents a label."""

    label: Optional[int] = None
    score: Optional[float] = Field(None, ge=0.0, le=1.0)
    model_name: Optional[str] = None
    model_version: Optional[str] = None
    provider: Optional[str] = None

    @field_validator("label")
    @classmethod
    def _binary_label(cls, value):
        if value is None:
            return None
        value = int(value)
        if value not in (0, 1):
            raise ValueError(f"model prediction label must be 0 or 1, got {value}")
        return value


class RiskIndicator(BaseModel):
    """A deterministic red-flag finding. `basis` carries the computed
    metric values that triggered the rule — an indicator can never be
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
    always derived by the deterministic guardrail in reasoning.py."""

    evidence_alignment: EvidenceAlignment
    supporting_evidence: List[EvidenceReference] = Field(default_factory=list)
    missing_information: List[str] = Field(default_factory=list)
    reasoning_notes: str = ""
    proposed_action: RecommendedAction
    confidence: float = Field(..., ge=0.0, le=1.0)


class InvestigationReport(BaseModel):
    """Final structured investigation report. Evidence references are
    filtered against actually-retrieved chunk_ids before this model is
    built, so fabricated citations cannot survive."""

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

    # --- operational extras ---
    degraded: bool = False
    retrieval_status: str = "success"
    prediction_status: str = "ok"  # ok | missing | parse_error
    degradation_reason: Optional[str] = None
