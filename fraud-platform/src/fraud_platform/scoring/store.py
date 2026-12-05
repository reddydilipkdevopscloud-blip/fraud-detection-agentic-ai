"""Persist scoring results in PostgreSQL.

Every score — serving or mock — is recorded in model_predictions with
the full 15-field feature vector, label, probability, model name and
version, provider and latency. The mock is always traceable as such.

Writes join the caller's session/transaction; commit is the caller's
responsibility (same pattern as the outbox writer).
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from ..models.entities import ModelPrediction, TransactionRecord
from .base import ScoringResult
from .features import build_model_features


def save_prediction(
    session: Session,
    record: TransactionRecord,
    result: ScoringResult,
) -> ModelPrediction:
    """Persist one prediction and denormalize probability onto the
    transaction row for fast queue queries. Commit handled by caller."""
    prediction = ModelPrediction(
        transaction_id=record.id,
        transaction_ref=record.transaction_id,
        label=result.label,
        probability=result.probability,
        model_name=result.model_name,
        model_version=result.model_version,
        provider=result.provider,
        features=build_model_features(record.payload),
        latency_ms=result.latency_ms,
        status="ok",
    )
    session.add(prediction)
    if result.probability is not None:
        record.fraud_probability = result.probability
    return prediction


def save_failed_score(
    session: Session,
    record: TransactionRecord,
    reason: str,
) -> ModelPrediction:
    """Record a scoring failure (bounded reason label, no messages).
    status='error' rows make outages visible in the data itself."""
    prediction = ModelPrediction(
        transaction_id=record.id,
        transaction_ref=record.transaction_id,
        label=None,
        probability=None,
        provider="error",
        features=build_model_features(record.payload),
        status="error",
        error_class=reason[:64],
    )
    session.add(prediction)
    return prediction
