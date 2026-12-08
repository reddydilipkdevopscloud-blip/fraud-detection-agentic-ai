"""Persist scoring results in PostgreSQL.

Every score — serving or mock — is recorded in model_predictions with
the full 15-field feature vector, label, probability, model name and
version, provider and latency. The mock is always traceable as such.

Serving-audit lifecycle (additive): the inference REQUEST is durably
recorded (status='pending', request_id, serving_endpoint,
source_dataset, request_timestamp) BEFORE the provider is called; the
outcome — 'ok' or 'error' — is attached to the SAME row after the
response. A crash mid-scoring leaves the pending row as visible
evidence: the request never silently disappears, and a re-drive
creates a new attempt row while the interrupted one is kept as
history.

Writes join the caller's session/transaction; commit is the caller's
responsibility (same pattern as the outbox writer) — EXCEPT the
pending request row, whose caller (the decision service) commits it
BEFORE invoking the provider so the request record is durable first.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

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


def save_pending_score(
    session: Session,
    record: TransactionRecord,
    *,
    provider_name: str,
    serving_endpoint: str | None = None,
    source_dataset: str | None = None,
    request_id: str | None = None,
) -> ModelPrediction:
    """DURABLY record one inference request BEFORE the model is called.

    The caller MUST commit before invoking the provider: a crash
    during scoring then leaves visible evidence (status='pending')
    instead of a silent gap in the audit history. A later re-drive
    creates a NEW attempt row — the interrupted row is kept as history.

    request_id identifies this serving request (uuid hex by default).
    serving_endpoint is the endpoint the request was routed to (NULL
    for the mock provider — never fabricated). source_dataset is only
    recorded when the producing client supplied one (the plain API
    contract does not carry it); NULL is honest, not a loss.
    """
    pending = ModelPrediction(
        transaction_id=record.id,
        transaction_ref=record.transaction_id,
        provider=provider_name[:16],
        features=build_model_features(record.payload),
        status="pending",
        request_id=(request_id or uuid.uuid4().hex)[:64],
        source_dataset=(
            source_dataset[:64] if isinstance(source_dataset, str) and source_dataset else None
        ),
        serving_endpoint=(
            serving_endpoint[:128]
            if isinstance(serving_endpoint, str) and serving_endpoint
            else None
        ),
        request_timestamp=datetime.now(timezone.utc),
    )
    session.add(pending)
    return pending


def finalize_prediction(pending: ModelPrediction, result: ScoringResult) -> ModelPrediction:
    """Attach the serving response to its pending request row (same
    row, same request_id — one row per attempt). Caller commits."""
    pending.label = result.label
    pending.probability = result.probability
    pending.model_name = result.model_name
    pending.model_version = result.model_version
    pending.provider = result.provider
    pending.latency_ms = result.latency_ms
    pending.status = "ok"
    pending.response_timestamp = datetime.now(timezone.utc)
    return pending


def finalize_failed_score(pending: ModelPrediction, reason: str) -> ModelPrediction:
    """Attach a bounded failure label to its pending request row
    (provider='error' keeps the historical failed-row contract;
    error rows never carry a label or probability). Caller commits."""
    pending.label = None
    pending.probability = None
    pending.provider = "error"
    pending.status = "error"
    pending.error_class = reason[:64]
    pending.response_timestamp = datetime.now(timezone.utc)
    return pending
