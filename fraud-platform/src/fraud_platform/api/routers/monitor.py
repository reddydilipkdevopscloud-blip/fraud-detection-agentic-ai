"""Live monitoring API (visual demonstration) — read-only companion
to the transaction monitor page at /console/monitor.html.

GET /v1/monitor/recent?limit=50 returns the newest ingested
transactions joined with their most recent model prediction: payload,
decision status, provider, label, probability, model name/version,
latency and the exact feature vector that was sent to the scoring
provider (mock or serving).

Authentication: ingestion API key (require_api_key) — the same
fail-closed contract as POST /v1/transactions. Strictly read-only:
no writes, no side effects, bounded result size.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request
from sqlalchemy import and_, func, select

from ...models.entities import ModelPrediction, TransactionRecord
from ..auth import require_api_key

router = APIRouter(
    prefix="/v1/monitor",
    tags=["monitor"],
    dependencies=[Depends(require_api_key)],
)


def _prediction_view(prediction: ModelPrediction | None) -> dict:
    """Bounded prediction view. `features` is the model REQUEST the
    monitor GUI displays; mock results carry provider='mock' and are
    labeled as mock in the GUI — never presented as live results."""
    if prediction is None:
        return {"available": False}
    return {
        "available": True,
        "label": prediction.label,
        "probability": prediction.probability,
        "provider": prediction.provider,
        "model_name": prediction.model_name,
        "model_version": prediction.model_version,
        "latency_ms": prediction.latency_ms,
        "status": prediction.status,
        "features": prediction.features,
        # Serving-audit lifecycle fields (NULL on rows recorded before
        # the pending-lifecycle change; never fabricated)
        "request_id": prediction.request_id,
        "serving_endpoint": prediction.serving_endpoint,
        "source_dataset": prediction.source_dataset,
        "request_timestamp": (
            prediction.request_timestamp.isoformat()
            if prediction.request_timestamp
            else None
        ),
        "response_timestamp": (
            prediction.response_timestamp.isoformat()
            if prediction.response_timestamp
            else None
        ),
    }


@router.get("/recent")
def recent_transactions(request: Request, limit: int = 50) -> dict:
    """Newest transactions with their latest prediction (limit 1..200)."""
    limit = max(1, min(limit, 200))
    session = request.app.state.session_factory()
    try:
        # Newest prediction per transaction (a re-score inserts a new
        # row; the newest is authoritative — same rule as the tables).
        latest = (
            select(
                ModelPrediction.transaction_id.label("tx_pk"),
                func.max(ModelPrediction.created_at).label("max_created"),
            )
            .group_by(ModelPrediction.transaction_id)
            .subquery()
        )
        rows = (
            session.execute(
                select(TransactionRecord, ModelPrediction)
                .outerjoin(latest, latest.c.tx_pk == TransactionRecord.id)
                .outerjoin(
                    ModelPrediction,
                    and_(
                        ModelPrediction.transaction_id == latest.c.tx_pk,
                        ModelPrediction.created_at == latest.c.max_created,
                    ),
                )
                .order_by(TransactionRecord.created_at.desc())
                .limit(limit)
            )
            .all()
        )
        return {
            "transactions": [
                {
                    "transaction_id": tx.transaction_id,
                    "step": tx.step,
                    "type": tx.type,
                    "amount": tx.amount,
                    "name_orig": tx.name_orig,
                    "name_dest": tx.name_dest,
                    "status": tx.status,
                    "risk_band": tx.risk_band,
                    "fraud_probability": tx.fraud_probability,
                    "payload": tx.payload,
                    "created_at": (
                        tx.created_at.isoformat() if tx.created_at else None
                    ),
                    "prediction": _prediction_view(pred),
                }
                for tx, pred in rows
            ]
        }
    finally:
        session.close()