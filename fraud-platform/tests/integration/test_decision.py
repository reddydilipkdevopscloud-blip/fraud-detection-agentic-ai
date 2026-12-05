"""Integration tests: decision service against real PostgreSQL.

Ingest -> score (mock) -> decide -> verify the transaction row,
model_predictions row and decision.recorded audit event all land
atomically, including the fail-closed scoring-failure path.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}

BENIGN = dict(
    transaction_id="TX-DECISION-1",
    step=8,
    type="PAYMENT",
    amount=98.60,
    oldbalanceOrg=15000.0,
    newbalanceOrig=14901.40,
    oldbalanceDest=0.0,
    newbalanceDest=98.60,
)

FRAUD = dict(
    transaction_id="TX-DECISION-2",
    step=8,
    type="TRANSFER",
    amount=696818.48,
    oldbalanceOrg=639814.43,
    newbalanceOrig=0.0,
    oldbalanceDest=10455.28,
    newbalanceDest=2455385.38,
)


def _run_decision(app, transaction_id):
    session = app.state.session_factory()
    try:
        from sqlalchemy import select

        from fraud_platform.decision import RiskPolicy, score_and_decide
        from fraud_platform.models.entities import TransactionRecord
        from fraud_platform.scoring import get_provider
        from fraud_platform.common.config import get_settings

        record = session.execute(
            select(TransactionRecord).where(
                TransactionRecord.transaction_id == transaction_id
            )
        ).scalar_one()
        decision, status = score_and_decide(
            session, record, get_provider(get_settings()), RiskPolicy.from_settings(get_settings())
        )
        session.commit()
        return decision, status
    finally:
        session.close()


class TestDecisionService:
    def test_benign_transaction_auto_cleared(self, client, app, db_engine):
        assert client.post("/v1/transactions", json=BENIGN, headers=HEADERS).status_code == 201
        decision, status = _run_decision(app, "TX-DECISION-1")
        assert decision.action == "AUTO_CLEAR"
        assert status == "AUTO_CLEARED"
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT status, risk_band, fraud_probability FROM transactions "
                    "WHERE transaction_id = 'TX-DECISION-1'"
                )
            ).mappings().one()
        assert row["status"] == "AUTO_CLEARED"
        assert row["risk_band"] == "LOW"
        assert row["fraud_probability"] is not None and row["fraud_probability"] < 0.20

    def test_fraud_transaction_held(self, client, app, db_engine):
        assert client.post("/v1/transactions", json=FRAUD, headers=HEADERS).status_code == 201
        decision, status = _run_decision(app, "TX-DECISION-2")
        assert decision.action == "HOLD"
        assert status == "ON_HOLD"
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT status, risk_band, fraud_probability FROM transactions "
                    "WHERE transaction_id = 'TX-DECISION-2'"
                )
            ).mappings().one()
            audit = conn.execute(
                text(
                    "SELECT details FROM audit_events WHERE entity_type='transaction' "
                    "AND action='decision.recorded' "
                    "AND details->>'transaction_id' = 'TX-DECISION-2'"
                )
            ).scalar_one()
        assert row["status"] == "ON_HOLD"
        assert row["risk_band"] == "HIGH"
        assert row["fraud_probability"] is not None and row["fraud_probability"] >= 0.60
        assert audit["action"] == "HOLD"
        assert audit["policy_version"] == "demo-v1"
        assert audit["reason"].startswith("probability_above_medium_max")

    def test_prediction_row_links_to_transaction(self, client, app, db_engine):
        assert client.post("/v1/transactions", json=BENIGN, headers=HEADERS).status_code == 201
        _run_decision(app, "TX-DECISION-1")
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT p.provider, p.label, p.probability, p.status, "
                    "t.transaction_id AS tx_ref "
                    "FROM model_predictions p "
                    "JOIN transactions t ON p.transaction_id = t.id "
                    "WHERE t.transaction_id = 'TX-DECISION-1' "
                    "ORDER BY p.created_at DESC LIMIT 1"
                )
            ).mappings().one()
        assert row["provider"] == "mock"
        assert row["status"] == "ok"
        assert row["tx_ref"] == "TX-DECISION-1"
        assert row["label"] in (0, 1)

    def test_scoring_failure_fails_closed_to_hold(self, client, app, db_engine):
        assert client.post("/v1/transactions", json=BENIGN, headers=HEADERS).status_code == 201

        session = app.state.session_factory()
        try:
            from sqlalchemy import select

            from fraud_platform.common.config import get_settings
            from fraud_platform.decision import RiskPolicy, score_and_decide
            from fraud_platform.models.entities import TransactionRecord
            from fraud_platform.scoring import ScoringError

            record = session.execute(
                select(TransactionRecord).where(
                    TransactionRecord.transaction_id == "TX-DECISION-1"
                )
            ).scalar_one()

            class DeadProvider:
                name = "serving"

                def score(self, transaction):
                    raise ScoringError("endpoint_unavailable")

            decision, status = score_and_decide(
                session, record, DeadProvider(), RiskPolicy.from_settings(get_settings())
            )
            session.commit()
        finally:
            session.close()

        assert decision.action == "HOLD"
        assert decision.reason == "scoring_failed:endpoint_unavailable"
        assert status == "ON_HOLD"

        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT t.status, t.risk_band, p.status AS pred_status, "
                    "p.error_class, p.provider AS pred_provider "
                    "FROM transactions t "
                    "LEFT JOIN model_predictions p ON p.transaction_id = t.id "
                    "WHERE t.transaction_id = 'TX-DECISION-1' "
                    "ORDER BY p.created_at DESC LIMIT 1"
                )
            ).mappings().one()
        assert row["status"] == "ON_HOLD"
        assert row["pred_status"] == "error"
        assert row["error_class"] == "endpoint_unavailable"
        assert row["pred_provider"] == "error"

    def test_medium_risk_goes_under_review(self, client, app, db_engine):
        # Mock heuristic gives this shape p≈0.38 (verified numerically
        # against the heuristic): TRANSFER with a large unreconciled
        # origin-book mismatch — solidly in the medium band.
        medium = dict(
            transaction_id="TX-DECISION-3",
            step=8,
            type="TRANSFER",
            amount=100000.00,
            oldbalanceOrg=200000.00,
            newbalanceOrig=50000.00,
            oldbalanceDest=0.00,
            newbalanceDest=100000.00,
        )
        assert client.post("/v1/transactions", json=medium, headers=HEADERS).status_code == 201
        decision, status = _run_decision(app, "TX-DECISION-3")
        # Verify the full chain: quantified medium probability -> UNDER_REVIEW
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT status, risk_band, fraud_probability FROM transactions "
                    "WHERE transaction_id = 'TX-DECISION-3'"
                )
            ).mappings().one()
        assert row["risk_band"] == "MEDIUM"
        assert row["status"] == "UNDER_REVIEW"
        assert decision.action == "INVESTIGATE"
        assert 0.20 <= row["fraud_probability"] < 0.60

