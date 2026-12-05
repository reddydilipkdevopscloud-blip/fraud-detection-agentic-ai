"""Integration tests: scoring persistence against real PostgreSQL.

Verifies migration 0002 (model_predictions) applies, save_prediction
writes the full record + denormalizes probability onto the transaction,
and failed scores are visible in the data.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}

PAYLOAD = dict(
    transaction_id="TX-SCORING-1",
    step=8,
    type="TRANSFER",
    amount=696818.48,
    oldbalanceOrg=639814.43,
    newbalanceOrig=0.0,
    oldbalanceDest=10455.28,
    newbalanceDest=2455385.38,
)


class TestScoringPersistence:
    def test_migration_0002_applied(self, db_engine):
        with db_engine.connect() as conn:
            version = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
            assert version >= "0002"
            exists = conn.execute(
                text(
                    "SELECT count(*) FROM information_schema.tables "
                    "WHERE table_name = 'model_predictions'"
                )
            ).scalar_one()
            assert exists == 1

    def test_save_prediction_persists_full_record(self, client, app, db_engine):
        response = client.post("/v1/transactions", json=PAYLOAD, headers=HEADERS)
        assert response.status_code == 201

        from fraud_platform.scoring import MockModelProvider, save_prediction

        provider = MockModelProvider()
        result = provider.score(PAYLOAD)

        session = app.state.session_factory()
        try:
            from sqlalchemy import select

            from fraud_platform.models.entities import TransactionRecord

            record = session.execute(
                select(TransactionRecord).where(
                    TransactionRecord.transaction_id == "TX-SCORING-1"
                )
            ).scalar_one()
            save_prediction(session, record, result)
            session.commit()
        finally:
            session.close()

        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT provider, model_name, label, probability, "
                    "jsonb_object_keys(features) AS feature_key "
                    "FROM model_predictions ORDER BY created_at DESC LIMIT 15"
                )
            ).mappings().all()
            keys = {r["feature_key"] for r in row}
            row = row[0]
        # the persisted feature vector is the full 15-field contract
        from fraud_platform.scoring.features import FEATURE_COLUMNS

        assert set(FEATURE_COLUMNS) <= keys
        assert row["provider"] == "mock"
        assert row["model_name"] == "mock-heuristic"
        assert row["label"] == result.label
        assert row["probability"] == pytest.approx(result.probability)

        # transaction denormalized probability for queue queries
        with db_engine.connect() as conn:
            prob = conn.execute(
                text("SELECT fraud_probability FROM transactions WHERE transaction_id = 'TX-SCORING-1'")
            ).scalar_one()
        assert prob == pytest.approx(result.probability)

    def test_save_failed_score_records_error_row(self, client, app, db_engine):
        client.post("/v1/transactions", json=PAYLOAD, headers=HEADERS)

        session = app.state.session_factory()
        try:
            from sqlalchemy import select

            from fraud_platform.models.entities import TransactionRecord
            from fraud_platform.scoring import save_failed_score

            record = session.execute(
                select(TransactionRecord).where(
                    TransactionRecord.transaction_id == "TX-SCORING-1"
                )
            ).scalar_one()
            save_failed_score(session, record, "endpoint_unavailable")
            session.commit()
        finally:
            session.close()

        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT status, error_class, provider FROM model_predictions "
                    "WHERE status = 'error' ORDER BY created_at DESC LIMIT 1"
                )
            ).mappings().one()
        assert row["status"] == "error"
        assert row["error_class"] == "endpoint_unavailable"
