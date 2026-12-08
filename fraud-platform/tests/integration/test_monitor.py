"""Integration tests: GET /v1/monitor/recent (live monitor API).

Read-only join of transactions + newest prediction; ingestion-key
fail-closed auth; bounded results. Runs against the isolated
integration PostgreSQL exactly like the other API suites.
"""

from __future__ import annotations

import pytest
from sqlalchemy.orm import sessionmaker

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}


def _ingest(client, transaction_id, amount=250.0):
    response = client.post(
        "/v1/transactions",
        headers=HEADERS,
        json={
            "transaction_id": transaction_id,
            "step": 1,
            "type": "TRANSFER",
            "amount": amount,
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 250.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 250.0,
            "nameOrig": "C100",
            "nameDest": "C200",
        },
    )
    assert response.status_code == 201
    return response.json()


class TestMonitorRecent:
    def test_fail_closed_without_api_key(self, client, db_engine):
        assert client.get("/v1/monitor/recent").status_code in (401, 403)

    def test_returns_transaction_with_prediction(self, client, db_engine):
        _ingest(client, "TX-MON-1")
        from fraud_platform.worker.tasks import run_transaction_pipeline

        run_transaction_pipeline("TX-MON-1", sessionmaker(bind=db_engine))
        out = client.get("/v1/monitor/recent", headers=HEADERS).json()
        assert len(out["transactions"]) == 1
        row = out["transactions"][0]
        assert row["transaction_id"] == "TX-MON-1"
        assert row["payload"]["transaction_id"] == "TX-MON-1"
        assert row["prediction"]["available"] is True
        assert row["prediction"]["provider"] == "mock"
        assert row["prediction"]["model_name"] == "mock-heuristic"
        assert row["prediction"]["label"] in (0, 1)
        assert isinstance(row["prediction"]["features"], dict)
        assert row["status"] in ("AUTO_CLEARED", "UNDER_REVIEW", "ON_HOLD")

    def test_unscored_transaction_reports_prediction_unavailable(self, client):
        _ingest(client, "TX-MON-2")
        out = client.get("/v1/monitor/recent", headers=HEADERS).json()
        row = next(
            r for r in out["transactions"] if r["transaction_id"] == "TX-MON-2"
        )
        assert row["prediction"]["available"] is False
        assert row["status"] == "RECEIVED"

    def test_newest_first_and_limit_clamped(self, client, db_engine):
        for i in range(3):
            _ingest(client, f"TX-MON-L{i}")
        out = client.get("/v1/monitor/recent?limit=0", headers=HEADERS).json()
        # limit=0 clamps to 1 — exactly the single newest transaction
        assert len(out["transactions"]) == 1
        assert out["transactions"][0]["transaction_id"] == "TX-MON-L2"