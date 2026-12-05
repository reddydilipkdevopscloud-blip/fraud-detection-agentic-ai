"""Integration tests: transaction ingestion against real PostgreSQL.

Verifies: 201 creation + row persistence, idempotent replay (200,
duplicate=true, no extra rows), atomic side effects (audit + outbox),
auth enforcement, 422 validation, GET by id, 404.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}


def _payload(transaction_id="TX-1001", **overrides):
    body = dict(
        transaction_id=transaction_id,
        step=42,
        type="TRANSFER",
        amount=181.0,
        oldbalanceOrg=181.0,
        newbalanceOrig=0.0,
        oldbalanceDest=0.0,
        newbalanceDest=181.0,
    )
    body.update(overrides)
    return body


def _count(db_engine, table, transaction_id):
    """Count rows scoped to ONE fixture's transaction id, so preserved
    baseline records outside this test never affect assertions."""
    if table == "transactions":
        sql = "SELECT count(*) FROM transactions WHERE transaction_id = :tid"
    elif table == "outbox_messages":
        sql = (
            "SELECT count(*) FROM outbox_messages o JOIN transactions t "
            "ON o.aggregate_id = t.id WHERE t.transaction_id = :tid"
        )
    elif table == "audit_events":
        sql = (
            "SELECT count(*) FROM audit_events WHERE entity_type = 'transaction' "
            "AND details->>'transaction_id' = :tid"
        )
    else:
        raise ValueError(f"unsupported table: {table}")
    with db_engine.connect() as conn:
        return conn.execute(text(sql), {"tid": transaction_id}).scalar_one()


class TestIngest:
    def test_ingest_creates_transaction_audit_and_outbox(self, client, db_engine):
        response = client.post("/v1/transactions", json=_payload(), headers=HEADERS)
        assert response.status_code == 201
        body = response.json()
        assert body["transaction_id"] == "TX-1001"
        assert body["status"] == "RECEIVED"
        assert body["duplicate"] is False

        assert _count(db_engine, "transactions", "TX-1001") == 1
        assert _count(db_engine, "audit_events", "TX-1001") == 1
        assert _count(db_engine, "outbox_messages", "TX-1001") == 1

    def test_outbox_payload_contains_raw_contract(self, client, db_engine):
        client.post("/v1/transactions", json=_payload(), headers=HEADERS)
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT event_type, status, payload FROM outbox_messages "
                    "WHERE payload->>'transaction_id' = 'TX-1001'"
                )
            ).mappings().one()
        assert row["event_type"] == "transaction.ingested"
        assert row["status"] == "PENDING"
        for field in (
            "transaction_id",
            "step",
            "type",
            "amount",
            "oldbalanceOrg",
            "newbalanceOrig",
            "oldbalanceDest",
            "newbalanceDest",
        ):
            assert field in row["payload"]

    def test_idempotent_replay_returns_existing_no_new_rows(
        self, client, db_engine
    ):
        first = client.post("/v1/transactions", json=_payload(), headers=HEADERS)
        assert first.status_code == 201
        assert first.json()["duplicate"] is False

        second = client.post("/v1/transactions", json=_payload(), headers=HEADERS)
        assert second.status_code == 200
        assert second.json()["duplicate"] is True
        assert second.json()["received_at"] == first.json()["received_at"]

        # Exactly one row in each table after the replay.
        assert _count(db_engine, "transactions", "TX-1001") == 1
        assert _count(db_engine, "audit_events", "TX-1001") == 1
        assert _count(db_engine, "outbox_messages", "TX-1001") == 1

    def test_get_transaction_roundtrip(self, client):
        client.post("/v1/transactions", json=_payload(), headers=HEADERS)
        response = client.get("/v1/transactions/TX-1001", headers=HEADERS)
        assert response.status_code == 200
        assert response.json()["transaction_id"] == "TX-1001"

    def test_get_unknown_returns_404(self, client):
        response = client.get("/v1/transactions/DOES-NOT-EXIST", headers=HEADERS)
        assert response.status_code == 404

    def test_invalid_type_returns_422_and_persists_nothing(
        self, client, db_engine
    ):
        response = client.post(
            "/v1/transactions", json=_payload(type="WIRE"), headers=HEADERS
        )
        assert response.status_code == 422
        assert _count(db_engine, "transactions", "TX-1001") == 0

    def test_missing_api_key_returns_401(self, client):
        response = client.post("/v1/transactions", json=_payload())
        assert response.status_code == 401

    def test_wrong_api_key_returns_403(self, client):
        response = client.post(
            "/v1/transactions", json=_payload(), headers={"X-API-Key": "nope"}
        )
        assert response.status_code == 403

    def test_readiness_reports_ready(self, client):
        assert client.get("/ready").status_code == 200
