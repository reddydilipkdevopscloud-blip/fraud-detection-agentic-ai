"""Integration tests: transactional-outbox guarantees.

The critical test proves ATOMICITY: if anything inside the request
transaction fails after the record insert (here: the outbox builder is
forced to raise), the database keeps NOTHING — the transaction row
must not survive without its outbox event.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}


def _payload(transaction_id="TX-2001"):
    return dict(
        transaction_id=transaction_id,
        step=7,
        type="CASH_OUT",
        amount=4100.0,
        oldbalanceOrg=4500.0,
        newbalanceOrig=400.0,
        oldbalanceDest=0.0,
        newbalanceDest=4100.0,
    )


def _count(db_engine, table, transaction_id):
    """Count rows scoped to ONE fixture's transaction id (see
    test_ingestion.py; duplicated to keep test files standalone)."""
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


class TestOutboxAtomicity:
    def test_failure_after_insert_rolls_back_everything(
        self, client, db_engine, monkeypatch
    ):
        import fraud_platform.api.routers.transactions as router_module

        def explode(record):
            raise RuntimeError("simulated outbox failure")

        monkeypatch.setattr(
            router_module, "build_transaction_ingested_event", explode
        )

        response = client.post(
            "/v1/transactions",
            json=_payload(),
            headers=HEADERS,
        )
        assert response.status_code == 500

        # The whole request transaction rolled back: no partial state.
        assert _count(db_engine, "transactions", "TX-2001") == 0
        assert _count(db_engine, "audit_events", "TX-2001") == 0
        assert _count(db_engine, "outbox_messages", "TX-2001") == 0

    def test_recovery_after_failure_succeeds_cleanly(self, client, db_engine):
        # Previous test left the DB empty; a normal ingest now works.
        response = client.post("/v1/transactions", json=_payload(), headers=HEADERS)
        assert response.status_code == 201
        assert _count(db_engine, "transactions", "TX-2001") == 1
        assert _count(db_engine, "outbox_messages", "TX-2001") == 1

    def test_outbox_row_defaults(self, client, db_engine):
        # TX-2003: TX-2002 is the preserved Phase 2 baseline record.
        client.post("/v1/transactions", json=_payload("TX-2003"), headers=HEADERS)
        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT attempts, dispatched_at, aggregate_type "
                    "FROM outbox_messages "
                    "WHERE payload->>'transaction_id' = 'TX-2003'"
                )
            ).mappings().one()
        assert row["attempts"] == 0
        assert row["dispatched_at"] is None
        assert row["aggregate_type"] == "transaction"
