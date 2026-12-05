"""Integration tests: outbox dispatcher + worker pipeline vs real PG.

Verifies the full inline chain: ingest -> outbox PENDING -> claim with
SKIP LOCKED -> pipeline (score/decide/persist) -> outbox DISPATCHED,
plus duplicate protection, publish-failure retry accounting, and
dead-lettering after exhausting the attempt budget.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}

BENIGN = dict(
    transaction_id="TX-WORKER-1",
    step=8,
    type="PAYMENT",
    amount=98.60,
    oldbalanceOrg=15000.0,
    newbalanceOrig=14901.40,
    oldbalanceDest=0.0,
    newbalanceDest=98.60,
)

FRAUD = dict(
    transaction_id="TX-WORKER-2",
    step=8,
    type="TRANSFER",
    amount=696818.48,
    oldbalanceOrg=639814.43,
    newbalanceOrig=0.0,
    oldbalanceDest=10455.28,
    newbalanceDest=2455385.38,
)


def _count(db_engine, sql, params=None):
    with db_engine.connect() as conn:
        return conn.execute(text(sql), params or {}).scalar_one()


def _settings(**kw):
    from fraud_platform.common.config import Settings

    return Settings(worker_mode="inline", **kw)


class TestInlineWorker:
    def test_full_chain_benign_auto_cleared(self, client, app, db_engine):
        assert client.post("/v1/transactions", json=BENIGN, headers=HEADERS).status_code == 201
        assert _count(
            db_engine,
            "SELECT count(*) FROM outbox_messages WHERE status = 'PENDING'",
        ) >= 1

        from fraud_platform.worker import process_pending

        stats = process_pending(app.state.session_factory, settings=_settings())
        assert stats.claimed >= 1
        assert stats.dispatched >= 1
        assert stats.publish_failures == 0 and stats.dead_lettered == 0

        row = db_engine.connect().execute(
            text(
                "SELECT status, risk_band FROM transactions "
                "WHERE transaction_id = 'TX-WORKER-1'"
            )
        ).mappings().one()
        assert row["status"] == "AUTO_CLEARED" and row["risk_band"] == "LOW"

        # outbox marked DISPATCHED with a timestamp
        outbox = db_engine.connect().execute(
            text(
                "SELECT o.status, o.dispatched_at IS NOT NULL AS stamped, "
                "o.attempts FROM outbox_messages o "
                "JOIN transactions t ON o.aggregate_id = t.id "
                "WHERE t.transaction_id = 'TX-WORKER-1'"
            )
        ).mappings().one()
        assert outbox["status"] == "DISPATCHED" and outbox["stamped"] and outbox["attempts"] == 1

        # prediction persisted; no investigation for a low-risk clear
        assert _count(
            db_engine,
            "SELECT count(*) FROM model_predictions p JOIN transactions t "
            "ON p.transaction_id = t.id WHERE t.transaction_id = 'TX-WORKER-1'",
        ) == 1
        assert _count(
            db_engine,
            "SELECT count(*) FROM investigations i JOIN transactions t "
            "ON i.transaction_id = t.id WHERE t.transaction_id = 'TX-WORKER-1'",
        ) == 0

    def test_fraud_held_and_investigation_created(self, client, app, db_engine):
        assert client.post("/v1/transactions", json=FRAUD, headers=HEADERS).status_code == 201
        from fraud_platform.worker import process_pending

        stats = process_pending(app.state.session_factory, settings=_settings())
        assert stats.dispatched >= 1

        row = db_engine.connect().execute(
            text(
                "SELECT t.status, t.risk_band, i.status AS inv_status, "
                "i.thread_id IS NOT NULL AS has_thread, "
                "i.requires_human_review AS review "
                "FROM transactions t "
                "LEFT JOIN investigations i ON i.transaction_id = t.id "
                "WHERE t.transaction_id = 'TX-WORKER-2'"
            )
        ).mappings().one()
        assert row["status"] == "ON_HOLD" and row["risk_band"] == "HIGH"
        assert row["inv_status"] == "PENDING" and row["has_thread"] and row["review"]

        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE action = 'investigation.created' "
            "AND details->>'transaction_id' = 'TX-WORKER-2'",
        ) == 1

    def test_duplicate_delivery_is_noop(self, client, app, db_engine):
        assert client.post("/v1/transactions", json=FRAUD, headers=HEADERS).status_code == 201
        from fraud_platform.worker import process_pending, run_transaction_pipeline

        process_pending(app.state.session_factory, settings=_settings())
        # broker redelivery: same message processed again directly
        outcome = run_transaction_pipeline("TX-WORKER-2", app.state.session_factory)
        assert outcome["outcome"] == "already_processed"

        # exactly ONE decision recorded — never re-decided
        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE action = 'decision.recorded' "
            "AND details->>'transaction_id' = 'TX-WORKER-2'",
        ) == 1
        # second dispatch cycle finds nothing PENDING to re-claim
        stats2 = process_pending(app.state.session_factory, settings=_settings())
        assert stats2.claimed == 0

    def test_missing_transaction_recorded(self, client, app):
        # `client` (not just `app`) so the app startup that installs
        # app.state.session_factory has actually run.
        from fraud_platform.worker import run_transaction_pipeline

        outcome = run_transaction_pipeline("TX-WORKER-NONE", app.state.session_factory)
        assert outcome == {"transaction_id": "TX-WORKER-NONE", "outcome": "missing"}


class TestDispatcherFailurePaths:
    def test_publish_failure_keeps_row_pending_then_dead_letters(
        self, client, app, db_engine
    ):
        assert client.post("/v1/transactions", json=BENIGN, headers=HEADERS).status_code == 201

        from fraud_platform.worker import dispatch_pending_outbox

        def broken_publisher(row):
            raise RuntimeError("broker down")

        # 2 publish attempts fail: row stays PENDING, attempts counts up
        s1 = dispatch_pending_outbox(
            app.state.session_factory, broken_publisher, settings=_settings()
        )
        assert s1.publish_failures == 1 and s1.dispatched == 0
        s2 = dispatch_pending_outbox(
            app.state.session_factory, broken_publisher, settings=_settings()
        )
        assert s2.publish_failures == 1
        row = db_engine.connect().execute(
            text(
                "SELECT o.status, o.attempts FROM outbox_messages o "
                "JOIN transactions t ON o.aggregate_id = t.id "
                "WHERE t.transaction_id = 'TX-WORKER-1'"
            )
        ).mappings().one()
        assert row["status"] == "PENDING" and row["attempts"] == 2

        # exhaust the budget (max_attempts=2): next cycle dead-letters
        s3 = dispatch_pending_outbox(
            app.state.session_factory, broken_publisher, settings=_settings(),
            max_attempts=2,
        )
        assert s3.dead_lettered == 1 and s3.dispatched == 0
        row = db_engine.connect().execute(
            text(
                "SELECT o.status, o.attempts FROM outbox_messages o "
                "JOIN transactions t ON o.aggregate_id = t.id "
                "WHERE t.transaction_id = 'TX-WORKER-1'"
            )
        ).mappings().one()
        assert row["status"] == "FAILED" and row["attempts"] == 3
        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE action = 'outbox.dead_lettered' "
            "AND details->>'transaction_id' = 'TX-WORKER-1'",
        ) == 1
