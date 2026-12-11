"""Phase 5 acceptance: the COMPLETE Kafka-bridged transaction lifecycle.

PaySim source → RAW topic (in-memory broker) → KafkaTransactionConsumer
→ the REAL FastAPI app (in-process, real POST /v1/transactions) →
transactional outbox → inline worker (scoring + decision + investigation)
→ audit_events + kafka_events rows + the VALIDATED topic event.

Scenario mapping (operator checklist, Phase 5):
  valid + low-risk ........ test_low_risk_full_lifecycle
  valid + high-risk ....... test_high_risk_full_lifecycle_with_investigation
  duplicate ............... test_duplicate_full_lifecycle
  invalid (malformed) ..... test_invalid_event_full_lifecycle_and_recovery

Consumer retry / DLQ-after-retries / API-failure / DB-failure / replay /
restart and metrics semantics are NOT duplicated here — they are covered
exhaustively by tests/integration/test_kafka_consumer.py,
test_kafka_runtime.py and test_worker.py; this file adds only the full
chain across all of them at once.
"""

from __future__ import annotations

import threading

import pytest
from sqlalchemy import text

from fraud_platform.common.config import Settings
from fraud_platform.kafka.audit import EventAudit
from fraud_platform.kafka.consumer import KafkaTransactionConsumer
from fraud_platform.kafka.events import build_event, validate_event
from fraud_platform.kafka.topics import DLQ, RAW, VALIDATED
from fraud_platform.kafka.transport import InMemoryTransport
from fraud_platform.simulator.reader import PaySimRow, row_to_request

pytestmark = pytest.mark.integration

from tests.integration.test_kafka_consumer import _TestClientBridgeTransport  # noqa: E402 — shared httpx2 bridge contract


# Ground-truth PaySim-shaped rows (labels NEVER reach the API).
BENIGN_ROW = PaySimRow(
    step=8, type="PAYMENT", amount=98.60,
    name_orig="C123", oldbalance_org=15000.0, newbalance_orig=14901.40,
    name_dest="C456", oldbalance_dest=0.0, newbalance_dest=98.60,
)
FRAUD_ROW = PaySimRow(
    step=8, type="TRANSFER", amount=696818.48,
    name_orig="C789", oldbalance_org=639814.43, newbalance_orig=0.0,
    name_dest="C101", oldbalance_dest=10455.28, newbalance_dest=2455385.38,
    is_fraud=1,
)


def _raw_event(row: PaySimRow, run_id: str) -> tuple[dict, dict]:
    """A genuine PaySim-sourced RAW envelope via row_to_request."""
    request = row_to_request(row, run_id=run_id)
    event = build_event(
        RAW, "paysim-producer",
        {**request, "source_dataset": "paysim-synthetic", "source_run_id": run_id},
    )
    return request, event


def _stop():
    stop = threading.Event()
    stop.set()
    return stop


@pytest.fixture()
def session_factory(db_engine, clean_db):
    from sqlalchemy.orm import sessionmaker

    return sessionmaker(bind=db_engine, expire_on_commit=False)


@pytest.fixture()
def broker():
    return InMemoryTransport()


@pytest.fixture()
def sink(app):
    # The REAL app in-process, bridged (see test_kafka_consumer.py).
    from fastapi.testclient import TestClient

    from fraud_platform.kafka.consumer import HttpApiTransactionSink

    with TestClient(app) as client:
        yield HttpApiTransactionSink(
            "http://testserver", "test-api-key-1",
            transport=_TestClientBridgeTransport(client),
        )


@pytest.fixture()
def consumer(broker, sink, session_factory):
    return KafkaTransactionConsumer(
        broker, broker,
        sink=sink,
        audit=EventAudit(session_factory),
        max_retries=2,
        backoff_base_seconds=0.01,
        idle_sleep_seconds=0.01,
    )


def _one(db_engine, sql, params=None):
    with db_engine.connect() as conn:
        return conn.execute(text(sql), params or {}).mappings().one()


def _kafka_rows(db_engine):
    with db_engine.connect() as conn:
        return conn.execute(
            text("SELECT outcome, transaction_id, source_dataset, dlq_reason "
                 "FROM kafka_events ORDER BY created_at")
        ).mappings().all()


class TestFullTransactionLifecycle:
    def test_low_risk_full_lifecycle(self, consumer, broker, session_factory, app, db_engine):
        request, event = _raw_event(BENIGN_ROW, "TX-LIFE-LOW")
        transaction_id = request["transaction_id"]

        # 1) PaySim source lands on the raw topic; the consumer drains it
        broker.publish(RAW, transaction_id, event)
        stats = consumer.run(_stop())
        assert stats.consumed == 1
        assert stats.ingested == 1
        assert stats.invalid == 0 and stats.dlq == 0 and stats.retries == 0

        # 2) API persisted the transaction + outbox, atomically
        row = _one(db_engine,
            "SELECT status, risk_band FROM transactions WHERE transaction_id = :tid",
            {"tid": transaction_id})
        assert row["status"] == "RECEIVED"
        outbox_pending = _one(db_engine,
            "SELECT count(*) AS n FROM outbox_messages o "
            "JOIN transactions t ON o.aggregate_id = t.id "
            "WHERE t.transaction_id = :tid AND o.status = 'PENDING'",
            {"tid": transaction_id})
        assert outbox_pending["n"] == 1

        # 3) consumer audit + validated side-channel
        kafka_rows = _kafka_rows(db_engine)
        assert [r["outcome"] for r in kafka_rows] == ["ingested"]
        assert kafka_rows[0]["transaction_id"] == transaction_id
        assert kafka_rows[0]["source_dataset"] == "paysim-synthetic"
        validated = broker.messages_for(VALIDATED)
        assert len(validated) == 1
        validated_event = validate_event(validated[0].value, expected_type=VALIDATED)
        assert validated_event["data"]["transaction_id"] == transaction_id

        # 4) the inline worker completes the lifecycle (score + decide)
        from fraud_platform.worker import process_pending

        wstats = process_pending(app.state.session_factory, settings=Settings(worker_mode="inline"))
        assert wstats.claimed >= 1 and wstats.dispatched >= 1
        assert wstats.publish_failures == 0 and wstats.dead_lettered == 0

        final = _one(db_engine,
            "SELECT status, risk_band, fraud_probability FROM transactions "
            "WHERE transaction_id = :tid", {"tid": transaction_id})
        assert final["status"] == "AUTO_CLEARED"
        assert final["risk_band"] == "LOW"
        assert final["fraud_probability"] is not None and final["fraud_probability"] < 0.20

        prediction = _one(db_engine,
            "SELECT p.provider, p.status FROM model_predictions p "
            "JOIN transactions t ON p.transaction_id = t.id "
            "WHERE t.transaction_id = :tid", {"tid": transaction_id})
        assert prediction["provider"] == "mock" and prediction["status"] == "ok"

        decision_audit = _one(db_engine,
            "SELECT details FROM audit_events WHERE action = 'decision.recorded' "
            "AND details->>'transaction_id' = :tid", {"tid": transaction_id})
        assert decision_audit["details"]["action"] == "AUTO_CLEAR"

        dispatched = _one(db_engine,
            "SELECT count(*) AS n FROM outbox_messages o "
            "JOIN transactions t ON o.aggregate_id = t.id "
            "WHERE t.transaction_id = :tid AND o.status = 'DISPATCHED'",
            {"tid": transaction_id})
        assert dispatched["n"] == 1

    def test_high_risk_full_lifecycle_with_investigation(
        self, consumer, broker, session_factory, app, db_engine
    ):
        request, event = _raw_event(FRAUD_ROW, "TX-LIFE-HIGH")
        transaction_id = request["transaction_id"]

        broker.publish(RAW, transaction_id, event)
        stats = consumer.run(_stop())
        assert stats.ingested == 1

        from fraud_platform.worker import process_pending

        wstats = process_pending(app.state.session_factory, settings=Settings(worker_mode="inline"))
        assert wstats.dispatched >= 1 and wstats.dead_lettered == 0

        final = _one(db_engine,
            "SELECT t.status, t.risk_band, t.fraud_probability, "
            "i.status AS inv_status, i.thread_id IS NOT NULL AS has_thread, "
            "i.requires_human_review AS review "
            "FROM transactions t "
            "LEFT JOIN investigations i ON i.transaction_id = t.id "
            "WHERE t.transaction_id = :tid", {"tid": transaction_id})
        assert final["status"] == "ON_HOLD"
        assert final["risk_band"] == "HIGH"
        assert final["fraud_probability"] is not None and final["fraud_probability"] >= 0.60
        assert final["inv_status"] == "PENDING"
        assert final["has_thread"] and final["review"]

        decision_audit = _one(db_engine,
            "SELECT details FROM audit_events WHERE action = 'decision.recorded' "
            "AND details->>'transaction_id' = :tid", {"tid": transaction_id})
        assert decision_audit["details"]["action"] == "HOLD"

        inv_audit = _one(db_engine,
            "SELECT count(*) AS n FROM audit_events WHERE action = 'investigation.created' "
            "AND details->>'transaction_id' = :tid", {"tid": transaction_id})
        assert inv_audit["n"] == 1

        # the high-risk transaction still flowed through the audit + validated path
        assert [r["outcome"] for r in _kafka_rows(db_engine)] == ["ingested"]
        assert len(broker.messages_for(VALIDATED)) == 1

    def test_duplicate_full_lifecycle(self, consumer, broker, session_factory, app, db_engine):
        request, event = _raw_event(BENIGN_ROW, "TX-LIFE-DUP")
        transaction_id = request["transaction_id"]

        broker.publish(RAW, transaction_id, event)
        first = consumer.run(_stop())
        assert first.ingested == 1

        # broker redelivery of the SAME event (at-least-once) — the
        # consumer must report duplicate, not re-ingest
        second_event = build_event(RAW, "paysim-producer", dict(event["data"]))
        broker.publish(RAW, transaction_id, second_event)
        second = consumer.run(_stop())
        assert second.consumed == 1
        assert second.ingested == 0 and second.duplicates == 1
        assert second.dlq == 0

        count = _one(db_engine,
            "SELECT count(*) AS n FROM transactions WHERE transaction_id = :tid",
            {"tid": transaction_id})
        assert count["n"] == 1

        outcomes = [r["outcome"] for r in _kafka_rows(db_engine)]
        assert outcomes == ["ingested", "duplicate"]

        # the duplicate ALSO flows to the validated side channel, but
        # explicitly marked outcome="duplicate" (consumer contract:
        # _publish_validated carries the outcome + status_code) so
        # downstream consumers can tell a re-delivery from an ingest
        validated = broker.messages_for(VALIDATED)
        validated_outcomes = [
            validate_event(m.value, expected_type=VALIDATED)["data"]["outcome"]
            for m in validated
        ]
        assert validated_outcomes == ["ingested", "duplicate"]

        from fraud_platform.worker import process_pending

        wstats = process_pending(app.state.session_factory, settings=Settings(worker_mode="inline"))
        assert wstats.dispatched >= 1
        final = _one(db_engine,
            "SELECT status FROM transactions WHERE transaction_id = :tid",
            {"tid": transaction_id})
        assert final["status"] == "AUTO_CLEARED"

    def test_invalid_event_full_lifecycle_and_recovery(
        self, consumer, broker, session_factory, app, db_engine
    ):
        good_request, good_event = _raw_event(BENIGN_ROW, "TX-LIFE-AFTER")
        good_id = good_request["transaction_id"]

        # poison pill first, then a perfectly valid event behind it
        broker.publish(RAW, "TX-LIFE-BAD-1", b"{not-json")
        broker.publish(RAW, good_id, good_event)

        stats = consumer.run(_stop())
        assert stats.invalid == 1 and stats.dlq == 1
        assert stats.ingested == 1  # the poison pill never blocks the stream

        # DLQ inspection record for the bad event
        bad = [r for r in _kafka_rows(db_engine) if r["outcome"] == "dlq"]
        assert len(bad) == 1
        assert bad[0]["dlq_reason"] == "event is not valid JSON"

        # and the valid event behind it completed the FULL lifecycle
        from fraud_platform.worker import process_pending

        wstats = process_pending(app.state.session_factory, settings=Settings(worker_mode="inline"))
        assert wstats.dispatched >= 1
        final = _one(db_engine,
            "SELECT status, risk_band FROM transactions WHERE transaction_id = :tid",
            {"tid": good_id})
        assert final["status"] == "AUTO_CLEARED" and final["risk_band"] == "LOW"

        dlq = broker.messages_for(DLQ)
        assert len(dlq) == 1
        dlq_event = validate_event(dlq[0].value, expected_type=DLQ)
        assert dlq_event["data"]["original_topic"] == RAW
