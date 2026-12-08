"""Integration tests: platform event bridge (DB tables -> Kafka).

Real PostgreSQL (embedded), real bridge queries over the EXISTING
entities, in-memory broker. Verifies the bridge streams what the
existing pipeline durably recorded — without a second audit system.
"""

from __future__ import annotations

import json

import pytest

from fraud_platform.kafka.bridge import PlatformEventBridge
from fraud_platform.kafka.events import validate_event
from fraud_platform.kafka.topics import DECISIONS, INVESTIGATIONS, PREDICTIONS
from fraud_platform.kafka.transport import InMemoryTransport

pytestmark = pytest.mark.integration


@pytest.fixture()
def session_factory(db_engine, clean_db):
    # clean_db dependency: these tests assert GLOBAL table counts, so each
    # test must start from clean entity tables (rows from sibling tests
    # would otherwise stream through the bridge).
    from sqlalchemy.orm import sessionmaker

    return sessionmaker(bind=db_engine, expire_on_commit=False)


def _seed_transaction(session, transaction_id):
    from fraud_platform.models.entities import (
        Decision,
        Investigation,
        ModelPrediction,
        TransactionRecord,
    )

    record = TransactionRecord(
        transaction_id=transaction_id,
        step=10,
        type="TRANSFER",
        amount=4500.0,
        oldbalance_org=5000.0,
        newbalance_orig=500.0,
        oldbalance_dest=0.0,
        newbalance_dest=4500.0,
        payload={"transaction_id": transaction_id},
        status="RECEIVED",
    )
    session.add(record)
    session.flush()
    prediction = ModelPrediction(
        transaction_id=record.id,
        # NOT NULL serving-audit columns (entity contract): natural-id
        # copy + the 15-field feature vector actually scored
        transaction_ref=transaction_id,
        features={
            "step": 10,
            "type": "TRANSFER",
            "amount": 4500.0,
            "oldbalanceOrg": 5000.0,
            "newbalanceOrig": 500.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 4500.0,
        },
        provider="serving",
        label=0,
        probability=0.12,
        model_name="fraud-model",
        model_version="v1",
        latency_ms=120.0,
        status="ok",
    )
    investigation = Investigation(
        transaction_id=record.id,
        thread_id=f"thread-{transaction_id}",
        status="AWAITING_REVIEW",
        requires_human_review=True,
    )
    session.add_all([prediction, investigation])
    session.flush()
    decision = Decision(
        investigation_id=investigation.id,
        transaction_id=record.id,
        decision="APPROVE",
        reviewer="alice@example.com",
    )
    session.add(decision)
    session.commit()
    return record, prediction, investigation, decision


class TestBridgePoll:
    def test_streams_all_three_topics_with_valid_events(
        self, db_engine, session_factory
    ):
        session = session_factory()
        _seed_transaction(session, "TX-KAFKA-BR-1")
        session.close()

        broker = InMemoryTransport()
        bridge = PlatformEventBridge(session_factory, broker, start_from_now=False)
        counts = bridge.poll()

        assert counts[PREDICTIONS] == 1
        assert counts[INVESTIGATIONS] == 1
        assert counts[DECISIONS] == 1
        for topic in (PREDICTIONS, INVESTIGATIONS, DECISIONS):
            messages = broker.messages_for(topic)
            assert len(messages) == 1
            event = validate_event(messages[0].value, expected_type=topic)
            assert event["data"]["transaction_id"] == "TX-KAFKA-BR-1"

    def test_event_ids_deterministic_across_repolls(self, db_engine, session_factory):
        session = session_factory()
        _seed_transaction(session, "TX-KAFKA-BR-2")
        session.close()

        first = InMemoryTransport()
        PlatformEventBridge(session_factory, first, start_from_now=False).poll()
        # no state file: re-poll re-reads the same rows -> SAME event ids
        second = InMemoryTransport()
        PlatformEventBridge(session_factory, second, start_from_now=False).poll()

        for topic in (PREDICTIONS, INVESTIGATIONS, DECISIONS):
            id_first = json.loads(first.messages_for(topic)[0].value)["event_id"]
            id_second = json.loads(second.messages_for(topic)[0].value)["event_id"]
            assert id_first == id_second

    def test_watermark_advances_after_flush(self, db_engine, session_factory, tmp_path):
        session = session_factory()
        _seed_transaction(session, "TX-KAFKA-BR-3")
        session.close()

        broker = InMemoryTransport()
        state = tmp_path / "bridge-state.json"
        bridge = PlatformEventBridge(
            session_factory, broker, state_path=state, start_from_now=False
        )
        assert bridge.poll()[PREDICTIONS] == 1
        assert state.exists()  # persisted only after flush

        # nothing new -> zero everywhere
        counts = bridge.poll()
        assert counts == {PREDICTIONS: 0, INVESTIGATIONS: 0, DECISIONS: 0}

        # a new prediction row streams on the NEXT poll only
        from fraud_platform.models.entities import ModelPrediction, TransactionRecord

        session = session_factory()
        record = (
            session.query(TransactionRecord)
            .filter_by(transaction_id="TX-KAFKA-BR-3")
            .one()
        )
        session.add(
            ModelPrediction(
                transaction_id=record.id,
                transaction_ref="TX-KAFKA-BR-3",  # NOT NULL entity fields
                features={"amount": 4500.0, "type": "TRANSFER"},
                provider="mock",
                label=1,
                probability=0.9,
                model_name="fraud-model",
                model_version="v1",
                latency_ms=5.0,
                status="ok",
            )
        )
        session.commit()
        session.close()

        counts = bridge.poll()
        assert counts[PREDICTIONS] == 1
        assert counts[INVESTIGATIONS] == 0  # not re-published

    def test_dry_run_publishes_nothing(self, db_engine, session_factory, tmp_path):
        session = session_factory()
        _seed_transaction(session, "TX-KAFKA-BR-4")
        session.close()

        broker = InMemoryTransport()
        bridge = PlatformEventBridge(
            session_factory,
            broker,
            state_path=tmp_path / "state.json",
            start_from_now=False,
        )
        counts = bridge.poll(dry_run=True)

        assert counts[PREDICTIONS] == 1
        assert broker.delivered_count() == 0
        assert not (tmp_path / "state.json").exists()  # watermarks untouched

    def test_malformed_row_skipped_not_fatal(self, db_engine, session_factory, tmp_path):
        from fraud_platform.models.entities import Decision, Investigation, TransactionRecord

        session = session_factory()
        record = TransactionRecord(
            transaction_id="TX-KAFKA-BR-5",
            step=1,
            type="PAYMENT",
            amount=10.0,
            oldbalance_org=10.0,
            newbalance_orig=0.0,
            oldbalance_dest=0.0,
            newbalance_dest=10.0,
            payload={"transaction_id": "TX-KAFKA-BR-5"},
            status="RECEIVED",
        )
        session.add(record)
        session.flush()
        investigation = Investigation(
            transaction_id=record.id,
            thread_id="thread-5",
            status="AWAITING_REVIEW",
            requires_human_review=True,
        )
        session.add(investigation)
        session.flush()
        # decision value outside the bounded domain -> payload invalid
        session.add(
            Decision(
                investigation_id=investigation.id,
                transaction_id=record.id,
                decision="MAYBE",
                reviewer="bob@example.com",
            )
        )
        session.commit()
        session.close()

        broker = InMemoryTransport()
        bridge = PlatformEventBridge(
            session_factory,
            broker,
            state_path=tmp_path / "state.json",
            start_from_now=False,
        )
        counts = bridge.poll()

        assert counts[DECISIONS] == 0  # invalid row never published
        assert counts[INVESTIGATIONS] == 1  # but the topic keeps flowing

    def test_batch_size_bounds_rows(self, db_engine, session_factory):
        session = session_factory()
        for i in range(3):
            _seed_transaction(session, f"TX-KAFKA-BR-BATCH-{i}")
        session.close()

        broker = InMemoryTransport()
        bridge = PlatformEventBridge(
            session_factory, broker, batch_size=2, start_from_now=False
        )
        counts = bridge.poll()
        assert counts[PREDICTIONS] == 2  # bounded, never unbounded
