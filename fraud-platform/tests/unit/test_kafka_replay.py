"""Unit tests: controlled DLQ replay (no DB, no broker)."""

from __future__ import annotations
import json

from fraud_platform.kafka.events import build_event
from fraud_platform.kafka.replay import replay_event_id, replay_events
from fraud_platform.kafka.topics import RAW
from fraud_platform.kafka.transport import InMemoryTransport


def _event(transaction_id="TX-K-RPLY-1"):
    return build_event(
        RAW,
        "paysim-producer",
        {
            "transaction_id": transaction_id,
            "step": 1,
            "type": "PAYMENT",
            "amount": 10.0,
            "oldbalanceOrg": 100.0,
            "newbalanceOrig": 90.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 10.0,
            "source_dataset": "paysim-synthetic",
        },
    )


class TestReplayEventId:
    def test_deterministic_per_original_and_attempt(self):
        first = replay_event_id("abc-123", 1)
        assert first == replay_event_id("abc-123", 1)  # retry of the SAME command
        assert first != replay_event_id("abc-123", 2)  # a later attempt
        assert first != replay_event_id("other", 1)  # a different event


class TestReplayEvents:
    def test_dry_run_publishes_nothing(self):
        broker = InMemoryTransport()
        result = replay_events(broker, [_event()], dry_run=True)
        assert result == {"validated": 1, "rejected": 0, "published": 0}
        assert broker.messages_for(RAW) == []

    def test_replay_gives_fresh_identity_same_transaction(self):
        broker = InMemoryTransport()
        original = _event()
        result = replay_events(broker, [original], attempt=1)
        assert result == {"validated": 1, "rejected": 0, "published": 1}

        messages = broker.messages_for(RAW)
        assert len(messages) == 1
        replayed = json.loads(messages[0].value)
        assert replayed["event_id"] != original["event_id"]
        assert replayed["data"]["transaction_id"] == original["data"]["transaction_id"]

    def test_invalid_envelope_never_replayed(self):
        broker = InMemoryTransport()
        result = replay_events(broker, [b"garbage", {"no": "envelope"}])
        assert result == {"validated": 0, "rejected": 2, "published": 0}
        assert broker.messages_for(RAW) == []
