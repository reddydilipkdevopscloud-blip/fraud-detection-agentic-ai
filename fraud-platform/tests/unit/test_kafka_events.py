"""Unit tests: Kafka event envelopes and validation (no broker)."""

from __future__ import annotations

import json
import uuid

import pytest

from fraud_platform.kafka.events import (
    EVENT_SCHEMA_VERSION,
    EventValidationError,
    build_event,
    encode_event,
    validate_event,
)
from fraud_platform.kafka.topics import RAW, VALIDATED, is_known_topic, topic_names


def _raw_payload(transaction_id="TX-K-EVNT-1", **overrides):
    payload = {
        "transaction_id": transaction_id,
        "step": 8,
        "type": "PAYMENT",
        "amount": 98.60,
        "oldbalanceOrg": 15000.0,
        "newbalanceOrig": 14901.40,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 98.60,
        "nameOrig": "C123",
        "nameDest": "M456",
        "source_dataset": "paysim-historical",
        "source_run_id": "RUN-1",
    }
    payload.update(overrides)
    return payload


class TestTopicCatalogue:
    def test_fixed_topic_set(self):
        assert len(topic_names()) == 6
        assert RAW == "fraud.transactions.raw"
        assert VALIDATED == "fraud.transactions.validated"

    def test_known_topic_lookup(self):
        assert is_known_topic(RAW)
        assert not is_known_topic("fraud.transactions.unknown")


class TestBuildEvent:
    def test_envelope_shape(self):
        event = build_event(RAW, "paysim-producer", _raw_payload())
        assert event["event_type"] == RAW
        assert event["schema_version"] == EVENT_SCHEMA_VERSION
        assert event["producer"] == "paysim-producer"
        assert event["data"]["transaction_id"] == "TX-K-EVNT-1"
        # occurred_at is parseable ISO-8601 UTC
        assert event["occurred_at"].endswith("+00:00")

    def test_unique_event_ids(self):
        events = [build_event(RAW, "p", _raw_payload()) for _ in range(50)]
        ids = [e["event_id"] for e in events]
        assert len(set(ids)) == 50  # every publish is a new identity

    def test_explicit_event_id_preserved(self):
        fixed = str(uuid.uuid4())
        event = build_event(RAW, "p", _raw_payload(), event_id=fixed)
        assert event["event_id"] == fixed

    def test_producer_name_bounded(self):
        event = build_event(RAW, "p" * 100, _raw_payload())
        assert len(event["producer"]) == 32

    def test_unknown_type_rejected(self):
        with pytest.raises(EventValidationError) as exc:
            build_event("fraud.transactions.unknown", "p", _raw_payload())
        assert "unknown event type" in exc.value.reason

    def test_invalid_payload_rejected_at_build(self):
        with pytest.raises(EventValidationError):
            build_event(RAW, "p", _raw_payload(amount=-1))

    def test_ground_truth_labels_never_in_payload(self):
        # RawTransactionPayload forbids extra fields: isFraud (the
        # ground-truth label) can never enter the event stream.
        with pytest.raises(EventValidationError) as exc:
            build_event(RAW, "p", _raw_payload(isFraud=1))
        assert "invalid" in exc.value.reason

    def test_source_dataset_bounded_domain(self):
        with pytest.raises(EventValidationError):
            build_event(RAW, "p", _raw_payload(source_dataset="secret-source"))


class TestEncodeValidate:
    def test_encode_is_canonical_bytes(self):
        event = build_event(RAW, "p", _raw_payload())
        encoded = encode_event(event)
        assert isinstance(encoded, bytes)
        assert json.loads(encoded) == json.loads(json.dumps(event))

    def test_roundtrip_dict_str_bytes(self):
        event = build_event(RAW, "p", _raw_payload())
        for raw in (event, json.dumps(event), encode_event(event)):
            assert validate_event(raw, expected_type=RAW)["event_id"] == event["event_id"]

    def test_rejects_non_json_and_non_object(self):
        with pytest.raises(EventValidationError):
            validate_event(b"not json{")
        with pytest.raises(EventValidationError):
            validate_event(json.dumps([1, 2, 3]))

    def test_rejects_missing_fields(self):
        event = build_event(RAW, "p", _raw_payload())
        for field in ("event_id", "event_type", "schema_version", "data"):
            broken = {k: v for k, v in event.items() if k != field}
            with pytest.raises(EventValidationError, match=field):
                validate_event(broken)

    def test_rejects_non_uuid_event_id(self):
        event = build_event(RAW, "p", _raw_payload())
        event["event_id"] = "not-a-uuid"
        with pytest.raises(EventValidationError):
            validate_event(event)

    def test_rejects_unknown_type_and_wrong_expected_type(self):
        event = build_event(RAW, "p", _raw_payload())
        with pytest.raises(EventValidationError):
            validate_event({**event, "event_type": "fraud.nope"})
        with pytest.raises(EventValidationError):
            validate_event(event, expected_type=VALIDATED)

    def test_rejects_future_schema_version(self):
        event = build_event(RAW, "p", _raw_payload())
        event["schema_version"] = EVENT_SCHEMA_VERSION + 1
        with pytest.raises(EventValidationError):
            validate_event(event)

    def test_rejects_bad_occurred_at_and_payload(self):
        event = build_event(RAW, "p", _raw_payload())
        with pytest.raises(EventValidationError):
            validate_event({**event, "occurred_at": "not-a-date"})
        event["data"]["amount"] = -5
        with pytest.raises(EventValidationError):
            validate_event(event)
