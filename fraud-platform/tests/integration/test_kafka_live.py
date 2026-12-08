"""Real-broker Kafka tests — PREPARED, NOT EXECUTED.

Databricks Free Edition constraint: no broker can be provisioned and
no TCP connectivity to an external broker is available/allowed as
proof. These tests self-skip unless BOTH are provided by the operator:

  * FRAUD_KAFKA_TEST_BOOTSTRAP  e.g. broker.example.com:9092
  * the confluent-kafka python package

Classification: Blocked (not run in this environment). They are
intentionally minimal — the in-memory suites already verify ALL
platform behavior; this file only proves the real transport path.
"""

from __future__ import annotations

import os

import pytest

BOOTSTRAP = os.environ.get("FRAUD_KAFKA_TEST_BOOTSTRAP")


def _has_confluent():
    try:
        import confluent_kafka  # noqa: F401

        return True
    except ImportError:
        return False


@pytest.mark.skipif(
    not BOOTSTRAP or not _has_confluent(),
    reason="real broker not provisioned (Free Edition constraint) "
    "— prepared but not executed",
)
class TestRealBrokerRoundtrip:
    def test_producer_consumer_roundtrip(self):
        from fraud_platform.common.config import Settings
        from fraud_platform.kafka.events import build_event, validate_event
        from fraud_platform.kafka.runtime import build_publisher, build_source
        from fraud_platform.kafka.topics import RAW

        settings = Settings(
            kafka_enabled=True,
            kafka_bootstrap_servers=BOOTSTRAP,
            environment="test",
        )
        publisher = build_publisher(settings)
        source = build_source(settings)

        event = build_event(
            RAW,
            "live-test",
            {
                "transaction_id": "TX-KAFKA-LIVE-1",
                "step": 1,
                "type": "PAYMENT",
                "amount": 10.0,
                "oldbalanceOrg": 100.0,
                "newbalanceOrig": 90.0,
                "oldbalanceDest": 0.0,
                "newbalanceDest": 10.0,
                "nameOrig": "C1",
                "nameDest": "C2",
                "source_dataset": "paysim-synthetic",
            },
        )
        publisher.publish(RAW, "TX-KAFKA-LIVE-1", event)
        publisher.flush(timeout=10)

        messages = source.poll(RAW, settings.kafka_group_id, max_records=1, timeout_seconds=10)
        assert messages
        assert validate_event(messages[0].value, expected_type=RAW)["event_id"] == event[
            "event_id"
        ]
        source.commit(messages[0], settings.kafka_group_id)

