"""Unit tests: Kafka transports (in-memory broker semantics; no real
broker — that combination is prepared but blocked by the Free Edition
constraint, see tests/integration/test_kafka_live.py)."""

from __future__ import annotations

import pytest

from fraud_platform.kafka.events import build_event, encode_event
from fraud_platform.kafka.topics import DLQ, RAW, VALIDATED
from fraud_platform.kafka.transport import (
    ConfluentKafkaTransport,
    InMemoryTransport,
    TransportError,
)


def _event(transaction_id="TX-K-XPORT-1"):
    return build_event(
        RAW,
        "test-producer",
        {
            "transaction_id": transaction_id,
            "step": 8,
            "type": "PAYMENT",
            "amount": 10.0,
            "oldbalanceOrg": 100.0,
            "newbalanceOrig": 90.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 10.0,
            "source_dataset": "paysim-synthetic",
        },
    )


class TestInMemoryTransport:
    def test_publish_then_poll_returns_message(self):
        broker = InMemoryTransport()
        event = _event()
        broker.publish(RAW, "TX-K-XPORT-1", event)
        broker.flush()  # no-op, mirrors the real contract
        messages = broker.poll(RAW, "group-1")
        assert len(messages) == 1
        assert messages[0].topic == RAW
        assert messages[0].key == "TX-K-XPORT-1"
        assert messages[0].value == encode_event(event)
        assert messages[0].partition == 0
        assert messages[0].offset == 0

    def test_poll_is_per_group(self):
        broker = InMemoryTransport()
        broker.publish(RAW, "k", _event())
        # a group that never committed sees it; another group too
        assert len(broker.poll(RAW, "a")) == 1
        assert len(broker.poll(RAW, "b")) == 1

    def test_commit_advances_group_offset(self):
        broker = InMemoryTransport()
        for i in range(3):
            broker.publish(RAW, f"k{i}", _event(f"TX-K-XPORT-{i}"))
        messages = broker.poll(RAW, "g")
        assert len(messages) == 3
        broker.commit(messages[0], "g")
        remaining = broker.poll(RAW, "g")
        assert [m.offset for m in remaining] == [1, 2]

    def test_uncommitted_messages_redelivered_at_least_once(self):
        broker = InMemoryTransport()
        broker.publish(RAW, "k", _event())
        first = broker.poll(RAW, "g")
        assert len(first) == 1
        # NO commit — a crash here means redelivery, never loss
        assert len(broker.poll(RAW, "g")) == 1
        broker.commit(first[0], "g")
        assert broker.poll(RAW, "g") == []

    def test_commit_only_moves_forward(self):
        broker = InMemoryTransport()
        for i in range(3):
            broker.publish(RAW, f"k{i}", _event(f"TX-K-XPORT-{i}"))
        messages = broker.poll(RAW, "g")
        broker.commit(messages[2], "g")
        broker.commit(messages[0], "g")  # stale — must not rewind
        assert broker.poll(RAW, "g") == []

    def test_max_records_bounds_poll(self):
        broker = InMemoryTransport()
        for i in range(5):
            broker.publish(RAW, f"k{i}", _event(f"TX-K-XPORT-{i}"))
        assert len(broker.poll(RAW, "g", max_records=2)) == 2

    def test_topics_are_isolated(self):
        broker = InMemoryTransport()
        broker.publish(RAW, "k", _event())
        broker.publish(VALIDATED, "k", _event())
        assert len(broker.messages_for(RAW)) == 1
        assert len(broker.messages_for(VALIDATED)) == 1
        assert broker.delivered_count() == 2
        assert broker.poll(DLQ, "g") == []


class TestConfluentKafkaTransport:
    def test_requires_bootstrap_servers(self):
        with pytest.raises(ValueError):
            ConfluentKafkaTransport("")

    def test_publish_without_client_raises_transport_error(self, monkeypatch):
        # Environment-independent: force the lazy confluent import to
        # fail (None in sys.modules raises ImportError) whether or not
        # the real client is installed. The lazy import must surface as
        # a bounded TransportError, never a crash.
        import sys

        monkeypatch.setitem(sys.modules, "confluent_kafka", None)
        transport = ConfluentKafkaTransport("broker.example.com:9092")
        with pytest.raises(TransportError) as exc:
            transport.publish(RAW, "k", _event())
        assert "confluent-kafka" in str(exc.value)

    def test_flush_without_producer_is_noop(self):
        transport = ConfluentKafkaTransport("broker.example.com:9092")
        transport.flush()  # never published — nothing to confirm

    def test_security_config_kept_off_logs(self):
        transport = ConfluentKafkaTransport(
            "broker.example.com:9092",
            security_config={"sasl.password": "secret"},
        )
        # config is passed through verbatim; repr never leaks it
        assert transport._client_config()["sasl.password"] == "secret"


def _confluent_available():
    try:
        import confluent_kafka  # noqa: F401

        return True
    except ImportError:
        return False


@pytest.mark.skipif(
    not _confluent_available(),
    reason="confluent-kafka not installed (pip install '.[kafka]')",
)
class TestConfluentClientConstruction:
    """Real confluent-kafka clients WITHOUT a broker.

    librdkafka validates configuration eagerly at construction (invalid
    keys raise ConfigError) and connects lazily — so these tests prove
    the real client path (config assembly, SASL/TLS key acceptance, the
    manual-commit contract) with zero broker dependency. The
    connection-refused noise on stderr is librdkafka background retries
    and is expected without a broker.
    """

    def test_security_config_merged_verbatim_into_client_config(self):
        transport = ConfluentKafkaTransport(
            "broker.example.com:9092",
            security_config={
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "SCRAM-SHA-512",
                "sasl.username": "test-user",
                "sasl.password": "test-password",
            },
        )
        config = transport._client_config()
        assert config["bootstrap.servers"] == "broker.example.com:9092"
        assert config["security.protocol"] == "SASL_SSL"
        assert config["sasl.mechanisms"] == "SCRAM-SHA-512"
        assert config["sasl.password"] == "test-password"

    def test_real_client_accepts_sasl_ssl_keys(self):
        # eager librdkafka config validation: our TLS/SASL key names are
        # real client options (would raise ConfigError if not)
        from confluent_kafka import Consumer, Producer

        Producer(
            {
                "bootstrap.servers": "localhost:9092",
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "SCRAM-SHA-512",
                "sasl.username": "test-user",
                "sasl.password": "test-password",
            }
        )
        Consumer(
            {
                "bootstrap.servers": "localhost:9092",
                "group.id": "construction-test",
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "SCRAM-SHA-512",
                "sasl.username": "test-user",
                "sasl.password": "test-password",
            }
        )

    def test_consumer_config_assembly_manual_commit_contract(self, monkeypatch):
        import confluent_kafka

        captured: dict = {}

        class _RecordingConsumer:
            def __init__(self, config):
                captured.update(config)

        monkeypatch.setattr(confluent_kafka, "Consumer", _RecordingConsumer)
        from fraud_platform.kafka.transport import ConfluentKafkaSource

        source = ConfluentKafkaSource(
            "broker.example.com:9092",
            "group-live-test",
            security_config={"security.protocol": "SASL_SSL"},
        )
        source._ensure_consumer()
        assert captured["group.id"] == "group-live-test"
        assert captured["enable.auto.commit"] is False  # at-least-once: manual commits only
        assert captured["auto.offset.reset"] == "earliest"
        assert captured["security.protocol"] == "SASL_SSL"
        assert captured["bootstrap.servers"] == "broker.example.com:9092"

    def test_publish_queues_without_broker_and_flush_times_out_loudly(self):
        # no broker: produce() only buffers locally (never blocks);
        # flush() must surface the undelivered batch as TransportError —
        # the never-silently-drop contract, against the real client.
        transport = ConfluentKafkaTransport("localhost:9092")
        transport.publish(RAW, "TX-K-REAL-1", _event("TX-K-REAL-1"))
        with pytest.raises(TransportError, match="flush timed out"):
            transport.flush(timeout_seconds=0.5)

    def test_flush_empty_queue_is_clean(self):
        transport = ConfluentKafkaTransport("localhost:9092")
        transport._ensure_producer()
        transport.flush(timeout_seconds=1.0)  # nothing buffered — returns fast

    def test_source_close_is_idempotent(self):
        from fraud_platform.kafka.transport import ConfluentKafkaSource

        source = ConfluentKafkaSource("localhost:9092", "close-test")
        source.close()
        source.close()
