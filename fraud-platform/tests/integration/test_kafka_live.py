"""Real-broker Kafka tests — prepared for execution against a real broker.

Status: PREPARED, NOT EXECUTED in the Databricks environment (no broker
can be provisioned there and no outbound TCP broker connectivity is
allowed as proof). They execute wherever BOTH are provided:

  * FRAUD_KAFKA_TEST_BOOTSTRAP  e.g. localhost:29092 (local Docker) or
    an operator-approved cluster endpoint
  * the confluent-kafka python package (pip install '.[kafka]')

Fastest local path (no paid infrastructure):

  docker compose -f deploy/docker-compose.yml \
                 -f deploy/docker-compose.kafka.yml up -d kafka
  FRAUD_KAFKA_TEST_BOOTSTRAP=localhost:29092 \
    python -m pytest tests/integration/test_kafka_live.py -v

The in-memory suites verify ALL platform behavior deterministically;
this file only proves the real transport path: connectivity, partition
keys, offset/commit semantics, consumer retry+DLQ and replay against
genuine librdkafka.
"""

from __future__ import annotations

import os
import threading
import time
import uuid

import pytest

from fraud_platform.kafka.consumer import KafkaTransactionConsumer, SinkResult
from fraud_platform.kafka.events import build_event, validate_event
from fraud_platform.kafka.replay import replay_event_id, replay_events
from fraud_platform.kafka.topics import DLQ, RAW, VALIDATED
from fraud_platform.kafka.transport import (
    ConfluentKafkaSource,
    ConfluentKafkaTransport,
    InMemoryTransport,
)

BOOTSTRAP = os.environ.get("FRAUD_KAFKA_TEST_BOOTSTRAP")


def _has_confluent():
    try:
        import confluent_kafka  # noqa: F401

        return True
    except ImportError:
        return False


pytestmark = pytest.mark.skipif(
    not BOOTSTRAP or not _has_confluent(),
    reason="real broker not provisioned in this environment — prepared, "
    "not executed (set FRAUD_KAFKA_TEST_BOOTSTRAP to run)",
)


def _unique_group(label: str) -> str:
    # unique per run: committed offsets from an earlier run must never
    # make a later run's consumption assertions non-deterministic
    return f"live-{label}-{uuid.uuid4().hex[:8]}"


def _payload(transaction_id: str) -> dict:
    return {
        "transaction_id": transaction_id,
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
    }


def _make_event(transaction_id: str) -> dict:
    return build_event(RAW, "live-test", _payload(transaction_id))


def _ensure_topics(partitions: int = 2) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    existing = set(admin.list_topics(timeout=10).topics)
    missing = [t for t in (RAW, VALIDATED, DLQ) if t not in existing]
    if missing:
        for _topic, future in admin.create_topics(
            [NewTopic(t, num_partitions=partitions, replication_factor=1) for t in missing]
        ).items():
            try:
                future.result(timeout=30)
            except Exception:  # noqa: BLE001 — TopicExists race is fine
                pass


def _collect(source, group, *, until, timeout_seconds: float = 15.0) -> list:
    """Poll RAW until `until(messages)` is satisfied or the deadline hits."""
    got: list = []
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline and not until(got):
        got.extend(source.poll(RAW, group, max_records=100, timeout_seconds=2.0))
    return got


class TestRealBrokerRoundtrip:
    def test_producer_consumer_roundtrip(self):
        from fraud_platform.kafka.runtime import build_publisher, build_source

        _ensure_topics()
        group = _unique_group("roundtrip")
        settings = dict(
            kafka_enabled=True,
            kafka_bootstrap_servers=BOOTSTRAP,
            environment="test",
            kafka_group_id=group,
        )
        from fraud_platform.common.config import Settings

        settings = Settings(**settings)
        publisher = build_publisher(settings)
        source = build_source(settings)

        event = _make_event("TX-KAFKA-LIVE-1")
        publisher.publish(RAW, "TX-KAFKA-LIVE-1", event)
        publisher.flush(timeout_seconds=10)

        messages = _collect(
            source, group, until=lambda ms: any(m.key == "TX-KAFKA-LIVE-1" for m in ms)
        )
        matches = [m for m in messages if m.key == "TX-KAFKA-LIVE-1"]
        assert matches, "event was not consumed from the real broker"
        assert validate_event(matches[0].value, expected_type=RAW)["event_id"] == event["event_id"]
        source.commit(matches[0], group)
        source.close()


class TestPartitionKeys:
    def test_same_key_lands_on_same_partition(self):
        _ensure_topics()
        transport = ConfluentKafkaTransport(BOOTSTRAP)
        for i in range(3):
            transaction_id = f"TX-LIVE-KEY-{i}"
            transport.publish(RAW, "TX-LIVE-KEY-SAME", _make_event(transaction_id))
        transport.flush(timeout_seconds=10)

        group = _unique_group("parts")
        source = ConfluentKafkaSource(BOOTSTRAP, group)
        messages = _collect(
            source,
            group,
            until=lambda ms: len([m for m in ms if m.key == "TX-LIVE-KEY-SAME"]) >= 3,
        )
        partitions = [m.partition for m in messages if m.key == "TX-LIVE-KEY-SAME"]
        assert len(partitions) == 3
        # partition assignment by key is deterministic: a keyed stream
        # stays ordered within one partition (same consumer ordering)
        assert len(set(partitions)) == 1
        source.close()


class TestOffsetCommitSemantics:
    def test_uncommitted_redelivered_committed_not(self):
        _ensure_topics()
        transport = ConfluentKafkaTransport(BOOTSTRAP)
        transport.publish(RAW, "TX-LIVE-OFFSET-1", _make_event("TX-LIVE-OFFSET-1"))
        transport.flush(timeout_seconds=10)

        group = _unique_group("offsets")
        # 1) poll WITHOUT commit, then close (simulates a crash before ack)
        first = ConfluentKafkaSource(BOOTSTRAP, group)
        msgs = _collect(
            first, group, until=lambda ms: any(m.key == "TX-LIVE-OFFSET-1" for m in ms)
        )
        assert [m for m in msgs if m.key == "TX-LIVE-OFFSET-1"], "no delivery before crash"
        first.close()

        # 2) fresh consumer, same group, no committed offset ->
        #    auto.offset.reset=earliest -> redelivered (at-least-once)
        second = ConfluentKafkaSource(BOOTSTRAP, group)
        msgs = _collect(
            second, group, until=lambda ms: any(m.key == "TX-LIVE-OFFSET-1" for m in ms)
        )
        matches = [m for m in msgs if m.key == "TX-LIVE-OFFSET-1"]
        assert matches, "event must be redelivered without a committed offset"
        second.commit(matches[0], group)
        second.close()

        # 3) after the commit a fresh consumer never sees it again
        third = ConfluentKafkaSource(BOOTSTRAP, group)
        msgs = _collect(
            third,
            group,
            until=lambda ms: any(m.key == "TX-LIVE-OFFSET-1" for m in ms),
            timeout_seconds=5.0,
        )
        assert not [m for m in msgs if m.key == "TX-LIVE-OFFSET-1"], (
            "committed event must not be redelivered"
        )
        third.close()


class _ScriptedSink:
    """Deterministic per-request sink: DLQ-marked transactions always
    fail with 503; everything else succeeds first try."""

    def __init__(self, failing_transaction_id: str):
        self._failing = failing_transaction_id

    def deliver(self, request: dict) -> SinkResult:
        if request.get("transaction_id") == self._failing:
            return SinkResult(status_code=503, duplicate=False, error="http_503")
        return SinkResult(status_code=201, duplicate=False)


class TestConsumerAgainstRealBroker:
    def test_ingest_retry_and_dlq_paths(self):
        _ensure_topics()
        group = _unique_group("consumer")
        transport = ConfluentKafkaTransport(BOOTSTRAP)
        transport.publish(RAW, "TX-LIVE-OK-1", _make_event("TX-LIVE-OK-1"))
        transport.publish(RAW, "TX-LIVE-DLQ-1", _make_event("TX-LIVE-DLQ-1"))
        transport.flush(timeout_seconds=10)

        source = ConfluentKafkaSource(BOOTSTRAP, group)
        publisher = InMemoryTransport()  # deterministic capture of DLQ/validated
        consumer = KafkaTransactionConsumer(
            source,
            publisher,
            sink=_ScriptedSink("TX-LIVE-DLQ-1"),
            audit=None,
            group_id=group,
            max_retries=2,
            backoff_base_seconds=0.05,
            idle_sleep_seconds=0.05,
            poll_timeout_seconds=1.0,
        )

        stop = threading.Event()
        thread = threading.Thread(target=consumer.run, args=(stop,))
        thread.start()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            stats = consumer.stats
            if stats.consumed >= 2 and stats.ingested + stats.dlq >= 2:
                break
            time.sleep(0.1)
        stop.set()
        thread.join(timeout=10)

        stats = consumer.stats
        assert stats.consumed == 2
        assert stats.ingested == 1
        assert stats.dlq == 1
        assert stats.retries == 2  # only actual retries, DLQ event only

        # DLQ side channel: the retry-exhausted event was dead-lettered
        dlq_messages = publisher.poll(DLQ, "dlq-inspect", max_records=10)
        assert dlq_messages, "retry-exhausted event must be dead-lettered"
        dlq_event = validate_event(dlq_messages[0].value, expected_type=DLQ)
        assert dlq_event["data"]["transaction_id"] == "TX-LIVE-DLQ-1"

        # validated side channel: the ingested event was published
        validated = publisher.poll(VALIDATED, "validated-inspect", max_records=10)
        assert validated, "ingested event must be published to the validated topic"
        validated_event = validate_event(validated[0].value, expected_type=VALIDATED)
        assert validated_event["data"]["transaction_id"] == "TX-LIVE-OK-1"
        source.close()


class TestReplayAgainstRealBroker:
    def test_replay_republishes_with_fresh_identity(self):
        _ensure_topics()
        transport = ConfluentKafkaTransport(BOOTSTRAP)
        original = _make_event("TX-LIVE-REPLAY-1")
        transport.publish(RAW, "TX-LIVE-REPLAY-1", original)
        transport.flush(timeout_seconds=10)

        result = replay_events(transport, [dict(original)], attempt=1)
        assert result["validated"] == 1
        assert result["rejected"] == 0
        assert result["published"] == 1
        transport.flush(timeout_seconds=10)

        group = _unique_group("replay")
        source = ConfluentKafkaSource(BOOTSTRAP, group)
        replayed_id = replay_event_id(original["event_id"], 1)
        messages = _collect(
            source,
            group,
            until=lambda ms: any(m.key == "TX-LIVE-REPLAY-1" for m in ms)
            and any(
                m.key == "TX-LIVE-REPLAY-1"
                and validate_event(m.value, expected_type=RAW)["event_id"] == replayed_id
                for m in ms
            ),
        )
        ids = {
            validate_event(m.value, expected_type=RAW)["event_id"]
            for m in messages
            if m.key == "TX-LIVE-REPLAY-1"
        }
        # fresh identity for the SAME transaction — the original and the
        # replay both exist on the raw topic, ids differ
        assert original["event_id"] in ids
        assert replayed_id in ids
        source.close()
