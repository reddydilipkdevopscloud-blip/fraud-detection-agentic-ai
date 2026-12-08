"""Unit tests: PaySim -> Kafka producer (in-memory broker).

Deterministic clocks (fake monotonic/sleep) keep every test
instant; no wall-clock sleeping, no real broker.
"""

from __future__ import annotations

import json

import pytest

from fraud_platform.kafka.metrics import KafkaMetrics, render_kafka_metrics
from fraud_platform.kafka.producer import KafkaTransactionProducer
from fraud_platform.kafka.topics import RAW
from fraud_platform.kafka.transport import InMemoryTransport
from fraud_platform.simulator.reader import PaySimRow, transaction_id_for


def _rows(n=4, fraud_first=False):
    return [
        PaySimRow(
            step=8,
            type="PAYMENT",
            amount=10.0 + i,
            name_orig="C123",
            oldbalance_org=100.0,
            newbalance_orig=90.0,
            name_dest="M456",
            oldbalance_dest=0.0,
            newbalance_dest=10.0,
            is_fraud=(1 if (fraud_first and i == 0) else 0),
            is_flagged_fraud=0,
        )
        for i in range(n)
    ]


class FakeClock:
    """Deterministic clock: monotonic advances per call, sleep jumps."""

    def __init__(self, step=0.05):
        self.now = 1000.0
        self.step = step
        self.sleeps: list[float] = []

    def monotonic(self):
        self.now += self.step
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += max(seconds, 0.0)


def _producer(transport, rows, **kwargs):
    clock = kwargs.pop("clock", FakeClock())
    kwargs.setdefault("run_id", "TX-K-PROD")
    kwargs.setdefault("batch_size", 2)
    return (
        KafkaTransactionProducer(
            transport,
            rows,
            tps=100.0,
            sleep=clock.sleep,
            monotonic=clock.monotonic,
            **kwargs,
        ),
        clock,
    )


class TestPublishing:
    def test_publishes_to_raw_topic_only(self):
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows())
        stats = producer.run()
        assert stats.published == 4
        assert broker.delivered_count() == 4
        for message in broker.messages_for(RAW):
            assert message.topic == RAW

    def test_valid_event_envelopes(self):
        from fraud_platform.kafka.events import validate_event

        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows())
        producer.run()
        for message in broker.messages_for(RAW):
            event = validate_event(message.value, expected_type=RAW)
            assert event["data"]["source_dataset"] == "paysim-historical"
            assert event["data"]["source_run_id"] == "TX-K-PROD"

    def test_unique_event_ids_per_message(self):
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows())
        producer.run()
        ids = {
            json.loads(m.value)["event_id"] for m in broker.messages_for(RAW)
        }
        assert len(ids) == 4

    def test_deterministic_transaction_ids_across_runs(self):
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows())
        producer.run()
        first = [m.key for m in broker.messages_for(RAW)]

        broker2 = InMemoryTransport()
        producer2, _ = _producer(broker2, _rows())  # same source rows
        producer2.run()
        second = [m.key for m in broker2.messages_for(RAW)]
        assert first == second  # restart/replay = same ids, idempotent

    def test_message_key_is_transaction_id(self):
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows())
        producer.run()
        for message in broker.messages_for(RAW):
            data = json.loads(message.value)["data"]
            assert message.key == data["transaction_id"]

    def test_ground_truth_labels_never_published(self):
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows(fraud_first=True))
        producer.run()
        for message in broker.messages_for(RAW):
            data = json.loads(message.value)["data"]
            assert "isFraud" not in data
            assert "is_fraud" not in data
            assert "isFlaggedFraud" not in data

    def test_invalid_rows_skipped_not_fatal(self):
        rows = _rows()
        rows[1] = rows[1].__class__(**{**rows[1].__dict__, "amount": -5.0})
        broker = InMemoryTransport()
        producer, _ = _producer(broker, rows)
        stats = producer.run()
        assert stats.publish_failures == 1
        assert stats.published == 3
        assert broker.delivered_count() == 3

    def test_bounded_by_max_transactions(self):
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows(10), max_transactions=3)
        stats = producer.run()
        assert stats.published == 3

    def test_batch_mode_never_exceeds_source_rows(self):
        # The full dataset is NEVER auto-published: batch mode publishes
        # exactly the rows it was GIVEN (default mode, no continuous).
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows(4))
        stats = producer.run()
        assert stats.published == 4


class TestCursorAndRestart:
    def test_cursor_persisted_per_run(self, tmp_path):
        broker = InMemoryTransport()
        cursor = tmp_path / "cursor.json"
        producer, _ = _producer(broker, _rows(4), cursor_path=cursor)
        producer.run()
        state = json.loads(cursor.read_text())
        assert state["run_id"] == "TX-K-PROD"
        assert state["next_index"] == 4
        assert state["published"] == 4

    def test_restart_resumes_after_cursor(self, tmp_path):
        cursor = tmp_path / "cursor.json"
        broker1 = InMemoryTransport()
        producer1, _ = _producer(broker1, _rows(4), max_transactions=2, cursor_path=cursor)
        producer1.run()

        broker2 = InMemoryTransport()
        producer2, _ = _producer(broker2, _rows(4), cursor_path=cursor)
        stats = producer2.run()
        assert stats.resumed_from == 2
        assert stats.published == 2  # only the remaining rows

    def test_cursor_from_other_run_ignored(self, tmp_path):
        cursor = tmp_path / "cursor.json"
        cursor.write_text(json.dumps({"run_id": "OTHER", "next_index": 3}))
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows(3), cursor_path=cursor)
        stats = producer.run()
        assert stats.resumed_from == 0
        assert stats.published == 3

    def test_corrupt_cursor_starts_fresh(self, tmp_path):
        cursor = tmp_path / "cursor.json"
        cursor.write_text("not json")
        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows(2), cursor_path=cursor)
        stats = producer.run()
        assert stats.published == 2


class TestFailuresAndShutdown:
    def test_flush_failure_stops_run_and_keeps_cursor(self, tmp_path):
        class FlakyFlush(InMemoryTransport):
            def __init__(self):
                super().__init__()
                self.flush_calls = 0

            def flush(self):
                self.flush_calls += 1
                if self.flush_calls > 1:
                    raise RuntimeError("broker flush timeout")

        cursor = tmp_path / "cursor.json"
        broker = FlakyFlush()
        producer, _ = _producer(broker, _rows(6), cursor_path=cursor)
        stats = producer.run()
        assert stats.publish_failures >= 1
        state = json.loads(cursor.read_text())
        # cursor advanced ONLY past the first confirmed batch
        assert state["next_index"] == 2

    def test_publish_failure_stops_run(self):
        class BrokenPublish(InMemoryTransport):
            def publish(self, topic, key, event):
                if self.delivered_count() >= 2:
                    raise RuntimeError("broker down")
                super().publish(topic, key, event)

        broker = BrokenPublish()
        producer, _ = _producer(broker, _rows(10))
        stats = producer.run()
        assert stats.publish_failures == 1
        assert stats.published == 2

    def test_stop_event_interrupts_and_flushes(self):
        import threading

        broker = InMemoryTransport()
        producer, _ = _producer(broker, _rows(4), continuous=True)
        stop = threading.Event()
        stop.set()  # stop pre-set: drains nothing extra, exits cleanly
        stats = producer.run(stop)
        assert stats.finished_at is not None

    def test_invalid_constructor_args_rejected(self):
        with pytest.raises(ValueError):
            KafkaTransactionProducer(InMemoryTransport(), [])
        with pytest.raises(ValueError):
            KafkaTransactionProducer(InMemoryTransport(), _rows(1), tps=0)
        with pytest.raises(ValueError):
            KafkaTransactionProducer(InMemoryTransport(), _rows(1), batch_size=0)


class TestMetrics:
    def test_metrics_recorded_when_injected(self, tmp_path):
        broker = InMemoryTransport()
        cursor = tmp_path / "cursor.json"
        producer, _ = _producer(
            broker, _rows(4), cursor_path=cursor, metrics=KafkaMetrics()
        )
        producer.run()
        exposition = render_kafka_metrics()
        assert "fraud_kafka_producer_messages_total" in exposition
        assert "fraud_kafka_producer_cursor_index" in exposition


class TestDeterministicIds:
    def test_transaction_id_for_is_stable(self):
        row = _rows(1)[0]
        assert transaction_id_for(row, "R1") == transaction_id_for(row, "R1")
        assert transaction_id_for(row, "R1") != transaction_id_for(row, "R2")
