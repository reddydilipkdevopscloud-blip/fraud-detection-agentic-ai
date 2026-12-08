"""Integration tests: Kafka consumer wired into the EXISTING platform.

Real pieces, per the integration contract:
  * the REAL FastAPI app (in-process ASGI transport — the consumer
    delivers over the actual POST /v1/transactions contract, not a stub)
  * the REAL PostgreSQL kafka_events audit table (embedded PG)
  * the in-memory Kafka broker (Free Edition: no broker provisioning;
    real-broker tests are prepared but NOT executed — see
    tests/integration/test_kafka_live.py)

run(stop pre-set) drains everything available, so every test is
deterministic — no threads, no wall-clock polling for completion.
"""

from __future__ import annotations

import json
import threading

import httpx
import pytest

from fraud_platform.kafka.audit import EventAudit, KafkaAuditError
from fraud_platform.kafka.consumer import (
    HttpApiTransactionSink,
    KafkaTransactionConsumer,
    SinkResult,
)
from fraud_platform.kafka.events import build_event, validate_event
from fraud_platform.kafka.metrics import KafkaMetrics, render_kafka_metrics
from fraud_platform.kafka.replay import list_dlq_events, replay_events
from fraud_platform.kafka.topics import DLQ, RAW, VALIDATED
from fraud_platform.kafka.transport import InMemoryTransport

pytestmark = pytest.mark.integration


def _payload(transaction_id, **overrides):
    payload = {
        "transaction_id": transaction_id,
        "step": 10,
        "type": "TRANSFER",
        "amount": 4500.0,
        "oldbalanceOrg": 5000.0,
        "newbalanceOrig": 500.0,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 4500.0,
        "nameOrig": "C789",
        "nameDest": "C101",
        "source_dataset": "paysim-synthetic",
        "source_run_id": "TX-KAFKA",
    }
    payload.update(overrides)
    return payload


def _raw_event(transaction_id, **overrides):
    return build_event(RAW, "paysim-producer", _payload(transaction_id, **overrides))


class ScriptedSink:
    """Sink stub that replays a scripted sequence of statuses before
    handing over to the real sink (for retry-path tests only)."""

    def __init__(self, statuses, then=None):
        self._statuses = list(statuses)
        self._then = then
        self.calls = 0

    def deliver(self, request):
        self.calls += 1
        if self._statuses:
            code = self._statuses.pop(0)
            return SinkResult(status_code=code, duplicate=False, error=f"http_{code}")
        if self._then is not None:
            return self._then.deliver(request)
        return SinkResult(status_code=200, duplicate=False)


class FailingAudit:
    """Audit stub whose durable write always fails (DB-down drill)."""

    def event_seen(self, event_id):
        return False

    def record_event(self, **kwargs):
        raise KafkaAuditError("db down")


@pytest.fixture()
def session_factory(db_engine, clean_db):
    from sqlalchemy.orm import sessionmaker

    return sessionmaker(bind=db_engine, expire_on_commit=False)


@pytest.fixture()
def broker():
    return InMemoryTransport()


class _TestClientBridgeTransport(httpx.BaseTransport):
    """Sync httpx transport that bridges starlette's TestClient into the
    sink's HTTP stack.

    starlette 1.10's testclient binds httpx2 when it is installed
    (`import httpx2 as httpx`), so a TestClient and its inner transport
    produce httpx2 Response/stream objects. The sink builds a sync
    `httpx.Client` on the platform's pinned httpx, which requires the
    transport to return httpx responses carrying httpx sync byte
    streams (httpx/_client.py asserts `isinstance(response.stream,
    SyncByteStream)`) — an httpx2 stream can never satisfy that check
    because the two distributions have parallel class hierarchies.

    The bridge keeps the consumer's execution model intact: every
    request is forwarded through the TestClient's public request API —
    the real app, real lifespan, real POST /v1/transactions contract —
    and the response is rebuilt on the httpx side with fully buffered
    content, so client, transport, and response objects all come from
    httpx.
    """

    def __init__(self, test_client):
        self._test_client = test_client

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = self._test_client.request(
            request.method,
            str(request.url),
            headers={
                key: value
                for key, value in request.headers.items()
                if key.lower() not in {"host", "content-length"}
            },
            content=request.read(),
            follow_redirects=False,
        )
        return httpx.Response(
            response.status_code,
            headers=dict(response.headers),
            content=response.content,
            request=request,
        )


@pytest.fixture()
def sink(app):
    # starlette's TestClient is the supported way to run the REAL app
    # in-process; the client is held open for the whole test so the app
    # LIFESPAN runs — app.state.session_factory is created there, and
    # the ingest path fails without it. Lifespan teardown happens on
    # exit.
    #
    # The TestClient's private inner transport is deliberately NOT
    # injected into the sink: with httpx2 installed (starlette 1.10
    # binds it preferentially, and the lockfile pins it), TestClient
    # objects come from the httpx2 class hierarchy while the sink's
    # client is genuine httpx — mixing the two violates httpx's
    # sync-stream assertion in _send_single_request. The bridge above
    # keeps client, transport, and response types consistent while
    # every request still executes the real app.
    from fastapi.testclient import TestClient

    with TestClient(app) as client:
        yield HttpApiTransactionSink(
            "http://testserver",
            "test-api-key-1",
            transport=_TestClientBridgeTransport(client),
        )


@pytest.fixture()
def consumer(broker, sink, session_factory):
    return KafkaTransactionConsumer(
        broker,
        broker,
        sink=sink,
        audit=EventAudit(session_factory),
        max_retries=2,
        backoff_base_seconds=0.01,
        idle_sleep_seconds=0.01,
    )


def _stop():
    stop = threading.Event()
    stop.set()
    return stop


def _transaction_count(session_factory, transaction_id):
    from sqlalchemy import func, select

    from fraud_platform.models.entities import TransactionRecord

    session = session_factory()
    try:
        return (
            session.execute(
                select(func.count())
                .select_from(TransactionRecord)
                .where(TransactionRecord.transaction_id == transaction_id)
            ).scalar_one()
        )
    finally:
        session.close()


class TestSinkTransportContract:
    """Regression coverage: the consumer's sink is a SYNC httpx.Client on
    the platform's pinned httpx, so any transport the tests inject must
    itself be an httpx BaseTransport and return httpx responses with
    httpx sync byte streams — regardless of which httpx distribution
    starlette's TestClient binds (httpx2 under the CI lockfile, httpx
    fallback elsewhere). Violating this contract is exactly the
    `assert isinstance(response.stream, SyncByteStream)` failure in
    httpx/_client.py seen on CI with httpx 0.29 + httpx2 2.18 installed.
    """

    def test_bridge_transport_satisfies_sync_contract(self, app):
        from fastapi.testclient import TestClient

        with TestClient(app) as client:
            bridge = _TestClientBridgeTransport(client)
            assert isinstance(bridge, httpx.BaseTransport)

            http = httpx.Client(
                base_url="http://testserver",
                headers={
                    "X-API-Key": "test-api-key-1",
                    "Content-Type": "application/json",
                },
                transport=bridge,
            )
            with http:
                # The sink's exact call path: a sync httpx.Client posting
                # through the injected transport — httpx itself raises
                # the AssertionError if the stream contract is broken.
                response = http.post(
                    "/v1/transactions", json=_payload("TX-CONTRACT-1")
                )
            assert isinstance(response, httpx.Response)
            assert isinstance(response.stream, httpx.SyncByteStream)
            # Fresh ingest: 201 Created, duplicate=false — the endpoint's
            # documented contract (replays answer 200 with duplicate=true).
            assert response.status_code == 201
            assert response.json()["duplicate"] is False

    def test_sink_delivers_over_bridge_transport(self, sink, session_factory):
        # Fresh ingest: 201 Created; the sink treats any 2xx as success.
        result = sink.deliver(_payload("TX-CONTRACT-2"))
        assert result.status_code == 201
        assert result.duplicate is False
        assert result.error is None
        assert _transaction_count(session_factory, "TX-CONTRACT-2") == 1

        # Re-delivering the same payload stays idempotent through the
        # bridge: the endpoint replays with 200 + duplicate=true, and the
        # row count must not change.
        result2 = sink.deliver(_payload("TX-CONTRACT-2"))
        assert result2.status_code == 200
        assert result2.duplicate is True
        assert _transaction_count(session_factory, "TX-CONTRACT-2") == 1


class TestHappyPath:
    def test_consumes_and_ingests_through_real_api(self, consumer, broker, session_factory):
        event = _raw_event("TX-KAFKA-INGEST-1")
        broker.publish(RAW, "TX-KAFKA-INGEST-1", event)

        stats = consumer.run(_stop())

        assert stats.ingested == 1
        assert stats.duplicates == 0
        # durable audit row recorded with the ingest outcome
        dlq_rows = list_dlq_events(session_factory, limit=10)
        assert dlq_rows == []
        # validated side-channel published
        validated = broker.messages_for(VALIDATED)
        assert len(validated) == 1
        assert validate_event(validated[0].value, expected_type=VALIDATED)["data"][
            "transaction_id"
        ] == "TX-KAFKA-INGEST-1"
        # offset committed: nothing redelivered to the group
        assert broker.poll(RAW, "fraud-transaction-consumer") == []
        # the EXISTING pipeline stored exactly one transaction row
        assert _transaction_count(session_factory, "TX-KAFKA-INGEST-1") == 1

    def test_duplicate_event_id_skipped_and_committed(self, consumer, broker):
        event = _raw_event("TX-KAFKA-DUP-1")
        broker.publish(RAW, "TX-KAFKA-DUP-1", event)
        consumer.run(_stop())

        # broker redelivery of the SAME event (same event_id)
        broker.publish(RAW, "TX-KAFKA-DUP-1", event)
        stats = consumer.run(_stop())

        assert stats.duplicates == 1
        assert stats.ingested == 0
        assert broker.poll(RAW, "fraud-transaction-consumer") == []

    def test_restart_resumes_from_committed_offsets(self, consumer, broker, session_factory, sink):
        for i in range(3):
            tid = f"TX-KAFKA-RESUME-{i}"
            broker.publish(RAW, tid, _raw_event(tid))
        consumer.run(_stop())

        # a restarted consumer (same group) sees NOTHING re-delivered
        restarted = KafkaTransactionConsumer(
            broker,
            broker,
            sink=sink,
            audit=EventAudit(session_factory),
            max_retries=2,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        stats = restarted.run(_stop())
        assert stats.consumed == 0


class TestInvalidAndDlq:
    def test_invalid_event_routed_to_dlq_and_committed(self, consumer, broker, session_factory):
        broker.publish(RAW, "TX-KAFKA-BAD-1", b"{not-json")

        stats = consumer.run(_stop())

        assert stats.invalid == 1
        assert stats.dlq == 1
        # poison pill never blocks: offset was committed anyway
        assert broker.poll(RAW, "fraud-transaction-consumer") == []
        dlq = broker.messages_for(DLQ)
        assert len(dlq) == 1
        dlq_event = validate_event(dlq[0].value, expected_type=DLQ)
        assert dlq_event["data"]["original_topic"] == RAW
        # durable inspection record in kafka_events
        rows = list_dlq_events(session_factory, limit=10)
        assert len(rows) == 1
        assert rows[0]["reason"] == "event is not valid JSON"
        assert rows[0]["attempts"] == 0

    def test_non_retryable_4xx_goes_to_dlq(self, broker, session_factory):
        sink = ScriptedSink([422])
        consumer = KafkaTransactionConsumer(
            broker,
            broker,
            sink=sink,
            audit=EventAudit(session_factory),
            max_retries=3,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        broker.publish(RAW, "TX-KAFKA-4XX-1", _raw_event("TX-KAFKA-4XX-1"))

        stats = consumer.run(_stop())

        assert stats.dlq == 1
        assert sink.calls == 1  # 4xx is never retried
        rows = list_dlq_events(session_factory, limit=10)
        assert rows[0]["reason"] == "sink_rejected_422"
        assert rows[0]["attempts"] == 1

    def test_retries_exhausted_goes_to_dlq(self, broker, session_factory):
        sleeps = []
        consumer = KafkaTransactionConsumer(
            broker,
            broker,
            sink=ScriptedSink([503, 503, 503]),
            audit=EventAudit(session_factory),
            max_retries=2,
            backoff_base_seconds=0.2,
            idle_sleep_seconds=0.01,
            sleep=sleeps.append,
        )
        broker.publish(RAW, "TX-KAFKA-5XX-1", _raw_event("TX-KAFKA-5XX-1"))

        stats = consumer.run(_stop())

        assert stats.retries == 2
        assert stats.dlq == 1
        # exponential backoff: base * 2**0, then base * 2**1
        assert sleeps == [0.2, 0.4]
        rows = list_dlq_events(session_factory, limit=10)
        assert rows[0]["reason"] == "retries_exhausted"
        assert rows[0]["attempts"] == 3  # 1 initial + 2 retries

    def test_transient_5xx_retries_then_succeeds(self, broker, session_factory, sink):
        scripted = ScriptedSink([503, 503], then=sink)
        consumer = KafkaTransactionConsumer(
            broker,
            broker,
            sink=scripted,
            audit=EventAudit(session_factory),
            max_retries=2,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        broker.publish(RAW, "TX-KAFKA-RETRY-OK-1", _raw_event("TX-KAFKA-RETRY-OK-1"))

        stats = consumer.run(_stop())

        assert stats.ingested == 1
        assert scripted.calls == 3
        assert _transaction_count(session_factory, "TX-KAFKA-RETRY-OK-1") == 1
        assert broker.poll(RAW, "fraud-transaction-consumer") == []


class TestAuditGateAndRedelivery:
    def test_audit_failure_leaves_offset_uncommitted(self, broker, sink):
        consumer = KafkaTransactionConsumer(
            broker,
            broker,
            sink=sink,
            audit=FailingAudit(),
            max_retries=1,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        broker.publish(RAW, "TX-KAFKA-AUDFAIL-1", _raw_event("TX-KAFKA-AUDFAIL-1"))

        stats = consumer.run(_stop())

        assert stats.audit_failures == 1
        # NO durable outcome => NO ack: the message is still there
        assert len(broker.poll(RAW, "fraud-transaction-consumer")) == 1

    def test_redelivery_after_interruption_is_idempotent(
        self, broker, sink, session_factory
    ):
        # 1) interrupted run: API ingest happened, durable audit did NOT
        failing = KafkaTransactionConsumer(
            broker,
            broker,
            sink=sink,
            audit=FailingAudit(),
            max_retries=1,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        event = _raw_event("TX-KAFKA-REDELIVER-1")
        broker.publish(RAW, "TX-KAFKA-REDELIVER-1", event)
        failing.run(_stop())

        # 2) recovered consumer: the uncommitted event is redelivered
        recovered = KafkaTransactionConsumer(
            broker,
            broker,
            sink=sink,
            audit=EventAudit(session_factory),
            max_retries=1,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        stats = recovered.run(_stop())

        # at-least-once redelivery, idempotent downstream: the existing
        # API returned duplicate, the transaction exists exactly once
        assert stats.duplicates == 1
        assert _transaction_count(session_factory, "TX-KAFKA-REDELIVER-1") == 1
        assert broker.poll(RAW, "fraud-transaction-consumer") == []


class TestPublisherAndShutdown:
    def test_publisher_flush_failure_does_not_crash(self, broker, sink, session_factory):
        class NoFlushPublisher(InMemoryTransport):
            def flush(self):
                raise RuntimeError("producer flush failed")

        publisher = NoFlushPublisher()
        consumer = KafkaTransactionConsumer(
            broker,
            publisher,
            sink=sink,
            audit=EventAudit(session_factory),
            max_retries=1,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        broker.publish(RAW, "TX-KAFKA-FLUSH-1", _raw_event("TX-KAFKA-FLUSH-1"))

        stats = consumer.run(_stop())  # must not raise

        assert stats.ingested == 1
        assert stats.finished_at is not None

    def test_graceful_shutdown_on_pre_set_stop(self, consumer, broker):
        broker.publish(RAW, "TX-KAFKA-SHUT-1", _raw_event("TX-KAFKA-SHUT-1"))
        stats = consumer.run(_stop())
        # drain-then-exit: the queued event was processed before exit
        assert stats.ingested == 1
        assert stats.finished_at is not None

    def test_metrics_recorded_when_injected(self, broker, sink, session_factory):
        consumer = KafkaTransactionConsumer(
            broker,
            broker,
            sink=sink,
            audit=EventAudit(session_factory),
            max_retries=1,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
            metrics=KafkaMetrics(),
        )
        broker.publish(RAW, "TX-KAFKA-METRIC-1", _raw_event("TX-KAFKA-METRIC-1"))
        consumer.run(_stop())

        exposition = render_kafka_metrics()
        assert "fraud_kafka_consumer_messages_total" in exposition
        assert "fraud_kafka_consumer_outcomes_total" in exposition


class TestDlqReplay:
    def test_controlled_replay_with_dry_run_and_idempotency(
        self, broker, sink, session_factory
    ):
        # an event that was dead-lettered (4xx) — inspection shows it
        dead = _raw_event("TX-KAFKA-REPLAY-1")
        dlq_sink = ScriptedSink([422])
        consumer = KafkaTransactionConsumer(
            broker,
            broker,
            sink=dlq_sink,
            audit=EventAudit(session_factory),
            max_retries=1,
            backoff_base_seconds=0.01,
            idle_sleep_seconds=0.01,
        )
        broker.publish(RAW, "TX-KAFKA-REPLAY-1", dead)
        consumer.run(_stop())
        assert list_dlq_events(session_factory, limit=10, reason="sink_rejected_422")

        # dry run: validated, nothing published
        plan = replay_events(broker, [dead], attempt=1, dry_run=True)
        assert plan == {"validated": 1, "rejected": 0, "published": 0}

        # real replay: fresh event_id, same transaction_id
        result = replay_events(broker, [dead], attempt=1)
        assert result["published"] == 1
        replayed = [
            m
            for m in broker.messages_for(RAW)
            if json.loads(m.value)["data"]["transaction_id"] == "TX-KAFKA-REPLAY-1"
        ]
        assert len(replayed) == 2
        assert json.loads(replayed[1].value)["event_id"] != json.loads(replayed[0].value)["event_id"]

        # the replayed event re-enters the normal consume path (scripted
        # sink now succeeds) and commits after its durable outcome
        stats = consumer.run(_stop())
        assert stats.ingested == 1
        assert broker.poll(RAW, "fraud-transaction-consumer") == []

    def test_replay_rejects_invalid_envelopes(self, broker):
        result = replay_events(broker, [b"garbage"], dry_run=False)
        assert result == {"validated": 0, "rejected": 1, "published": 0}
        assert broker.messages_for(RAW) == []
