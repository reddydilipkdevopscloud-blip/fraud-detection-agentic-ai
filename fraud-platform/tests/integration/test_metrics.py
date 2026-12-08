"""Integration tests: Prometheus /metrics endpoint (Phase 11)."""

from __future__ import annotations

import re
import uuid

import pytest

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}


def _metric_value(text: str, name: str) -> float:
    """Value of a series (name may include its {label set})."""
    match = re.search(rf"(?m)^{re.escape(name)}\s+([0-9.eE+-]+)$", text)
    assert match, f"metric {name} missing from exposition"
    return float(match.group(1))


def _ingest(client, transaction_id: str) -> dict:
    payload = {
        "transaction_id": transaction_id,
        "step": 9,
        "type": "TRANSFER",
        "amount": 1234.56,
        "oldbalanceOrg": 5000.0,
        "newbalanceOrig": 3765.44,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 1234.56,
        "nameOrig": "C-metrics-1",
        "nameDest": "C-metrics-2",
    }
    response = client.post("/v1/transactions", json=payload, headers=HEADERS)
    assert response.status_code == 201, response.text
    return response.json()


class TestMetricsEndpoint:
    def test_exposes_core_series(self, client, clean_db):
        response = client.get("/metrics")
        assert response.status_code == 200
        assert "text/plain" in response.headers["content-type"]
        for name in (
            "fraud_http_requests_total",
            "fraud_http_request_duration_seconds_bucket",
            "fraud_transactions_ingested_total",
            "fraud_review_decisions_total",
            "fraud_investigations_awaiting_review",
        ):
            assert name in response.text

    def test_ingestion_counter_increments(self, client, clean_db):
        before = _metric_value(client.get("/metrics").text, "fraud_transactions_ingested_total")
        _ingest(client, "TX-METRICS-1")
        after = _metric_value(client.get("/metrics").text, "fraud_transactions_ingested_total")
        assert after == before + 1.0

    def test_cardinality_uses_route_templates_not_raw_paths(self, client, clean_db):
        # A 404 on a unique id must NOT create a new series keyed by that id.
        client.get("/v1/transactions/TX-DOES-NOT-EXIST", headers=HEADERS)
        text = client.get("/metrics").text
        assert 'route="/v1/transactions/{transaction_id}"' in text
        assert "TX-DOES-NOT-EXIST" not in text

    def test_awaiting_review_gauge_reads_live_state(self, client, clean_db, db_engine):
        from sqlalchemy import select

        from fraud_platform.models.entities import Investigation, TransactionRecord

        _ingest(client, "TX-METRICS-2")
        session = client.app.state.session_factory()
        try:
            tx = session.execute(
                select(TransactionRecord).where(
                    TransactionRecord.transaction_id == "TX-METRICS-2"
                )
            ).scalar_one()
            session.add(
                Investigation(
                    transaction_id=tx.id,
                    thread_id=f"metrics-{uuid.uuid4().hex}",
                    status="AWAITING_REVIEW",
                    requires_human_review=True,
                )
            )
            session.commit()
        finally:
            session.close()

        text = client.get("/metrics").text
        assert _metric_value(text, "fraud_investigations_awaiting_review") >= 1.0


class TestOperationsGauges:
    """Final-remediation gauges: model latency, prediction
    distribution, investigation duration, human turnaround — and the
    honest separation of Redis queue depth from DB counts."""

    def test_prediction_gauges_read_live_state(self, client, clean_db):
        from sqlalchemy import select

        from fraud_platform.models.entities import ModelPrediction, TransactionRecord

        _ingest(client, "TX-METRICS-3")
        session = client.app.state.session_factory()
        try:
            tx = session.execute(
                select(TransactionRecord).where(
                    TransactionRecord.transaction_id == "TX-METRICS-3"
                )
            ).scalar_one()
            session.add(
                ModelPrediction(
                    transaction_id=tx.id,
                    transaction_ref="TX-METRICS-3",
                    label=0,
                    probability=0.1,
                    provider="mock",
                    features={},
                    latency_ms=42.5,
                    status="ok",
                )
            )
            session.add(
                ModelPrediction(
                    transaction_id=tx.id,
                    transaction_ref="TX-METRICS-3",
                    provider="mock",
                    features={},
                    status="error",
                    error_class="endpoint_unreachable",
                )
            )
            session.commit()
        finally:
            session.close()

        text = client.get("/metrics").text
        # Expected value = the same aggregate the gauge computes (avg
        # latency of the 100 most recent ok predictions). The shared
        # database may hold ok rows from other fixtures (e.g. the
        # persistent TX-2002 setup row), so compare against the query,
        # not a hardcoded number.
        from sqlalchemy import func, select

        from fraud_platform.models.entities import ModelPrediction

        session = client.app.state.session_factory()
        try:
            recent = (
                select(ModelPrediction.latency_ms)
                .where(ModelPrediction.status == "ok")
                .order_by(ModelPrediction.created_at.desc())
                .limit(100)
                .subquery()
            )
            expected = session.execute(
                select(func.avg(recent.c.latency_ms))
            ).scalar_one()
        finally:
            session.close()
        assert _metric_value(text, "fraud_model_latency_ms_avg") == float(expected)
        assert _metric_value(text, 'fraud_model_predictions{label="0"}') >= 1.0
        assert _metric_value(text, "fraud_model_scoring_errors") >= 1.0

    def test_queue_depth_is_absent_without_redis_broker(self, client, clean_db):
        """memory:// broker (test default): no queue-depth SAMPLE may be
        published — never a DB review count wearing a queue name.
        (# HELP/# TYPE metadata lines may exist; samples must not.)"""
        text = client.get("/metrics").text
        assert not re.search(r"(?m)^fraud_celery_queue_depth", text)
        assert not re.search(r"(?m)^fraud_broker_reachable", text)

    def test_queue_depth_uses_real_redis_llen(self, client, clean_db, monkeypatch):
        """With a redis:// broker URL, the depth comes from Redis LLEN —
        verified against a fake client, so the scrape never touches a
        live broker in tests."""
        import redis as redis_module

        from fraud_platform.api import metrics as metrics_mod

        class FakeRedis:
            @classmethod
            def from_url(cls, url, **kwargs):
                return cls()

            def llen(self, queue):
                assert queue == "fraud.transactions"
                return 7

        monkeypatch.setattr(redis_module, "Redis", FakeRedis)
        text = metrics_mod.render_metrics(
            session_factory=None, broker_url="redis://localhost:6379/0",
            queue_name="fraud.transactions",
        )
        assert (
            _metric_value(text, 'fraud_celery_queue_depth{queue="fraud.transactions"}')
            == 7.0
        )
        assert _metric_value(text, 'fraud_broker_reachable{broker="redis"}') == 1.0

    def test_scrape_survives_unreachable_broker(self, monkeypatch):
        """An unreachable Redis sets broker_reachable=0 and must leave
        the last successful LLEN value UNTOUCHED (or absent) — a broker
        outage never fabricates a depth and never fails the scrape."""
        import redis as redis_module

        from fraud_platform.api import metrics

        class DeadRedis:
            @classmethod
            def from_url(cls, url, **kwargs):
                return cls()

            def llen(self, queue):
                raise ConnectionError("broker down")

        monkeypatch.setattr(redis_module, "Redis", DeadRedis)
        text = metrics.render_metrics(
            session_factory=None,
            broker_url="redis://127.0.0.1:1/0",
            queue_name="fraud.transactions",
        )
        assert _metric_value(text, 'fraud_broker_reachable{broker="redis"}') == 0.0
        # If a sample exists (persisted labeled child from an earlier
        # successful LLEN), it must still hold that last good value.
        match = re.search(
            r'(?m)^fraud_celery_queue_depth\{queue="fraud.transactions"\}\s+([0-9.eE+-]+)$',
            text,
        )
        if match:
            assert float(match.group(1)) == 7.0  # last successful LLEN, untouched


class TestRenderMetricsResilience:
    def test_scrape_survives_database_outage(self):
        # render_metrics must NEVER fail a scrape — a broken session factory
        # degrades the gauge instead of erroring the endpoint.
        from fraud_platform.api import metrics

        def broken_factory():
            raise RuntimeError("db down")

        text = metrics.render_metrics(broken_factory)
        assert "fraud_investigations_awaiting_review" in text


class TestMetricsAuth:
    """C2: /metrics scraper authentication (Bearer or X-Metrics-Key).

    All cases run on a throwaway database URL — the auth gate runs
    BEFORE any rendering, and render_metrics degrades (never errors)
    when the DB is unreachable, so a 200 proves the gate passed.
    """

    FAKE_URL = "postgresql+psycopg://nobody:nopass@localhost:5432/nodb"

    @staticmethod
    def _client(metrics_keys, environment="test"):
        from fastapi.testclient import TestClient

        from fraud_platform.api.app import create_app
        from fraud_platform.common.config import Settings

        app = create_app(
            Settings(
                database_url=TestMetricsAuth.FAKE_URL,
                api_keys=["k1"],
                metrics_api_keys=metrics_keys,
                environment=environment,
            )
        )
        return TestClient(app, raise_server_exceptions=False)

    def test_keys_set_missing_credentials_401(self):
        with self._client(["metrics-key-1"]) as client:
            assert client.get("/metrics").status_code == 401
            # Authorization header present but not Bearer -> still 401.
            assert (
                client.get("/metrics", headers={"Authorization": "Basic abc"}).status_code
                == 401
            )

    def test_keys_set_wrong_key_403(self):
        with self._client(["metrics-key-1"]) as client:
            assert (
                client.get(
                    "/metrics", headers={"Authorization": "Bearer wrong"}
                ).status_code
                == 403
            )
            assert (
                client.get("/metrics", headers={"X-Metrics-Key": "wrong"}).status_code
                == 403
            )

    def test_keys_set_valid_bearer_200(self):
        with self._client(["metrics-key-1"]) as client:
            response = client.get(
                "/metrics", headers={"Authorization": "Bearer metrics-key-1"}
            )
            assert response.status_code == 200
            assert "text/plain" in response.headers["content-type"]

    def test_keys_set_valid_header_200(self):
        with self._client(["metrics-key-1"]) as client:
            response = client.get(
                "/metrics", headers={"X-Metrics-Key": "metrics-key-1"}
            )
            assert response.status_code == 200
            assert "fraud_" in response.text

    def test_keys_unset_open_in_development(self):
        with self._client([], environment="development") as client:
            assert client.get("/metrics").status_code == 200

    def test_keys_unset_open_in_test(self):
        # Matches the conftest app (environment="test"): existing
        # metric-series tests keep working unchanged.
        with self._client([], environment="test") as client:
            assert client.get("/metrics").status_code == 200

    def test_keys_unset_fail_closed_in_production(self):
        with self._client([], environment="production") as client:
            response = client.get("/metrics")
            assert response.status_code == 503
            assert "fail-closed" in response.json()["detail"]

    def test_ingestion_key_is_not_a_metrics_key(self):
        # Role separation: the ingestion key must not scrape metrics.
        with self._client(["metrics-key-1"]) as client:
            assert (
                client.get(
                    "/metrics", headers={"X-Metrics-Key": "k1"}
                ).status_code
                == 403
            )


class TestWorkerGauges:
    """C3: outbox/worker pull-time gauges — exact values from seeded
    rows plus label hygiene (bounded status enums, no ids as labels)."""

    @staticmethod
    def _seed(app):
        from fraud_platform.models.entities import (
            AuditEvent,
            OutboxMessage,
            TransactionRecord,
        )

        def txn(tid, status):
            return TransactionRecord(
                transaction_id=tid,
                step=1,
                type="TRANSFER",
                amount=10.0,
                oldbalance_org=20.0,
                newbalance_orig=10.0,
                oldbalance_dest=0.0,
                newbalance_dest=10.0,
                payload={"transaction_id": tid},
                status=status,
            )

        t1 = txn("TX-C3-1", "RECEIVED")
        t2 = txn("TX-C3-2", "DECLINED")
        session = app.state.session_factory()
        try:
            session.add_all([t1, t2])
            session.flush()
            session.add_all(
                [
                    OutboxMessage(
                        aggregate_id=t1.id,
                        event_type="transaction.received",
                        payload={"transaction_id": "TX-C3-1"},
                        status="PENDING",
                        attempts=0,
                    ),
                    OutboxMessage(
                        aggregate_id=t1.id,
                        event_type="transaction.received",
                        payload={"transaction_id": "TX-C3-1"},
                        status="PENDING",
                        attempts=2,
                    ),
                    OutboxMessage(
                        aggregate_id=t2.id,
                        event_type="transaction.received",
                        payload={"transaction_id": "TX-C3-2"},
                        status="DISPATCHED",
                    ),
                    OutboxMessage(
                        aggregate_id=t2.id,
                        event_type="transaction.received",
                        payload={"transaction_id": "TX-C3-2"},
                        status="FAILED",
                    ),
                ]
            )
            session.add(
                AuditEvent(
                    entity_type="outbox",
                    entity_id=t2.id,
                    action="outbox.dead_lettered",
                    actor="dispatcher",
                    details={"transaction_id": "TX-C3-2"},
                )
            )
            session.commit()
        finally:
            session.close()

    def test_outbox_and_transaction_gauge_values(self, client, app, clean_db):
        self._seed(app)
        text = client.get("/metrics").text
        assert (
            _metric_value(text, 'fraud_outbox_messages{status="PENDING"}') == 2.0
        )
        assert (
            _metric_value(text, 'fraud_outbox_messages{status="DISPATCHED"}') == 1.0
        )
        assert _metric_value(text, 'fraud_outbox_messages{status="FAILED"}') == 1.0
        # exactly the one row with attempts > 0 and still PENDING
        assert _metric_value(text, "fraud_outbox_retrying") == 1.0
        assert _metric_value(text, "fraud_dead_letter_events") == 1.0
        assert (
            _metric_value(text, 'fraud_transactions_by_status{status="RECEIVED"}')
            == 1.0
        )
        assert (
            _metric_value(text, 'fraud_transactions_by_status{status="DECLINED"}')
            == 1.0
        )

    def test_labels_are_bounded_statuses_not_ids(self, client, app, clean_db):
        """Label hygiene: worker gauges label by bounded status enums only
        — never by transaction ids (cardinality + no leakage)."""
        self._seed(app)
        text = client.get("/metrics").text
        worker_series = [
            line
            for line in text.splitlines()
            if line.startswith(
                (
                    "fraud_outbox_messages",
                    "fraud_outbox_retrying",
                    "fraud_dead_letter_events",
                    "fraud_transactions_by_status",
                )
            )
            and not line.startswith("#")
        ]
        assert worker_series, "worker gauge series missing"
        for line in worker_series:
            assert "TX-C3-" not in line, line  # no ids as labels
            if "{" in line:
                labels = line.split("{", 1)[1].split("}", 1)[0]
                for item in labels.split(","):
                    assert item.startswith("status="), line
                    value = item.split("=", 1)[1].strip('"')
                    assert value in {
                        "PENDING",
                        "DISPATCHED",
                        "FAILED",
                        "RECEIVED",
                        "AUTO_CLEARED",
                        "APPROVED",
                        "DECLINED",
                        "ESCALATED",
                    }, line
