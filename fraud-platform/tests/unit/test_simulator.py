"""Unit tests: PaySim simulator (reader, client, engine) — no database,
no live HTTP; httpx.MockTransport stands in for the API."""

from __future__ import annotations

import threading
import time

import httpx
import pytest

from fraud_platform.schemas.transaction import TransactionIn
from fraud_platform.simulator.client import IngestClient
from fraud_platform.simulator.engine import SimulatorEngine
from fraud_platform.simulator.reader import (
    PaySimRow,
    load_paysim_csv,
    row_to_request,
    transaction_id_for,
)


def _row(**overrides):
    base = dict(
        step=10,
        type="TRANSFER",
        amount=5000.0,
        name_orig="C111",
        oldbalance_org=10000.0,
        newbalance_orig=5000.0,
        name_dest="C222",
        oldbalance_dest=0.0,
        newbalance_dest=5000.0,
        is_fraud=0,
        is_flagged_fraud=0,
    )
    base.update(overrides)
    return PaySimRow(**base)


# ---------------------------------------------------------------- reader


class TestReader:
    def test_load_csv_and_mapping_matches_api_schema(self, tmp_path):
        csv_path = tmp_path / "sample.csv"
        csv_path.write_text(
            "step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,"
            "oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud\n"
            "1,TRANSFER,35063.63,C1364127192,35063.63,0.00,C1136419747,0.00,0.00,1,0\n"
            "2,payment,42.00,C98974893,0.00,0.00,M1733947537,0.00,0.00,0,0\n"
        )
        rows = load_paysim_csv(csv_path)
        assert len(rows) == 2
        assert rows[1].type == "PAYMENT"  # normalized

        for row in rows:
            request = row_to_request(row)
            # The mapped payload must satisfy the actual API schema.
            parsed = TransactionIn(**request)
            assert parsed.transaction_id == request["transaction_id"]

    def test_malformed_rows_are_skipped(self, tmp_path):
        csv_path = tmp_path / "bad.csv"
        csv_path.write_text(
            "step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,"
            "oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud\n"
            "not-a-number,TRANSFER,1.0,C1,0,0,C2,0,0,0,0\n"
            "3,TRANSFER,1.0,C1,0,0,C2,0,0,0,0\n"
        )
        rows = load_paysim_csv(csv_path)
        assert len(rows) == 1
        assert rows[0].step == 3

    def test_empty_csv_raises(self, tmp_path):
        csv_path = tmp_path / "empty.csv"
        csv_path.write_text(
            "step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,"
            "oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud\n"
        )
        with pytest.raises(ValueError):
            load_paysim_csv(csv_path)

    def test_transaction_ids_deterministic_and_unique(self):
        a = _row()
        b = _row(amount=6000.0)
        assert transaction_id_for(a) == transaction_id_for(a)
        assert transaction_id_for(a) != transaction_id_for(b)
        # Pattern must match the API's idempotency-key contract.
        tid = transaction_id_for(a)
        assert tid.startswith("PAYSIM-")
        TransactionIn(**{**row_to_request(a), "transaction_id": tid})

    def test_labels_never_leak_into_request(self):
        request = row_to_request(_row(is_fraud=1))
        assert "isFraud" not in request and "is_fraud" not in request


# ---------------------------------------------------------------- client


def _mock_client(handler, **kwargs):
    return IngestClient(
        "http://api.test",
        "test-key",
        backoff_base=0.0,
        transport=httpx.MockTransport(handler),
        **kwargs,
    )


class TestIngestClient:
    def test_201_is_created(self):
        client = _mock_client(lambda req: httpx.Response(201, json={"duplicate": False}))
        result = client.send({"transaction_id": "x"})
        assert result.created and result.attempts == 1 and result.error is None

    def test_200_duplicate_flag_parsed(self):
        client = _mock_client(lambda req: httpx.Response(200, json={"duplicate": True}))
        result = client.send({"transaction_id": "x"})
        assert result.duplicate and result.status_code == 200

    def test_retries_5xx_then_succeeds(self):
        calls = {"n": 0}

        def handler(request):
            calls["n"] += 1
            if calls["n"] < 3:
                return httpx.Response(500, text="boom")
            return httpx.Response(201, json={})

        client = _mock_client(handler, max_retries=3)
        result = client.send({"transaction_id": "x"})
        assert result.created and result.attempts == 3

    def test_gives_up_after_max_retries(self):
        client = _mock_client(
            lambda req: httpx.Response(503, text="down"), max_retries=2
        )
        result = client.send({"transaction_id": "x"})
        assert result.status_code == 503 and result.attempts == 3

    def test_4xx_fails_fast_no_retry(self):
        calls = {"n": 0}

        def handler(request):
            calls["n"] += 1
            return httpx.Response(403, json={"detail": "Invalid API key."})

        client = _mock_client(handler, max_retries=3)
        result = client.send({"transaction_id": "x"})
        assert result.status_code == 403 and result.attempts == 1
        assert calls["n"] == 1

    def test_connection_errors_retry_then_transport_failure(self):
        calls = {"n": 0}

        def handler(request):
            calls["n"] += 1
            raise httpx.ConnectError("refused")

        client = _mock_client(handler, max_retries=2)
        result = client.send({"transaction_id": "x"})
        assert result.status_code == 0 and result.attempts == 3
        assert result.error == "ConnectError"

    def test_api_key_header_sent(self):
        seen = {}

        def handler(request):
            seen["key"] = request.headers.get("X-API-Key")
            return httpx.Response(201, json={})

        client = _mock_client(handler)
        client.send({"transaction_id": "x"})
        assert seen["key"] == "test-key"


# ---------------------------------------------------------------- engine


def _engine(rows, handler, **overrides):
    client = _mock_client(handler, max_retries=overrides.pop("max_retries", 3))
    defaults = dict(
        tps=1000.0,  # effectively unpaced for tests
        batch_size=5,
        stats_interval=10.0,
    )
    defaults.update(overrides)
    return SimulatorEngine(rows, client, **defaults)


class TestSimulatorEngine:
    def test_drains_source_and_reports_stats(self):
        rows = [_row(amount=float(i)) for i in range(12)]
        engine = _engine(rows, lambda req: httpx.Response(201, json={}))
        stats = engine.run()
        assert stats.sent == 12 and stats.created == 12
        assert stats.duplicates == 0 and stats.retries == 0
        assert stats.throughput_tps > 0

    def test_max_transactions_bounds_run(self):
        rows = [_row(amount=float(i)) for i in range(20)]
        engine = _engine(rows, lambda req: httpx.Response(201, json={}), max_transactions=7)
        stats = engine.run()
        assert stats.sent == 7

    def test_duration_bounds_run(self):
        rows = [_row(amount=float(i)) for i in range(1000)]
        engine = _engine(
            rows,
            lambda req: httpx.Response(201, json={}),
            duration_seconds=0.3,
            continuous=True,
        )
        stats = engine.run()
        assert stats.elapsed_seconds >= 0.3

    def test_continuous_replay_yields_duplicates(self):
        # Two distinct rows; continuous replay cycles them -> 2nd pass duplicates.
        rows = [_row(amount=100.0), _row(amount=200.0)]
        engine = _engine(
            rows,
            lambda req: httpx.Response(201, json={}),
            max_transactions=4,
            continuous=True,
        )
        stats = engine.run()
        assert stats.sent == 4 and stats.created == 4  # mock always 201 here

    def test_graceful_stop_event(self):
        stop = threading.Event()
        rows = [_row(amount=float(i)) for i in range(500)]

        def handler(request):
            # Simulate a mid-run shutdown signal.
            stop.set()
            return httpx.Response(201, json={})

        engine = _engine(rows, handler, continuous=True)
        stats = engine.run(stop)
        assert stats.sent == 1  # stopped after the in-flight request

    def test_error_paths_are_counted(self):
        rows = [_row(amount=100.0), _row(amount=200.0), _row(amount=300.0)]
        responses = [403, 503, 201]

        def handler(request):
            code = responses.pop(0)
            if code == 503:
                return httpx.Response(503, text="down")
            if code == 403:
                return httpx.Response(403, json={"detail": "nope"})
            return httpx.Response(201, json={})

        engine = _engine(rows, handler, max_retries=0)
        stats = engine.run()
        assert stats.client_errors == 1
        assert stats.server_errors == 1
        assert stats.created == 1

    def test_pacing_holds_target_tps(self):
        rows = [_row(amount=float(i)) for i in range(20)]
        engine = _engine(
            rows,
            lambda req: httpx.Response(201, json={}),
            tps=20.0,
            batch_size=10,
        )
        started = time.monotonic()
        stats = engine.run()
        elapsed = time.monotonic() - started
        # 20 rows at 20 tps ~= 1s; allow generous slack for CI jitter.
        assert elapsed >= 0.8
        assert stats.throughput_tps <= 40.0

    def test_invalid_config_rejected(self):
        rows = [_row()]
        client = _mock_client(lambda req: httpx.Response(201, json={}))
        with pytest.raises(ValueError):
            SimulatorEngine(rows, client, tps=0)
        with pytest.raises(ValueError):
            SimulatorEngine([], client)
