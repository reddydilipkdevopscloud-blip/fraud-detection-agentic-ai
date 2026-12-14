"""U7.2 Phase B/C/F tests: production CLI entrypoints + metrics endpoint.

The entrypoints themselves are thin wiring around components already
covered by test_kafka_producer/test_kafka_consumer; these tests cover the
wiring: argparse contracts, budget clamping, the synthetic wave loop over
an in-memory transport (real offset/publish semantics), and the
/healthz + /metrics HTTP endpoint the Deployments probe.
"""

from __future__ import annotations

import argparse
import threading
from types import SimpleNamespace

import httpx
import pytest

from fraud_platform.kafka.consume import build_parser as build_consume_parser
from fraud_platform.kafka.http_metrics import start_metrics_server
from fraud_platform.kafka.metrics import KafkaMetrics
from fraud_platform.kafka.produce import (
    _Totals,
    _resolve_tps,
    _run_synthetic,
    _wave_budget,
    build_parser as build_produce_parser,
)
from fraud_platform.kafka.transport import InMemoryTransport
from fraud_platform.kafka.events import RAW, validate_event


class TestArgparseContracts:
    def test_produce_defaults(self):
        args = build_produce_parser().parse_args([])
        assert args.source == "synthetic"
        assert args.rate == 25.0  # medium preset resolved at parse time
        assert args.wave_size == 500
        assert args.batch_size == 100
        assert args.metrics_port == 9810
        assert args.run_id == "SYNTH"
        assert args.seed == 42
        assert args.fraud_rate == 0.05
        assert not args.continuous

    def test_produce_rate_preset_and_float(self):
        assert _resolve_tps("low") == 5.0
        assert _resolve_tps("MEDIUM") == 25.0
        assert _resolve_tps("high") == 100.0
        assert _resolve_tps("12.5") == 12.5

    def test_produce_rate_rejects_garbage(self):
        with pytest.raises(argparse.ArgumentTypeError):
            _resolve_tps("fast")
        with pytest.raises(argparse.ArgumentTypeError):
            _resolve_tps("0")
        with pytest.raises(argparse.ArgumentTypeError):
            _resolve_tps("-3")

    def test_produce_csv_argument_parses(self):
        # The csv->source override happens in main() (parse keeps the default);
        # asserting the parser contract here, the dispatch is covered by the
        # csv smoke test below.
        args = build_produce_parser().parse_args(["--csv", "x.csv"])
        assert args.csv == "x.csv"
        assert args.source == "synthetic"  # override is main()'s job

    def test_produce_main_overrides_source_for_csv(self, tmp_path, monkeypatch):
        import fraud_platform.kafka.produce as produce_mod

        captured = {}

        def fake_run_csv(publisher, metrics, args, stop_event, cursor_dir):
            captured["source"] = args.source
            return _Totals(published=1, waves=1)

        monkeypatch.setattr(produce_mod, "_run_csv", fake_run_csv)

        class FakePublisher:
            def publish(self, *a, **k):
                raise AssertionError("must not publish")

            def flush(self, timeout_seconds=None):
                return None

        class FakeSettings(SimpleNamespace):
            pass

        settings = FakeSettings(log_level="INFO", kafka_bootstrap_servers="test:9092")
        monkeypatch.setattr(
            produce_mod, "build_publisher", lambda s: FakePublisher()
        )
        monkeypatch.setattr(produce_mod, "Settings", lambda: settings)
        monkeypatch.setattr(produce_mod, "start_metrics_server", lambda p: None)

        csv_path = tmp_path / "paysim.csv"
        csv_path.write_text(
            "step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,"
            "oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud\n"
            "1,TRANSFER,100.0,C1,500.0,400.0,C2,0.0,100.0,0,0\n"
        )
        rc = produce_mod.main(["--csv", str(csv_path), "--max-transactions", "1"])
        assert rc == 0
        assert captured["source"] == "csv"

    def test_produce_source_mutually_exclusive(self):
        with pytest.raises(SystemExit):
            build_produce_parser().parse_args(["--source", "csv", "--csv", "x.csv"])

    def test_consume_defaults(self):
        args = build_consume_parser().parse_args([])
        assert args.api_url == "http://fraud-platform-api"
        assert args.metrics_port == 9810


class TestWaveBudget:
    def test_clamps_to_zero(self):
        args = SimpleNamespace(max_transactions=100, duration_seconds=None)
        max_for_wave, duration = _wave_budget(_Totals(published=90), args, 0.0)
        assert max_for_wave == 10
        assert duration is None
        max_for_wave, _ = _wave_budget(_Totals(published=100), args, 0.0)
        assert max_for_wave == 0
        max_for_wave, _ = _wave_budget(_Totals(published=150), args, 0.0)
        assert max_for_wave == 0

    def test_duration_clamps_to_zero(self):
        import time

        started = time.monotonic()
        args = SimpleNamespace(max_transactions=None, duration_seconds=10.0)
        _, duration = _wave_budget(_Totals(), args, started)
        assert duration == pytest.approx(10.0, abs=0.5)
        _, duration = _wave_budget(_Totals(), args, started - 999.0)  # past
        assert duration == 0.0

    def test_totals_summary(self):
        totals = _Totals(published=5, publish_failures=1, resumed_from=2, waves=3)
        assert totals.summary() == {
            "published": 5,
            "publish_failures": 1,
            "resumed_from": 2,
            "waves": 3,
        }


class TestSyntheticProduceLoop:
    def _args(self, **over):
        base = dict(
            source="synthetic",
            seed=7,
            rate=1000.0,  # fast pacing, real producer code path
            fraud_rate=0.5,
            scenarios=None,
            run_id="TEST",
            wave_size=60,
            batch_size=20,
            batch_delay=0.0,
            max_transactions=60,
            duration_seconds=None,
            continuous=False,
        )
        base.update(over)
        return SimpleNamespace(**base)

    def test_one_wave_publishes_bounded_rows(self, tmp_path):
        broker = InMemoryTransport()
        totals = _run_synthetic(
            broker, KafkaMetrics(), self._args(), threading.Event(), tmp_path
        )
        assert totals.waves == 1
        assert totals.publish_failures == 0
        assert totals.published == 60  # max_transactions caps the wave
        assert totals.resumed_from == 0
        # every published message is a valid RAW event keyed by transaction id
        for message in broker._log:
            assert message.topic == RAW
            event = validate_event(message.value, expected_type=RAW)
            assert message.key == event["data"]["transaction_id"]
            assert event["data"]["source_dataset"] == "paysim-synthetic"

    def test_cursor_written_and_resumable(self, tmp_path):
        broker = InMemoryTransport()
        args = self._args()
        _run_synthetic(broker, KafkaMetrics(), args, threading.Event(), tmp_path)
        cursor_file = tmp_path / f"{args.run_id}-7-w000000.json"
        assert cursor_file.exists()

    def test_failure_stops_the_run(self, tmp_path):
        from fraud_platform.kafka.transport import TransportError

        class ExplodingPublisher:
            def publish(self, topic, key, event):
                raise TransportError("broker down")

            def flush(self, timeout_seconds=None):
                raise TransportError("broker down")

        totals = _run_synthetic(
            ExplodingPublisher(),
            KafkaMetrics(),
            self._args(),
            threading.Event(),
            tmp_path,
        )
        assert totals.publish_failures > 0
        assert totals.waves == 1  # run stopped, no retry storm

    def test_stop_event_ends_before_first_wave_completes(self, tmp_path):
        stop = threading.Event()
        stop.set()
        broker = InMemoryTransport()
        totals = _run_synthetic(broker, KafkaMetrics(), self._args(), stop, tmp_path)
        assert totals.waves == 0
        assert totals.published == 0


class TestHttpMetricsEndpoint:
    def _free_port(self) -> int:
        import socket

        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def test_healthz_and_metrics_served(self):
        port = self._free_port()  # port <= 0 DISABLES the endpoint
        server = start_metrics_server(port)
        assert server is not None
        try:
            base = f"http://127.0.0.1:{port}"
            health = httpx.get(f"{base}/healthz", timeout=5)
            assert health.status_code == 200
            assert health.text.strip() == "ok"
            metrics = httpx.get(f"{base}/metrics", timeout=5)
            assert metrics.status_code == 200
            assert "fraud_kafka" in metrics.text
            missing = httpx.get(f"{base}/nope", timeout=5)
            assert missing.status_code == 404
        finally:
            server.shutdown()

    def test_nonpositive_port_disables_endpoint(self):
        assert start_metrics_server(0) is None
        assert start_metrics_server(-1) is None
