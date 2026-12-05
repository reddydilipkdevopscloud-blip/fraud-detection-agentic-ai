"""Integration test: simulator -> real HTTP -> FastAPI -> PostgreSQL.

The Phase 3 acceptance gate. A uvicorn server runs the real app on a
loopback port; the simulator engine (the same code the CLI runs)
sends over genuine HTTP with the API key. Row counts are verified in
PostgreSQL afterwards, and a full replay proves duplicates are not
re-ingested.
"""

from __future__ import annotations

import socket
import threading
import time

import httpx
import pytest
import uvicorn
from sqlalchemy import text

pytestmark = pytest.mark.integration


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture()
def live_server(app):
    """Run the real FastAPI app over HTTP on a loopback port."""
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    base_url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            if httpx.get(f"{base_url}/health", timeout=1.0).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.1)
    else:
        raise RuntimeError("live server did not start")

    yield base_url
    server.should_exit = True
    thread.join(timeout=10)


@pytest.fixture()
def paysim_csv(tmp_path):
    """Small synthetic PaySim source with distinct amounts/ids."""
    csv_path = tmp_path / "e2e.csv"
    lines = [
        "step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,"
        "oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud"
    ]
    for i in range(10):
        lines.append(
            f"{i + 1},TRANSFER,{100.0 + i},C9{i:03d},{500.0 + i},{400.0 + i},"
            f"C8{i:03d},0.00,{100.0 + i},0,0"
        )
    csv_path.write_text("\n".join(lines) + "\n")
    return csv_path


def _count(db_engine, sql, params=None):
    with db_engine.connect() as conn:
        return conn.execute(text(sql), params or {}).scalar_one()


class TestSimulatorEndToEnd:
    def test_simulator_ingests_over_http_with_row_verification(
        self, live_server, paysim_csv, db_engine
    ):
        from fraud_platform.simulator.client import IngestClient
        from fraud_platform.simulator.engine import SimulatorEngine
        from fraud_platform.simulator.reader import load_paysim_csv

        rows = load_paysim_csv(paysim_csv)
        client = IngestClient(live_server, "test-api-key-1")
        engine = SimulatorEngine(
            rows,
            client,
            tps=200.0,
            batch_size=5,
            run_id="PAYSIM-E2E",
        )
        stats = engine.run()
        client.close()

        # 1. Simulator-side: every row accepted as new.
        assert stats.sent == 10
        assert stats.created == 10
        assert stats.duplicates == 0
        assert stats.client_errors == 0 and stats.server_errors == 0

        # 2. Database-side row-count verification (the gate).
        assert _count(
            db_engine,
            "SELECT count(*) FROM transactions WHERE transaction_id LIKE 'PAYSIM-E2E-%'",
        ) == 10
        assert _count(
            db_engine,
            "SELECT count(*) FROM outbox_messages o JOIN transactions t "
            "ON o.aggregate_id = t.id WHERE t.transaction_id LIKE 'PAYSIM-E2E-%'",
        ) == 10
        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE entity_type='transaction' "
            "AND details->>'transaction_id' LIKE 'PAYSIM-E2E-%'",
        ) == 10

    def test_full_replay_is_idempotent_no_new_rows(
        self, live_server, paysim_csv, db_engine
    ):
        from fraud_platform.simulator.client import IngestClient
        from fraud_platform.simulator.engine import SimulatorEngine
        from fraud_platform.simulator.reader import load_paysim_csv

        rows = load_paysim_csv(paysim_csv)
        client = IngestClient(live_server, "test-api-key-1")
        first = SimulatorEngine(rows, client, tps=200.0, run_id="PAYSIM-E2E").run()
        second = SimulatorEngine(rows, client, tps=200.0, run_id="PAYSIM-E2E").run()
        client.close()

        assert first.created == 10
        # Replay: all duplicates, nothing new.
        assert second.created == 0 and second.duplicates == 10
        assert _count(
            db_engine,
            "SELECT count(*) FROM transactions WHERE transaction_id LIKE 'PAYSIM-E2E-%'",
        ) == 10
        assert _count(
            db_engine,
            "SELECT count(*) FROM outbox_messages o JOIN transactions t "
            "ON o.aggregate_id = t.id WHERE t.transaction_id LIKE 'PAYSIM-E2E-%'",
        ) == 10

    def test_simulator_fails_fast_on_bad_credentials(
        self, live_server, paysim_csv, db_engine
    ):
        """A wrong API key must fail fast (403, no retries, nothing
        persisted) — the fail-closed auth contract seen over real HTTP."""
        from fraud_platform.simulator.client import IngestClient
        from fraud_platform.simulator.reader import load_paysim_csv, row_to_request

        rows = load_paysim_csv(paysim_csv)
        client = IngestClient(live_server, "wrong-key")
        result = client.send(row_to_request(rows[0], "PAYSIM-E2E"))
        client.close()
        assert result.status_code == 403 and result.attempts == 1
        assert _count(
            db_engine,
            "SELECT count(*) FROM transactions WHERE transaction_id LIKE 'PAYSIM-E2E-%'",
        ) == 0
