"""Shared pytest fixtures.

Unit tests need no database. Integration tests require FRAUD_DATABASE_URL
(real PostgreSQL — Docker or Databricks Lakebase) and are marked
`integration`; without the env var they are skipped with a clear reason.

Integration flow:
  1. session-scoped: apply Alembic migrations to head (verifies the
     migrations actually run against real PostgreSQL)
  2. function-scoped: delete all rows between tests (children first)
"""

from __future__ import annotations

import os
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

DB_URL = os.environ.get("FRAUD_DATABASE_URL")


def pytest_collection_modifyitems(config, items):
    if DB_URL:
        return
    skip = pytest.mark.skip(
        reason="FRAUD_DATABASE_URL not set; integration tests need PostgreSQL"
    )
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def db_engine():
    """Apply migrations once, then yield an engine for verification."""
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import create_engine

    alembic_cfg = Config(str(ROOT / "alembic.ini"))
    alembic_cfg.set_main_option("script_location", str(ROOT / "migrations"))
    command.upgrade(alembic_cfg, "head")

    engine = create_engine(DB_URL, pool_pre_ping=True)
    yield engine
    engine.dispose()


@pytest.fixture()
def clean_db(db_engine):
    """Remove ONLY rows created by earlier test runs before each test.

    Scoped deletion — never a blanket TRUNCATE. Test fixtures use
    transaction ids prefixed TX- or PAYSIM-; only those rows (and their
    children) are removed. Every other record is preserved, including
    the Phase 2 baseline verification row TX-2002 (tests use other
    ids). Children are deleted before parents; investigations and
    decisions cascade from transactions.
    """
    from sqlalchemy import text

    txn_scope = "transaction_id ~ '^(TX|PAYSIM)-' AND transaction_id <> 'TX-2002'"
    with db_engine.begin() as connection:
        # All entity types: Phase 6 adds investigation/outbox/worker audit
        # events that also carry details.transaction_id — fixture cleanup
        # must cover them or counts leak across runs.
        connection.execute(
            text(
                "DELETE FROM audit_events WHERE details->>'transaction_id' ~ '^(TX|PAYSIM)-' "
                "AND details->>'transaction_id' <> 'TX-2002'"
            )
        )
        # Kafka consumed-event audit rows (NULL transaction_id rows are
        # undecodable-event records from malformed-input test fixtures).
        connection.execute(
            text(
                "DELETE FROM kafka_events WHERE transaction_id IS NULL "
                "OR transaction_id ~ '^(TX|PAYSIM)-'"
            )
        )
        connection.execute(
            text(
                "DELETE FROM outbox_messages WHERE aggregate_id IN "
                "(SELECT id FROM transactions WHERE " + txn_scope + ")"
            )
        )
        connection.execute(text("DELETE FROM transactions WHERE " + txn_scope))
    yield


@pytest.fixture()
def app(clean_db):
    """Application wired to the integration database and a test API key."""
    from fraud_platform.api.app import create_app
    from fraud_platform.common.config import Settings

    settings = Settings(
        database_url=DB_URL,
        # Hermeticity: the db_engine/clean_db fixtures bind to DB_URL
        # directly, so the app must use the same url mode — a leaked
        # FRAUD_DB_AUTH_MODE=lakebase env var would otherwise flip the
        # app onto the Lakebase engine (credential minting + psycopg
        # connect) while the fixtures still talk to DB_URL.
        db_auth_mode="url",
        api_keys=["test-api-key-1"],
        reviewer_api_keys=["alice@example.com:test-reviewer-key-1"],
        environment="test",
    )
    return create_app(settings)


@pytest.fixture()
def client(app):
    from fastapi.testclient import TestClient

    # raise_server_exceptions=False lets tests assert on 500 responses
    # (used by the outbox-atomicity test).
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client
