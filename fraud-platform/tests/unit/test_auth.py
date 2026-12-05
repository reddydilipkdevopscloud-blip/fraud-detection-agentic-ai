"""Unit tests: fail-closed API-key authentication.

Uses a throwaway database URL — nothing connects because every request
here is rejected by (or validated by) the auth layer before any
endpoint logic touches the database. The 422 on the happy path proves
"the request got past auth" (FastAPI validation then rejects the empty
body — which is exactly what we assert).
"""

from __future__ import annotations

from fastapi.testclient import TestClient

from fraud_platform.api.app import create_app
from fraud_platform.common.config import Settings

FAKE_URL = "postgresql+psycopg://nobody:nopass@localhost:5432/nodb"


def _app(api_keys):
    return create_app(
        Settings(
            database_url=FAKE_URL,
            api_keys=api_keys,
            environment="unit-test",
        )
    )


def _client(app):
    return TestClient(app, raise_server_exceptions=False)


class TestApiKeyAuth:
    def test_unconfigured_keys_returns_503_fail_closed(self):
        with _client(_app(api_keys=[])) as client:
            response = client.post("/v1/transactions", json={})
            assert response.status_code == 503
            assert "not configured" in response.json()["detail"]

    def test_missing_header_returns_401(self):
        with _client(_app(api_keys=["k1"])) as client:
            response = client.post("/v1/transactions", json={})
            assert response.status_code == 401

    def test_wrong_key_returns_403(self):
        with _client(_app(api_keys=["k1"])) as client:
            response = client.post(
                "/v1/transactions", json={}, headers={"X-API-Key": "wrong"}
            )
            assert response.status_code == 403

    def test_valid_key_gets_past_auth(self):
        with _client(_app(api_keys=["k1"])) as client:
            response = client.post("/v1/transactions", json={}, headers={"X-API-Key": "k1"})
            # Auth passed; FastAPI validation rejects the empty body.
            assert response.status_code == 422

    def test_health_and_ready_are_unauthenticated(self):
        with _client(_app(api_keys=["k1"])) as client:
            assert client.get("/health").status_code == 200
            # /ready attempts a DB round-trip on the fake URL -> 503,
            # NOT 401/403 — proving no auth gate blocks it.
            assert client.get("/ready").status_code == 503
