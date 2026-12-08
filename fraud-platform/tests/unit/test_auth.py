"""Unit tests: fail-closed API-key authentication.

Uses a throwaway database URL — nothing connects because every request
here is rejected by (or validated by) the auth layer before any
endpoint logic touches the database. The 422 on the happy path proves
"the request got past auth" (FastAPI validation then rejects the empty
body — which is exactly what we assert).
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from fraud_platform.api.app import create_app
from fraud_platform.api.auth import require_reviewer_key
from fraud_platform.common.config import Settings

FAKE_URL = "postgresql+psycopg://nobody:nopass@localhost:5432/nodb"


def _app(api_keys, reviewer_api_keys=None):
    return create_app(
        Settings(
            database_url=FAKE_URL,
            # Hermeticity: pin url mode so a leaked
            # FRAUD_DB_AUTH_MODE=lakebase in the shell/CI environment can
            # never flip a unit test onto the Lakebase engine (WorkspaceClient
            # OAuth + psycopg.connect would be a real network call).
            db_auth_mode="url",
            api_keys=api_keys,
            reviewer_api_keys=reviewer_api_keys or [],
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


class TestReviewerRoleAuth:
    """C1: reviewer-role separation — FRAUD_REVIEWER_API_KEYS is a
    DISJOINT key set; ingestion keys cannot decide cases."""

    def test_reviewer_unconfigured_returns_503_fail_closed(self):
        with _client(_app(api_keys=["k1"], reviewer_api_keys=[])) as client:
            response = client.get("/v1/reviews")
            assert response.status_code == 503
            assert "not configured" in response.json()["detail"]

    def test_reviewer_missing_header_returns_401(self):
        with _client(
            _app(api_keys=["k1"], reviewer_api_keys=["alice:key-r1"])
        ) as client:
            assert client.get("/v1/reviews").status_code == 401

    def test_reviewer_wrong_key_returns_403(self):
        with _client(
            _app(api_keys=["k1"], reviewer_api_keys=["alice:key-r1"])
        ) as client:
            response = client.get("/v1/reviews", headers={"X-API-Key": "wrong"})
            assert response.status_code == 403

    def test_ingestion_key_rejected_on_review_routes(self):
        """Role separation: an INGESTION key must not reach reviewer
        endpoints."""
        with _client(
            _app(api_keys=["k1"], reviewer_api_keys=["alice:key-r1"])
        ) as client:
            response = client.get("/v1/reviews", headers={"X-API-Key": "k1"})
            assert response.status_code == 403

    def test_reviewer_key_rejected_on_ingestion_routes(self):
        """And the reverse: a reviewer key is not an ingestion key."""
        with _client(
            _app(api_keys=["k1"], reviewer_api_keys=["alice:key-r1"])
        ) as client:
            response = client.post(
                "/v1/transactions", json={}, headers={"X-API-Key": "key-r1"}
            )
            assert response.status_code == 403

    def test_valid_reviewer_key_gets_past_auth(self):
        with _client(
            _app(api_keys=["k1"], reviewer_api_keys=["alice:key-r1"])
        ) as client:
            # Malformed UUID: the route 404s BEFORE any DB round-trip —
            # a 404 proves auth passed (401/403/503 would mean it did not).
            response = client.post(
                "/v1/reviews/not-a-uuid/decision",
                headers={"X-API-Key": "key-r1"},
                json={"decision": "APPROVE"},
            )
            assert response.status_code == 404


class TestReviewerIdentityMapping:
    """The audit identity comes from the AUTHENTICATED key entry,
    never from request input."""

    @staticmethod
    def _call(settings, key):
        request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=settings)))
        return require_reviewer_key(request=request, x_api_key=key)

    def test_named_entry_maps_to_identity(self):
        settings = Settings(reviewer_api_keys=["alice@example.com:key-r1"])
        assert self._call(settings, "key-r1") == "alice@example.com"

    def test_bare_entry_maps_to_generic_identity(self):
        settings = Settings(reviewer_api_keys=["key-bare"])
        assert self._call(settings, "key-bare") == "reviewer-client"

    def test_multiple_reviewers_have_distinct_identities(self):
        settings = Settings(reviewer_api_keys=["alice:key-a", "bob:key-b"])
        assert self._call(settings, "key-a") == "alice"
        assert self._call(settings, "key-b") == "bob"


class TestReviewerKeyConfigValidation:
    def test_csv_entries_are_split(self):
        settings = Settings(reviewer_api_keys="alice:key-a,bob:key-b")
        assert settings.reviewer_api_keys == ["alice:key-a", "bob:key-b"]

    def test_unsafe_identity_name_rejected(self):
        # Free-text names would let config inject an arbitrary audit
        # actor; spaces and arbitrary chars are rejected at load.
        with pytest.raises(ValidationError):
            Settings(reviewer_api_keys=["bad name:key-a"])
        with pytest.raises(ValidationError):
            Settings(reviewer_api_keys=["alice;DROP:key-a"])

    def test_empty_key_rejected(self):
        with pytest.raises(ValidationError):
            Settings(reviewer_api_keys=["alice:"])
