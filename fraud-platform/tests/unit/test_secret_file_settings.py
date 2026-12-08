"""File-backed secret support (Kubernetes volume mounts).

Covers the FRAUD_*_FILE convention used by deploy/k8s/gke/:

* direct environment variables always take precedence over files,
* a file is read only when the direct variable is absent,
* missing / unreadable / empty files fail clearly with the PATH in
  the message — never the file contents (they may hold credentials),
* the real migrations/env.py resolves db_url through the same helper.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

from fraud_platform.common.config import (
    FILE_BACKED_SETTINGS,
    Settings,
    read_secret_file,
    resolve_database_url,
)

REPO_ROOT = Path(__file__).resolve().parents[2]

SECRET_URL = "postgresql+psycopg://fraud:super-secret@postgres:5432/fraud-platform"


class TestResolveDatabaseUrl:
    def test_direct_env_preferred_over_file(self, tmp_path, monkeypatch):
        secret_file = tmp_path / "database_url"
        secret_file.write_text("postgresql+psycopg://from-file/x\n")
        monkeypatch.setenv("FRAUD_DATABASE_URL", "postgresql+psycopg://direct/y")
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(secret_file))
        assert resolve_database_url() == "postgresql+psycopg://direct/y"

    def test_file_used_when_direct_absent(self, tmp_path, monkeypatch):
        secret_file = tmp_path / "database_url"
        secret_file.write_text(f"  {SECRET_URL}\n")
        monkeypatch.delenv("FRAUD_DATABASE_URL", raising=False)
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(secret_file))
        assert resolve_database_url() == SECRET_URL

    def test_none_when_neither_configured(self, monkeypatch, tmp_path):
        monkeypatch.delenv("FRAUD_DATABASE_URL", raising=False)
        monkeypatch.delenv("FRAUD_DATABASE_URL_FILE", raising=False)
        assert resolve_database_url() is None

    def test_missing_file_fails_clearly_without_leaking(self, tmp_path, monkeypatch):
        missing = tmp_path / "does-not-exist"
        monkeypatch.delenv("FRAUD_DATABASE_URL", raising=False)
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(missing))
        with pytest.raises(RuntimeError) as excinfo:
            resolve_database_url()
        message = str(excinfo.value)
        assert str(missing) in message  # names the file
        assert SECRET_URL not in message  # no URL-like content leaked

    def test_unreadable_path_fails_clearly(self, tmp_path, monkeypatch):
        # A directory is unreadable as a file on every platform (root
        # included) — no chmod tricks needed.
        monkeypatch.delenv("FRAUD_DATABASE_URL", raising=False)
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(tmp_path))
        with pytest.raises(RuntimeError) as excinfo:
            resolve_database_url()
        assert str(tmp_path) in str(excinfo.value)

    def test_empty_file_fails_clearly(self, tmp_path, monkeypatch):
        empty = tmp_path / "database_url"
        empty.write_text("   \n")
        monkeypatch.delenv("FRAUD_DATABASE_URL", raising=False)
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(empty))
        with pytest.raises(RuntimeError) as excinfo:
            resolve_database_url()
        assert str(empty) in str(excinfo.value)
        assert "empty" in str(excinfo.value)

    def test_read_secret_file_strips_and_never_logs(self, tmp_path, caplog):
        secret_file = tmp_path / "api_keys"
        secret_file.write_text("  key-a, key-b \n")
        with caplog.at_level("DEBUG"):
            value = read_secret_file(str(secret_file))
        assert value == "key-a, key-b"
        assert "key-a" not in caplog.text  # contents never logged


class TestSettingsFileBacked:
    def _settings(self, monkeypatch, **clear):
        for var in ["FRAUD_DATABASE_URL", "FRAUD_DATABASE_URL_FILE"] + list(
            FILE_BACKED_SETTINGS.values()
        ) + ["FRAUD_API_KEYS", "FRAUD_REVIEWER_API_KEYS", "FRAUD_METRICS_API_KEYS"]:
            monkeypatch.delenv(var, raising=False)
        return lambda: Settings(_env_file=None)

    def test_api_keys_from_file(self, tmp_path, monkeypatch):
        factory = self._settings(monkeypatch)
        secret_file = tmp_path / "api_keys"
        secret_file.write_text("ingest-key-1, ingest-key-2\n")
        monkeypatch.setenv("FRAUD_API_KEYS_FILE", str(secret_file))
        settings = factory()
        assert settings.api_keys == ["ingest-key-1", "ingest-key-2"]

    def test_direct_env_wins_over_file(self, tmp_path, monkeypatch):
        factory = self._settings(monkeypatch)
        secret_file = tmp_path / "api_keys"
        secret_file.write_text("from-file\n")
        monkeypatch.setenv("FRAUD_API_KEYS", "direct-key")
        monkeypatch.setenv("FRAUD_API_KEYS_FILE", str(secret_file))
        assert factory().api_keys == ["direct-key"]

    def test_reviewer_credentials_from_file(self, tmp_path, monkeypatch):
        factory = self._settings(monkeypatch)
        secret_file = tmp_path / "reviewer_api_keys"
        secret_file.write_text("alice@example.com:reviewer-key-1\n")
        monkeypatch.setenv("FRAUD_REVIEWER_API_KEYS_FILE", str(secret_file))
        settings = factory()
        assert settings.reviewer_api_keys == ["alice@example.com:reviewer-key-1"]

    def test_metrics_key_from_file(self, tmp_path, monkeypatch):
        factory = self._settings(monkeypatch)
        secret_file = tmp_path / "metrics_api_key"
        secret_file.write_text("metrics-key-1\n")
        monkeypatch.setenv("FRAUD_METRICS_API_KEYS_FILE", str(secret_file))
        assert factory().metrics_api_keys == ["metrics-key-1"]

    def test_database_url_from_file(self, tmp_path, monkeypatch):
        factory = self._settings(monkeypatch)
        secret_file = tmp_path / "database_url"
        secret_file.write_text(f"{SECRET_URL}\n")
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(secret_file))
        assert factory().database_url == SECRET_URL

    def test_missing_file_fails_at_settings_construction(self, tmp_path, monkeypatch):
        factory = self._settings(monkeypatch)
        missing = tmp_path / "nope"
        monkeypatch.setenv("FRAUD_API_KEYS_FILE", str(missing))
        with pytest.raises(RuntimeError) as excinfo:
            factory()
        assert str(missing) in str(excinfo.value)
        assert "nope" in str(excinfo.value)

    def test_no_file_variables_means_defaults(self, tmp_path, monkeypatch):
        factory = self._settings(monkeypatch)
        settings = factory()
        assert settings.api_keys == []
        assert settings.database_url is None


class TestMigrationsEnvUsesResolver:
    """Load the REAL migrations/env.py with a stubbed alembic context
    (no migration runs) and assert it resolves db_url through
    resolve_database_url()."""

    @staticmethod
    def _load_env_module(monkeypatch):
        context_stub = types.ModuleType("alembic.context")

        class _Config:  # alembic.ini placeholder fallback is NOT used
            config_file_name = None

        class _NullContext:  # `with context.begin_transaction():` stub
            def __enter__(self):
                return None

            def __exit__(self, *exc):
                return False

        context_stub.config = _Config()
        # OFFLINE mode: run_migrations_offline() only calls configure()
        # and emits SQL to stdout — it never opens a connection. (False
        # would trigger run_migrations_online() and a live DB connect.)
        context_stub.is_offline_mode = lambda: True
        context_stub.configure = lambda **kwargs: None
        context_stub.begin_transaction = lambda: _NullContext()
        context_stub.run_migrations = lambda *a, **k: None
        alembic_stub = types.ModuleType("alembic")
        alembic_stub.context = context_stub
        monkeypatch.setitem(sys.modules, "alembic", alembic_stub)
        monkeypatch.setitem(sys.modules, "alembic.context", context_stub)

        spec = importlib.util.spec_from_file_location(
            "migrations_env_under_test", REPO_ROOT / "migrations" / "env.py"
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def test_env_module_prefers_direct_over_file(self, tmp_path, monkeypatch):
        secret_file = tmp_path / "database_url"
        secret_file.write_text("postgresql+psycopg://from-file/x\n")
        monkeypatch.setenv("FRAUD_DATABASE_URL", "postgresql+psycopg://direct/y")
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(secret_file))
        module = self._load_env_module(monkeypatch)
        assert module.db_url == "postgresql+psycopg://direct/y"

    def test_env_module_reads_file_when_direct_absent(self, tmp_path, monkeypatch):
        secret_file = tmp_path / "database_url"
        secret_file.write_text(f"{SECRET_URL}\n")
        monkeypatch.delenv("FRAUD_DATABASE_URL", raising=False)
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(secret_file))
        module = self._load_env_module(monkeypatch)
        assert module.db_url == SECRET_URL

    def test_env_module_fails_clearly_on_unreadable_file(self, tmp_path, monkeypatch):
        monkeypatch.delenv("FRAUD_DATABASE_URL", raising=False)
        monkeypatch.setenv("FRAUD_DATABASE_URL_FILE", str(tmp_path))  # a directory
        with pytest.raises(RuntimeError) as excinfo:
            self._load_env_module(monkeypatch)
        assert str(tmp_path) in str(excinfo.value)
