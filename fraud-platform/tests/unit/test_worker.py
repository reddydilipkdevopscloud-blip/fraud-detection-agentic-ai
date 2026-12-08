"""Unit tests: Celery app config + worker health (no DB, no broker)."""

from __future__ import annotations

from fraud_platform.common.config import Settings
from fraud_platform.worker import create_celery_app, worker_health


class TestCeleryApp:
    def test_defaults_from_settings(self):
        app = create_celery_app(Settings())
        assert app.conf.broker_url == "memory://"
        assert app.conf.task_default_queue == "fraud.transactions"
        # at-least-once semantics: ack after execution
        assert app.conf.task_acks_late is True
        assert app.conf.worker_prefetch_multiplier == 1

    def test_custom_broker_respected(self):
        app = create_celery_app(
            Settings(broker_url="redis://redis:6379/0", result_backend="redis://redis:6379/1")
        )
        assert app.conf.broker_url == "redis://redis:6379/0"
        assert app.conf.result_backend == "redis://redis:6379/1"

    def test_json_only_serialization(self):
        app = create_celery_app(Settings())
        assert app.conf.accept_content == ["json"]


class TestWorkerHealth:
    def test_health_inline_mode(self):
        health = worker_health(Settings(worker_mode="inline"))
        assert health == {"ok": True, "mode": "inline", "queue": "fraud.transactions"}

    def test_health_celery_mode(self):
        health = worker_health(Settings(worker_mode="celery"))
        assert health["mode"] == "celery" and health["ok"] is True


class TestWorkerSettings:
    def test_defaults(self):
        s = Settings()
        assert s.worker_mode == "inline"
        assert s.dispatch_batch_size == 100
        assert s.dispatch_max_attempts == 5
        assert s.task_max_retries == 3


class TestUuidNil:
    def test_nil_uuid_is_rfc4122_nil(self):
        # Dead-letter audit events for missing records must reference the
        # true nil UUID — a random uuid4 fabricated non-existent entity ids.
        import uuid

        from fraud_platform.worker.tasks import uuid_nil

        assert uuid_nil() == uuid.UUID("00000000-0000-0000-0000-000000000000")
        assert uuid_nil().int == 0
        # Deterministic across calls (uuid4 would differ every call).
        assert uuid_nil() == uuid_nil()
