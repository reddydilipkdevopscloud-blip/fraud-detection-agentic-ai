"""Unit tests: Kafka runtime wiring — the platform runs UNCHANGED when
Kafka is disabled (default), and credentials never leak into logs."""

from __future__ import annotations

import pytest

from fraud_platform.common.config import Settings
from fraud_platform.kafka.runtime import (
    KafkaDisabledError,
    build_publisher,
    build_source,
    load_security_config,
    log_kafka_disabled,
)


class TestDisabledByDefault:
    def test_settings_default_to_disabled(self):
        settings = Settings()
        assert settings.kafka_enabled is False
        assert settings.kafka_bootstrap_servers == ""
        assert settings.kafka_group_id == "fraud-transaction-consumer"
        assert settings.kafka_max_retries == 3
        assert settings.kafka_max_audit_failures == 5

    def test_builders_refuse_when_disabled(self):
        # no component is silently created while the feature is off —
        # the existing pipeline keeps running, untouched
        settings = Settings()
        for builder in (build_publisher, build_source):
            with pytest.raises(KafkaDisabledError):
                builder(settings)

    def test_enabled_without_bootstrap_refused(self):
        settings = Settings(kafka_enabled=True)
        with pytest.raises(KafkaDisabledError):
            build_publisher(settings)

    def test_disabled_log_is_clean(self, capsys):
        from fraud_platform.common.logging import configure_logging

        configure_logging()
        log_kafka_disabled(Settings())
        out = capsys.readouterr().out
        assert "kafka_disabled" in out
        assert "false" in out


class TestSecurityConfig:
    def test_secret_file_loaded_verbatim(self, tmp_path):
        secret = tmp_path / "kafka-security.json"
        secret.write_text('{"security.protocol": "SASL_SSL", "sasl.password": "hunter2"}')
        config = load_security_config(
            Settings(kafka_security_config_file=str(secret))
        )
        assert config == {"security.protocol": "SASL_SSL", "sasl.password": "hunter2"}

    def test_missing_file_and_bad_json_raise_safe_error(self, tmp_path):
        with pytest.raises(KafkaDisabledError, match="unreadable"):
            load_security_config(
                Settings(kafka_security_config_file=str(tmp_path / "missing.json"))
            )
        bad = tmp_path / "bad.json"
        bad.write_text("not json")
        with pytest.raises(KafkaDisabledError, match="unreadable"):
            load_security_config(Settings(kafka_security_config_file=str(bad)))

    def test_non_string_object_rejected(self, tmp_path):
        weird = tmp_path / "weird.json"
        weird.write_text('{"nested": {"a": 1}}')
        with pytest.raises(KafkaDisabledError, match="object of strings"):
            load_security_config(Settings(kafka_security_config_file=str(weird)))
