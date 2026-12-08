"""Runtime wiring: Settings -> Kafka components.

The platform runs UNCHANGED when Kafka is disabled (the default):
every builder raises a clear, log-safe error if called while
`kafka_enabled` is False, and nothing in the existing pipeline imports
this module — it is used only by the standalone producer/consumer
entrypoints and by deployments that opt in.

Security: TLS/SASL client options live in a JSON file referenced by
FRAUD_KAFKA_SECURITY_CONFIG_FILE (secret scope / mounted secret).
Its contents are read here and passed straight into the confluent
client config — never logged, never committed.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from ..common.config import Settings
from ..common.logging import log_event
from .audit import EventAudit
from .consumer import HttpApiTransactionSink, KafkaTransactionConsumer
from .metrics import KafkaMetrics
from .transport import ConfluentKafkaSource, ConfluentKafkaTransport


class KafkaDisabledError(RuntimeError):
    """Kafka component requested while FRAUD_KAFKA_ENABLED is off."""


def _require_enabled(settings: Settings) -> None:
    if not settings.kafka_enabled:
        raise KafkaDisabledError(
            "kafka is disabled (FRAUD_KAFKA_ENABLED=false); the platform "
            "runs without it by design"
        )
    if not settings.kafka_bootstrap_servers:
        raise KafkaDisabledError(
            "kafka is enabled but FRAUD_KAFKA_BOOTSTRAP_SERVERS is unset"
        )


def load_security_config(settings: Settings) -> dict[str, str]:
    """Read confluent-kafka client options (TLS/SASL) from the secret
    file. Errors name the PATH only — never the contents."""
    if not settings.kafka_security_config_file:
        return {}
    path = Path(settings.kafka_security_config_file)
    try:
        config = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise KafkaDisabledError(
            f"kafka security config {str(path)!r} unreadable ({type(exc).__name__})"
        ) from exc
    if not isinstance(config, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in config.items()
    ):
        raise KafkaDisabledError(
            f"kafka security config {str(path)!r} must be a JSON object of strings"
        )
    return config


def build_publisher(settings: Settings) -> ConfluentKafkaTransport:
    """Producer-side transport to the EXTERNAL broker (real client).
    Tests inject InMemoryTransport instead — never this builder."""
    _require_enabled(settings)
    return ConfluentKafkaTransport(
        settings.kafka_bootstrap_servers,
        security_config=load_security_config(settings),
    )


def build_source(settings: Settings) -> ConfluentKafkaSource:
    """Consumer-side source (manual commits only, at-least-once)."""
    _require_enabled(settings)
    return ConfluentKafkaSource(
        settings.kafka_bootstrap_servers,
        settings.kafka_group_id,
        security_config=load_security_config(settings),
    )


def build_http_sink(settings: Settings, api_base_url: str, api_key: str):
    """Sink that delivers events to the EXISTING POST /v1/transactions
    (never a second scoring path)."""
    _require_enabled(settings)
    return HttpApiTransactionSink(api_base_url, api_key)


def build_consumer(
    settings: Settings,
    *,
    source,
    publisher,
    sink,
    session_factory,
    metrics: Optional[KafkaMetrics] = None,
) -> KafkaTransactionConsumer:
    """Assemble the consumer from Settings (audit + retry + group).

    source/publisher/sink are injected so tests can pass the
    in-memory transport and the real ASGI app; production uses
    build_source()/build_publisher()/build_http_sink().
    """
    _require_enabled(settings)
    audit = EventAudit(session_factory)
    return KafkaTransactionConsumer(
        source,
        publisher,
        sink=sink,
        audit=audit,
        group_id=settings.kafka_group_id,
        batch_size=settings.kafka_batch_size,
        poll_timeout_seconds=settings.kafka_poll_timeout_seconds,
        max_retries=settings.kafka_max_retries,
        backoff_base_seconds=settings.kafka_backoff_base_seconds,
        max_audit_failures=settings.kafka_max_audit_failures,
        metrics=metrics,
    )


def log_kafka_disabled(settings: Settings) -> None:
    """Single, honest log line for deployments that keep Kafka off."""
    log_event(
        "kafka_disabled",
        status="ok",
        enabled=settings.kafka_enabled,
        environment=settings.environment,
    )
