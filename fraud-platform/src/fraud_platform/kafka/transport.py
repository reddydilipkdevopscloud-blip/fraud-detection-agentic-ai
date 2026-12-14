"""Injectable Kafka transports (client connectivity only).

Databricks Free Edition cannot host a broker (serverless-only, no
VMs/k8s/Docker) — see docs/KAFKA-INTEGRATION.md — so all brokers are
external and reached as clients. Two implementations behind the same
protocols:

* ConfluentKafkaTransport / ConfluentKafkaSource — thin wrappers over
  the optional ``confluent-kafka`` dependency (lazy import: the
  platform runs without it until a broker is approved). SASL/TLS
  options are passed in as config values sourced from secret scopes
  / secret files — credentials are NEVER hardcoded or committed.
* InMemoryTransport — a deterministic in-process broker for tests
  and local development with REAL offset semantics: per-group
  committed offsets and redelivery of uncommitted messages.

Both honor the platform reliability contract: publish() buffers,
flush() confirms delivery (raising TransportError on failure), and
poll()/commit() give the consumer manual offset control so events are
committed only after they are durably handled (at-least-once).
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Protocol

from .events import encode_event


@dataclass(frozen=True)
class ReceivedMessage:
    topic: str
    partition: int
    offset: int
    key: str | None
    value: bytes
    # Transport-native handle for commit() (None for in-memory)
    handle: Any = None


class TransportError(RuntimeError):
    """Kafka transport failure with a bounded, log-safe reason."""


class EventPublisher(Protocol):
    def publish(self, topic: str, key: str, event: dict) -> None: ...

    def flush(self) -> None: ...


class EventSource(Protocol):
    def poll(
        self, topic: str, group_id: str, *, max_records: int = 100, timeout_seconds: float = 1.0
    ) -> list[ReceivedMessage]: ...

    def commit(self, message: ReceivedMessage, group_id: str) -> None: ...


class InMemoryTransport:
    """Deterministic in-process broker (tests, local development).

    Single partition (0), monotonic offsets, per-consumer-group
    committed offsets — exactly the semantics the consumer relies on:
    poll returns everything after the group's committed offset, and
    uncommitted messages are redelivered (at-least-once). Not a real
    Kafka broker; live-broker validation commands are documented in
    docs/KAFKA-INTEGRATION.md.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._log: list[ReceivedMessage] = []
        # group_id -> {(topic, partition): last committed offset}
        self._committed: dict[str, dict[tuple[str, int], int]] = {}

    def publish(self, topic: str, key: str, event: dict | bytes) -> None:
        # dict -> canonical JSON bytes; raw bytes pass through verbatim
        # (tests publish deliberately malformed payloads this way)
        value = event if isinstance(event, (bytes, bytearray)) else encode_event(event)
        with self._lock:
            self._log.append(
                ReceivedMessage(
                    topic=topic,
                    partition=0,
                    offset=len(self._log),
                    key=key,
                    value=bytes(value),
                )
            )

    def flush(self) -> None:
        return None

    def poll(
        self, topic: str, group_id: str, *, max_records: int = 100, timeout_seconds: float = 1.0
    ) -> list[ReceivedMessage]:
        del timeout_seconds  # nothing to wait for in memory
        with self._lock:
            committed_offset = self._committed.get(group_id, {}).get((topic, 0), -1)
            pending = [
                message
                for message in self._log
                if message.topic == topic and message.offset > committed_offset
            ]
        return pending[:max_records]

    def commit(self, message: ReceivedMessage, group_id: str) -> None:
        with self._lock:
            current = self._committed.setdefault(group_id, {}).get(
                (message.topic, message.partition), -1
            )
            if message.offset > current:
                self._committed[group_id][(message.topic, message.partition)] = message.offset

    # --- test/inspection helpers ---------------------------------------

    def messages_for(self, topic: str) -> list[ReceivedMessage]:
        """All published messages on a topic (test assertions)."""
        with self._lock:
            return [message for message in self._log if message.topic == topic]

    def delivered_count(self) -> int:
        """Total published messages across topics."""
        with self._lock:
            return len(self._log)


class ConfluentKafkaTransport:
    """confluent-kafka producer wrapper (lazy import, injectable config).

    security_config maps DIRECTLY to confluent-kafka client options,
    e.g. {"security.protocol": "SASL_SSL", "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": "...", "sasl.password": "..."}. Values must be
    sourced from secret scopes / mounted secret files at startup —
    never from the repository or settings files.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        *,
        security_config: dict[str, str] | None = None,
        delivery_timeout_seconds: float = 30.0,
    ) -> None:
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must be set for the confluent transport")
        self._bootstrap_servers = bootstrap_servers
        self._security_config = dict(security_config or {})
        self._delivery_timeout_seconds = delivery_timeout_seconds
        self._producer = None
        self._lock = threading.Lock()
        self._delivery_errors: list[str] = []

    def _client_config(self) -> dict:
        config = {
            "bootstrap.servers": self._bootstrap_servers,
            # Delivery guarantees (U7.2): every published message is
            # acknowledged by all in-sync replicas (acks=all — the topic
            # runs RF=3/minISR=2, so one broker can be lost without loss
            # of an acknowledged message), the producer is idempotent
            # (retries never introduce broker-side duplicates), retries
            # are bounded, and message delivery times out after the same
            # bound flush() enforces (undelivered messages raise
            # TransportError instead of being silently dropped).
            # security_config is applied LAST and wins (deployment may
            # override any of these with its broker's requirements).
            "acks": "all",
            "enable.idempotence": "true",
            "retries": "20",
            "message.timeout.ms": str(int(self._delivery_timeout_seconds * 1000)),
        }
        config.update(self._security_config)
        return config

    def _ensure_producer(self):
        if self._producer is None:
            try:
                from confluent_kafka import Producer
            except ImportError as exc:
                raise TransportError(
                    "confluent-kafka is not installed (pip install '.[kafka]')"
                ) from exc
            self._producer = Producer(self._client_config())
        return self._producer

    def _on_delivery(self, error, message) -> None:
        del message  # delivery receipt content is not needed
        if error is not None:
            with self._lock:
                self._delivery_errors.append((error.str() or "unknown delivery error")[:128])

    def publish(self, topic: str, key: str, event: dict) -> None:
        producer = self._ensure_producer()
        value = encode_event(event)
        while True:
            try:
                producer.produce(
                    topic=topic,
                    key=key.encode("utf-8"),
                    value=value,
                    on_delivery=self._on_delivery,
                )
                return
            except BufferError:
                producer.poll(0.5)  # local queue full — drain callbacks

    def flush(self, timeout_seconds: float | None = None) -> None:
        """Block until buffered messages are delivered; raise
        TransportError on timeout or delivery failure (never silently
        drop — the caller keeps its cursor un-advanced).
        timeout_seconds optionally overrides the constructor delivery
        timeout (bounded live-broker roundtrips use a shorter one)."""
        if self._producer is None:
            return
        effective = (
            self._delivery_timeout_seconds if timeout_seconds is None else timeout_seconds
        )
        remaining = self._producer.flush(effective)
        with self._lock:
            errors = list(self._delivery_errors)
            self._delivery_errors.clear()
        if remaining:
            raise TransportError(f"kafka flush timed out with {remaining} undelivered messages")
        if errors:
            raise TransportError(f"kafka delivery failed: {errors[0]}")


class ConfluentKafkaSource:
    """confluent-kafka consumer wrapper: manual commits only.

    auto-commit is DISABLED — offsets move only when the consumer
    calls commit() after the event is durably handled. Handles are
    kept so commit() targets the exact delivered message.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        *,
        security_config: dict[str, str] | None = None,
        auto_offset_reset: str = "earliest",
        poll_timeout_seconds: float = 1.0,
    ) -> None:
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must be set for the confluent source")
        if not group_id:
            raise ValueError("group_id must be set for the confluent source")
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._security_config = dict(security_config or {})
        self._auto_offset_reset = auto_offset_reset
        self._poll_timeout_seconds = poll_timeout_seconds
        self._consumer = None
        self._subscribed: set[str] = set()
        self._pending: dict[tuple[str, int, int], Any] = {}

    def _client_config(self) -> dict:
        config = {"bootstrap.servers": self._bootstrap_servers}
        config.update(self._security_config)
        return config

    def _ensure_consumer(self):
        if self._consumer is None:
            try:
                from confluent_kafka import Consumer
            except ImportError as exc:
                raise TransportError(
                    "confluent-kafka is not installed (pip install '.[kafka]')"
                ) from exc
            config = self._client_config()
            config.update(
                {
                    "group.id": self._group_id,
                    "enable.auto.commit": False,
                    "auto.offset.reset": self._auto_offset_reset,
                }
            )
            self._consumer = Consumer(config)
        return self._consumer

    def _ensure_subscribed(self, topic: str) -> None:
        consumer = self._ensure_consumer()
        if topic not in self._subscribed:
            consumer.subscribe([topic])
            self._subscribed.add(topic)

    def poll(
        self, topic: str, group_id: str, *, max_records: int = 100, timeout_seconds: float = 1.0
    ) -> list[ReceivedMessage]:
        if group_id != self._group_id:
            raise TransportError(f"source is bound to group {self._group_id}, got {group_id}")
        self._ensure_subscribed(topic)
        raw_messages = self._consumer.consume(
            num_messages=max_records, timeout=timeout_seconds or self._poll_timeout_seconds
        )
        received: list[ReceivedMessage] = []
        for raw in raw_messages:
            if raw is None or raw.error():
                continue
            message = ReceivedMessage(
                topic=raw.topic(),
                partition=raw.partition(),
                offset=raw.offset(),
                key=raw.key().decode("utf-8") if raw.key() else None,
                value=raw.value(),
                handle=raw,
            )
            self._pending[(message.topic, message.partition, message.offset)] = raw
            received.append(message)
        return received

    def commit(self, message: ReceivedMessage, group_id: str) -> None:
        if group_id != self._group_id:
            raise TransportError(f"source is bound to group {self._group_id}, got {group_id}")
        raw = self._pending.pop((message.topic, message.partition, message.offset), None)
        if raw is None:
            raise TransportError("commit for a message this source did not deliver")
        self._consumer.commit(message=raw, asynchronous=False)

    def close(self) -> None:
        if self._consumer is not None:
            self._consumer.close()
