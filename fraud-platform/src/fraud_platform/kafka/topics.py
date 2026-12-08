"""Kafka topic catalogue for the fraud-platform event-streaming layer.

One place defines every fraud.* topic: message key, partition count,
retention, producing component, owning consumer group, retry budget
and data classification. Design rationale (docs/KAFKA-INTEGRATION.md):

  * transaction_id is the message KEY on transaction-lifecycle topics:
    all events for one transaction land on one partition, preserving
    per-transaction ordering while allowing parallel processing across
    transactions.
  * event_id (UUID per published event) is the deduplication identity
    for consumers; transaction_id is the business idempotency key the
    existing database already enforces via unique constraints.
  * Retention balances replay needs against cost; the DLQ is kept
    longest because it is the operator's recovery queue.
  * No topic carries credentials or ground-truth fraud labels — events
    contain transaction data only (internal-transactional class).
"""

from __future__ import annotations

from dataclasses import dataclass

#: Topic names (fixed set — also the bounded label domain for metrics).
RAW = "fraud.transactions.raw"
VALIDATED = "fraud.transactions.validated"
PREDICTIONS = "fraud.predictions.completed"
INVESTIGATIONS = "fraud.investigations.triggered"
DECISIONS = "fraud.decisions.completed"
DLQ = "fraud.transactions.dlq"

_DAY_MS = 24 * 60 * 60 * 1000


@dataclass(frozen=True)
class TopicDefinition:
    """Operational contract for one fraud.* topic."""

    name: str
    # Kafka message key field (per-entity partition ordering)
    key_field: str
    partitions: int
    retention_ms: int
    producer: str
    # Owning consumer group (None = fan-out topic, no platform owner)
    consumer_group: str | None
    # Consumer retry budget before the event is dead-lettered
    max_delivery_attempts: int
    # Data classification for governance/audit (no credentials anywhere)
    classification: str


TOPIC_DEFINITIONS: dict[str, TopicDefinition] = {
    RAW: TopicDefinition(
        name=RAW,
        key_field="transaction_id",
        partitions=6,
        retention_ms=7 * _DAY_MS,
        producer="paysim-producer",
        consumer_group="fraud-transaction-consumer",
        max_delivery_attempts=3,
        classification="internal-transactional",
    ),
    VALIDATED: TopicDefinition(
        name=VALIDATED,
        key_field="transaction_id",
        partitions=6,
        retention_ms=3 * _DAY_MS,
        producer="fraud-kafka-consumer",
        consumer_group="platform-analytics",
        max_delivery_attempts=3,
        classification="internal-transactional",
    ),
    PREDICTIONS: TopicDefinition(
        name=PREDICTIONS,
        key_field="transaction_id",
        partitions=6,
        retention_ms=7 * _DAY_MS,
        producer="platform-event-bridge",
        consumer_group="platform-analytics",
        max_delivery_attempts=3,
        classification="internal-transactional",
    ),
    INVESTIGATIONS: TopicDefinition(
        name=INVESTIGATIONS,
        key_field="transaction_id",
        partitions=6,
        retention_ms=14 * _DAY_MS,
        producer="platform-event-bridge",
        consumer_group="platform-analytics",
        max_delivery_attempts=3,
        classification="internal-transactional",
    ),
    DECISIONS: TopicDefinition(
        name=DECISIONS,
        key_field="transaction_id",
        partitions=6,
        retention_ms=14 * _DAY_MS,
        producer="platform-event-bridge",
        consumer_group="platform-analytics",
        max_delivery_attempts=3,
        classification="internal-transactional",
    ),
    DLQ: TopicDefinition(
        name=DLQ,
        key_field="transaction_id",
        partitions=3,
        retention_ms=30 * _DAY_MS,
        producer="fraud-kafka-consumer",
        consumer_group=None,
        max_delivery_attempts=0,
        classification="internal-transactional",
    ),
}


def topic_names() -> tuple[str, ...]:
    """All topic names, in catalogue order."""
    return tuple(TOPIC_DEFINITIONS)


def is_known_topic(name: str) -> bool:
    """Whether name is one of the platform topics."""
    return name in TOPIC_DEFINITIONS
