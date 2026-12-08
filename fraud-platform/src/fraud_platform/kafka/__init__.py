"""Kafka event-streaming layer for the fraud platform (additive).

This package introduces Apache Kafka as the transaction ingestion and
distribution layer WITHOUT replacing any existing component:

    Producers -> Kafka -> KafkaTransactionConsumer
              -> POST /v1/transactions (the existing entry point)
              -> existing outbox -> Redis/Celery -> existing scoring
                 provider (Databricks Model Serving) -> existing
                 LangGraph workflow -> existing HITL review
              -> existing PostgreSQL audit trail (+ kafka_events)

Redis keeps its responsibilities, the serving provider is the only
scoring path, and every new component is additive and
transport-injectable (real confluent-kafka client or in-memory
broker), so the platform runs unchanged with Kafka disabled.

See docs/KAFKA-INTEGRATION.md for the design, deployment and
Free-Editon feasibility findings.
"""
