# Kafka live-broker integration — final status

**Date:** 2026-12-08 · Free Edition dev workspace 7474657207211685.

## Verdict: PARTIAL — code complete + unit/integration tested; live broker = PRODUCTION HANDOVER REQUIRED

The dev workspace cannot host a Kafka broker (serverless-only Free Edition;
transport docstring records this), and provisioning one is prohibited by the
assignment rules. Nothing below was executed against a live broker — no
broker handshake, topic creation, ACL check, produce/consume, offset commit,
DLQ routing, or restart recovery claim is made from this environment.

## What is verified here

* Transport implementation reviewed (`src/fraud_platform/kafka/transport.py`):
  ConfluentKafkaTransport/Source with lazy `confluent-kafka` import, SASL/TLS
  config sourced from secret scopes (never hardcoded), auto-commit DISABLED
  (manual commit only), flush raises `TransportError`.
* Unit tests (baseline, re-confirmed in the 2026-12-08 regression): Kafka
  suite 79 passed + 1 skipped (live-broker env-gated) within the full
  235 passed / 97 skipped / 0 failed run.
* `InMemoryTransport` provides real per-group offset semantics for tests.
* Kafka disabled by default unless explicitly configured (env-gated; the
  dashboard datasets label Kafka panels "N/A when Kafka disabled (dev by
  design)").

## Operator runbook (PROD / authorized broker) — execute in order

All commands assume the broker + credentials from `docs/KAFKA-INTEGRATION.md`
(secret scopes, SASL_SSL). Authorization: platform owner approval required
before pointing any client at the production broker.

1. Metadata handshake: `kcat -b $BROKER -L` (expect partition/leader info).
2. Topic metadata + permissions: `kafka-topics.sh --bootstrap-server $BROKER --describe --topic fraud.transactions.raw`; verify consumer-group read ACLs via `kafka-acls.sh --list --topic ...`.
3. Auth/TLS: confirm `security.protocol=SASL_SSL`, `sasl.mechanism` and the
   secret-scope lookups resolve (the transport fails closed if absent).
4. Controlled produce: `fraud-platform` producer against
   `fraud.transactions.raw` with a handful of synthetic TX messages.
5. Controlled consume: run the consumer once; expect ingested==produced,
   `kafka_events` rows with `outcome=ingested`.
6. Re-serve the SAME messages: expect `outcome=duplicate` (idempotency) and
   ZERO new bronze rows.
7. Malformed message: expect DLQ routing (`outcome=dlq`, `dlq_reason` set,
   bounded attempts) — verify no infinite retry.
8. Consumer-group offsets: `kafka-consumer-groups.sh --describe --group
   fraud-consumers` — expect committed offsets == last processed.
9. Restart recovery: stop the consumer mid-batch, restart — expect resume
   from committed offset, no gap, no duplicate processing.
10. Observability: `fraud_kafka_events{outcome=...}` and
    `fraud_kafka_last_consumed_unixtime` appear in /metrics; the
    `KafkaDlqSpike` / `KafkaTelemetryStale` Prometheus alerts arm.

Rollback: stop consumers; the DLQ topic retains failed payloads; bronze
checkpoint guarantees no re-ingestion. No cluster-side cleanup needed for
synthetic test messages (they age out per retention).
