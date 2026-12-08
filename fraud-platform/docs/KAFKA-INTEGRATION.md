# Kafka Integration — Architecture, Event Contracts, and Connectivity

**Status:** additive event-streaming layer on the existing fraud
platform. DISABLED by default (`FRAUD_KAFKA_ENABLED=false`) — the
platform and its tests run unchanged with no broker. No broker is
provisioned by this repo (Databricks Free Edition cannot host one;
see §2), and nothing is deployed from this workspace.

## 1. Scope and guarantees

```
PaySim producer ──► fraud.transactions.raw ──► consumer ──► validate
 (cursor-persisted)                      (dedupe on event_id)
                                              │
                                              ▼ POST /v1/transactions
                                  EXISTING pipeline (unchanged):
                                  outbox → Redis/Celery → scoring →
                                  decision → LangGraph → HITL → PG audit
                                              │
              fraud.transactions.validated ◄───┘ (consumer publishes)
              fraud.predictions.completed   ◄── platform-event-bridge
              fraud.investigations.triggered ◄─ (DB tables → topics,
              fraud.decisions.completed      ◄─ watermark-cursor based)
              fraud.transactions.dlq         ◄─ consumer dead-letters
```

The consumer re-implements NO fraud logic: it delivers validated,
deduplicated events to the existing ingestion endpoint over the same
HTTP contract an external banking client uses, so Kafka traffic and
API traffic are indistinguishable to the pipeline. Reliability:
at-least-once delivery, idempotent downstream (§6).

## 2. Connectivity feasibility — CORRECTED finding

**An earlier assessment treated a successful outbound TCP connection
(for example via portquiz.net) to port 9092 as evidence of usable
Kafka connectivity. That conclusion is RETRACTED as unsound.** A TCP
connect on port 9092 establishes only that outbound TCP to that port
is not blocked — it says nothing about Kafka protocol reachability:
no broker may be listening on that endpoint at all, and a real broker
requires protocol, TLS, and authentication exchanges that a raw TCP
connect never exercises.

**Kafka connectivity is therefore NOT VERIFIED.** It must not be
recorded as verified until a test against a REAL broker completes ALL
of the following, in order:

1. **Kafka protocol handshake** — a Kafka client (e.g. confluent-kafka)
   completes ApiVersions/Metadata round-trips with the broker, not
   merely a socket connect.
2. **TLS verification** (if the broker uses TLS) — certificate chain
   validates against the configured CA; hostname matches; no
   downgrade.
3. **SASL authentication** (if configured) — an authentication exchange
   completes and is accepted (e.g. SCRAM/PLAIN/OAUTH).
4. **Topic metadata retrieval** — the client lists/receives metadata for
   the six fraud.* topics (or is authorized to create them).
5. **Test message production** — a test event is produced and acked
   (durable per the configured acks).
6. **Test message consumption** — the same event is consumed back with
   the consumer group and offsets commit.

Until all six steps pass and their outputs are recorded, any egress
observation remains exactly that: an egress observation.

**Environment constraints (verified, workspace Free Edition):** no
Kafka broker can be provisioned in the Free Edition workspace; the
serverless egress allowlist governs external reachability (external
PG/Redis from in-Databricks apps are blocked — a broker would face
the same regime). The client stack (`confluent-kafka`) is a LAZY
import in `transport.py`: absent/instantiable-unavailable transports
degrade to an error, never a platform crash. All tests use the
in-process `InMemoryTransport` — the suite never needs a broker.

**Operator verification procedure** (run where a broker is reachable;
record outputs next to each step before treating connectivity as
verified): populate `FRAUD_KAFKA_BOOTSTRAP_SERVERS` (+ TLS/SASL
settings), enable `FRAUD_KAFKA_ENABLED`, run the producer/consumer
smoke path end-to-end, and confirm a `kafka_events` audit row with
outcome `ingested` (§7) — that row is the durable proof that steps
1–6 all completed, because it is written only after a consumed,
validated, ingested event.

## 3. Event envelope contract (v1)

Every message on every fraud.* topic shares one envelope
(`kafka/events.py`):

| Field | Type | Rule |
| --- | --- | --- |
| event_id | UUIDv4 string | dedup identity; consumer dedupes on it; UNIQUE in kafka_events |
| event_type | enum | must equal the topic name (one of the six) |
| schema_version | int | currently 1; consumers REJECT unknown versions (explicit evolution, never guessed) |
| occurred_at | ISO-8601 UTC | producer timestamp |
| producer | string ≤32 | producing component id |
| data | object | typed payload, `extra="forbid"` — unknown fields are rejected, not ignored |

Wire format: canonical JSON bytes, stable key order, no whitespace
(`encode_event`). `build_event` validates the payload at build time so
a producer can never emit an event the consumer would reject;
`validate_event` re-validates on consume (defense in depth) and
returns bounded, log-safe rejection reasons (≤64 chars — malformed
input can never flood logs or the DLQ). Payloads carry transaction
data ONLY — never credentials, tokens, secrets, or ground-truth
fraud labels (data class: internal-transactional).

## 4. Six topic contracts (kafka/topics.py)

| Topic | Key | Partitions | Retention | Producer | Consumer group | Retry budget |
| --- | --- | --- | --- | --- | --- | --- |
| fraud.transactions.raw | transaction_id | 6 | 7 d | paysim-producer | fraud-transaction-consumer | 3 |
| fraud.transactions.validated | transaction_id | 6 | 3 d | fraud-kafka-consumer | platform-analytics | 3 |
| fraud.predictions.completed | transaction_id | 6 | 7 d | platform-event-bridge | platform-analytics | 3 |
| fraud.investigations.triggered | transaction_id | 6 | 14 d | platform-event-bridge | platform-analytics | 3 |
| fraud.decisions.completed | transaction_id | 6 | 14 d | platform-event-bridge | platform-analytics | 3 |
| fraud.transactions.dlq | transaction_id | 3 | 30 d | fraud-kafka-consumer | — (operator recovery queue) | 0 |

Payload fields per topic (all `extra="forbid"`):

* **raw:** transaction_id + the exact existing POST /v1/transactions
  body (step, type, amount, four balances, optional names) +
  source_dataset (paysim-historical | paysim-synthetic) + optional
  source_run_id. Only `REQUEST_FIELDS` are forwarded to the API —
  metadata never leaks into the transaction contract.
* **validated:** transaction_id, outcome (ingested | duplicate),
  status_code (2xx only).
* **predictions.completed:** transaction_id, provider, label,
  probability, model_name, model_version, latency_ms — one Model
  Serving response as the existing model_predictions audit records it.
* **investigations.triggered:** transaction_id, thread_id, status,
  requires_human_review — one LangGraph investigation entering HITL.
* **decisions.completed:** transaction_id, decision (APPROVE |
  DECLINE | ESCALATE), reviewer — one human HITL decision.
* **dlq:** original_topic, original_event_id, reason (bounded),
  attempts — lineage for replay; NEVER the raw offending payload.

## 5. Partitioning and ordering

`transaction_id` is the Kafka message KEY on all lifecycle topics, so
all events for one transaction land on one partition: per-transaction
ordering preserved, parallel processing across transactions. The DLQ
uses 3 partitions (recovery traffic, no ordering coupling). Partition
counts (6/3) are declared in the catalogue; changing them is an
operator decision documented as topology evolution (more partitions
never breaks key ordering; fewer do).

## 6. Retries, DLQ, poison pills, idempotency

Consumer policy (kafka/consumer.py):

* **Commit discipline:** offsets commit only AFTER the event is
  ingested (2xx) or dead-lettered. A crash in between → redelivery,
  which the transaction_id unique constraint turns into a 200
  duplicate. Nothing is silently lost.
* **Invalid events** (bad JSON, unknown schema version/type, failed
  payload validation) → immediate DLQ with a bounded reason; a poison
  pill NEVER blocks the partition.
* **Non-retryable failures** (4xx from the API) → immediate DLQ.
* **Transient failures** (network, 5xx, transport) → exponential
  backoff (base 0.2 s, default budget 3 attempts), then DLQ.
* **Durable-audit failures:** if the kafka_events write cannot
  complete, the offset stays UNCOMMITTED → redelivery; after 5
  consecutive audit failures the consumer stops (never a hot loop,
  never silent).

Idempotency, two layers:

* **event_id (delivery dedup):** UUID per published event; the
  consumer skips+commits already-audited event_ids, and the
  kafka_events UNIQUE constraint (ON CONFLICT DO NOTHING) makes
  re-auditing a redelivered event a no-op.
* **transaction_id (business idempotency):** the EXISTING database
  unique constraint — a redelivered transaction returns
  200-duplicate from the API; the existing pipeline never
  double-records a transaction, prediction, or decision.

Bridge watermarks: the platform-event-bridge derives deterministic
uuid5 event ids from table row coordinates and persists a cursor, so a
restarted bridge can never double-publish a row.

## 7. PostgreSQL audit integration (kafka/audit.py, additive table)

`kafka_events` — one row per CONSUMED fraud.transactions.raw event:

| Column | Meaning |
| --- | --- |
| event_id (UNIQUE) | envelope event_id — redelivery is idempotent |
| topic, topic_partition, kafka_offset | broker coordinates for replay |
| transaction_id, source_dataset | natural-id joins without a JOIN |
| outcome | ingested \| duplicate \| dlq (bounded domain) |
| dlq_reason | bounded (≤64) log-safe reason |
| attempts | delivery attempts |
| produced_at, created_at | lineage timestamps |

Kept strictly SEPARATE from the serving audit (model_predictions):
kafka_events records what the CONSUMER did with each event, not a
second transaction/prediction system — the authoritative records stay
in the existing tables written by the existing pipeline. The table
is created additively (Alembic migration) and read by the
`fraud_kafka_*` /metrics gauges. DLQ replay (`kafka/replay.py`,
dry-run default) uses the audit rows + broker coordinates to plan
reprocessing; every replay attempt is itself audited.

## 8. Runtime and configuration

All settings env-injectable; defaults keep Kafka OFF:

| Setting | Default | Effect |
| --- | --- | --- |
| FRAUD_KAFKA_ENABLED | false | entire layer inactive; platform unchanged |
| FRAUD_KAFKA_BOOTSTRAP_SERVERS | (empty) | required when enabled — REAL broker coordinates; never populated with an unverified endpoint |
| FRAUD_KAFKA_GROUP_ID | fraud-transaction-consumer | owning consumer group |
| FRAUD_KAFKA_MAX_RETRIES | 3 | delivery retry budget before DLQ |
| FRAUD_KAFKA_BACKOFF_BASE_SECONDS | 0.2 | exponential backoff base |
| FRAUD_KAFKA_POLL_TIMEOUT_SECONDS | 1.0 | poll cadence |
| FRAUD_KAFKA_BATCH_SIZE | 100 | max records per poll |

The producer persists its PaySim cursor (resume from last position
across restarts); the runtime wires producer/consumer/bridge only
when enabled (lazy client construction, graceful shutdown).

## 9. Test status (honest)

* **Green (this repo, no broker needed):** envelope build/validate,
  canonical encoding, malformed-input rejections, topic catalogue
  contracts, consumer logic (duplicates, invalid, retries, DLQ,
  audit-failure stop), audit idempotency, bridge watermarks/uuid5,
  replay dry-run, metrics families, runtime disabled-default — via
  the in-process InMemoryTransport and injected fakes.
* **Pending env fixes (in-flight, not broker-dependent):** three
  integration-test environment issues (httpx 0.28.1 sync-transport
  fixture, bridge seed NOT NULL columns, one logging-level test) —
  tracked in the master tracker; fixes are code-side only.
  **RESOLVED 2026-12-08:** all fixed and the full suite re-validated
  green — 330 passed, 2 skipped (both by design: the live-broker
  smoke test skips because no broker is provisioned; the RAG live
  smoke skips without workspace auth), 0 failed; ruff clean. Two
  robustness fixes landed with the validation: the sink test fixture
  now drives the real app through a lifespan-aware sync transport
  (httpx ≥0.28 removed sync ASGITransport), and the consumer's
  shutdown flush catches ANY exception (bounded reason), not just
  TransportError; run() now returns per-run stats. None of these
  change the platform with Kafka disabled.
* **NOT VERIFIED — requires a real external broker (§2):** steps 1–6
  of the connectivity verification, end-to-end produce/consume, TLS,
  SASL, and topic auto-creation behavior. No claim is made until the
  operator records their outputs.

## 10. Change log for this document

* 2026-12-08 — full Phase 2 write: architecture, envelope + six topic
  contracts, partitioning, retention, retries, DLQ, idempotency, PG
  audit integration, runtime config, honest test status. Retraction
  recorded: TCP-egress-on-9092 ≠ Kafka connectivity; connectivity NOT
  VERIFIED until the six-step broker test completes.
* 2026-12-08 — validation round: the 12 in-flight test failures were
  resolved (transport fixture + per-test DB scoping + two consumer
  fixes); suite green at 330 passed / 2 broker- or auth-gated skips /
  0 failed. Kafka connectivity remains NOT VERIFIED (§2 unchanged).