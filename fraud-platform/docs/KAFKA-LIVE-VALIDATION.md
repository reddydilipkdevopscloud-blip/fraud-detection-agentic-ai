# Kafka Real-Broker Validation — status and runbook (2026-12-10)

## Status: path implemented and unit-validated; live tests PREPARED, NOT EXECUTED here

Honest classification — nothing below claims broker connectivity that was
not demonstrated.

| Capability | Where validated | Evidence |
| --- | --- | --- |
| In-memory deterministic broker (all platform behavior) | unit + integration suites | 344 passed / 6 skipped |
| confluent-kafka client construction, SASL/TLS key acceptance, manual-commit contract, never-silently-drop flush | unit tests (no broker needed) | TestConfluentClientConstruction, 6 tests, green |
| Producer→consumer roundtrip on a real broker | live suite (self-skips) | prepared, not executed |
| Partition-key ordering | live suite | prepared, not executed |
| Offset commit / at-least-once redelivery semantics | live suite | prepared, not executed |
| Consumer retry + DLQ + validated publish over a real broker | live suite | prepared, not executed |
| DLQ replay with fresh identity | live suite | prepared, not executed |

Production client: **confluent-kafka** (librdkafka) — already the transport
implementation (lazy import, injectable TLS/SASL config, manual commits);
declared since 2026-12-10 as the optional `kafka` extra.

## Runbook — local Docker broker (no paid infrastructure)

    # from the repository root
    docker compose -f deploy/docker-compose.yml \
                   -f deploy/docker-compose.kafka.yml up -d kafka

    # wait for healthy, then run the live suite from the host
    pip install -e ".[kafka]"
    FRAUD_KAFKA_TEST_BOOTSTRAP=localhost:29092 \
      python -m pytest tests/integration/test_kafka_live.py -v

The broker is apache/kafka:3.9.0, KRaft single node, plaintext listeners:
`kafka:9092` inside the compose network, `localhost:29092` from the host.
Topics are created with 2 partitions by the suite itself.

## Production deployment options (all gated on approval)

| Option | Status |
| --- | --- |
| Existing approved Kafka service | none known to exist — requires owner to provide one |
| AWS MSK | BLOCKED: MSK discovery denied by Organizations SCP `p-367dpt1b` (ap-southeast-2, account 523109313332). Do not bypass; requires SCP exception + cost approval |
| Self-managed Kafka on EKS `fraud-platform-sydney` | NOT recommended now: single t3.small worker (2 vCPU) is insufficient for a broker + the platform; requires capacity/cost review and approval |
| Self-managed Kafka on new infrastructure | requires explicit approval (billable provisioning) |
| Local Docker broker | supported today for development validation (above) |

No broker is deployed on the existing EKS worker. No false claims of
production broker connectivity: the live tests above are the executable
proof and will remain self-skipped until run against a real broker.
