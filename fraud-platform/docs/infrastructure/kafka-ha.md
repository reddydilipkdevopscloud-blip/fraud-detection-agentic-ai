# Kafka HA — three-broker KRaft cluster (HPA Phase 5)

**Status:** IMPLEMENTED BUT NOT RUNTIME-TESTED. Structure + env contract +
topic catalogue pinning are unit-tested; broker/quorum/ISR drills need a
Docker host. No production Kafka exists (see blockers).

## Three configurations, deliberately distinguished

| Configuration | File | Purpose |
| --- | --- | --- |
| Single-broker dev | `deploy/docker-compose.kafka.yml` (RF=1, minISR=1, host 29092) | quick local live-test broker; UNTOUCHED |
| **Three-broker dev HA (new)** | `deploy/docker/docker-compose.kafka-ha.yml` | the HPA validation cluster — 3 combined-mode KRaft brokers, quorum `1@kafka-ha-broker-1:29093,2@...,3@...`, `default/offsets/txn RF=3`, `min.insync.replicas=2`, `auto-create topics OFF`, host ports 29094-29096 |
| Production broker | none exists | BLOCKED — AWS MSK discovery denied by Organizations SCP `p-367dpt1b`; EKS `fraud-platform-sydney` has a single t3.small worker (insufficient). Unchanged, documented, do not bypass. |

## HA contract

* **Quorum:** 3 KRaft controllers (one per broker, combined mode) — survives
  one node loss with a majority.
* **Durability:** every platform topic RF=3, `min.insync.replicas=2` —
  `acks=all` produces survive one broker loss; producing with one broker
  down still succeeds (2 ISR).
* **Topics:** auto-create disabled; `scripts/kafka-topics.sh` creates the
  platform catalogue verbatim from `src/fraud_platform/kafka/topics.py`
  (6 topics, 6/6/6/6/6/3 partitions) with RF=3 + minISR=2, then ASSERTS per
  partition: leader present and ISR >= 2, plus quorum health via
  `kafka-metadata-quorum.sh` (>= 3 voters).

## Runbook (Docker host)

    docker compose -f deploy/docker/docker-compose.kafka-ha.yml up -d
    # wait for 3 healthy brokers (docker compose ps), then:
    scripts/kafka-topics.sh
    # optional — app-level live tests against the HA cluster:
    FRAUD_KAFKA_TEST_BOOTSTRAP=localhost:29094 python -m pytest tests/integration/test_kafka_live.py -v
    # optional — one-broker-loss durability spot-check:
    docker compose -f deploy/docker/docker-compose.kafka-ha.yml stop kafka-ha-broker-3
    scripts/kafka-topics.sh   # must still pass: quorum 2/3, ISR >= 2
    docker compose -f deploy/docker/docker-compose.kafka-ha.yml start kafka-ha-broker-3

PASS criteria: quorum describe shows 3 voters + leader; every topic
partition led with ISR >= 2; after stopping one broker, topics still led
with ISR == 2 and the app live-suite passes against `localhost:29094`.

## What is verified where

| Claim | Evidence |
| --- | --- |
| 3 brokers, quorum 3, RF=3, minISR=2, no port clash with 29092, topic catalogue parity | UNIT_TEST (test_ha_infrastructure.py, passing) |
| broker registration, quorum health, topic creation, ISR | WAITING FOR RUNTIME (runbook) |
| production broker | BLOCKED BY EXTERNAL DEPENDENCY (SCP + EKS capacity; owner: AWS account owner) |
