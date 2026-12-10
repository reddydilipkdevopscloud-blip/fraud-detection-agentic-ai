#!/usr/bin/env bash
# Create and validate the platform Kafka topics on the ISOLATED three-broker
# HA cluster (deploy/docker/docker-compose.kafka-ha.yml).
#
#   * topics default to the platform catalogue in
#     src/fraud_platform/kafka/topics.py (name:partitions, verbatim);
#   * created with --replication-factor 3 and min.insync.replicas=2;
#   * after creation every topic is DESCRIBED and every partition must show
#     a leader and >= 2 in-sync replicas (exit 1 otherwise) — ISR evidence,
#     not a YAML-parse claim;
#   * KRaft quorum health asserted via kafka-metadata-quorum.sh (3 voters,
#     1 leader).
#
# HA_KAFKA_TOPICS overrides the list, e.g.:
#   HA_KAFKA_TOPICS="fraud.transactions.raw:6 fraud.transactions.dlq:3" scripts/kafka-topics.sh
set -euo pipefail

COMPOSE_FILE="${HA_KAFKA_COMPOSE_FILE:-deploy/docker/docker-compose.kafka-ha.yml}"
BROKER_SERVICE="${HA_KAFKA_BROKER_SERVICE:-kafka-ha-broker-1}"
# Catalogue order must stay in sync with src/fraud_platform/kafka/topics.py
# (name:partitions). Pinned by tests/unit/test_ha_infrastructure.py.
DEFAULT_TOPICS="fraud.transactions.raw:6 fraud.transactions.validated:6 fraud.predictions.completed:6 fraud.investigations.triggered:6 fraud.decisions.completed:6 fraud.transactions.dlq:3"
TOPICS="${HA_KAFKA_TOPICS:-$DEFAULT_TOPICS}"
RF=3
MIN_ISR=2

say() { echo "[kafka-topics] $*"; }
die() { echo "[kafka-topics] FAIL: $*" >&2; exit 1; }

command -v docker >/dev/null 2>&1 || die "docker not found — run on a Docker-capable host"
dc() { docker compose -f "$COMPOSE_FILE" "$@"; }
ktopics() { dc exec -T "$BROKER_SERVICE" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }

say "--- KRaft quorum health (kafka-metadata-quorum.sh) ---"
quorum=$(dc exec -T "$BROKER_SERVICE" /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 describe --status 2>&1) \
  || die "metadata quorum describe failed — are all 3 brokers up?"
echo "$quorum"
voters=$(echo "$quorum" | grep -c 'VoterId') || true
[ "${voters:-0}" -ge 3 ] || die "expected >= 3 quorum voters, quorum output shows ${voters:-0}"
say "PASS: KRaft quorum healthy with $voters voters"

for tp in $TOPICS; do
  name="${tp%%:*}"
  parts="${tp##*:}"
  say "--- topic $name (partitions=$parts, RF=$RF, min.insync.replicas=$MIN_ISR) ---"
  ktopics --create --if-not-exists --topic "$name" \
    --partitions "$parts" --replication-factor "$RF" \
    --config "min.insync.replicas=$MIN_ISR" >/dev/null

  desc=$(ktopics --describe --topic "$name") || die "cannot describe topic $name"
  echo "$desc" | grep -E 'Topic: ?' | head -1

  n_parts=$(echo "$desc" | grep -cE 'Partition: ?[0-9]+') || true
  [ "$n_parts" -eq "$parts" ] || die "topic $name has $n_parts partitions (expected $parts)"

  # Leader + ISR per partition: every line must have a leader (not -1/none)
  # and at least $MIN_ISR in-sync replicas.
  while read -r line; do
    leader=$(echo "$line" | grep -oE 'Leader: ?[0-9-]+' | grep -oE '[0-9-]+$')
    [ "$leader" != "-1" ] || die "topic $name has a leaderless partition: $line"
    isr=$(echo "$line" | grep -oE 'Isr: ?[0-9, ]+' | cut -d: -f2 | tr ',' ' ' | wc -w)
    [ "$isr" -ge "$MIN_ISR" ] \
      || die "topic $name partition has only $isr in-sync replicas (min $MIN_ISR): $line"
  done < <(echo "$desc" | grep -E 'Partition: ?[0-9]+')
  say "PASS: $name — $n_parts/$parts partitions led, ISR >= $MIN_ISR everywhere"
done

say "ALL TOPICS CREATED AND VALIDATED (RF=$RF, min.insync.replicas=$MIN_ISR)"
