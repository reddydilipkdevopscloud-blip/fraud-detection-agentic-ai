"""Structural + safety validation of the HPA infrastructure artifacts.

These tests do NOT need Docker, kubectl, Redis or PostgreSQL: they validate
what CAN be validated statically — compose structure (isolation, ports, HA
settings), script bash syntax, safety guards, docs presence, additive
monitoring config, and parity of the kafka-topics script with the platform
topic catalogue. Runtime drills are honestly out of scope here (see
docs/infrastructure/infrastructure-readiness.md for the WAITING FOR RUNTIME
runbooks).
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from fraud_platform.kafka.topics import TOPIC_DEFINITIONS

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_HA = ROOT / "deploy" / "docker" / "docker-compose.ha.yml"
COMPOSE_KAFKA_HA = ROOT / "deploy" / "docker" / "docker-compose.kafka-ha.yml"
SCRIPTS = {
    "bootstrap-replica": ROOT / "scripts" / "bootstrap-replica.sh",
    "replication-status": ROOT / "scripts" / "replication-status.sh",
    "redis-ha-drill": ROOT / "scripts" / "redis-ha-drill.sh",
    "kafka-topics": ROOT / "scripts" / "kafka-topics.sh",
    "backup-all": ROOT / "scripts" / "backup" / "backup-all.sh",
    "validate-restore": ROOT / "scripts" / "restore" / "validate-restore.sh",
}
INFRA_DOCS = ROOT / "docs" / "infrastructure"
DOC_NAMES = (
    "infrastructure-audit.md",
    "postgres-ha.md",
    "redis-ha.md",
    "kafka-ha.md",
    "backup-and-restore.md",
    "disaster-recovery.md",
    "monitoring-and-alerting.md",
    "kubernetes-storage.md",
    "capacity-and-cost-analysis.md",
    "infrastructure-readiness.md",
)
PROMETHEUS_YML = ROOT / "deploy" / "prometheus" / "prometheus.yml"
ALERTS_YML = ROOT / "deploy" / "prometheus" / "alerts.yml"

# Alert names present in alerts.yml BEFORE the HPA pass — the additive
# contract requires every one of them to remain, unchanged.
PRE_HPA_ALERTS = {
    "FraudApiDown",
    "FraudApiTargetAbsent",
    "FraudApiLatencyP95High",
    "FraudApiErrorRateHigh",
    "RedisExporterDown",
    "ScrapeTargetDown",
    "CeleryBrokerDown",
    "CeleryQueueBuildup",
    "KafkaDlqSpike",
    "KafkaTelemetryStale",
}
HA_ALERTS = {
    "PgHaReplicationDown",
    "PgHaReplicationLagHigh",
    "RedisHaExporterDown",
    "RedisHaReplicaLinkDown",
}


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text())


# --- docker-compose.ha.yml ------------------------------------------------


def test_ha_compose_is_an_isolated_project() -> None:
    data = _load(COMPOSE_HA)
    assert data["name"] == "fraud-platform-ha"
    assert set(data["services"]) == {
        "pg-ha-primary",
        "pg-ha-replica",
        "redis-ha-primary",
        "redis-ha-replica",
        "redis-ha-sentinel-1",
        "redis-ha-sentinel-2",
        "redis-ha-sentinel-3",
        "ha-redis-primary-exporter",
        "ha-redis-replica-exporter",
    }


def test_ha_compose_never_publishes_5432() -> None:
    """Port 5432 belongs to the application postgres — the HA pair MUST NOT bind it."""
    data = _load(COMPOSE_HA)
    for service, spec in data["services"].items():
        for binding in spec.get("ports", []):
            host_port = str(binding).split(":")[0]
            assert host_port != "5432", f"{service} would publish host port 5432"


def test_ha_compose_primary_wal_settings() -> None:
    data = _load(COMPOSE_HA)
    command = [str(c) for c in data["services"]["pg-ha-primary"]["command"]]
    for required in (
        "wal_level=replica",
        "max_wal_senders=10",
        "wal_keep_size=256MB",
        "hot_standby=on",
        "archive_mode=on",
    ):
        assert required in command, f"pg-ha-primary missing {required}"
    assert any("archive_command" in c for c in command)
    # WAL archive volume shared by primary (writer) and replica (reader)
    primary_volumes = data["services"]["pg-ha-primary"]["volumes"]
    replica_volumes = data["services"]["pg-ha-replica"]["volumes"]
    assert "ha-wal-archive:/wal_archive" in primary_volumes
    assert "ha-wal-archive:/wal_archive" in replica_volumes


def test_ha_compose_sentinel_quorum_and_exporter_parity() -> None:
    data = _load(COMPOSE_HA)
    for i in (1, 2, 3):
        cmd = " ".join(str(c) for c in data["services"][f"redis-ha-sentinel-{i}"]["command"])
        assert "sentinel monitor fraudmaster" in cmd
        assert re.search(r"fraudmaster\s+\S+\s+6379\s+2", cmd), "quorum must be 2"
    # Same exporter image as the (pre-existing) GKE overlay — parity by design.
    for svc in ("ha-redis-primary-exporter", "ha-redis-replica-exporter"):
        assert data["services"][svc]["image"] == "oliver006/redis_exporter:v1.66.0"
    # Replica is a read-only replica of the primary (container-internal port).
    replica_cmd = [str(c) for c in data["services"]["redis-ha-replica"]["command"]]
    assert "redis-ha-primary" in replica_cmd
    assert "--replica-read-only" in replica_cmd


# --- docker-compose.kafka-ha.yml -----------------------------------------


def test_kafka_ha_compose_three_brokers_quorum_rf_isr() -> None:
    data = _load(COMPOSE_KAFKA_HA)
    assert data["name"] == "fraud-platform-kafka-ha"
    brokers = [s for s in data["services"] if s.startswith("kafka-ha-broker-")]
    assert len(brokers) == 3
    shared = data["x-kafka-ha-common"]["environment"]
    voters = shared["KAFKA_CONTROLLER_QUORUM_VOTERS"].replace(" ", "")
    assert len(voters.split(",")) == 3
    assert shared["KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR"] == "3"
    assert shared["KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR"] == "3"
    assert shared["KAFKA_TRANSACTION_STATE_LOG_MIN_ISR"] == "2"
    assert shared["KAFKA_DEFAULT_REPLICATION_FACTOR"] == "3"
    assert shared["KAFKA_MIN_INSYNC_REPLICAS"] == "2"
    assert shared["KAFKA_AUTO_CREATE_TOPICS_ENABLE"] == "false"


def test_kafka_ha_compose_ports_do_not_clash_with_single_broker() -> None:
    """29092 belongs to the existing single-broker compose — HA uses 29094-29096."""
    data = _load(COMPOSE_KAFKA_HA)
    host_ports = set()
    for service, spec in data["services"].items():
        for binding in spec.get("ports", []):
            host_port = str(binding).split(":")[0]
            assert host_port != "29092", f"{service} would clash with the single-broker compose"
            host_ports.add(host_port)
    assert host_ports == {"29094", "29095", "29096"}


# --- scripts: syntax + safety guards --------------------------------------


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash not available")
@pytest.mark.parametrize("name", sorted(SCRIPTS))
def test_scripts_have_shebang_and_pass_bash_n(name: str) -> None:
    path = SCRIPTS[name]
    text = path.read_text()
    assert text.startswith("#!/usr/bin/env bash"), f"{name} missing bash shebang"
    result = subprocess.run(["bash", "-n", str(path)], capture_output=True, text=True)
    assert result.returncode == 0, f"bash -n failed for {name}: {result.stderr}"


@pytest.mark.parametrize("name", sorted(SCRIPTS))
def test_scripts_are_bash_strict_mode(name: str) -> None:
    text = SCRIPTS[name].read_text()
    assert "set -euo pipefail" in text, f"{name} must use strict mode"
    assert "docker compose -f" in text, f"{name} must scope to an explicit compose file"


def test_bootstrap_replica_refuses_existing_data() -> None:
    text = SCRIPTS["bootstrap-replica"].read_text()
    assert "standby.signal" in text
    assert "REFUSING to overwrite existing data" in text
    assert "pg_basebackup" in text and "-R" in text and "-X stream" in text
    # Replication auth: dedicated role + explicit pg_hba line, idempotent append.
    assert "replicator" in text
    assert "host replication" in text
    assert "grep -qF" in text  # append only if absent


def test_replication_status_asserts_readonly_and_streaming() -> None:
    text = SCRIPTS["replication-status"].read_text()
    assert "pg_stat_replication" in text
    assert "pg_is_in_recovery" in text
    assert "transaction_read_only" in text
    assert "--probe" in text


def test_redis_drill_covers_failover_and_rejoin() -> None:
    text = SCRIPTS["redis-ha-drill"].read_text()
    assert "--failover" in text
    assert "REPLICAOF" in text
    assert "master_link_status" in text
    assert "get-master-addr-by-name" in text


def test_kafka_topics_contract() -> None:
    text = SCRIPTS["kafka-topics"].read_text()
    assert '--replication-factor "$RF"' in text
    assert "min.insync.replicas=$MIN_ISR" in text
    assert "kafka-metadata-quorum.sh" in text


def test_kafka_topics_defaults_match_platform_catalogue() -> None:
    """The script's default topic list must mirror fraud_platform.kafka.topics."""
    text = SCRIPTS["kafka-topics"].read_text()
    match = re.search(r'DEFAULT_TOPICS="([^"]+)"', text)
    assert match, "DEFAULT_TOPICS literal not found"
    script_catalogue: dict[str, int] = {}
    for item in match.group(1).split():
        name, _, parts = item.partition(":")
        script_catalogue[name] = int(parts)
    expected = {d.name: d.partitions for d in TOPIC_DEFINITIONS.values()}
    assert script_catalogue == expected


def test_backup_and_restore_safety_guards() -> None:
    backup = SCRIPTS["backup-all"].read_text()
    assert "SHA256SUMS" in backup and "sha256sum -c --quiet" in backup
    assert "[ -s " in backup  # non-empty artifact checks
    restore = SCRIPTS["validate-restore"].read_text()
    assert "fraud_ha_restore_check" in restore
    assert "DROP DATABASE" in restore
    assert restore.count("$DISPOSABLE_PREFIX") >= 1  # explicit prefix guard before drop
    assert "trap cleanup EXIT" in restore
    assert "pg_restore" in restore and "count(*)" in restore


# --- docs ---------------------------------------------------------------


@pytest.mark.parametrize("name", DOC_NAMES)
def test_infrastructure_doc_present_and_nonempty(name: str) -> None:
    path = INFRA_DOCS / name
    assert path.is_file(), f"{path} missing"
    text = path.read_text()
    assert text.startswith("# "), f"{name} must start with a top-level heading"
    assert len(text) > 500, f"{name} is suspiciously short"


# --- monitoring config is additive ---------------------------------------


def test_alerts_are_additive_and_unique() -> None:
    data = _load(ALERTS_YML)
    names = [r["alert"] for g in data["groups"] for r in g["rules"]]
    assert len(names) == len(set(names)), f"duplicate alert names: {names}"
    assert PRE_HPA_ALERTS <= set(names), "an existing alert was removed/renamed"
    assert HA_ALERTS <= set(names), "an HA alert is missing"
    group_names = [g["name"] for g in data["groups"]]
    assert len(group_names) == len(set(group_names))
    assert set(group_names) == {"fraud-platform-sli", "ha-infrastructure"}


def test_prometheus_jobs_additive_and_unique() -> None:
    data = _load(PROMETHEUS_YML)
    jobs = [j["job_name"] for j in data["scrape_configs"]]
    assert len(jobs) == len(set(jobs)), f"duplicate scrape jobs: {jobs}"
    assert {"prometheus", "fraud-api", "redis-exporters"} <= set(jobs)
    ha_job = next(j for j in data["scrape_configs"] if j["job_name"] == "ha-redis-exporters")
    targets = {t for cfg in ha_job["static_configs"] for t in cfg["targets"]}
    assert targets == {"host.docker.internal:9130", "host.docker.internal:9131"}
