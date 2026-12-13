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

import json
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
PG_EXPORTER_QUERIES = ROOT / "deploy" / "docker" / "postgres-exporter-queries.yml"
HA_DASHBOARD_JSON = (
    ROOT / "deploy" / "grafana" / "provisioning" / "dashboards" / "ha-infrastructure-dashboard.json"
)
EXISTING_DASHBOARD_JSON = (
    ROOT / "deploy" / "grafana" / "provisioning" / "dashboards" / "fraud-platform-dashboard.json"
)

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
        "ha-pg-primary-exporter",
        "ha-pg-replica-exporter",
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


def test_pg_exporter_services_least_privilege_and_pinned() -> None:
    """postgres_exporter services: pinned image, custom queries, env-var
    credentials (no literal secrets), container-internal 5432 only."""
    data = _load(COMPOSE_HA)
    expected = {
        "ha-pg-primary-exporter": ("pg-ha-primary", "9132:9187"),
        "ha-pg-replica-exporter": ("pg-ha-replica", "9133:9187"),
    }
    for svc, (db_host, port_binding) in expected.items():
        spec = data["services"][svc]
        assert spec["image"] == "prometheuscommunity/postgres_exporter:v0.15.0"
        assert spec["command"] == ["--config.file=/queries/queries.yml"]
        env = spec["environment"]
        assert db_host in env["DATA_SOURCE_URI"]
        assert "sslmode=disable" in env["DATA_SOURCE_URI"]
        # credentials via env interpolation — never a literal password value
        assert env["DATA_SOURCE_USER"] == "${HA_PG_MONITOR_USER:-ha_monitor}"
        assert env["DATA_SOURCE_PASS"].startswith("${HA_PG_MONITOR_PASSWORD")
        assert "./postgres-exporter-queries.yml:/queries/queries.yml:ro" in spec["volumes"]
        assert spec["ports"] == [port_binding]
        assert db_host in spec["depends_on"]


def test_pg_exporter_queries_define_the_alert_metrics() -> None:
    """The custom queries file must define exactly the metric names the
    alert rules and dashboard consume (no assumed built-in collector names)."""
    data = _load(PG_EXPORTER_QUERIES)
    assert set(data) == {"ha_pg_replication", "ha_pg_recovery"}
    repl = data["ha_pg_replication"]
    assert "pg_stat_replication" in repl["query"]
    assert "pg_wal_lsn_diff(sent_lsn, replay_lsn)" in repl["query"]
    metrics = {name: cfg["usage"] for item in repl["metrics"] for name, cfg in item.items()}
    assert metrics["byte_lag"] == "GAUGE"
    assert metrics["application_name"] == "LABEL"
    rec = data["ha_pg_recovery"]
    assert "pg_is_in_recovery()" in rec["query"]
    rec_metrics = {name: cfg["usage"] for item in rec["metrics"] for name, cfg in item.items()}
    assert rec_metrics == {"in_recovery": "GAUGE", "wal_receiver_active": "GAUGE"}


def test_bootstrap_creates_least_privilege_monitor_role() -> None:
    text = SCRIPTS["bootstrap-replica"].read_text()
    assert "ha_monitor" in text
    assert "GRANT pg_monitor" in text
    # the monitoring role section must NOT grant replication or superuser
    section = text.split("--- 2b)")[1].split("--- 3)")[0]
    assert "REPLICATION" not in section
    assert "SUPERUSER" not in section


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
    """29092 belongs to the existing single-broker compose — HA uses 29094-29096
    plus the U7.2 kafka-ha-exporter sidecar on 9308 (not in the single-broker
    compose, so no clash)."""
    data = _load(COMPOSE_KAFKA_HA)
    host_ports = set()
    for service, spec in data["services"].items():
        for binding in spec.get("ports", []):
            host_port = str(binding).split(":")[0]
            assert host_port != "29092", f"{service} would clash with the single-broker compose"
            host_ports.add(host_port)
    assert host_ports == {"29094", "29095", "29096", "9308"}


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
    targets = {
        job["job_name"]: {
            t for cfg in job.get("static_configs", []) for t in cfg.get("targets", [])
        }
        for job in data["scrape_configs"]
    }
    assert targets["ha-redis-exporters"] == {
        "host.docker.internal:9130",
        "host.docker.internal:9131",
    }
    assert targets["ha-postgres-exporters"] == {
        "host.docker.internal:9132",
        "host.docker.internal:9133",
    }


def test_pg_alert_rules_use_emitted_metrics() -> None:
    """PgHa alert expressions must reference metrics the exporter actually
    emits (custom-query names + the built-in up series), not assumed ones."""
    data = _load(ALERTS_YML)
    rules = {r["alert"]: r for g in data["groups"] for r in g["rules"]}
    assert rules["PgHaReplicationDown"]["expr"] == 'up{job="ha-postgres-exporters"} == 0'
    assert rules["PgHaReplicationLagHigh"]["expr"] == "ha_pg_replication_byte_lag > 10485760"
    # the old assumed metric name must be gone
    for rule in rules.values():
        assert "pg_replication_lag{" not in str(rule)


# --- HA Grafana dashboard (draft) ----------------------------------------


ALLOWED_DASHBOARD_METRICS = {
    "up",
    "redis_up",
    "redis_master_link_up",
    "ha_pg_in_recovery",
    "ha_pg_replication_byte_lag",
    "ALERTS",
    "fraud_kafka_last_consumed_unixtime",
    "time",
}


def test_redis_drill_defines_dc_helper() -> None:
    """Regression (audit 2026-12-11): redis-ha-drill.sh calls `dc stop` /
    `dc start` in the --failover phase — the helper MUST be defined, or
    Phase B dies with 'dc: command not found'."""
    text = SCRIPTS["redis-ha-drill"].read_text()
    assert "dc() { docker compose -f" in text
    assert text.count("dc() {") == 1


def test_kafka_ha_shares_one_fixed_cluster_id() -> None:
    """Regression (audit 2026-12-11): without a shared KAFKA_CLUSTER_ID the
    apache/kafka image formats each broker's storage with a DIFFERENT
    random cluster id — the 3-node KRaft quorum can never form."""
    import re

    data = _load(COMPOSE_KAFKA_HA)
    anchor_env = data["x-kafka-ha-common"]["environment"]
    cluster_id = anchor_env["KAFKA_CLUSTER_ID"]
    # 22-char base64url UUID (same shape as Kafka's canonical example)
    assert re.fullmatch(r"[A-Za-z0-9_-]{22}", cluster_id), cluster_id
    for svc in ("kafka-ha-broker-1", "kafka-ha-broker-2", "kafka-ha-broker-3"):
        env = data["services"][svc]["environment"]
        assert env["KAFKA_CLUSTER_ID"] == cluster_id, f"{svc} diverges from the shared cluster id"


def test_ha_alert_descriptions_are_topology_honest() -> None:
    """Regression (audit 2026-12-11): a configured-but-unreachable static
    scrape target yields up==0 (not an absent series), so the exporter-down
    HA alerts DO fire while the platform Prometheus runs without the HA
    environment co-located. Descriptions must say so — the old 'stays
    inactive / no up series' claim was wrong."""
    data = _load(ALERTS_YML)
    rules = {r["alert"]: r for g in data["groups"] for r in g["rules"]}
    for alert in ("PgHaReplicationDown", "RedisHaExporterDown"):
        description = rules[alert]["annotations"]["description"]
        assert "co-located" in description, (
            f"{alert} description must explain the split-topology firing"
        )
        assert "stays inactive" not in description


def test_ha_grafana_dashboard_valid_and_separate() -> None:
    dashboard = json.loads(HA_DASHBOARD_JSON.read_text())
    assert dashboard["uid"] == "fraud-platform-ha"
    assert dashboard["schemaVersion"] == 39
    assert dashboard["title"] != "Fraud Platform — Operations"  # separate dashboard
    # the existing dashboard must still exist, untouched, with its own uid
    existing = json.loads(EXISTING_DASHBOARD_JSON.read_text())
    assert existing["uid"] == "fraud-platform-ops"
    assert existing["uid"] != dashboard["uid"]

    titles = [p["title"] for p in dashboard["panels"]]
    for expected in (
        "primary exporter up",
        "replica exporter up",
        "replica in recovery",
        "WAL lag",
        "master link up",
        "HA alert rules firing",
        "Kafka app telemetry staleness",
        "NOT shown (honest N/A)",
    ):
        assert any(expected.lower() in t.lower() for t in titles), f"missing panel: {expected}"

    used_metrics = set()
    for panel in dashboard["panels"]:
        if panel["type"] == "text":
            continue
        # datasource convention must match the existing dashboard (prometheus)
        assert panel["datasource"]["type"] == "prometheus"
        for target in panel.get("targets", []):
            assert target["expr"], f"panel {panel['id']} has an empty expr"
            # strip label matchers so job/instance VALUES are not mistaken
            # for metric names, then collect the remaining identifiers
            expr = re.sub(r"\{[^}]*\}", "", target["expr"])
            for token in re.findall(r"[a-zA-Z_][a-zA-Z0-9_]*", expr):
                if token in {"or", "vector", "count", "by", "ha"}:
                    continue
                used_metrics.add(token)
    unsupported = used_metrics - ALLOWED_DASHBOARD_METRICS
    assert not unsupported, f"dashboard references unverified metrics: {unsupported}"
