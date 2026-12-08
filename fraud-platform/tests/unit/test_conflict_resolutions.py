"""Conflict-resolution regression tests (C3-C6, Dec 2026 integration).

Pins the December 2026 conflict resolutions so they cannot silently
regress:

* C3 - the Dockerfile is deploy/Dockerfile and every build reference
  (compose, both CI workflows) points at the renamed path.
* C4 - both previously REQUIRES_REVIEW documents are imported and
  contain no secret-like material.
* C5 - deploy assets (Databricks orchestration fragment, Grafana alert
  rules and dashboard, Prometheus alert rules, the four Lakeview
  definitions) parse and carry the expected structure. Lakeview
  datasets still bind the DEV catalog - the operator-approved
  rebinding to the production catalog is deliberately deferred.
* C6 - the Alembic script directory forms ONE connected production
  chain with a single head (0001 -> 0002 -> 0004_prod -> 0005_kafka_events);
  the deploy/db
  handover copy is byte-identical to the installed variant; no
  dev-chain revision (0003 / dev 0004) exists.

These tests never execute a migration and never contact a cluster.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

FP_ROOT = Path(__file__).resolve().parents[2]


def _repo_root() -> Path | None:
    for p in FP_ROOT.parents:
        if (p / ".git").exists() and (p / "fraud-platform").is_dir():
            return p
    return None

SECRET_PATTERNS = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"BEGIN [A-Z ]*PRIVATE KEY"),
    re.compile(r"dapi[0-9a-f]{20,}"),
    re.compile(r"sk-[A-Za-z0-9]{20,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{20,}"),
]


def test_c3_dockerfile_renamed_and_referenced() -> None:
    deploy = FP_ROOT / "deploy"
    assert (deploy / "Dockerfile").exists(), "deploy/Dockerfile missing"
    assert not (deploy / "Dockerfile.py").exists(), "stale Dockerfile.py still present"

    compose = (deploy / "docker-compose.yml").read_text()
    assert "dockerfile: deploy/Dockerfile" in compose
    assert "Dockerfile.py" not in compose

    inner_ci = (FP_ROOT / ".github/workflows/ci.yml").read_text()
    assert "file: deploy/Dockerfile" in inner_ci, "inner ci.yml lost the Dockerfile reference"
    assert "deploy/Dockerfile.py" not in inner_ci, "inner ci.yml still references the old path"

    # the root workflow only exists in a full checkout; verified here and in
    # the repo-scope run (skipped silently in an isolated test copy)
    root = _repo_root()
    if root is not None:
        ci = (root / ".github/workflows/fraud-platform-ci.yml").read_text()
        assert "file: ./fraud-platform/deploy/Dockerfile" in ci, "root CI lost the Dockerfile reference"
        assert "deploy/Dockerfile.py" not in ci, "root CI still references the old path"


def test_c4_review_docs_imported_and_clean() -> None:
    for rel in ["docs/DASHBOARD-REDESIGN-AUDIT.md",
                "docs/DATABRICKS-LIVE-INTEGRATIONS.md"]:
        text = (FP_ROOT / rel).read_text()
        assert len(text) > 1000, f"{rel} unexpectedly short"
        for pat in SECRET_PATTERNS:
            assert not pat.search(text), f"secret-like value in {rel}"


def test_c5_orchestration_fragment_parses() -> None:
    frag = FP_ROOT / "deploy/databricks/orchestration/databricks.yml"
    docs = list(yaml.safe_load_all(frag.read_text()))
    assert docs and isinstance(docs[0], dict), "orchestration fragment empty"
    assert "resources" in docs[0], "orchestration fragment missing resources key"


def test_c5_alerting_assets_parse() -> None:
    prom = yaml.safe_load((FP_ROOT / "deploy/prometheus/alerts.yml").read_text())
    assert "groups" in prom and prom["groups"], "Prometheus alerts.yml has no groups"
    grafana_alerts = yaml.safe_load(
        (FP_ROOT / "deploy/grafana/provisioning/alerting/fraud-platform-alerts.yaml").read_text()
    )
    assert "groups" in grafana_alerts and grafana_alerts["groups"], (
        "Grafana alert rules have no groups"
    )
    dashboard = json.loads(
        (FP_ROOT / "deploy/grafana/provisioning/dashboards/fraud-platform-dashboard.json").read_text()
    )
    assert dashboard.get("panels"), "Grafana dashboard has no panels"


def test_c5_lakeview_definitions_bound_to_dev_catalog() -> None:
    """Document the DELIBERATE deferred state: all four definitions still
    reference the development catalog (workspace.fraud_platform_dev.*)
    until the operator-approved rebinding to the fraud_detection catalog.
    Never overwrite the existing production dashboard identities."""
    defs = sorted((FP_ROOT / "deploy/dashboards/lakeview").glob("*.lvdash.json"))
    assert len(defs) == 4, f"expected 4 Lakeview definitions, found {len(defs)}"
    for p in defs:
        data = json.loads(p.read_text())
        assert data.get("pages"), f"{p.name} has no pages"
        assert "fraud_platform_dev" in p.read_text(), (
            f"{p.name} no longer references the dev catalog - if the "
            "rebinding to fraud_detection happened, update this test"
        )


def _parse_revisions() -> dict[str, str | None]:
    revs: dict[str, str | None] = {}
    for p in sorted((FP_ROOT / "migrations/versions").glob("*.py")):
        text = p.read_text()
        rev = re.search(r'^revision = "([^"]+)"', text, re.MULTILINE)
        down = re.search(r'^down_revision = (?:None|"([^"]+)")', text, re.MULTILINE)
        assert rev, f"no revision id in {p.name}"
        revs[rev.group(1)] = down.group(1) if (down and down.group(1)) else None
    return revs


def test_c6_single_head_production_chain() -> None:
    revs = _parse_revisions()
    assert set(revs) == {"0001", "0002", "0004_prod", "0005_kafka_events"}, (
        f"unexpected revisions: {set(revs)}"
    )
    assert revs["0001"] is None
    assert revs["0002"] == "0001"
    assert revs["0004_prod"] == "0002"
    assert revs["0005_kafka_events"] == "0004_prod"
    referenced = {v for v in revs.values() if v}
    assert set(revs) - referenced == {"0005_kafka_events"}, "chain must have exactly one head"
    # the kafka migration must create the audit table the consumer
    # integration tests rely on
    kafka = (FP_ROOT / "migrations/versions/0005_kafka_events.py").read_text()
    assert 'op.create_table(\n        "kafka_events"' in kafka
    # the deploy/db handover copy must stay byte-identical to the installed one
    installed = (FP_ROOT / "migrations/versions/0004_serving_audit_lifecycle_prod.py").read_bytes()
    handover = (FP_ROOT / "deploy/db/0004_serving_audit_lifecycle_prod.py").read_bytes()
    assert installed == handover, "deploy/db handover copy drifted from versions/ copy"
