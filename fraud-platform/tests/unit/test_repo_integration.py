"""Repository-integration regression tests (consolidation, 2026-12).

These tests pin the structural contract between the canonical platform
(fraud-platform/) and the retained root agent app, so consolidation work
cannot silently break either component: canonical file presence, Lakeview
definition validity, retained agent files, repository-wide documentation
link integrity, and placeholder-only environment templates.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

FP_ROOT = Path(__file__).resolve().parents[2]


def _find_repo_root(start: Path) -> Path | None:
    for cand in start.parents:
        if (cand / ".git").exists() and (cand / "fraud-platform").is_dir():
            return cand
    return None


REPO_ROOT = _find_repo_root(FP_ROOT)

CANONICAL_FILES = [
    "pyproject.toml",
    "requirements-prod.txt",
    "requirements-dev.txt",
    "alembic.ini",
    ".env.example",
    "deploy/.env.example",
    "deploy/Dockerfile.py",
    "deploy/docker-compose.yml",
    "deploy/prometheus/prometheus.yml",
    "deploy/prometheus/alerts.yml",
    "deploy/grafana/provisioning/dashboards/fraud-platform-dashboard.json",
    "deploy/grafana/provisioning/alerting/fraud-platform-alerts.yaml",
    "deploy/dashboards/lakeview/agentic-ai-investigation.lvdash.json",
    "deploy/dashboards/lakeview/executive-overview.lvdash.json",
    "deploy/dashboards/lakeview/ingestion-command-center.lvdash.json",
    "deploy/dashboards/lakeview/platform-reliability-observability.lvdash.json",
    "deploy/k8s/00-namespace.yaml",
    "deploy/k8s/03-api-deployment.yaml",
]

AGENT_FILES = [
    "api.py",
    "agent_graph.py",
    "hitl.py",
    "mcp_server.py",
    "observability.py",
    "investigation_bridge.py",
    "requirements.txt",
    "requirements-lock.txt",
    "app.yaml",
    "README.md",
    "tests",
    "investigation",
    "static",
]

LINK_RE = re.compile(
    r"\[[^\]]+\]\(([^)#\s]+?\.(?:md|yml|yaml|json|py|sql|html|csv))\)"
)

SECRET_PATTERNS = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"BEGIN [A-Z ]*PRIVATE KEY"),
    re.compile(r"dapi[0-9a-f]{20,}"),
    re.compile(r"sk-[A-Za-z0-9]{20,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{20,}"),
]


def test_canonical_platform_files_present() -> None:
    missing = [f for f in CANONICAL_FILES if not (FP_ROOT / f).exists()]
    assert not missing, f"canonical platform files missing: {missing}"


def test_lakeview_definitions_parse() -> None:
    defs = sorted((FP_ROOT / "deploy/dashboards/lakeview").glob("*.lvdash.json"))
    assert defs, "no Lakeview dashboard definitions found"
    for p in defs:
        data = json.loads(p.read_text())
        assert data.get("pages"), f"{p.name} has no pages"


def test_retained_agent_app_intact() -> None:
    if REPO_ROOT is None:
        pytest.skip("not running inside a full repository checkout")
    missing = [f for f in AGENT_FILES if not (REPO_ROOT / f).exists()]
    assert not missing, f"retained agent app files missing: {missing}"


def test_all_repo_doc_links_resolve() -> None:
    if REPO_ROOT is None:
        pytest.skip("not running inside a full repository checkout")
    broken: list[str] = []
    for md in REPO_ROOT.rglob("*.md"):
        if ".git" in md.parts:
            continue
        text = md.read_text(errors="ignore")
        for m in LINK_RE.finditer(text):
            target = m.group(1)
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            if not (md.parent / target).resolve().exists():
                broken.append(f"{md.relative_to(REPO_ROOT)} -> {target}")
    assert not broken, f"broken relative doc links: {broken}"


def test_env_templates_placeholder_only() -> None:
    for rel in [".env.example", "deploy/.env.example", "deploy/k8s/02-secrets.template.yaml"]:
        text = (FP_ROOT / rel).read_text()
        for pat in SECRET_PATTERNS:
            assert not pat.search(text), f"secret-like value in {rel}"
