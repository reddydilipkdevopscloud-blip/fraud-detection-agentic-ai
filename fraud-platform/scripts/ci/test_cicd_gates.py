"""Quality-gate tests for the CI/CD pipeline definitions.

Run (repo root or fraud-platform/, no platform dependencies needed —
stdlib + PyYAML + the scripts in this directory):

  pip install pyyaml pytest
  python -m pytest scripts/ci/test_cicd_gates.py -v

What these tests pin (fail-closed):

1. Every .github/workflows/*.yml parses as YAML with a `jobs` mapping.
2. The platform promotion chain is a real `needs` DAG: every
   downstream stage lists its quality-gate dependencies explicitly.
3. A failed mandatory quality gate BLOCKS promotion: publish-ecr
   needs image-security which needs build which needs every gate;
   no path from a failing gate to a deploy job exists.
4. Deployment jobs NEVER run from push/PR events: every deploy job
   is gated on workflow_dispatch + the DEPLOY_PIPELINE_ENABLED
   variable, and each uses a GitHub environment for approvals
   (production required-reviewer approval is configured repo-side).
5. The optional DVC gate may be skipped when the DVC worktree is
   absent (pre-merge state), but NEVER tolerated as failed — build's
   `if` accepts success|skipped only.
6. Model thresholds remain AUTHORITATIVE: scripts/ci must not
   redefine the five GATES; model_gate_eval loads them via
   mlops.retraining.load_gates, and the pipeline2 source matches.
7. Gate component behavior: model_gate_eval and rag_eval_gate
   evaluate pass/fail cases correctly (fail-closed on missing data).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
import yaml

CI_DIR = Path(__file__).resolve().parent
PLATFORM_ROOT = CI_DIR.parents[1]          # fraud-platform/
REPO_ROOT = PLATFORM_ROOT.parent            # repo root
WORKFLOWS = REPO_ROOT / ".github" / "workflows"

sys.path.insert(0, str(CI_DIR))

# ---------------------------------------------------------------------
# Workflow loading helpers
# ---------------------------------------------------------------------

ALL_WORKFLOW_FILES = sorted(WORKFLOWS.glob("*.yml"))


def load_workflow(name: str) -> dict:
    path = WORKFLOWS / name
    assert path.is_file(), f"workflow file missing: {path}"
    with path.open(encoding="utf-8") as fh:
        doc = yaml.safe_load(fh)
    assert isinstance(doc, dict) and "jobs" in doc, f"{name} has no jobs"
    return doc


@pytest.fixture(scope="module")
def platform_ci() -> dict:
    return load_workflow("fraud-platform-ci.yml")


@pytest.fixture(scope="module")
def agent_ci() -> dict:
    return load_workflow("ci.yml")


def job(doc: dict, job_id: str) -> dict:
    assert job_id in doc["jobs"], (
        f"job {job_id!r} missing from jobs {sorted(doc['jobs'])}")
    return doc["jobs"][job_id]


@pytest.mark.parametrize("wf_file", ALL_WORKFLOW_FILES,
                         ids=lambda p: p.name)
def test_every_workflow_parses(wf_file: Path):
    doc = yaml.safe_load(wf_file.read_text(encoding="utf-8"))
    assert isinstance(doc, dict), f"{wf_file.name} is not a mapping"
    assert "jobs" in doc, f"{wf_file.name} has no jobs section"


# ---------------------------------------------------------------------
# 1. The 12-stage quality-gate chain (fraud-platform-ci.yml)
# ---------------------------------------------------------------------

EXPECTED_CHAIN = {
    "source-validation": [],
    "lint": ["source-validation"],
    "test": ["source-validation"],
    "security": ["source-validation"],
    "dvc-data-quality": ["test"],
    "model-quality-gates": ["test"],
    "rag-eval": ["test"],
    "build": ["lint", "test", "security", "model-quality-gates",
              "rag-eval", "dvc-data-quality"],
    "image-security": ["build"],
    "publish-ecr": ["image-security"],
    "deploy-dev": ["publish-ecr"],
    "deploy-qa": ["deploy-dev"],
    "deploy-production": ["deploy-qa"],
}


def test_platform_pipeline_has_full_stage_chain(platform_ci):
    for job_id in EXPECTED_CHAIN:
        job(platform_ci, job_id)  # presence


def test_every_stage_needs_its_gates(platform_ci):
    for job_id, expected_needs in EXPECTED_CHAIN.items():
        actual = job(platform_ci, job_id).get("needs", [])
        if isinstance(actual, str):
            actual = [actual]
        assert sorted(actual) == sorted(expected_needs), (
            f"{job_id}: needs {actual} != expected {expected_needs}")


# ---------------------------------------------------------------------
# 2. A failed gate must block promotion (and a skipped OPTIONAL gate
#    must not) — build's if-condition
# ---------------------------------------------------------------------


def test_build_requires_all_gates_success_except_optional_dvc(platform_ci):
    build_if = str(job(platform_ci, "build").get("if", ""))
    for gate in ("lint", "test", "security", "model-quality-gates",
                 "rag-eval"):
        assert f"needs.{gate}.result == 'success'" in build_if, (
            f"build if-condition does not require {gate} success")
    # DVC gate is structurally optional pre-merge: tolerated SKIPPED,
    # never tolerated FAILURE.
    assert "needs.dvc-data-quality.result == 'success'" in build_if
    assert "needs.dvc-data-quality.result == 'skipped'" in build_if
    assert "failure" not in build_if


def test_dvc_gate_activates_only_when_worktree_present(platform_ci):
    dvc_if = str(job(platform_ci, "dvc-data-quality").get("if", ""))
    assert "hashFiles" in dvc_if, "DVC gate must activate on DVC files"


# ---------------------------------------------------------------------
# 3. Deployment jobs: manual-only, environment-gated, never on push
# ---------------------------------------------------------------------

DEPLOY_JOBS = ("publish-ecr", "deploy-dev", "deploy-qa", "deploy-production")


def test_deploy_jobs_are_dispatch_and_variable_gated(platform_ci):
    for job_id in DEPLOY_JOBS:
        cond = str(job(platform_ci, job_id).get("if", ""))
        assert "github.event_name == 'workflow_dispatch'" in cond, (
            f"{job_id} must only run via workflow_dispatch")
        assert "vars.DEPLOY_PIPELINE_ENABLED == 'true'" in cond, (
            f"{job_id} must require DEPLOY_PIPELINE_ENABLED")


def test_deploy_jobs_use_environments(platform_ci):
    expected_env = {"deploy-dev": "dev", "deploy-qa": "qa",
                    "deploy-production": "production"}
    for job_id, env in expected_env.items():
        assert job(platform_ci, job_id).get("environment") == env, (
            f"{job_id} must deploy via the {env!r} GitHub environment")


def test_no_workflow_deploys_on_push_or_pr():
    for wf_file in ALL_WORKFLOW_FILES:
        doc = yaml.safe_load(wf_file.read_text(encoding="utf-8"))
        triggers = doc.get(True, doc.get("on", {})) or {}
        push = triggers.get("push")
        pr = triggers.get("pull_request")
        for _event, spec in (("push", push), ("pull_request", pr)):
            if spec is None:
                continue
            # Any workflow with push/PR triggers must NOT contain
            # deploy jobs (fraud-platform-ci.yml keeps them gated-off
            # via job-level if; this test guards the whole repo).
            if wf_file.name == "fraud-platform-ci.yml":
                continue  # deploy jobs exist but are dispatch-gated (tested above)
            for job_id in DEPLOY_JOBS:
                assert job_id not in doc.get("jobs", {}), (
                    f"{wf_file.name} defines deploy job {job_id} on a "
                    f"push/PR-triggered workflow")


def test_platform_ci_triggers_cover_gate_sources(platform_ci):
    triggers = platform_ci.get(True, platform_ci.get("on", {}))
    for event in ("push", "pull_request"):
        paths = triggers.get(event, {}).get("paths", [])
        # gate sources (scripts/ci) must trigger the pipeline — either
        # via an explicit path or via the fraud-platform/** superset glob.
        assert any(
            p == "fraud-platform/**" or p.startswith("fraud-platform/scripts/ci")
            for p in paths), f"{event} paths must cover gate sources"
        assert ".github/workflows/fraud-platform-ci.yml" in paths, (
            f"{event} paths must include the workflow file itself")


# ---------------------------------------------------------------------
# 4. Agent-plane pipeline (ci.yml)
# ---------------------------------------------------------------------


def test_agent_ci_chain(agent_ci):
    chain = {
        "source-validation": [],
        "quality": ["source-validation"],
        "security": ["source-validation"],
        "ui-security": ["source-validation"],
        "test": ["quality", "security", "ui-security"],
    }
    for job_id, expected in chain.items():
        actual = job(agent_ci, job_id).get("needs", [])
        if isinstance(actual, str):
            actual = [actual]
        assert sorted(actual) == sorted(expected), (
            f"{job_id}: needs {actual} != {expected}")


def test_agent_ci_has_coverage_gate(agent_ci):
    test_job = job(agent_ci, "test")
    run_steps = "\n".join(str(s.get("run", "")) for s in test_job["steps"])
    assert "--cov-fail-under" in run_steps, (
        "agent test job must carry a coverage floor gate")
    assert "vars.AGENT_COVERAGE_MIN" in run_steps


def test_reusable_security_scan_contract():
    doc = load_workflow("reusable-security-scan.yml")
    on = doc.get(True, doc.get("on", {}))
    assert "workflow_call" in on, "must be a reusable workflow"
    inputs = on["workflow_call"].get("inputs", {})
    for name in ("working-directory", "requirements-files"):
        assert name in inputs, f"reusable scan needs input {name!r}"


# ---------------------------------------------------------------------
# 5. Model gates stay AUTHORITATIVE (single source of truth)
# ---------------------------------------------------------------------


def test_gate_scripts_do_not_redefine_thresholds():
    for script in ("model_gate_eval.py", "rag_eval_gate.py"):
        text = (CI_DIR / script).read_text(encoding="utf-8")
        # the five authoritative numbers must never appear as literals
        for literal in ("0.60", "0.70", "0.80"):
            assert literal not in text, (
                f"{script} hardcodes threshold {literal} — thresholds "
                "must come from training_gates.py / load_gates")


def test_model_gate_eval_required_metrics_match_retraining():
    import model_gate_eval  # noqa: E402  (sys.path set above)
    sys.path.insert(0, str(PLATFORM_ROOT / "src"))
    from fraud_platform.mlops import retraining
    assert set(model_gate_eval.REQUIRED_METRICS) == {
        retraining.GATE_METRIC[k] for k in retraining.GATE_KEYS}


def test_authoritative_gates_parse_and_match_pipeline2():
    import model_gate_eval
    gates = model_gate_eval.load_gates(
        str(model_gate_eval.DEFAULT_GATES_SOURCE))
    assert gates == {"precision_min": 0.6, "recall_min": 0.6,
                     "f1_min": 0.6, "pr_auc_min": 0.7,
                     "roc_auc_min": 0.8}, gates


# ---------------------------------------------------------------------
# 6. Gate component behavior (pass/fail, fail-closed)
# ---------------------------------------------------------------------


def test_model_gate_eval_passes_on_good_metrics(tmp_path):
    import model_gate_eval
    metrics = tmp_path / "metrics.json"
    metrics.write_text(json.dumps({
        "precision": 0.81, "recall": 0.76, "f1": 0.78,
        "pr_auc": 0.86, "roc_auc": 0.93}), encoding="utf-8")
    report = model_gate_eval.evaluate_metrics_file(
        metrics, model_gate_eval.DEFAULT_GATES_SOURCE)
    assert report["all_passed"] is True, report
    assert report["missing"] == []


def test_model_gate_eval_fails_on_bad_metrics(tmp_path):
    import model_gate_eval
    metrics = tmp_path / "metrics.json"
    metrics.write_text(json.dumps({
        "precision": 0.4, "recall": 0.2, "f1": 0.3,
        "pr_auc": 0.55, "roc_auc": 0.7}), encoding="utf-8")
    report = model_gate_eval.evaluate_metrics_file(
        metrics, model_gate_eval.DEFAULT_GATES_SOURCE)
    assert report["all_passed"] is False
    assert all(g["passed"] is False for g in report["gates"])


def test_model_gate_eval_fails_closed_on_missing_metrics(tmp_path):
    import model_gate_eval
    report = model_gate_eval.evaluate_metrics_file(
        tmp_path / "nonexistent.json", model_gate_eval.DEFAULT_GATES_SOURCE)
    assert report["all_passed"] is False


def test_rag_gate_verify_passes_on_authoritative_source():
    import rag_eval_gate
    problems = rag_eval_gate.verify_source(rag_eval_gate.DEFAULT_RAG_SOURCE)
    assert problems == [], problems


def test_rag_gate_results_pass_and_fail(tmp_path):
    import rag_eval_gate
    ok = [{"question": f"q{i}", "hits": 2, "latency_ms": 900}
          for i in range(5)]
    assert rag_eval_gate.evaluate_results(
        ok, min_hits=1, max_latency_ms=3000, min_questions=5)["all_passed"]
    bad = [{"question": f"q{i}", "hits": 2, "latency_ms": 900}
          for i in range(4)] + [{"question": "q4", "hits": 0,
                                 "latency_ms": 9000}]
    report = rag_eval_gate.evaluate_results(
        bad, min_hits=1, max_latency_ms=3000, min_questions=5)
    assert not report["all_passed"]
    assert len(report["failures"]) == 2


def test_load_check_pass_and_fail(tmp_path):
    import load_check
    stats = tmp_path / "load_stats.csv"
    stats.write_text(
        "Type,Name,Request Count,Failure Count,95%ile\n"
        "GET,GET /health,100,0,120\n"
        "GET,GET /,25,0,180\n"
        "", encoding="utf-8")
    assert load_check.evaluate(stats, max_fail_ratio=0.01,
                               max_p95_ms=2000)["all_passed"]
    stats.write_text(
        "Type,Name,Request Count,Failure Count,95%ile\n"
        "GET,GET /health,100,5,2400\n", encoding="utf-8")
    report = load_check.evaluate(stats, max_fail_ratio=0.01,
                                 max_p95_ms=2000)
    assert not report["all_passed"]
    assert len(report["failures"]) == 2
