#!/usr/bin/env python3
"""CI model-quality gate: evaluate candidate metrics against the AUTHORITATIVE training gates.

This module NEVER defines thresholds of its own. The five fraud-model
gates live in exactly one place — the training notebook source
``deploy/databricks/pipeline2/training_gates.py`` (the ``GATES`` dict) —
and are loaded through ``fraud_platform.mlops.retraining.load_gates``
(fail-closed parser, pinned by tests/unit/test_retraining.py). This
script only reuses that machinery, mirroring the retraining trigger's
contract: a FAILED gate blocks promotion; nothing is ever registered or
promoted automatically here.

Usage (CI / local):
  python scripts/ci/model_gate_eval.py --verify
      Parse the authoritative GATES from the pipeline2 source and
      print them; exit non-zero if they are missing/unparsable
      (fail-closed, same as load_gates).

  python scripts/ci/model_gate_eval.py --metrics-file metrics.json
      Evaluate a metrics JSON file (keys: precision, recall, f1,
      pr_auc, roc_auc — out-of-sample values, e.g. exported from the
      gated retraining MLflow run) against the authoritative gates.
      Exit 0 only if ALL five gates pass. Missing metrics are treated
      as failures (never silently skipped).

  --json-report PATH  optionally write a machine-readable gate report.

Production metrics are produced on the Databricks side (gated retrain
/ orchestration gold export); CI evaluates them only when supplied,
so no numbers are ever invented here.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# scripts/ci -> scripts -> fraud-platform
PLATFORM_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PLATFORM_ROOT / "src"))

from fraud_platform.mlops.retraining import (  # noqa: E402
    GatesUnavailableError,
    evaluate_gates,
    load_gates,
)

# Authoritative source (fail-closed when missing/unparsable):
DEFAULT_GATES_SOURCE = (
    PLATFORM_ROOT / "deploy" / "databricks" / "pipeline2" / "training_gates.py"
)

# The metric keys the gate evaluation consumes. Kept in one place and
# asserted by scripts/ci/test_cicd_gates.py to stay in sync with
# mlops.retraining.GATE_KEYS.
REQUIRED_METRICS = ("precision", "recall", "f1", "pr_auc", "roc_auc")


def evaluate_metrics_file(metrics_path: Path, gates_source: Path) -> dict:
    """Evaluate all five gates against a metrics JSON file.

    Returns {"all_passed": bool, "gates": [gate dicts], "missing": [...]}.
    Fail-closed: unreadable file, invalid JSON, or missing metrics are
    reported as gate failures — never as a pass.
    """
    gates = load_gates(str(gates_source))
    if not metrics_path.is_file():
        # No metrics file supplied — nothing to evaluate; fail-closed.
        return {"all_passed": False, "gates": [],
                "missing": list(REQUIRED_METRICS),
                "error": f"metrics file not found: {metrics_path}"}
    metrics: dict = {}
    try:
        metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
        if not isinstance(metrics, dict):
            metrics = {}
    except (OSError, ValueError):
        metrics = {}

    results, all_passed = evaluate_gates(metrics, gates)
    return {
        "all_passed": all_passed,
        "gates": [
            {
                "gate": r.gate,
                "metric": r.metric,
                "value": r.value,
                "threshold": r.threshold,
                "passed": r.passed,
            }
            for r in results
        ],
        "missing": [m for m in REQUIRED_METRICS if m not in metrics],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--verify", action="store_true",
                        help="parse + print the authoritative GATES (fail-closed)")
    parser.add_argument("--metrics-file", type=Path, default=None,
                        help="metrics JSON (precision/recall/f1/pr_auc/roc_auc)")
    parser.add_argument("--gates-source", type=Path, default=DEFAULT_GATES_SOURCE,
                        help="path to the authoritative training_gates.py source")
    parser.add_argument("--json-report", type=Path, default=None,
                        help="optional machine-readable report output path")
    args = parser.parse_args(argv)

    if not args.verify and not args.metrics_file:
        parser.error("nothing to do: pass --verify and/or --metrics-file")

    try:
        if args.verify:
            gates = load_gates(str(args.gates_source))
            print("AUTHORITATIVE TRAINING GATES (from", args.gates_source, "):")
            for key, value in sorted(gates.items()):
                print(f"  {key}: {value}")

        if args.metrics_file:
            report = evaluate_metrics_file(args.metrics_file, args.gates_source)
            print("\nMODEL GATE EVALUATION:")
            for gate in report["gates"]:
                state = "PASS" if gate["passed"] else "FAIL"
                print(f"  {state}  {gate['metric']}: {gate['value']} "
                      f">= {gate['threshold']}")
            if report.get("missing"):
                print("  MISSING METRICS (fail-closed):", report["missing"])
            if args.json_report:
                args.json_report.write_text(
                    json.dumps(report, indent=2), encoding="utf-8")
            if not report["all_passed"]:
                print("\nMODEL QUALITY GATE: FAILED — promotion blocked.")
                return 1
            print("\nMODEL QUALITY GATE: PASSED.")
        return 0
    except GatesUnavailableError as exc:
        print(f"MODEL QUALITY GATE: gates unavailable (fail-closed): {exc}",
              file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
