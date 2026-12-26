#!/usr/bin/env python3
"""CI RAG evaluation gate.

Two roles, both fail-closed and never inventing scores:

1. --verify: structural verification of the authoritative RAG
   evaluation source (deploy/databricks/pipeline3/rag_operations.py):
   the UNGRADED representative question set exists and is
   non-empty, and the append-only results table contract
   (ragops.retrieval_eval_runs) is declared. The production notebook
   intentionally ships UNGRADED questions — scores appear only
   after a real run, so this gate verifies the mechanism, not
   fabricated numbers.

2. --results-file: evaluate REAL measured outcomes (rows in the
   shape the ragops notebook persists: question/hits/latency_ms/...
   e.g. exported from fraud_detection.ragops.retrieval_eval_runs).
   Thresholds (PROPOSED, documented in docs/CI-CD-QUALITY-GATES.md for
   review — they are NOT authoritative production thresholds):
     --min-hits      default 1   every question must return >= 1 chunk
     --max-latency-ms default 3000  per-question retrieval latency
     --min-questions default 5   minimum evaluated question count
   Every threshold is an explicit CLI flag with a documented default;
   overriding any of them is visible in the CI log.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

# scripts/ci -> scripts -> fraud-platform
PLATFORM_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RAG_SOURCE = (
    PLATFORM_ROOT / "deploy" / "databricks" / "pipeline3" / "rag_operations.py"
)

# PROPOSED defaults — see module docstring + docs/CI-CD-QUALITY-GATES.md.
DEFAULT_MIN_HITS = 1
DEFAULT_MAX_LATENCY_MS = 3000
DEFAULT_MIN_QUESTIONS = 5


def verify_source(rag_source: Path) -> list[str]:
    """Fail-closed structural verification. Returns list of problems."""
    problems: list[str] = []
    if not rag_source.is_file():
        return [f"RAG evaluation source not found: {rag_source}"]
    text = rag_source.read_text(encoding="utf-8")
    if not re.search(r"QUESTIONS\s*=\s*\[", text):
        problems.append("no QUESTIONS question set defined")
    else:
        # count string literals inside the QUESTIONS list block
        block = re.search(r"QUESTIONS\s*=\s*\[(.*?)\]", text, re.DOTALL)
        n = len(re.findall(r"\"", block.group(1))) // 2 if block else 0
        if n < DEFAULT_MIN_QUESTIONS:
            problems.append(
                f"question set has {n} questions; mechanism expects at "
                f"least {DEFAULT_MIN_QUESTIONS}")
    if "ragops.retrieval_eval_runs" not in text:
        problems.append(
            "append-only results table ragops.retrieval_eval_runs not "
            "declared — measured outcomes would not be persisted")
    return problems


def evaluate_results(results: list, *, min_hits: int, max_latency_ms: float,
                     min_questions: int) -> dict:
    """Evaluate measured retrieval outcomes. Fail-closed on malformed rows."""
    failures: list[str] = []
    if len(results) < min_questions:
        failures.append(
            f"only {len(results)} evaluated questions; minimum {min_questions}")
    for i, row in enumerate(results):
        if not isinstance(row, dict):
            failures.append(f"row {i}: not an object")
            continue
        q = str(row.get("question", ""))[:60]
        hits = row.get("hits")
        if not isinstance(hits, (int, float)) or hits < min_hits:
            failures.append(
                f"{q!r}: hits={hits!r} below minimum {min_hits}")
        latency = row.get("latency_ms")
        if not isinstance(latency, (int, float)) or latency > max_latency_ms:
            failures.append(
                f"{q!r}: latency_ms={latency!r} exceeds {max_latency_ms}")
    return {"all_passed": not failures, "evaluated": len(results),
            "failures": failures}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--results-file", type=Path, default=None,
                        help="JSON list of measured retrieval_eval rows")
    parser.add_argument("--rag-source", type=Path, default=DEFAULT_RAG_SOURCE)
    parser.add_argument("--min-hits", type=int, default=DEFAULT_MIN_HITS)
    parser.add_argument("--max-latency-ms", type=float,
                        default=DEFAULT_MAX_LATENCY_MS)
    parser.add_argument("--min-questions", type=int,
                        default=DEFAULT_MIN_QUESTIONS)
    args = parser.parse_args(argv)

    if not args.verify and not args.results_file:
        parser.error("nothing to do: pass --verify and/or --results-file")

    rc = 0
    if args.verify:
        problems = verify_source(args.rag_source)
        if problems:
            print("RAG GATE (verify): FAILED")
            for p in problems:
                print("  -", p)
            rc = 1
        else:
            print("RAG GATE (verify): PASSED — question set present, "
                  "append-only results table declared; scores exist only "
                  "after a real run (never fabricated).")

    if args.results_file:
        try:
            rows = json.loads(args.results_file.read_text(encoding="utf-8"))
            if not isinstance(rows, list):
                rows = None
        except (OSError, ValueError):
            rows = None
        if rows is None:
            print("RAG GATE (results): FAILED — results file unreadable or "
                  "not a JSON list")
            rc = 1
        else:
            report = evaluate_results(
                rows, min_hits=args.min_hits,
                max_latency_ms=args.max_latency_ms,
                min_questions=args.min_questions)
            print(f"RAG GATE (results): evaluated {report['evaluated']} rows "
                  f"(thresholds: min_hits={args.min_hits}, "
                  f"max_latency_ms={args.max_latency_ms}, "
                  f"min_questions={args.min_questions})")
            for f in report["failures"]:
                print("  -", f)
            if not report["all_passed"]:
                print("RAG GATE (results): FAILED")
                rc = 1
            else:
                print("RAG GATE (results): PASSED")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
