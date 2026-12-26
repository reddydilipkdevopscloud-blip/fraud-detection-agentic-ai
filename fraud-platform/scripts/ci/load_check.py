#!/usr/bin/env python3
"""QA load-test quality gate: evaluate locust CSV results.

Consumes the locust ``*_stats.csv`` summary (written by ``--csv``)
and applies two PROPOSED, documented thresholds (docs/CI-CD-
QUALITY-GATES.md — for review, not authoritative production SLOs):

  --max-fail-ratio  default 0.01  (1% of requests may fail)
  --max-p95-ms      default 2000  (95th percentile latency budget)

Fail-closed: a malformed or missing CSV fails the gate.

Usage:
  python scripts/ci/load_check.py results/load_stats.csv \
      [--max-fail-ratio 0.01] [--max-p95-ms 2000]
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

DEFAULT_MAX_FAIL_RATIO = 0.01
DEFAULT_MAX_P95_MS = 2000.0


def _to_float(value: str) -> float:
    # locust writes bare numbers; tolerate commas/suffixes defensively
    return float(str(value).replace(",", "").replace(" ms", "").strip())


def evaluate(stats_csv: Path, *, max_fail_ratio: float,
             max_p95_ms: float) -> dict:
    if not stats_csv.is_file():
        return {"all_passed": False,
                "failures": [f"stats file not found: {stats_csv}"]}
    try:
        with stats_csv.open(encoding="utf-8") as fh:
            all_rows = list(csv.DictReader(fh))
        agg = [r for r in all_rows if r.get("Name") == "Aggregated"]
        rows = agg or [r for r in all_rows
                       if r.get("Name") not in (None, "")]
    except (OSError, csv.Error) as exc:
        return {"all_passed": False, "failures": [f"unreadable stats CSV: {exc}"]}

    failures = []
    total = 0
    fails = 0
    worst_p95 = 0.0
    for row in rows:
        try:
            n = int(_to_float(row.get("Request Count", "0")))
            f = int(_to_float(row.get("Failure Count", "0")))
            p95 = _to_float(row.get("95%ile", "0"))
        except (TypeError, ValueError) as exc:
            failures.append(f"malformed stats row {row.get('Name')!r}: {exc}")
            continue
        total += n
        fails += f
        worst_p95 = max(worst_p95, p95)
    if total == 0:
        failures.append("no load requests were executed")
    else:
        ratio = fails / total
        if ratio > max_fail_ratio:
            failures.append(
                f"failure ratio {ratio:.4f} exceeds {max_fail_ratio}")
        if worst_p95 > max_p95_ms:
            failures.append(
                f"worst 95th percentile {worst_p95} ms exceeds "
                f"{max_p95_ms} ms")
    return {"all_passed": not failures, "total": total, "failures": failures,
            "worst_p95_ms": worst_p95}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("stats_csv", type=Path)
    parser.add_argument("--max-fail-ratio", type=float,
                        default=DEFAULT_MAX_FAIL_RATIO)
    parser.add_argument("--max-p95-ms", type=float, default=DEFAULT_MAX_P95_MS)
    args = parser.parse_args(argv)
    report = evaluate(args.stats_csv, max_fail_ratio=args.max_fail_ratio,
                      max_p95_ms=args.max_p95_ms)
    print(f"LOAD GATE: {report.get('total', 0)} requests, worst p95 "
          f"{report.get('worst_p95_ms', 0):.0f} ms "
          f"(thresholds: fail-ratio<={args.max_fail_ratio}, "
          f"p95<={args.max_p95_ms:.0f} ms)")
    for f in report["failures"]:
        print("  -", f)
    if report["all_passed"]:
        print("LOAD GATE: PASSED")
        return 0
    print("LOAD GATE: FAILED")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
