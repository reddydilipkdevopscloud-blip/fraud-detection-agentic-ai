"""Transaction simulator CLI.

Independently executable:

    python -m fraud_platform.simulator \
        --api-url http://localhost:8000 \
        --api-key "$FRAUD_API_KEYS" \
        --csv data/paysim_sample.csv \
        --tps 50 --batch-size 10

Signal handling: SIGINT/SIGTERM set the stop event; the engine finishes
the in-flight batch and prints final statistics (graceful shutdown).
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import threading

from ..common.logging import configure_logging, log_event
from .client import IngestClient
from .engine import SimulatorEngine
from .reader import load_paysim_csv


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fraud_platform.simulator",
        description="Replay PaySim transactions into the fraud-platform API",
    )
    parser.add_argument("--api-url", required=True, help="Base URL, e.g. http://localhost:8000")
    parser.add_argument("--api-key", required=True, help="Ingestion API key (X-API-Key)")
    parser.add_argument(
        "--csv",
        required=True,
        help="PaySim CSV (repo sample data/paysim_sample.csv, or a volume path)",
    )
    parser.add_argument("--tps", type=float, default=10.0, help="Target transactions/second")
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--batch-delay", type=float, default=0.0, help="Extra seconds between batches")
    parser.add_argument("--run-id", default="PAYSIM", help="transaction_id prefix for this source")
    parser.add_argument("--max-transactions", type=int, default=None)
    parser.add_argument("--duration-seconds", type=float, default=None)
    parser.add_argument("--continuous", action="store_true", help="Replay the file cyclically until stopped")
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--stats-interval", type=float, default=10.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging("INFO")

    try:
        rows = load_paysim_csv(args.csv)
    except (OSError, ValueError) as exc:
        print(f"error loading source CSV: {type(exc).__name__}", file=sys.stderr)
        return 2

    client = IngestClient(
        args.api_url,
        args.api_key,
        max_retries=args.max_retries,
    )
    engine = SimulatorEngine(
        rows,
        client,
        tps=args.tps,
        batch_size=args.batch_size,
        batch_delay=args.batch_delay,
        run_id=args.run_id,
        max_transactions=args.max_transactions,
        duration_seconds=args.duration_seconds,
        continuous=args.continuous,
        stats_interval=args.stats_interval,
        log_event=log_event,
    )

    stop_event = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop_event.set())

    log_event(
        "simulator_started",
        status="ok",
        rows=len(rows),
        tps=args.tps,
        batch_size=args.batch_size,
        continuous=args.continuous,
        api_url=args.api_url,
    )
    try:
        stats = engine.run(stop_event)
    finally:
        client.close()

    print(json.dumps(stats.summary(), indent=2))
    # Non-zero exit when nothing was successfully ingested.
    return 0 if (stats.created or stats.duplicates) else 1


if __name__ == "__main__":
    raise SystemExit(main())
