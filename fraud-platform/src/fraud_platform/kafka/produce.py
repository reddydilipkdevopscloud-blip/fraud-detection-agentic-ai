"""Kafka producer entrypoint (U7.2 Phase B).

Independently executable:

    python -m fraud_platform.kafka.produce \
        --source synthetic --rate medium --continuous \
        --max-transactions 100000 --cursor-dir /tmp/fraud-cursors

Two sources, one destination (the EXISTING fraud.transactions.raw topic
via runtime.build_publisher -> ConfluentKafkaTransport):

* synthetic — the U7.2 SyntheticTransactionGenerator emits deterministic
  waves of PaySim-shaped rows (source_dataset=paysim-synthetic), reusing
  the EXISTING KafkaTransactionProducer unchanged, one producer run per
  wave with its own run id + resume cursor. Waves are identical on
  replays (same seed -> same transaction ids -> idempotent duplicates).
* csv — the historical replay path: rows from a PaySim CSV, exactly the
  semantics of the existing producer (source_dataset=paysim-historical).

Delivery guarantees: the transport flushes every batch before the cursor
advances (at-least-once on the producer side), and a transport failure
stops the run with the cursor at the last confirmed batch. Kafka client
config (acks=all, idempotence, bounded delivery timeout) is enforced by
ConfluentKafkaTransport itself.

Signal handling: SIGINT/SIGTERM set the stop event; the current wave
finishes its in-flight batch, flushes, checkpoints and exits with a JSON
summary (graceful shutdown).
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from ..common.config import Settings
from ..common.logging import configure_logging, log_event
from ..simulator.generator import (
    ALL_SCENARIOS,
    RATE_PRESETS,
    GeneratorConfig,
    SyntheticTransactionGenerator,
)
from ..simulator.reader import load_paysim_csv
from .http_metrics import start_metrics_server
from .metrics import KafkaMetrics
from .producer import KafkaTransactionProducer
from .runtime import KafkaDisabledError, build_publisher


def _resolve_tps(rate: str) -> float:
    """low|medium|high preset name or a plain float (transactions/second)."""
    lowered = rate.lower()
    if lowered in RATE_PRESETS:
        return RATE_PRESETS[lowered]
    try:
        tps = float(rate)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"--rate must be low|medium|high or a float, got {rate!r}"
        ) from exc
    if tps <= 0:
        raise argparse.ArgumentTypeError("--rate must be positive")
    return tps


@dataclass
class _Totals:
    published: int = 0
    publish_failures: int = 0
    resumed_from: int = 0
    waves: int = 0

    def summary(self) -> dict:
        return {
            "published": self.published,
            "publish_failures": self.publish_failures,
            "resumed_from": self.resumed_from,
            "waves": self.waves,
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fraud_platform.kafka.produce",
        description="Publish transactions to fraud.transactions.raw",
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--source",
        choices=["synthetic", "csv"],
        default="synthetic",
        help="synthetic generator (U7.2) or historical PaySim CSV replay",
    )
    source.add_argument("--csv", help="PaySim CSV path (implies --source csv)")
    parser.add_argument(
        "--seed", type=int, default=42, help="synthetic generator seed (reproducibility)"
    )
    parser.add_argument(
        "--rate",
        type=_resolve_tps,
        default="medium",
        help="throughput: low|medium|high preset or tps float (default medium=25/s)",
    )
    parser.add_argument(
        "--fraud-rate",
        type=float,
        default=0.05,
        help="target share of fraud-pattern rows (0..1, default 0.05)",
    )
    parser.add_argument(
        "--scenarios",
        nargs="*",
        default=None,
        choices=sorted(ALL_SCENARIOS),
        metavar="SCENARIO",
        help=f"fraud scenarios to enable (default: all of {sorted(ALL_SCENARIOS)})",
    )
    parser.add_argument(
        "--wave-size",
        type=int,
        default=500,
        help="rows per synthetic wave (one producer run / resume cursor)",
    )
    parser.add_argument(
        "--run-id",
        default="SYNTH",
        help="run id prefix for transaction ids (csv mode: full run id)",
    )
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument(
        "--batch-delay", type=float, default=0.0, help="Extra seconds between batches"
    )
    parser.add_argument("--max-transactions", type=int, default=None)
    parser.add_argument("--duration-seconds", type=float, default=None)
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Keep generating waves (or replaying the CSV) until stopped",
    )
    parser.add_argument(
        "--cursor-dir",
        default="/tmp/fraud-kafka-cursors",
        help="Directory for per-run resume cursors (never ahead of flushed batches)",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=9810,
        help="Prometheus /metrics + /healthz HTTP port (0 disables the endpoint)",
    )
    return parser


def _wave_budget(
    totals: _Totals,
    args: argparse.Namespace,
    started_monotonic: float,
) -> tuple[int | None, float | None]:
    """Remaining max_transactions / duration for one wave."""
    max_for_wave = None
    if args.max_transactions is not None:
        max_for_wave = args.max_transactions - totals.published
        if max_for_wave <= 0:
            max_for_wave = 0
    duration_for_wave = None
    if args.duration_seconds is not None:
        duration_for_wave = args.duration_seconds - (time.monotonic() - started_monotonic)
        if duration_for_wave <= 0:
            duration_for_wave = 0.0
    return max_for_wave, duration_for_wave


def _run_synthetic(
    publisher,
    metrics: KafkaMetrics,
    args: argparse.Namespace,
    stop_event: threading.Event,
    cursor_dir: Path,
) -> _Totals:
    totals = _Totals()
    config = GeneratorConfig(
        seed=args.seed,
        fraud_rate=args.fraud_rate,
        scenarios=frozenset(args.scenarios) if args.scenarios else ALL_SCENARIOS,
        wave_run_prefix=args.run_id,
    )
    generator = SyntheticTransactionGenerator(config)
    started_monotonic = time.monotonic()
    wave = 0
    while not stop_event.is_set():
        max_for_wave, duration_for_wave = _wave_budget(totals, args, started_monotonic)
        if max_for_wave == 0 or duration_for_wave == 0.0:
            break
        wave_run_id = generator.wave_run_id(wave)
        rows = generator.wave(wave, args.wave_size)
        producer = KafkaTransactionProducer(
            publisher,
            rows,
            run_id=wave_run_id,
            source_dataset="paysim-synthetic",
            tps=args.rate,
            batch_size=args.batch_size,
            batch_delay=args.batch_delay,
            max_transactions=max_for_wave,
            duration_seconds=duration_for_wave,
            continuous=False,
            cursor_path=cursor_dir / f"{wave_run_id}.json",
            metrics=metrics,
        )
        stats = producer.run(stop_event)
        totals.published += stats.published
        totals.publish_failures += stats.publish_failures
        totals.resumed_from += stats.resumed_from
        totals.waves += 1
        if stats.publish_failures:
            # A transport failure stops the whole run (cursor is safe).
            break
        if not args.continuous:
            break
        wave += 1
    return totals


def _run_csv(
    publisher,
    metrics: KafkaMetrics,
    args: argparse.Namespace,
    stop_event: threading.Event,
    cursor_dir: Path,
) -> _Totals:
    rows = load_paysim_csv(args.csv)
    producer = KafkaTransactionProducer(
        publisher,
        rows,
        run_id=args.run_id,
        source_dataset="paysim-historical",
        tps=args.rate,
        batch_size=args.batch_size,
        batch_delay=args.batch_delay,
        max_transactions=args.max_transactions,
        duration_seconds=args.duration_seconds,
        continuous=args.continuous,
        cursor_path=cursor_dir / f"{args.run_id}.json",
        metrics=metrics,
    )
    stats = producer.run(stop_event)
    totals = _Totals(
        published=stats.published,
        publish_failures=stats.publish_failures,
        resumed_from=stats.resumed_from,
        waves=1,
    )
    return totals


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.csv:
        args.source = "csv"
    if args.wave_size <= 0:
        print("error: --wave-size must be positive", file=sys.stderr)
        return 2
    if not 0.0 <= args.fraud_rate <= 1.0:
        print("error: --fraud-rate must be within 0..1", file=sys.stderr)
        return 2

    settings = Settings()  # FRAUD_KAFKA_ENABLED / BOOTSTRAP_SERVERS / security
    configure_logging(settings.log_level)

    try:
        publisher = build_publisher(settings)
    except KafkaDisabledError as exc:
        print(f"kafka disabled: {exc}", file=sys.stderr)
        return 2

    metrics = KafkaMetrics()
    server = start_metrics_server(args.metrics_port)

    cursor_dir = Path(args.cursor_dir).expanduser()
    cursor_dir.mkdir(parents=True, exist_ok=True)

    stop_event = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop_event.set())

    log_event(
        "kafka_produce_started",
        status="ok",
        source=args.source,
        tps=args.rate,
        batch_size=args.batch_size,
        wave_size=args.wave_size,
        continuous=args.continuous,
        fraud_rate=args.fraud_rate,
        bootstrap_servers=settings.kafka_bootstrap_servers,
    )
    started_at = datetime.now(timezone.utc)
    try:
        if args.source == "csv":
            totals = _run_csv(publisher, metrics, args, stop_event, cursor_dir)
        else:
            totals = _run_synthetic(publisher, metrics, args, stop_event, cursor_dir)
    finally:
        if server is not None:
            server.shutdown()

    summary = {
        **totals.summary(),
        "source": args.source,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(
            (datetime.now(timezone.utc) - started_at).total_seconds(), 3
        ),
    }
    print(json.dumps(summary, indent=2))
    return 0 if totals.publish_failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
