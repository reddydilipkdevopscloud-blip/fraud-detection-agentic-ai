"""PaySim -> Kafka transaction producer (Phase 3).

Mirrors the existing simulator engine's pacing contract (tps,
batch_size, batch_delay, max_transactions, duration_seconds,
continuous, stop_event) but publishes to fraud.transactions.raw instead
of HTTP. Modes:

* batch — publish the given rows once and stop (the ONLY default:
  controlled test batches; the full 6.36M-row PaySim dataset is never
  published by default)
* continuous — cycle the source rows indefinitely; replays surface
  downstream as idempotent duplicates, exactly like the existing
  simulator.

Reliability / safety rails:
* Deterministic transaction ids (simulator.reader.transaction_id_for)
  make restarts and replays SAFE: the existing API idempotency absorbs
  duplicates instead of double-ingesting.
* A JSON cursor file records progress per run_id; restart resumes after
  the last confirmed batch. The cursor NEVER advances past unflushed
  messages (at-least-once on the producer side).
* Ground-truth fraud labels never enter the event stream.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from ..common.logging import log_event
from ..simulator.reader import PaySimRow, row_to_request
from .events import EventValidationError, build_event
from .metrics import KafkaMetrics
from .topics import RAW
from .transport import EventPublisher


@dataclass
class ProducerStats:
    run_id: str
    started_at: datetime
    published: int = 0
    publish_failures: int = 0
    resumed_from: int = 0
    finished_at: datetime | None = None

    @property
    def elapsed_seconds(self) -> float:
        end = self.finished_at or datetime.now(timezone.utc)
        return max((end - self.started_at).total_seconds(), 0.0)

    @property
    def throughput_tps(self) -> float:
        elapsed = self.elapsed_seconds
        return self.published / elapsed if elapsed > 0 else float(self.published)

    def summary(self) -> dict:
        return {
            "run_id": self.run_id,
            "published": self.published,
            "publish_failures": self.publish_failures,
            "resumed_from": self.resumed_from,
            "elapsed_seconds": round(self.elapsed_seconds, 3),
            "throughput_tps": round(self.throughput_tps, 2),
        }


class KafkaTransactionProducer:
    """Configurable-throughput PaySim publisher for fraud.transactions.raw."""

    def __init__(
        self,
        transport: EventPublisher,
        rows: list[PaySimRow],
        *,
        run_id: str = "PAYSIM",
        source_dataset: str = "paysim-historical",
        tps: float = 10.0,
        batch_size: int = 100,
        batch_delay: float = 0.0,
        max_transactions: int | None = None,
        duration_seconds: float | None = None,
        continuous: bool = False,
        cursor_path: str | Path | None = None,
        metrics: KafkaMetrics | None = None,
        log=log_event,
        sleep=time.sleep,
        monotonic=time.monotonic,
    ) -> None:
        if not rows:
            raise ValueError("rows must not be empty")
        if tps <= 0:
            raise ValueError("tps must be positive")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._transport = transport
        self._rows = rows
        self._run_id = run_id
        self._source_dataset = source_dataset
        self._tps = tps
        self._batch_size = batch_size
        self._batch_delay = batch_delay
        self._max_transactions = max_transactions
        self._duration_seconds = duration_seconds
        self._continuous = continuous
        self._cursor_path = Path(cursor_path) if cursor_path else None
        self._metrics = metrics
        self._log = log
        self._sleep = sleep
        self._monotonic = monotonic
        self._stats = ProducerStats(run_id=run_id, started_at=datetime.now(timezone.utc))

    def run(self, stop_event: threading.Event | None = None) -> ProducerStats:
        """Publish until a stop condition; interruptible and resumable.

        Stop conditions: stop_event set, rows drained (batch mode),
        max_transactions reached, duration elapsed, or a transport
        failure (the cursor stays at the last confirmed batch)."""
        index = self._resume_index()
        if index:
            self._stats.resumed_from = index
        interval = 1.0 / self._tps
        deadline = (
            None if self._duration_seconds is None else self._monotonic() + self._duration_seconds
        )
        next_send_at = self._monotonic()
        sent_in_batch = 0
        batch_started = self._monotonic()

        while True:
            if stop_event is not None and stop_event.is_set():
                break
            if not self._continuous and index >= len(self._rows):
                break
            if (
                self._max_transactions is not None
                and self._stats.published >= self._max_transactions
            ):
                break
            if deadline is not None and self._monotonic() >= deadline:
                break

            if self._monotonic() < next_send_at:
                if self._wait_until(next_send_at, stop_event):
                    break

            row = self._rows[index % len(self._rows)]
            index += 1
            request = row_to_request(row, self._run_id)
            if self._metrics is not None:
                self._metrics.publish_attempted(RAW)
            payload = dict(request)
            payload["source_dataset"] = self._source_dataset
            payload["source_run_id"] = self._run_id
            try:
                event = build_event(RAW, "paysim-producer", payload)
            except EventValidationError as exc:
                self._stats.publish_failures += 1
                if self._metrics is not None:
                    self._metrics.publish_failed(RAW, "validation")
                self._log("kafka_producer_invalid_row", status="error", reason=exc.reason)
                continue
            try:
                self._transport.publish(RAW, request["transaction_id"], event)
            except Exception as exc:  # noqa: BLE001 — transport failure stops the run
                self._stats.publish_failures += 1
                if self._metrics is not None:
                    self._metrics.publish_failed(RAW, "transport")
                self._log(
                    "kafka_producer_publish_failed",
                    status="error",
                    reason=type(exc).__name__,
                )
                break

            self._stats.published += 1
            if self._metrics is not None:
                self._metrics.publish_published(RAW)
            next_send_at += interval
            sent_in_batch += 1
            if sent_in_batch >= self._batch_size:
                if not self._checkpoint(index):
                    break
                if self._metrics is not None:
                    self._metrics.batch_latency(self._monotonic() - batch_started)
                batch_started = self._monotonic()
                sent_in_batch = 0
                if self._batch_delay > 0:
                    next_send_at = self._monotonic() + self._batch_delay

        if sent_in_batch:
            self._checkpoint(index)  # flush the final partial batch
            if self._metrics is not None:
                self._metrics.batch_latency(self._monotonic() - batch_started)
        self._stats.finished_at = datetime.now(timezone.utc)
        self._log("kafka_producer_run_complete", status="ok", **self._stats.summary())
        return self._stats

    def _wait_until(self, deadline: float, stop_event: threading.Event | None) -> bool:
        """Interruptible pacing sleep; True if stop was requested."""
        while True:
            if stop_event is not None and stop_event.is_set():
                return True
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return False
            self._sleep(min(remaining, 0.05))

    def _checkpoint(self, next_index: int) -> bool:
        """flush() the buffered batch, then persist the resume cursor."""
        try:
            self._transport.flush()
        except Exception as exc:  # noqa: BLE001
            self._stats.publish_failures += 1
            if self._metrics is not None:
                self._metrics.flush_failed()
            self._log(
                "kafka_producer_flush_failed", status="error", reason=type(exc).__name__
            )
            return False
        self._write_cursor(next_index)
        if self._metrics is not None:
            self._metrics.cursor_progress(next_index)
        return True

    def _resume_index(self) -> int:
        """Cursor index for this run_id (0 = start from scratch)."""
        if self._cursor_path is None or not self._cursor_path.exists():
            return 0
        try:
            cursor = json.loads(self._cursor_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self._log(
                "kafka_producer_cursor_unreadable",
                status="warn",
                path=str(self._cursor_path),
            )
            return 0
        if cursor.get("run_id") != self._run_id:
            return 0
        return max(int(cursor.get("next_index", 0)), 0)

    def _write_cursor(self, next_index: int) -> None:
        if self._cursor_path is None:
            return
        cursor = {
            "run_id": self._run_id,
            "next_index": next_index,
            "published": self._stats.published,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            self._cursor_path.write_text(json.dumps(cursor), encoding="utf-8")
        except OSError:
            self._log(
                "kafka_producer_cursor_unwritable",
                status="warn",
                path=str(self._cursor_path),
            )
