"""Simulator engine: replays PaySim rows at a configurable rate.

Pacing model: per-send scheduling — send k is due at start + k/tps,
plus `batch_delay` after every completed batch of `batch_size`. The
sleep is chunked and checks the stop event, so SIGINT/SIGTERM shutdown
is immediate. `duration_seconds` / `max_transactions` / `continuous`
bound the run; when the source drains (non-continuous), the engine
stops exactly at the last row — never mid-batch overshoot.

Rows repeat cyclically in continuous mode; because transaction ids are
deterministic, repeated cycles surface as HTTP 200 duplicates — proving
idempotent re-delivery instead of double ingestion.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional

from .client import IngestClient, SendResult
from .reader import PaySimRow, row_to_request


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class SimulatorStats:
    started: datetime = field(default_factory=_utcnow)
    finished: Optional[datetime] = None
    sent: int = 0
    created: int = 0
    duplicates: int = 0
    client_errors: int = 0
    server_errors: int = 0
    transport_failures: int = 0
    retries: int = 0

    @property
    def elapsed_seconds(self) -> float:
        end = self.finished or _utcnow()
        return max((end - self.started).total_seconds(), 1e-9)

    @property
    def throughput_tps(self) -> float:
        return self.sent / self.elapsed_seconds

    def summary(self) -> dict:
        return {
            "sent": self.sent,
            "created": self.created,
            "duplicates": self.duplicates,
            "client_errors": self.client_errors,
            "server_errors": self.server_errors,
            "transport_failures": self.transport_failures,
            "retries": self.retries,
            "elapsed_seconds": round(self.elapsed_seconds, 2),
            "throughput_tps": round(self.throughput_tps, 2),
        }

    def record(self, result: SendResult) -> None:
        self.sent += 1
        self.retries += result.attempts - 1
        if result.status_code == 201:
            self.created += 1
        elif result.status_code == 200 and result.duplicate:
            self.duplicates += 1
        elif result.status_code == 0:
            self.transport_failures += 1
        elif result.status_code >= 500:
            self.server_errors += 1
        elif result.status_code >= 400:
            self.client_errors += 1
        else:
            self.duplicates += 1


class SimulatorEngine:
    def __init__(
        self,
        rows: list[PaySimRow],
        client: IngestClient,
        *,
        tps: float = 10.0,
        batch_size: int = 10,
        batch_delay: float = 0.0,
        run_id: str = "PAYSIM",
        max_transactions: Optional[int] = None,
        duration_seconds: Optional[float] = None,
        continuous: bool = False,
        stats_interval: float = 10.0,
        log_event: Optional[Callable] = None,
    ) -> None:
        if tps <= 0:
            raise ValueError("tps must be > 0")
        if batch_size <= 0:
            raise ValueError("batch_size must be > 0")
        if not rows:
            raise ValueError("rows must not be empty")
        self._rows = rows
        self._client = client
        self._tps = tps
        self._batch_size = batch_size
        self._batch_delay = batch_delay
        self._run_id = run_id
        self._max_transactions = max_transactions
        self._duration_seconds = duration_seconds
        self._continuous = continuous
        self._stats_interval = stats_interval
        self._log = log_event or (lambda *a, **k: None)

    def run(self, stop_event: Optional[threading.Event] = None) -> SimulatorStats:
        stop_event = stop_event or threading.Event()
        stats = SimulatorStats()
        interval = 1.0 / self._tps
        next_send_at = time.monotonic()
        sends_in_batch = 0
        index = 0
        deadline = (
            time.monotonic() + self._duration_seconds
            if self._duration_seconds is not None
            else None
        )
        last_report = time.monotonic()

        def finish(reason: str) -> SimulatorStats:
            stats.finished = _utcnow()
            self._log("simulator_finished", status=reason, **stats.summary())
            return stats

        while True:
            if stop_event.is_set():
                return finish("graceful")
            if deadline is not None and time.monotonic() >= deadline:
                return finish("duration")
            if (
                self._max_transactions is not None
                and stats.sent >= self._max_transactions
            ):
                return finish("max_transactions")
            if not self._continuous and index >= len(self._rows):
                return finish("drained")

            # Interruptible paced wait until this send is due.
            while True:
                delay = next_send_at - time.monotonic()
                if delay <= 0:
                    break
                if stop_event.is_set():
                    return finish("graceful")
                time.sleep(min(delay, 0.05))

            row = self._rows[index % len(self._rows)]
            index += 1
            result = self._client.send(row_to_request(row, self._run_id))
            stats.record(result)

            # Schedule the next send; extra delay after each full batch.
            sends_in_batch += 1
            next_send_at = max(next_send_at, time.monotonic()) + interval
            if sends_in_batch >= self._batch_size:
                sends_in_batch = 0
                next_send_at += self._batch_delay

            now = time.monotonic()
            if now - last_report >= self._stats_interval:
                self._log("simulator_progress", status="ok", **stats.summary())
                last_report = now
