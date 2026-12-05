"""Resilience wrapper: circuit breaker around any ModelProvider.

At-least-once callers (Celery retries) can hammer an already-down
endpoint. The breaker prevents that: after N consecutive ScoringErrors
it opens and subsequent calls fail FAST with ScoringError("circuit_open")
until the reset timeout elapses and one probe is allowed through.

The breaker NEVER converts a failure into a fabricated score — it only
changes how quickly the failure surfaces. Converting failures into
approvals is forbidden platform-wide.
"""

from __future__ import annotations

import time
from typing import Mapping

from ..common.logging import log_event
from .base import ModelProvider, ScoringError, ScoringResult


class ResilientProvider:
    def __init__(
        self,
        inner: ModelProvider,
        *,
        failure_threshold: int = 5,
        reset_timeout_seconds: float = 60.0,
        clock=time.monotonic,
    ):
        self.inner = inner
        self.name = f"resilient({inner.name})"
        self.failure_threshold = max(1, failure_threshold)
        self.reset_timeout_seconds = reset_timeout_seconds
        self._clock = clock
        self._consecutive_failures = 0
        self._opened_at: float | None = None

    @property
    def state(self) -> str:
        if self._opened_at is None:
            return "closed"
        if self._clock() - self._opened_at >= self.reset_timeout_seconds:
            return "half-open"
        return "open"

    def _trip(self, reason: str) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self.failure_threshold:
            if self._opened_at is None:
                log_event(
                    "circuit_breaker_open",
                    status="error",
                    provider=self.inner.name,
                    failures=self._consecutive_failures,
                )
            self._opened_at = self._clock()

    def score(self, transaction: Mapping[str, object]) -> ScoringResult:
        if self.state == "open":
            raise ScoringError("circuit_open")

        try:
            result = self.inner.score(transaction)
        except ScoringError as exc:
            self._trip(exc.reason)
            raise
        except Exception as exc:
            self._trip(type(exc).__name__)
            raise ScoringError(type(exc).__name__) from None

        # success resets the breaker
        if self._consecutive_failures or self._opened_at is not None:
            log_event("circuit_breaker_closed", status="ok", provider=self.inner.name)
        self._consecutive_failures = 0
        self._opened_at = None
        return result
