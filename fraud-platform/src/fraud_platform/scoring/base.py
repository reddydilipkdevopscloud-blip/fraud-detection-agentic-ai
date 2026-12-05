"""Scoring provider contract + result types.

A ModelProvider turns the 7 raw PaySim transaction fields into a
ScoringResult (label + optional probability). Implementations:

  - serving_client.ServingModelProvider  (live Databricks Model Serving;
    requires the endpoint to be re-created — currently deleted, blocked
    on explicit approval)
  - provider.MockModelProvider            (deterministic heuristic for
    local development, testing and demos; ALWAYS labeled as mock)

Failure semantics are fail-closed: a provider that cannot score raises
ScoringError. Callers (decision engine) must route errors to the
conservative path — never to approval.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Mapping, Protocol


class ScoringError(Exception):
    """The model could not be scored (timeout, auth, unavailable, invalid).

    `reason` is a bounded machine label ("timeout", "endpoint_unavailable",
    "auth_failed", "invalid_response", "circuit_open", ...) — never a raw
    exception message, which could leak data.
    """

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class ScoringResult:
    """Outcome of one fraud-model score.

    label       predicted class: 1 (fraud) / 0 (legit)
    probability fraud probability in [0, 1] — None when the endpoint
                returns labels only (label-only models are supported;
                the decision engine treats None conservatively)
    provider    "serving" | "mock" — mock results are always traceable
    """

    transaction_id: str
    label: int
    probability: float | None
    provider: str
    model_name: str | None = None
    model_version: str | None = None
    latency_ms: float = 0.0
    raw_response: str = field(default="", repr=False)  # bounded, 300 chars

    def __post_init__(self) -> None:
        if self.label not in (0, 1):
            raise ValueError(f"label must be 0 or 1, got {self.label}")
        if self.probability is not None and not 0.0 <= self.probability <= 1.0:
            raise ValueError(f"probability must be in [0, 1], got {self.probability}")
        if len(self.raw_response) > 300:
            object.__setattr__(self, "raw_response", self.raw_response[:300])


class ModelProvider(Protocol):
    """Scores one raw PaySim transaction (7 fields, TransactionIn shape)."""

    name: str

    def score(self, transaction: Mapping[str, object]) -> ScoringResult:
        ...


def now_ms() -> float:
    return time.perf_counter() * 1000.0
