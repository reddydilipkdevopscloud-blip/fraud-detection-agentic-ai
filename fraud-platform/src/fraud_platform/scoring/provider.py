"""Provider selection: mock-first, serving when configured and available.

The mock is a DETERMINISTIC heuristic (same input -> same output, no
randomness, no network) — it is not the trained random forest and every
result it produces is labeled provider="mock" with
model_name="mock-heuristic". It exists so the full platform (decision
engine, workers, workflow, dashboard) runs end-to-end locally while the
real serving endpoint awaits re-creation approval.

Never present a mock result as a live model result.
"""

from __future__ import annotations

import math
from typing import Mapping

from ..common.config import Settings
from ..common.logging import log_event
from .base import ModelProvider, ScoringError, ScoringResult
from .features import build_model_features


class MockModelProvider:
    """Deterministic heuristic fraud scorer (dev/test/demo only)."""

    name = "mock"

    def score(self, transaction: Mapping[str, object]) -> ScoringResult:
        features = build_model_features(transaction)
        probability = heuristic_probability(features)
        label = 1 if probability >= 0.5 else 0
        return ScoringResult(
            transaction_id=str(transaction["transaction_id"]),
            label=label,
            probability=probability,
            provider=self.name,
            model_name="mock-heuristic",
            model_version="1",
            latency_ms=0.0,
        )


def heuristic_probability(features: Mapping[str, object]) -> float:
    """Logistic score over classic PaySim fraud indicators.

    Tuned so typical low-risk activity (small PAYMENT, balanced books)
    scores far below 0.20, and classic fraud shapes (TRANSFER emptying
    the origin account, large CASH_OUT with balance mismatch) score
    above 0.60. Deterministic — pure function of the features.
    """
    z = -3.2  # base: strongly benign

    if features["is_transfer"]:
        z += 1.5
    if features["is_cash_out"]:
        z += 0.7

    ratio = float(features["amount_to_old_balance_ratio"])
    old_balance = float(features["oldbalanceOrg"])
    if old_balance == 0.0:
        z += 1.2  # spending from an empty/unknown origin account
    elif ratio > 0.85:
        z += min(1.0, 0.8 * (ratio - 0.85))

    if float(features["origin_balance_mismatch"]) > 0.01:
        z += 0.9  # books don't reconcile after the transfer

    # origin account fully drained by this transaction — classic
    # PaySim fraud shape (balance moved out entirely)
    if float(features["oldbalanceOrg"]) > 0.0 and float(features["newbalanceOrig"]) == 0.0:
        z += 1.0

    if float(features["amount"]) > 200_000.0:
        z += 0.8

    z += 0.4 * float(features["log_amount"]) / 14.0

    probability = 1.0 / (1.0 + math.exp(-z))
    # clamp away from the exact extremes so bands stay meaningful
    return round(min(max(probability, 0.001), 0.999), 6)


def get_provider(settings: Settings) -> ModelProvider:
    """Factory. serving mode requires the endpoint to exist; because it
    was deleted, ANY serving attempt fails closed with ScoringError —
    callers must route that to the conservative path (never approval).

    Production guard: the mock provider is dev/test-only. Selecting it
    in production fails closed (ScoringError) unless the operator sets
    the explicit FRAUD_ALLOW_MOCK_IN_PRODUCTION override — a production
    deployment must never silently score with the heuristic mock."""
    if (
        settings.scoring_provider == "mock"
        and settings.environment == "production"
        and not settings.allow_mock_in_production
    ):
        log_event(
            "model_provider_blocked",
            status="error",
            provider="mock",
            environment=settings.environment,
        )
        raise ScoringError("mock_not_allowed_in_production")

    if settings.scoring_provider == "serving":
        from .fallback import ResilientProvider
        from .serving_client import ServingModelProvider

        inner = ServingModelProvider(
            settings.model_serving_endpoint,
            timeout_seconds=settings.model_timeout_seconds,
            max_retries=settings.model_max_retries,
        )
        return ResilientProvider(
            inner,
            failure_threshold=settings.model_breaker_failures,
            reset_timeout_seconds=settings.model_breaker_reset_seconds,
        )
    if settings.scoring_provider == "mock":
        return MockModelProvider()
    raise ScoringError(f"unknown_scoring_provider:{settings.scoring_provider}")
