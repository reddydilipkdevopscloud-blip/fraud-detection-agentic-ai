"""Fraud model scoring: feature engineering + providers + persistence."""

from .base import ModelProvider, ScoringError, ScoringResult

__all__ = [
    "ModelProvider",
    "ScoringError",
    "ScoringResult",
    "build_model_features",
    "FEATURE_COLUMNS",
    "get_provider",
    "MockModelProvider",
    "ServingModelProvider",
    "save_prediction",
    "save_failed_score",
    "save_pending_score",
    "finalize_prediction",
    "finalize_failed_score",
]

from .features import FEATURE_COLUMNS, build_model_features  # noqa: E402
from .provider import MockModelProvider, get_provider  # noqa: E402
from .serving_client import ServingModelProvider  # noqa: E402
from .store import (  # noqa: E402
    finalize_failed_score,
    finalize_prediction,
    save_failed_score,
    save_pending_score,
    save_prediction,
)
