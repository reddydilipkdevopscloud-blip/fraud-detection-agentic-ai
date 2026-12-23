"""Live Databricks Model Serving client for the fraud model.

The endpoint `fraud-detection-serving` was deleted; re-creating it
requires explicit user approval (possible cloud cost). This client is
implemented and fully unit-tested against a fake transport; it is only
wired into the live flow once the endpoint exists. It NEVER fabricates
a live result — every failure surfaces as ScoringError with a bounded
reason label.

Transient failures (timeouts, connection errors, 429/5xx) are retried
with exponential backoff. Authentication failures and missing endpoints
fail immediately: retrying them cannot succeed and would only add
latency to an already fail-closed path.
"""

from __future__ import annotations

import re
import time
from typing import Any, Callable, Mapping

from ..common.logging import classify_error, log_event
from .base import ScoringError, ScoringResult, now_ms
from .features import build_model_features, validate_features

#: response text looks like: predictions=[1.0] ... 'fraud_random_forest-1'
_PREDICTIONS_RE = re.compile(r"predictions=\[([0-9.eE+-]+)")
_MODEL_NAME_RE = re.compile(r"'([A-Za-z0-9_.-]+)-([0-9]+)'")
_PROBABILITY_RE = re.compile(
    r"(?:probability|probabilities|score)=\[?([0-9.eE+-]+)"
)


def parse_serving_response(raw: str) -> tuple[int, float | None, str | None, str | None]:
    """Parse label (+ optional probability + model name/version) from a
    QueryEndpointResponse's text form. Adapted from the proven
    fraud_agent parse_model_prediction."""
    match = _PREDICTIONS_RE.search(raw or "")
    if not match:
        raise ValueError("no predictions=[...] found in model response")
    label = int(float(match.group(1)))
    if label not in (0, 1):
        raise ValueError(f"non-binary prediction: {label}")

    probability: float | None = None
    prob_match = _PROBABILITY_RE.search(raw)
    if prob_match:
        candidate = float(prob_match.group(1))
        if 0.0 <= candidate <= 1.0:
            probability = candidate

    model_name = model_version = None
    name_match = _MODEL_NAME_RE.search(raw)
    if name_match:
        model_name, model_version = name_match.group(1), name_match.group(2)

    return label, probability, model_name, model_version


class ServingModelProvider:
    """Scores transactions against a Databricks Model Serving endpoint.

    `query` is injectable for tests (fake transport). In production it
    defaults to WorkspaceClient().serving_endpoints.query, which
    authenticates via the ambient Databricks credentials — no tokens in
    code or config.
    """

    name = "serving"

    def __init__(
        self,
        endpoint_name: str,
        *,
        # U7.3 (2026-12-19): 60s per attempt. With scale_to_zero_enabled
        # the endpoint can be cold; the observed cold start (~75s) exceeded
        # the previous 10s x 4-attempt envelope (~41s), producing
        # retries_exhausted:ReadTimeout. 60s x 4 + backoff ~= 241s envelope.
        # Fail-safe HOLD on exhaustion is unchanged.
        timeout_seconds: float = 60.0,
        max_retries: int = 3,
        backoff_base_seconds: float = 0.2,
        query: Callable[..., Any] | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.endpoint_name = endpoint_name
        self.timeout_seconds = timeout_seconds
        self.max_retries = max(0, max_retries)
        self.backoff_base_seconds = backoff_base_seconds
        self._sleep = sleep
        self._query = query
        # Transient errors worth retrying, matched by bounded class name.
        self._retryable = (
            "TimeoutError",
            "ConnectTimeout",
            "ReadTimeout",
            "ConnectionError",
            "APIConnectionError",
            "RateLimitExceededError",
        )

    def _query_fn(self):
        if self._query is not None:
            return self._query
        from databricks.sdk import WorkspaceClient  # optional dependency
        from databricks.sdk.core import Config

        client = WorkspaceClient(
            config=Config(http_timeout_seconds=self.timeout_seconds)
        )
        return client.serving_endpoints.query

    def score(self, transaction: Mapping[str, object]) -> ScoringResult:
        features = build_model_features(transaction)
        validate_features(features)

        query = self._query_fn()
        started = now_ms()
        last_error = "invalid_response"
        for attempt in range(self.max_retries + 1):
            try:
                response = query(
                    name=self.endpoint_name,
                    dataframe_records=[features],
                )
            except Exception as exc:  # bounded handling only
                error_class = classify_error(exc)
                message = str(exc)
                if "401" in message or "403" in message or "permission" in message.lower():
                    log_event("model_score", status="error", error="auth_failed", attempt=attempt)
                    raise ScoringError("auth_failed") from None
                if "does not exist" in message.lower() or "404" in message:
                    log_event("model_score", status="error", error="endpoint_unavailable", attempt=attempt)
                    raise ScoringError("endpoint_unavailable") from None
                if error_class not in self._retryable and attempt == self.max_retries:
                    log_event("model_score", status="error", error=error_class, attempt=attempt)
                    raise ScoringError("invalid_response") from None
                last_error = error_class
                if attempt < self.max_retries:
                    self._sleep(self.backoff_base_seconds * (2**attempt))
                continue

            try:
                raw = str(response)
                label, probability, model_name, model_version = parse_serving_response(raw)
            except ValueError:
                log_event("model_score", status="error", error="invalid_response", attempt=attempt)
                raise ScoringError("invalid_response") from None

            latency = now_ms() - started
            log_event(
                "model_score",
                status="success",
                label=label,
                latency_ms=round(latency, 1),
                attempt=attempt,
            )
            return ScoringResult(
                transaction_id=str(transaction["transaction_id"]),
                label=label,
                probability=probability,
                provider=self.name,
                model_name=model_name,
                model_version=model_version,
                latency_ms=latency,
                raw_response=raw,
            )

        raise ScoringError(f"retries_exhausted:{last_error}")
