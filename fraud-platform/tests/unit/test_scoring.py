"""Unit tests: feature engineering, providers, resilience (no network)."""

from __future__ import annotations

import pytest

from fraud_platform.scoring.base import ScoringError, ScoringResult
from fraud_platform.scoring.features import (
    FEATURE_COLUMNS,
    build_model_features,
    validate_features,
)
from fraud_platform.scoring.fallback import ResilientProvider
from fraud_platform.scoring.provider import (
    MockModelProvider,
    get_provider,
    heuristic_probability,
)
from fraud_platform.scoring.serving_client import (
    ServingModelProvider,
    parse_serving_response,
)

RAW = dict(
    transaction_id="TX-1",
    step=1,
    type="TRANSFER",
    amount=34115.82,
    oldbalanceOrg=32043.00,
    newbalanceOrig=0.0,
    oldbalanceDest=245.56,
    newbalanceDest=34361.39,
)


class TestFeatures:
    def test_contract_has_exactly_15_fields(self):
        assert len(FEATURE_COLUMNS) == 15

    def test_gold_table_cross_validated_row(self):
        # Row read 2026-12-05 from fraud_detection.gold.fraud_features_v2
        f = build_model_features(RAW)
        assert f["origin_balance_change"] == pytest.approx(32043.00)
        assert f["destination_balance_change"] == pytest.approx(34115.83)
        assert f["amount_to_old_balance_ratio"] == pytest.approx(1.064689, rel=1e-5)
        assert f["log_amount"] == pytest.approx(10.437546, rel=1e-5)
        assert f["origin_balance_mismatch"] == pytest.approx(2072.82, rel=1e-4)

    def test_one_hots(self):
        transfer = build_model_features(RAW)
        assert (transfer["is_transfer"], transfer["is_cash_out"], transfer["is_payment"]) == (1.0, 0.0, 0.0)
        cash = build_model_features({**RAW, "type": "CASH_OUT"})
        assert (cash["is_transfer"], cash["is_cash_out"], cash["is_payment"]) == (0.0, 1.0, 0.0)
        pay = build_model_features({**RAW, "type": "PAYMENT"})
        assert (pay["is_transfer"], pay["is_cash_out"], pay["is_payment"]) == (0.0, 0.0, 1.0)
        debit = build_model_features({**RAW, "type": "DEBIT"})
        assert (debit["is_transfer"], debit["is_cash_out"], debit["is_payment"]) == (0.0, 0.0, 0.0)

    def test_zero_origin_balance_gives_zero_ratio(self):
        f = build_model_features({**RAW, "oldbalanceOrg": 0.0})
        assert f["amount_to_old_balance_ratio"] == 0.0

    def test_validate_features_rejects_missing_and_nan(self):
        good = build_model_features(RAW)
        validate_features(good)  # no exception
        with pytest.raises(ValueError):
            validate_features({k: v for k, v in good.items() if k != "log_amount"})
        bad = {**good, "log_amount": float("nan")}
        with pytest.raises(ValueError):
            validate_features(bad)


class TestScoringResult:
    def test_rejects_invalid_label(self):
        with pytest.raises(ValueError):
            ScoringResult(transaction_id="x", label=2, probability=None, provider="mock")

    def test_rejects_out_of_range_probability(self):
        with pytest.raises(ValueError):
            ScoringResult(transaction_id="x", label=0, probability=1.5, provider="mock")

    def test_truncates_raw_response(self):
        r = ScoringResult(
            transaction_id="x", label=0, probability=None, provider="mock", raw_response="a" * 500
        )
        assert len(r.raw_response) == 300


class TestMockProvider:
    def test_deterministic(self):
        p = MockModelProvider()
        assert p.score(RAW).probability == p.score(RAW).probability

    def test_labeled_as_mock(self):
        result = MockModelProvider().score(RAW)
        assert result.provider == "mock"
        assert result.model_name == "mock-heuristic"

    def test_low_risk_payment_scores_low_band(self):
        benign = dict(
            RAW, type="PAYMENT", amount=98.60, oldbalanceOrg=15000.0, newbalanceOrig=14901.40,
            oldbalanceDest=0.0, newbalanceDest=98.60,
        )
        p = heuristic_probability(build_model_features(benign))
        assert p < 0.20, p

    def test_classic_fraud_scores_high_band(self):
        # Exact gold-table row: TRANSFER draining the origin account
        fraud = dict(
            RAW, type="TRANSFER", amount=696818.48, oldbalanceOrg=639814.43,
            newbalanceOrig=0.0, oldbalanceDest=10455.28, newbalanceDest=2455385.38,
        )
        p = heuristic_probability(build_model_features(fraud))
        assert p > 0.60, p

    def test_probability_bounds_and_label_consistency(self):
        p = MockModelProvider().score(RAW)
        assert 0.0 <= p.probability <= 1.0
        assert p.label == (1 if p.probability >= 0.5 else 0)


class TestServingClient:
    def test_parse_response_label_only(self):
        label, prob, name, version = parse_serving_response(
            "predictions=[1.0] ServingFeatureResponse(... 'fraud_random_forest-1')"
        )
        assert label == 1 and prob is None
        assert name == "fraud_random_forest" and version == "1"

    def test_parse_response_with_probability(self):
        label, prob, _, _ = parse_serving_response(
            "predictions=[0.0] probability=[0.0512] 'fraud_random_forest-1'"
        )
        assert label == 0 and prob == pytest.approx(0.0512)

    def test_parse_rejects_garbage(self):
        with pytest.raises(ValueError):
            parse_serving_response("model is offline")

    def _provider(self, query, **kw):
        return ServingModelProvider("fraud-detection-serving", query=query, **kw)

    def test_score_success_via_injected_query(self):
        result = self._provider(lambda **kw: "predictions=[1.0] 'fraud_random_forest-1'").score(RAW)
        assert result.label == 1
        assert result.provider == "serving"
        assert result.model_name == "fraud_random_forest"

    def test_retries_transient_then_succeeds(self):
        calls = {"n": 0}

        def flaky(**kw):
            calls["n"] += 1
            if calls["n"] < 3:
                raise TimeoutError("timed out")
            return "predictions=[0.0] 'fraud_random_forest-1'"

        sleeps = []
        provider = self._provider(flaky, sleep=sleeps.append)
        result = provider.score(RAW)
        assert result.label == 0
        assert calls["n"] == 3
        assert sleeps == [0.2, 0.4]  # exponential backoff

    def test_retries_exhausted_raises_scoring_error(self):
        sleeps = []
        provider = self._provider(
            lambda **kw: (_ for _ in ()).throw(TimeoutError("down")),
            sleep=sleeps.append,
        )
        with pytest.raises(ScoringError, match="retries_exhausted"):
            provider.score(RAW)
        assert len(sleeps) == 3

    def test_auth_failure_fails_immediately(self):
        calls = {"n": 0}

        def denied(**kw):
            calls["n"] += 1
            raise PermissionError("403 does not have permission")

        with pytest.raises(ScoringError, match="auth_failed"):
            self._provider(denied).score(RAW)
        assert calls["n"] == 1  # no retries

    def test_missing_endpoint_fails_immediately(self):
        with pytest.raises(ScoringError, match="endpoint_unavailable"):
            self._provider(
                lambda **kw: (_ for _ in ()).throw(
                    LookupError("Endpoint fraud-detection-serving does not exist")
                )
            ).score(RAW)

    def test_invalid_response_raises(self):
        with pytest.raises(ScoringError, match="invalid_response"):
            self._provider(lambda **kw: "garbage").score(RAW)


class TestCircuitBreaker:
    def _failing(self):
        def inner(transaction):
            raise ScoringError("endpoint_unavailable")

        return inner

    def test_opens_after_threshold_and_fails_fast(self):
        class Inner:
            name = "serving"
            calls = 0

            def score(self, transaction):
                Inner.calls += 1
                raise ScoringError("endpoint_unavailable")

        breaker = ResilientProvider(Inner(), failure_threshold=3, reset_timeout_seconds=60)
        for _ in range(3):
            with pytest.raises(ScoringError):
                breaker.score(RAW)
        assert breaker.state == "open"
        # 4th call fails fast WITHOUT calling the inner provider
        with pytest.raises(ScoringError, match="circuit_open"):
            breaker.score(RAW)
        assert Inner.calls == 3

    def test_success_resets_breaker(self):
        class Inner:
            name = "serving"
            fail = True

            def score(self, transaction):
                if Inner.fail:
                    raise ScoringError("timeout")
                return ScoringResult(transaction_id="x", label=0, probability=0.1, provider="serving")

        breaker = ResilientProvider(Inner(), failure_threshold=2)
        with pytest.raises(ScoringError):
            breaker.score(RAW)
        Inner.fail = False
        assert breaker.score(RAW).label == 0
        assert breaker.state == "closed"
        assert breaker.score(RAW).label == 0  # still working

    def test_half_open_allows_probe_after_timeout(self):
        class Inner:
            name = "serving"
            fail = True

            def score(self, transaction):
                if Inner.fail:
                    raise ScoringError("timeout")
                return ScoringResult(transaction_id="x", label=0, probability=0.1, provider="serving")

        class Clock:
            def __init__(self):
                self.t = 0.0

            def __call__(self):
                return self.t

        clock = Clock()
        breaker = ResilientProvider(Inner(), failure_threshold=1, reset_timeout_seconds=60, clock=clock)
        with pytest.raises(ScoringError):
            breaker.score(RAW)
        assert breaker.state == "open"
        clock.t = 61.0  # past reset timeout
        assert breaker.state == "half-open"
        Inner.fail = False
        assert breaker.score(RAW).label == 0  # probe succeeds
        assert breaker.state == "closed"


class TestFactory:
    def test_default_settings_give_mock(self):
        from fraud_platform.common.config import Settings

        provider = get_provider(Settings())
        assert provider.name == "mock"

    def test_serving_mode_is_resilient(self):
        from fraud_platform.common.config import Settings

        provider = get_provider(Settings(scoring_provider="serving"))
        assert provider.name.startswith("resilient(serving)")

    def test_unknown_provider_raises(self):
        from fraud_platform.common.config import Settings

        with pytest.raises(ScoringError, match="unknown_scoring_provider"):
            get_provider(Settings(scoring_provider="quantum"))


class TestProductionMockGuard:
    """The mock provider must never be silently selected in production.
    Fail closed (ScoringError -> decision engine -> HOLD), never
    silently fall back to heuristic scoring."""

    def test_mock_blocked_in_production(self):
        from fraud_platform.common.config import Settings

        with pytest.raises(ScoringError, match="mock_not_allowed_in_production"):
            get_provider(Settings(environment="production", scoring_provider="mock"))

    def test_mock_allowed_with_explicit_operator_override(self):
        from fraud_platform.common.config import Settings

        provider = get_provider(
            Settings(
                environment="production",
                scoring_provider="mock",
                allow_mock_in_production=True,
            )
        )
        assert provider.name == "mock"

    def test_serving_allowed_in_production(self):
        from fraud_platform.common.config import Settings

        provider = get_provider(
            Settings(environment="production", scoring_provider="serving")
        )
        assert provider.name.startswith("resilient(serving)")

    def test_mock_fine_in_development_and_test(self):
        from fraud_platform.common.config import Settings

        assert get_provider(Settings(environment="development")).name == "mock"
        assert get_provider(Settings(environment="test")).name == "mock"
