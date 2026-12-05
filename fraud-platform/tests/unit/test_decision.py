"""Unit tests: policy bands, decision engine, fail-closed contract."""

from __future__ import annotations

import pytest

from fraud_platform.decision import (
    AUTO_CLEAR,
    HOLD,
    INVESTIGATE,
    Decision,
    RiskPolicy,
    decide,
)
from fraud_platform.scoring.base import ScoringResult


def _score(label=0, probability=0.10):
    return ScoringResult(
        transaction_id="TX-1", label=label, probability=probability, provider="mock"
    )


class TestPolicy:
    def test_default_bands(self):
        p = RiskPolicy()
        assert p.band(0.0) == "LOW"
        assert p.band(0.199) == "LOW"
        assert p.band(0.20) == "MEDIUM"
        assert p.band(0.599) == "MEDIUM"
        assert p.band(0.60) == "HIGH"
        assert p.band(1.0) == "HIGH"

    def test_custom_thresholds_respected(self):
        p = RiskPolicy(version="tight-v2", low_max=0.05, medium_max=0.90)
        assert p.band(0.06) == "MEDIUM"
        assert p.band(0.91) == "HIGH"

    def test_invalid_thresholds_rejected(self):
        with pytest.raises(ValueError):
            RiskPolicy(low_max=0.7, medium_max=0.5)
        with pytest.raises(ValueError):
            RiskPolicy(low_max=-0.1, medium_max=0.5)
        with pytest.raises(ValueError):
            RiskPolicy(low_max=0.1, medium_max=1.5)

    def test_probability_out_of_range_rejected(self):
        with pytest.raises(ValueError):
            RiskPolicy().band(1.5)

    def test_from_settings(self):
        from fraud_platform.common.config import Settings

        p = RiskPolicy.from_settings(Settings(policy_version="x-v9", low_risk_max=0.3, medium_risk_max=0.7))
        assert (p.version, p.low_max, p.medium_max) == ("x-v9", 0.3, 0.7)


class TestDecideBoundaries:
    def test_low_band_auto_clears(self):
        assert decide(_score(probability=0.199), RiskPolicy()).action == AUTO_CLEAR

    def test_exact_low_boundary_investigates(self):
        d = decide(_score(probability=0.20), RiskPolicy())
        assert d.action == INVESTIGATE and d.risk_band == "MEDIUM"

    def test_medium_band_investigates(self):
        assert decide(_score(probability=0.599), RiskPolicy()).action == INVESTIGATE

    def test_exact_medium_boundary_holds(self):
        d = decide(_score(probability=0.60), RiskPolicy())
        assert d.action == HOLD and d.risk_band == "HIGH"

    def test_high_band_holds(self):
        d = decide(_score(label=1, probability=0.99), RiskPolicy())
        assert d.action == HOLD and d.risk_band == "HIGH"

    def test_decision_carries_policy_version_and_reason(self):
        d = decide(_score(probability=0.1), RiskPolicy(version="demo-v1"))
        assert isinstance(d, Decision)
        assert d.policy_version == "demo-v1"
        assert d.reason == "probability_below_low_max"


class TestFailClosed:
    def test_scoring_error_holds_never_approves(self):
        for reason in ("timeout", "auth_failed", "circuit_open", "endpoint_unavailable"):
            d = decide(None, RiskPolicy(), scoring_error=reason)
            assert d.action == HOLD, reason
            assert d.reason == f"scoring_failed:{reason}"

    def test_no_score_holds(self):
        assert decide(None, RiskPolicy()).action == HOLD

    def test_label_only_positive_holds(self):
        d = decide(_score(label=1, probability=None), RiskPolicy())
        assert d.action == HOLD
        assert d.reason == "label_only_positive"

    def test_label_only_negative_investigates_not_approves(self):
        # Without a magnitude, auto-approval is forbidden — conservative
        # middle path instead.
        d = decide(_score(label=0, probability=None), RiskPolicy())
        assert d.action == INVESTIGATE
        assert d.reason == "label_only_no_probability"

    def test_fail_closed_survives_wide_open_thresholds(self):
        # Even a permissive policy must not turn failures into approvals.
        loose = RiskPolicy(version="loose", low_max=0.95, medium_max=0.99)
        assert decide(None, loose, scoring_error="timeout").action == HOLD


class TestLabelProbabilityConflict:
    """An explicit fraud prediction (label=1) never auto-clears, no
    matter how low the reported probability is."""

    def test_label_one_low_probability_holds_not_approves(self):
        d = decide(_score(label=1, probability=0.05), RiskPolicy())
        assert d.action == HOLD
        assert d.risk_band == "HIGH"
        assert d.reason == "label_positive_probability_conflict"

    def test_label_one_medium_probability_holds(self):
        d = decide(_score(label=1, probability=0.35), RiskPolicy())
        assert d.action == HOLD
        assert d.reason == "label_positive_probability_conflict"

    def test_label_one_boundaries(self):
        assert decide(_score(label=1, probability=0.0), RiskPolicy()).action == HOLD
        assert decide(_score(label=1, probability=1.0), RiskPolicy()).action == HOLD

    def test_label_one_high_probability_reason_is_band(self):
        d = decide(_score(label=1, probability=0.9), RiskPolicy())
        assert d.action == HOLD
        assert d.reason == "probability_above_medium_max"

    def test_label_zero_high_probability_also_holds(self):
        # The probability quantifies risk even when the label says legit;
        # band routing never auto-clears a medium/high band either.
        d = decide(_score(label=0, probability=0.9), RiskPolicy())
        assert d.action == HOLD and d.risk_band == "HIGH"

    def test_consistent_low_still_auto_clears(self):
        assert decide(_score(label=0, probability=0.10), RiskPolicy()).action == AUTO_CLEAR

    def test_conflict_guard_survives_permissive_policy(self):
        loose = RiskPolicy(version="loose", low_max=0.95, medium_max=0.99)
        d = decide(_score(label=1, probability=0.90), loose)
        assert d.action == HOLD
        assert d.reason == "label_positive_probability_conflict"
