"""Decision engine: probability -> routing action, fail-closed.

Actions:
  AUTO_CLEAR   low risk; automatic approval — ONLY in this simulated
               environment (no real money movement exists anywhere)
  INVESTIGATE  medium risk; routed to the LangGraph investigation queue
  HOLD         high risk (or any scoring failure); held for policy
               escalation — never silently approved

FAIL-CLOSED CONTRACT: any scoring error, missing score or missing
probability can produce INVESTIGATE or HOLD — never AUTO_CLEAR. Model
and infrastructure failures must never become approvals. The same
holds for MODEL-LABEL CONFLICTS: an explicit fraud prediction (label=1)
never auto-clears, no matter how low the reported probability is.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..scoring.base import ScoringResult
from .policy import HIGH, LOW, MEDIUM, RiskPolicy

AUTO_CLEAR, INVESTIGATE, HOLD = "AUTO_CLEAR", "INVESTIGATE", "HOLD"


def _decision(action: str, band: str, reason: str, policy: RiskPolicy) -> "Decision":
    return Decision(action=action, risk_band=band, reason=reason, policy_version=policy.version)


@dataclass(frozen=True)
class Decision:
    action: str
    risk_band: str
    reason: str
    policy_version: str


def decide(score: ScoringResult | None, policy: RiskPolicy, *, scoring_error: str | None = None) -> Decision:
    """Turn a scoring result (or its failure) into a routing decision."""

    # --- fail-closed paths -------------------------------------------------
    if scoring_error is not None:
        # Scoring failed (timeout, auth, unavailable, breaker open, ...).
        # Fail closed to HOLD — infrastructure failure is NEVER approval.
        return _decision(HOLD, HIGH, f"scoring_failed:{scoring_error}", policy)

    if score is None:
        return _decision(HOLD, HIGH, "scoring_failed:no_score", policy)

    if score.label == 1 and score.probability is None:
        # Label-only model flagged fraud; no magnitude available. Hold.
        return _decision(HOLD, HIGH, "label_only_positive", policy)

    if score.label == 0 and score.probability is None:
        # Label-only model cleared it, but auto-approval requires a
        # QUANTIFIED low risk — be conservative: investigate.
        return _decision(INVESTIGATE, MEDIUM, "label_only_no_probability", policy)

    # --- quantified paths --------------------------------------------------
    probability = float(score.probability)
    band = policy.band(probability)

    # Model-label conflict guard: an explicit fraud prediction NEVER
    # auto-clears — even when the reported probability is low (a model
    # emitting label=1 with a low probability is inconsistent, and the
    # conservative resolution is HOLD). A high probability with label=0
    # is handled below by band routing (also never AUTO_CLEAR).
    if score.label == 1:
        if band == HIGH:
            return _decision(HOLD, HIGH, "probability_above_medium_max", policy)
        return _decision(HOLD, HIGH, "label_positive_probability_conflict", policy)

    if band == LOW:
        return _decision(AUTO_CLEAR, LOW, "probability_below_low_max", policy)
    if band == MEDIUM:
        return _decision(INVESTIGATE, MEDIUM, "probability_in_medium_band", policy)
    return _decision(HOLD, HIGH, "probability_above_medium_max", policy)
