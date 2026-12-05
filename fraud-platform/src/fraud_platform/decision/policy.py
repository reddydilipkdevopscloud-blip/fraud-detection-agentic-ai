"""Risk policy: configurable thresholds + versioning.

The initial bands (LOW < 0.20 <= MEDIUM < 0.60 <= HIGH) are DEMONSTRATION
thresholds, not validated production thresholds — the version string
makes that explicit and every recorded decision carries it, so any later
calibration is auditable against the policy that produced it.

Boundary rules (tested):
  probability <  low_max   -> LOW
  low_max  <= probability < medium_max -> MEDIUM
  probability >= medium_max           -> HIGH
"""

from __future__ import annotations

from dataclasses import dataclass

LOW, MEDIUM, HIGH = "LOW", "MEDIUM", "HIGH"


@dataclass(frozen=True)
class RiskPolicy:
    version: str = "demo-v1"
    low_max: float = 0.20
    medium_max: float = 0.60

    def __post_init__(self) -> None:
        if not 0.0 <= self.low_max < self.medium_max <= 1.0:
            raise ValueError(
                "invalid policy: require 0 <= low_max < medium_max <= 1 "
                f"(got {self.low_max}, {self.medium_max})"
            )

    def band(self, probability: float) -> str:
        """Classify a fraud probability into a risk band."""
        if not 0.0 <= probability <= 1.0:
            raise ValueError(f"probability must be in [0, 1], got {probability}")
        if probability < self.low_max:
            return LOW
        if probability < self.medium_max:
            return MEDIUM
        return HIGH

    @classmethod
    def from_settings(cls, settings) -> "RiskPolicy":
        return cls(
            version=settings.policy_version,
            low_max=settings.low_risk_max,
            medium_max=settings.medium_risk_max,
        )
