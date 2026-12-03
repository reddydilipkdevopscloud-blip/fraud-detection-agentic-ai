"""Deterministic transaction analysis and red-flag pattern rules.

Pure functions: no LLM, no network, no state. Every indicator carries
the computed metric values in `basis`, so an indicator can never be
asserted without the numbers that triggered it.

The threshold constants below are heuristic PaySim baselines used for
INVESTIGATION context only — they are independent of the trained fraud
model's learned features and do not replace its prediction.
"""

from __future__ import annotations

import math
from typing import List

from .schemas import RiskIndicator, TransactionDetails

# Heuristic thresholds (PaySim baseline, independent of the model)
HIGH_AMOUNT_THRESHOLD = 200_000.0
VERY_HIGH_AMOUNT_THRESHOLD = 1_000_000.0
DRAIN_FRACTION = 0.9
MISMATCH_TOLERANCE = 1.0


def analyze_transaction(tx: TransactionDetails) -> dict:
    """Derive descriptive context metrics for the transaction.

    Mirrors the feature-engineering formulas used by the served model
    (see fraud_tools.py) — computed here for investigation context and
    red-flag rules only; the model's own prediction is never re-run.
    """
    is_transfer = tx.type == "TRANSFER"
    is_cash_out = tx.type == "CASH_OUT"
    amount_to_old_balance_ratio = (
        tx.amount / tx.oldbalanceOrg if tx.oldbalanceOrg > 0 else 0.0
    )
    origin_balance_change = tx.oldbalanceOrg - tx.newbalanceOrig
    destination_balance_change = tx.newbalanceDest - tx.oldbalanceDest
    origin_balance_mismatch = abs(
        tx.oldbalanceOrg - tx.amount - tx.newbalanceOrig
    )
    return {
        "transaction_type": tx.type,
        "is_transfer": is_transfer,
        "is_cash_out": is_cash_out,
        "log_amount": round(math.log1p(tx.amount), 3),
        "amount_to_old_balance_ratio": round(amount_to_old_balance_ratio, 4),
        "origin_balance_change": origin_balance_change,
        "destination_balance_change": destination_balance_change,
        "origin_balance_mismatch": origin_balance_mismatch,
        "origin_drained": bool(
            tx.oldbalanceOrg > 0
            and tx.newbalanceOrig == 0
            and tx.amount >= DRAIN_FRACTION * tx.oldbalanceOrg
        ),
        "destination_was_empty": bool(
            tx.oldbalanceDest == 0
            and tx.newbalanceDest > 0
            and (is_transfer or is_cash_out)
        ),
    }


def identify_risk_indicators(
    tx: TransactionDetails, context: dict
) -> List[RiskIndicator]:
    """Apply deterministic red-flag rules to the derived context."""
    indicators: List[RiskIndicator] = []

    if tx.amount >= VERY_HIGH_AMOUNT_THRESHOLD:
        indicators.append(
            RiskIndicator(
                indicator="VERY_HIGH_AMOUNT",
                severity="HIGH",
                basis=(
                    f"amount={tx.amount:,.2f} >= "
                    f"{VERY_HIGH_AMOUNT_THRESHOLD:,.0f}"
                ),
            )
        )
    elif tx.amount >= HIGH_AMOUNT_THRESHOLD:
        indicators.append(
            RiskIndicator(
                indicator="LARGE_AMOUNT",
                severity="MEDIUM",
                basis=(
                    f"amount={tx.amount:,.2f} >= "
                    f"{HIGH_AMOUNT_THRESHOLD:,.0f}"
                ),
            )
        )

    if context.get("origin_drained"):
        indicators.append(
            RiskIndicator(
                indicator="FULL_BALANCE_DRAIN",
                severity="HIGH",
                basis=(
                    f"newbalanceOrig=0 after amount={tx.amount:,.2f} from "
                    f"oldbalanceOrg={tx.oldbalanceOrg:,.2f} "
                    f"(>= {DRAIN_FRACTION:.0%} of the balance)"
                ),
            )
        )

    if context.get("origin_balance_mismatch", 0.0) > MISMATCH_TOLERANCE:
        indicators.append(
            RiskIndicator(
                indicator="BALANCE_MISMATCH",
                severity="MEDIUM",
                basis=(
                    "|oldbalanceOrg - amount - newbalanceOrig|="
                    f"{context['origin_balance_mismatch']:,.2f} > "
                    f"{MISMATCH_TOLERANCE}"
                ),
            )
        )

    if context.get("destination_was_empty"):
        indicators.append(
            RiskIndicator(
                indicator="EMPTY_DESTINATION_FIRST_CREDIT",
                severity="MEDIUM",
                basis=(
                    f"{tx.type} to destination with oldbalanceDest=0, "
                    f"newbalanceDest={tx.newbalanceDest:,.2f}"
                ),
            )
        )

    return indicators


def build_rag_query(
    tx: TransactionDetails, context: dict, indicators: List[dict]
) -> str:
    """Build the evidence-retrieval query from the transaction
    characteristics and detected patterns (deterministic)."""
    terms = [f"{tx.type} transaction", "fraud investigation", "red flags"]
    for indicator in indicators:
        terms.append(indicator["indicator"].lower().replace("_", " "))
    if tx.amount >= HIGH_AMOUNT_THRESHOLD:
        terms.append("large amount transfer")
    # dedupe while preserving order
    return ", ".join(dict.fromkeys(terms))
