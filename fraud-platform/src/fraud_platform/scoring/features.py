"""Feature engineering: 7 raw PaySim fields -> the exact 15-field model
input contract of fraud_detection.ml_models.fraud_random_forest v1.

The formulas replicate the proven fraud_agent/fraud_tools.py
implementation and were cross-validated 2026-12-05 against live rows of
fraud_detection.gold.fraud_features_v2 (orig_balance_change,
dest_balance_change, amount_to_orig_balance_ratio, log_amount,
orig_balance_error all matched):

  is_transfer / is_cash_out / is_payment  one-hot of type
  log_amount                               ln(1 + amount)
  amount_to_old_balance_ratio              amount / oldbalanceOrg
                                           (0.0 when oldbalanceOrg == 0)
  origin_balance_change                     oldbalanceOrg - newbalanceOrig
  destination_balance_change               newbalanceDest - oldbalanceDest
  origin_balance_mismatch                  |oldbalanceOrg - amount - newbalanceOrig|
"""

from __future__ import annotations

import math
from typing import Mapping

from ..common.logging import log_event

#: Exact ordered contract required by the serving signature.
FEATURE_COLUMNS = (
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "is_transfer",
    "is_cash_out",
    "is_payment",
    "log_amount",
    "amount_to_old_balance_ratio",
    "origin_balance_change",
    "destination_balance_change",
    "origin_balance_mismatch",
)

RAW_FIELDS = (
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
)


def build_model_features(tx: Mapping[str, object]) -> dict[str, object]:
    """Derive the full 15-field serving payload from the 7 raw fields."""
    transaction_type = str(tx["type"]).strip().upper()

    is_transfer = 1.0 if transaction_type == "TRANSFER" else 0.0
    is_cash_out = 1.0 if transaction_type == "CASH_OUT" else 0.0
    is_payment = 1.0 if transaction_type == "PAYMENT" else 0.0

    amount = float(tx["amount"])
    oldbalance_org = float(tx["oldbalanceOrg"])
    newbalance_orig = float(tx["newbalanceOrig"])
    oldbalance_dest = float(tx["oldbalanceDest"])
    newbalance_dest = float(tx["newbalanceDest"])

    log_amount = math.log1p(amount) if amount >= 0 else float("nan")

    amount_to_old_balance_ratio = (
        amount / oldbalance_org if oldbalance_org > 0 else 0.0
    )

    origin_balance_change = oldbalance_org - newbalance_orig
    destination_balance_change = newbalance_dest - oldbalance_dest
    origin_balance_mismatch = abs(oldbalance_org - amount - newbalance_orig)

    return {
        "step": float(tx["step"]),
        "type": transaction_type,
        "amount": amount,
        "oldbalanceOrg": oldbalance_org,
        "newbalanceOrig": newbalance_orig,
        "oldbalanceDest": oldbalance_dest,
        "newbalanceDest": newbalance_dest,
        "is_transfer": is_transfer,
        "is_cash_out": is_cash_out,
        "is_payment": is_payment,
        "log_amount": log_amount,
        "amount_to_old_balance_ratio": amount_to_old_balance_ratio,
        "origin_balance_change": origin_balance_change,
        "destination_balance_change": destination_balance_change,
        "origin_balance_mismatch": origin_balance_mismatch,
    }


def validate_features(features: Mapping[str, object]) -> None:
    """Bounded pre-flight check: exactly the 15 contract fields, all
    numeric values finite. Raises ValueError with the field name only."""
    missing = [c for c in FEATURE_COLUMNS if c not in features]
    if missing:
        raise ValueError(f"missing feature fields: {', '.join(missing)}")
    for name in FEATURE_COLUMNS:
        if name == "type":
            continue
        value = features[name]
        if not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            raise ValueError(f"non-finite feature: {name}")
    if not str(features["type"]).strip():
        raise ValueError("empty feature: type")


def log_feature_contract() -> None:
    """Emit the contract once at startup for observability."""
    log_event("feature_contract_loaded", status="ok", fields=len(FEATURE_COLUMNS))
