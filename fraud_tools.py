"""Fraud prediction tool backed by the fraud-detection-serving endpoint.

Takes 7 raw PaySim transaction fields, derives the engineered features,
and sends the exact 15-field input contract required by the served
model fraud_detection.ml_models.fraud_random_forest v1.
"""

import builtins
import math

import audit
from langchain_core.tools import tool

from config import FRAUD_MODEL_ENDPOINT, VALID_TRANSACTION_TYPES, get_workspace_client


@tool("fraud_prediction")
def fraud_prediction(
    step: float,
    type: str,
    amount: float,
    oldbalanceOrg: float,
    newbalanceOrig: float,
    oldbalanceDest: float,
    newbalanceDest: float,
) -> str:
    """
    Predict whether a PaySim transaction is fraudulent.
    Provide the raw transaction values: step, type, amount,
    oldbalanceOrg, newbalanceOrig, oldbalanceDest, newbalanceDest.
    """

    # Validate inputs
    transaction_type = type.strip().upper()

    if transaction_type not in VALID_TRANSACTION_TYPES:
        # Audit: the request never reaches the endpoint; the rejection
        # is still durably recorded (no inference happened).
        audit.record_event(
            "transaction", "serving.skipped_invalid_type",
            details={"reason": "invalid_transaction_type"},
        )
        return f"Invalid transaction type: {type}"

    if amount < 0:
        audit.record_event(
            "transaction", "serving.skipped_invalid_amount",
            details={"reason": "negative_amount"},
        )
        return "Invalid transaction: amount cannot be negative."

    # Original v1 feature engineering formulas
    is_transfer = 1.0 if transaction_type == "TRANSFER" else 0.0
    is_cash_out = 1.0 if transaction_type == "CASH_OUT" else 0.0
    is_payment = 1.0 if transaction_type == "PAYMENT" else 0.0

    log_amount = math.log1p(amount)

    amount_to_old_balance_ratio = (
        amount / oldbalanceOrg if oldbalanceOrg > 0 else 0.0
    )

    origin_balance_change = oldbalanceOrg - newbalanceOrig

    destination_balance_change = newbalanceDest - oldbalanceDest

    origin_balance_mismatch = abs(
        oldbalanceOrg - amount - newbalanceOrig
    )

    # Exact 15-field model input contract
    payload = {
        "step": float(step),
        "type": transaction_type,
        "amount": float(amount),
        "oldbalanceOrg": float(oldbalanceOrg),
        "newbalanceOrig": float(newbalanceOrig),
        "oldbalanceDest": float(oldbalanceDest),
        "newbalanceDest": float(newbalanceDest),
        "is_transfer": float(is_transfer),
        "is_cash_out": float(is_cash_out),
        "is_payment": float(is_payment),
        "log_amount": float(log_amount),
        "amount_to_old_balance_ratio": float(
            amount_to_old_balance_ratio
        ),
        "origin_balance_change": float(origin_balance_change),
        "destination_balance_change": float(
            destination_balance_change
        ),
        "origin_balance_mismatch": float(
            origin_balance_mismatch
        ),
    }

    # Call existing Databricks Model Serving endpoint
    # (observability: latency + status only — no transaction data logged;
    #  audit: EVERY serving request gets a durable PostgreSQL record —
    #  success or failure — in the existing fraud-platform database)
    import time as _time
    from observability import log_tool_call

    raw_args = {
        "step": step,
        "type": type,
        "amount": amount,
        "oldbalanceOrg": oldbalanceOrg,
        "newbalanceOrig": newbalanceOrig,
        "oldbalanceDest": oldbalanceDest,
        "newbalanceDest": newbalanceDest,
    }

    # Audit ordering (FK chain): the transaction row first, then the
    # inflight serving record — BEFORE the endpoint call, so a crash
    # mid-request still leaves a visible audit trail. Both are
    # idempotent upserts (thread_id / request_id keys).
    audit.record_transaction(raw_args)
    audit_request_id = audit.record_serving_request(
        payload, endpoint=FRAUD_MODEL_ENDPOINT
    )

    started = _time.perf_counter()
    try:
        response = get_workspace_client().serving_endpoints.query(
            name=FRAUD_MODEL_ENDPOINT,
            dataframe_records=[payload],
        )

        latency_ms = (_time.perf_counter() - started) * 1000.0
        log_tool_call("model_serving", latency_ms, status="success")
        audit.record_serving_response(
            audit_request_id, response, latency_ms
        )
        return str(response)

    except Exception as e:
        # NOTE: this function has a parameter named `type` (the transaction
        # type - part of the model's public input contract), which SHADOWS
        # the builtin. Always use builtins.type() in this scope - calling
        # plain type(e) here raised a second TypeError ("'str' object is not
        # callable") that masked the real serving error. Regression-tested
        # in tests/test_fraud_tools_errors.py.
        latency_ms = (_time.perf_counter() - started) * 1000.0
        log_tool_call(
            "model_serving",
            latency_ms,
            status="error",
            error=builtins.type(e).__name__,
        )
        # Audit: failed inference requests are recorded too — the
        # inflight row is completed with status='error' + error_class.
        audit.record_serving_response(
            audit_request_id, None, latency_ms,
            error_class=builtins.type(e).__name__,
        )
        return f"Fraud prediction endpoint error: {builtins.type(e).__name__}"
