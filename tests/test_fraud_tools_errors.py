"""Regression tests for the fraud_tools.py except-handler bug.

Bug (fixed 2026-12-02): fraud_prediction has an input parameter named
`type` (part of the model's public input contract) which SHADOWS the
Python builtin. The except handler used `type(e).__name__`, so whenever
the Model Serving call raised, the handler itself raised a SECOND
exception (TypeError: 'str' object is not callable) that masked the
real serving error. The fix uses `builtins.type(e).__name__`.

All tests are fully MOCKED — the Model Serving endpoint
currently does not exist in the workspace (deleted), so no live
calls are made. Mocked tests; not live integration tests.
"""

import math
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# fraud_tools is imported lazily inside each test so collection order
# never matters.

VALID_INPUTS = {
    "step": 10,
    "type": "TRANSFER",
    "amount": 1000.0,
    "oldbalanceOrg": 500.0,
    "newbalanceOrig": 0.0,
    "oldbalanceDest": 0.0,
    "newbalanceDest": 1000.0,
}


class _StubServing:
    """Stub workspace client: serving_endpoints facade records calls."""

    def __init__(self, response=None, exc=None):
        self._response = response
        self._exc = exc
        self.calls = []

    @property
    def serving_endpoints(self):
        return self

    def query(self, name, dataframe_records):
        self.calls.append({"name": name, "records": dataframe_records})
        if self._exc is not None:
            raise self._exc
        return self._response


def _invoke(monkeypatch, client):
    """Invoke the tool with a stubbed workspace client (auto-restored)."""
    import fraud_tools as ft

    monkeypatch.setattr(ft, "get_workspace_client", lambda: client)
    return ft.fraud_prediction.invoke(dict(VALID_INPUTS))


def _invoke_with(monkeypatch, client, **overrides):
    import fraud_tools as ft

    monkeypatch.setattr(ft, "get_workspace_client", lambda: client)
    inputs = {**VALID_INPUTS, **overrides}
    return ft.fraud_prediction.invoke(inputs)


def test_successful_prediction_returns_response_string(monkeypatch):
    response = SimpleNamespace(predictions=[0.0])
    client = _StubServing(response=response)
    result = _invoke(monkeypatch, client)
    assert "predictions" in result
    assert len(client.calls) == 1
    # served under the configured endpoint name
    from config import FRAUD_MODEL_ENDPOINT

    assert client.calls[0]["name"] == FRAUD_MODEL_ENDPOINT


def test_endpoint_unavailable_error_not_masked_by_second_exception(monkeypatch):
    # ConnectionError = endpoint unavailable. The handler must return
    # a safe message with the REAL exception class name and must NOT
    # raise a second TypeError (the original shadowing bug).
    exc = ConnectionError("endpoint host unreachable")
    result = _invoke(monkeypatch, _StubServing(exc=exc))
    assert isinstance(result, str)
    assert "ConnectionError" in result


def test_authentication_failure_returns_safe_error(monkeypatch):
    exc = PermissionError("invalid credentials")
    result = _invoke(monkeypatch, _StubServing(exc=exc))
    assert isinstance(result, str)
    assert "PermissionError" in result
    # the underlying error message (never the credentials) is not leaked
    assert "invalid credentials" not in result


def test_invalid_transaction_type_rejected_before_serving_call(monkeypatch):
    client = _StubServing()
    result = _invoke_with(monkeypatch, client, type="WIRE")
    assert "Invalid transaction type" in result
    # no serving call was made for invalid input
    assert client.calls == []


def test_negative_amount_rejected_before_serving_call(monkeypatch):
    client = _StubServing()
    result = _invoke_with(monkeypatch, client, amount=-5.0)
    assert "cannot be negative" in result
    assert client.calls == []


def test_unexpected_serving_response_does_not_raise(monkeypatch):
    # A malformed/unexpected response object must be stringified safely.
    result = _invoke(monkeypatch, _StubServing(response=None))
    assert isinstance(result, str)


def test_error_handling_never_raises_second_exception(monkeypatch):
    # The core regression: with ANY exception from serving, the tool
    # must return a string (never propagate a secondary TypeError).
    for exc in (
        ConnectionError("x"),
        TimeoutError("x"),
        PermissionError("x"),
        RuntimeError("x"),
        ValueError("x"),
    ):
        result = _invoke(monkeypatch, _StubServing(exc=exc))
        assert isinstance(result, str), f"handler raised for {exc!r}"
        assert type(exc).__name__ in result


def test_payload_is_exact_15_field_model_contract(monkeypatch):
    """Feature engineering regression: the derived 15-field payload
    must match the served model's input schema exactly."""
    client = _StubServing(response=SimpleNamespace(predictions=[1.0]))
    _invoke(monkeypatch, client)
    record = client.calls[0]["records"][0]

    assert set(record.keys()) == {
        "step", "type", "amount",
        "oldbalanceOrg", "newbalanceOrig",
        "oldbalanceDest", "newbalanceDest",
        "is_transfer", "is_cash_out", "is_payment",
        "log_amount", "amount_to_old_balance_ratio",
        "origin_balance_change", "destination_balance_change",
        "origin_balance_mismatch",
    }
    assert len(record) == 15
    # original v1 feature formulas, byte-for-byte semantics
    assert record["type"] == "TRANSFER"
    assert record["is_transfer"] == 1.0
    assert record["is_cash_out"] == 0.0
    assert record["is_payment"] == 0.0
    assert record["log_amount"] == pytest.approx(math.log1p(1000.0))
    assert record["amount_to_old_balance_ratio"] == pytest.approx(1000.0 / 500.0)
    assert record["origin_balance_change"] == pytest.approx(500.0 - 0.0)
    assert record["destination_balance_change"] == pytest.approx(1000.0 - 0.0)
    assert record["origin_balance_mismatch"] == pytest.approx(abs(500.0 - 1000.0 - 0.0))


def test_ratio_guarded_when_old_balance_zero(monkeypatch):
    client = _StubServing(response=SimpleNamespace(predictions=[0.0]))
    _invoke_with(monkeypatch, client, oldbalanceOrg=0.0, amount=100.0)
    record = client.calls[0]["records"][0]
    # guarded division: 0.0, not ZeroDivisionError
    assert record["amount_to_old_balance_ratio"] == 0.0