"""Unit tests: Pydantic ingestion schemas (no database needed)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from fraud_platform.schemas.transaction import (
    VALID_TRANSACTION_TYPES,
    TransactionIn,
)


def _valid(**overrides):
    base = dict(
        transaction_id="TX-0001",
        step=10,
        type="TRANSFER",
        amount=5000.0,
        oldbalanceOrg=10000.0,
        newbalanceOrig=5000.0,
        oldbalanceDest=0.0,
        newbalanceDest=5000.0,
    )
    base.update(overrides)
    return TransactionIn(**base)


class TestTransactionIn:
    def test_valid_payload_parses(self):
        tx = _valid()
        assert tx.type == "TRANSFER"
        assert tx.amount == 5000.0

    def test_all_five_paysim_types_accepted(self):
        for t in sorted(VALID_TRANSACTION_TYPES):
            assert _valid(type=t).type == t

    def test_type_is_normalized_uppercase(self):
        assert _valid(type=" transfer ").type == "TRANSFER"

    def test_unknown_type_rejected(self):
        with pytest.raises(ValidationError):
            _valid(type="WIRE")

    def test_negative_amount_rejected(self):
        with pytest.raises(ValidationError):
            _valid(amount=-1.0)

    def test_negative_balance_rejected(self):
        with pytest.raises(ValidationError):
            _valid(oldbalanceOrg=-5.0)

    def test_malformed_transaction_id_rejected(self):
        with pytest.raises(ValidationError):
            _valid(transaction_id="bad id with spaces!")

    def test_missing_field_rejected(self):
        payload = _valid().model_dump()
        del payload["amount"]
        with pytest.raises(ValidationError):
            TransactionIn(**payload)

    def test_step_must_be_nonnegative(self):
        with pytest.raises(ValidationError):
            _valid(step=-1)
