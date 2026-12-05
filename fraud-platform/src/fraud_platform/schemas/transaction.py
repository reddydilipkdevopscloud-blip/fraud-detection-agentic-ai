"""Pydantic ingestion schemas.

The 7 raw PaySim fields match the existing fraud model's raw-input
contract (fraud_agent/fraud_tools.py derives the full 15-field serving
schema from exactly these fields). Validation is strict: unknown
transaction types, negative amounts and malformed identifiers are
rejected at the boundary (422), never persisted.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

#: PaySim transaction types — also exactly the types the existing
#: fraud_random_forest serving signature accepts.
VALID_TRANSACTION_TYPES = frozenset({"PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"})


class TransactionIn(BaseModel):
    """Ingest request body. `transaction_id` is the idempotency key:
    replays return the original record instead of duplicating it."""

    transaction_id: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9._:-]+$",
        description="Producer-supplied unique idempotency key",
    )
    step: int = Field(ge=0, le=1_000_000, description="PaySim simulation step")
    type: str = Field(description="PAYMENT | TRANSFER | CASH_OUT | CASH_IN | DEBIT")
    amount: float = Field(ge=0)
    oldbalanceOrg: float = Field(ge=0)
    newbalanceOrig: float = Field(ge=0)
    oldbalanceDest: float = Field(ge=0)
    newbalanceDest: float = Field(ge=0)
    nameOrig: Optional[str] = Field(None, max_length=64)
    nameDest: Optional[str] = Field(None, max_length=64)

    @field_validator("type")
    @classmethod
    def _valid_type(cls, value: str) -> str:
        normalized = value.strip().upper()
        if normalized not in VALID_TRANSACTION_TYPES:
            allowed = ", ".join(sorted(VALID_TRANSACTION_TYPES))
            raise ValueError(f"transaction type must be one of: {allowed}")
        return normalized


class TransactionOut(BaseModel):
    """Ingestion response. `duplicate=True` means an identical
    transaction_id was already ingested (idempotent replay, HTTP 200)."""

    model_config = ConfigDict(from_attributes=True)

    transaction_id: str
    type: str
    amount: float
    status: str
    duplicate: bool = False
    received_at: datetime

    @classmethod
    def from_record(cls, record, duplicate: bool = False) -> "TransactionOut":
        return cls(
            transaction_id=record.transaction_id,
            type=record.type,
            amount=record.amount,
            status=record.status,
            duplicate=duplicate,
            received_at=record.created_at,
        )
