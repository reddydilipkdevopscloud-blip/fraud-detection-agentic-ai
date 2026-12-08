"""Versioned Kafka event schemas (v1 JSON envelope).

Every message on every fraud.* topic shares one envelope:

    {
      "event_id":       "<uuid4>",                # dedup identity
      "event_type":     "fraud.transactions.raw",
      "schema_version": 1,
      "occurred_at":    "<ISO-8601 UTC>",
      "producer":       "paysim-producer",
      "data":           { ...typed payload... }
    }

Design rules (docs/KAFKA-INTEGRATION.md):
  * transaction_id is the Kafka message KEY on transaction-lifecycle
    topics (per-transaction partition ordering). event_id identifies
    the event (dedup); transaction_id is the business idempotency key
    the existing database already enforces via unique constraints.
  * Payloads carry transaction data ONLY — never credentials, tokens,
    secrets or ground-truth fraud labels. Bounded fields keep
    malformed producer input from flooding logs or the database.
  * schema_version is verified on consume; unknown versions or types
    are rejected with a bounded reason and dead-lettered — never
    guessed at.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .topics import (
    DECISIONS,
    DLQ,
    INVESTIGATIONS,
    PREDICTIONS,
    RAW,
    VALIDATED,
    is_known_topic,
)

EVENT_SCHEMA_VERSION = 1
_MAX_REASON = 64
_MAX_PRODUCER = 32


class EventValidationError(ValueError):
    """Rejection of a malformed/unsupported event, with a bounded
    reason that is safe for logs and DLQ payloads."""

    def __init__(self, reason: str) -> None:
        bounded = str(reason)[:_MAX_REASON]
        super().__init__(bounded)
        self.reason = bounded


class RawTransactionPayload(BaseModel):
    """fraud.transactions.raw data: the exact existing POST
    /v1/transactions contract (transaction_id + raw PaySim fields)
    plus event lineage. source_dataset distinguishes historical PaySim
    rows from synthetic traffic; ground-truth fraud labels are NEVER
    part of the event."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str = Field(min_length=1, max_length=64)
    step: int = Field(ge=0)
    type: str = Field(min_length=1, max_length=16)
    amount: float = Field(ge=0)
    oldbalanceOrg: float
    newbalanceOrig: float
    oldbalanceDest: float
    newbalanceDest: float
    nameOrig: Optional[str] = Field(default=None, max_length=64)
    nameDest: Optional[str] = Field(default=None, max_length=64)
    source_dataset: Literal["paysim-historical", "paysim-synthetic"]
    source_run_id: Optional[str] = Field(default=None, max_length=64)


class ValidatedPayload(BaseModel):
    """fraud.transactions.validated data: outcome of handing the event to
    the existing ingestion entry point."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str = Field(min_length=1, max_length=64)
    outcome: Literal["ingested", "duplicate"]
    status_code: int = Field(ge=200, le=299)


class PredictionPayload(BaseModel):
    """fraud.predictions.completed data: one Model Serving response as
    recorded by the existing model_predictions audit trail."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str = Field(min_length=1, max_length=64)
    provider: str = Field(min_length=1, max_length=16)
    label: Optional[int] = None
    probability: Optional[float] = None
    model_name: Optional[str] = Field(default=None, max_length=128)
    model_version: Optional[str] = Field(default=None, max_length=32)
    latency_ms: Optional[float] = None


class InvestigationPayload(BaseModel):
    """fraud.investigations.triggered data: one existing LangGraph
    investigation entering the HITL review queue."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str = Field(min_length=1, max_length=64)
    thread_id: Optional[str] = Field(default=None, max_length=64)
    status: str = Field(min_length=1, max_length=32)
    requires_human_review: bool = True


class DecisionPayload(BaseModel):
    """fraud.decisions.completed data: one human HITL decision."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str = Field(min_length=1, max_length=64)
    decision: Literal["APPROVE", "DECLINE", "ESCALATE"]
    reviewer: str = Field(min_length=1, max_length=255)


class DLQPayload(BaseModel):
    """fraud.transactions.dlq data: bounded reason + lineage for the
    operator to replay/fix. Never carries the raw offending payload."""

    model_config = ConfigDict(extra="forbid")

    original_topic: str = Field(min_length=1, max_length=64)
    original_event_id: Optional[str] = Field(default=None, max_length=64)
    reason: str = Field(min_length=1, max_length=_MAX_REASON)
    attempts: int = Field(ge=0)


_PAYLOAD_BY_TYPE: dict[str, type[BaseModel]] = {
    RAW: RawTransactionPayload,
    VALIDATED: ValidatedPayload,
    PREDICTIONS: PredictionPayload,
    INVESTIGATIONS: InvestigationPayload,
    DECISIONS: DecisionPayload,
    DLQ: DLQPayload,
}

#: Request fields forwarded to the existing ingestion entry point.
#: Anything else on the event is metadata, not transaction data, and is
#: stripped before delivery — the existing API contract is unchanged.
REQUEST_FIELDS = (
    "transaction_id",
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "nameOrig",
    "nameDest",
)

_ENVELOPE_FIELDS = (
    "event_id",
    "event_type",
    "schema_version",
    "occurred_at",
    "producer",
    "data",
)


def build_event(
    event_type: str,
    producer: str,
    data: dict,
    *,
    event_id: str | None = None,
    occurred_at: str | None = None,
) -> dict:
    """Build one validated envelope; payload errors fail at build time
    so a producer can never emit an event the consumer would reject."""
    if not is_known_topic(event_type):
        raise EventValidationError(f"unknown event type: {event_type}")
    try:
        _PAYLOAD_BY_TYPE[event_type].model_validate(data)
    except ValidationError as exc:
        reason = str(exc.errors()[0]["msg"])
        raise EventValidationError(f"invalid {event_type} payload: {reason}") from None
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": EVENT_SCHEMA_VERSION,
        "occurred_at": occurred_at or datetime.now(timezone.utc).isoformat(),
        "producer": producer[:_MAX_PRODUCER],
        "data": data,
    }


def encode_event(event: dict) -> bytes:
    """Canonical wire bytes (stable key order, no whitespace)."""
    return json.dumps(event, separators=(",", ":"), sort_keys=True).encode("utf-8")


def validate_event(raw: bytes | str | dict, *, expected_type: str | None = None) -> dict:
    """Parse and validate one raw message; returns the envelope with a
    payload-model-validated ``data`` dict.

    Raises EventValidationError with a bounded reason for anything
    malformed, unknown, or future-versioned (schema evolution is
    explicit: consumers reject versions they do not know).
    """
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise EventValidationError("event is not valid UTF-8") from None
    if isinstance(raw, str):
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            raise EventValidationError("event is not valid JSON") from None
    else:
        event = raw
    if not isinstance(event, dict):
        raise EventValidationError("event is not a JSON object")

    for field_name in _ENVELOPE_FIELDS:
        if field_name not in event:
            raise EventValidationError(f"missing field: {field_name}")

    try:
        uuid.UUID(str(event["event_id"]))
    except (ValueError, TypeError):
        raise EventValidationError("event_id is not a UUID") from None

    event_type = event["event_type"]
    if not isinstance(event_type, str) or not is_known_topic(event_type):
        raise EventValidationError(f"unknown event type: {str(event_type)[:32]}")
    if expected_type is not None and event_type != expected_type:
        raise EventValidationError(f"unexpected event type: {event_type[:48]}")

    if event["schema_version"] != EVENT_SCHEMA_VERSION:
        raise EventValidationError(f"unsupported schema_version: {event['schema_version']!r}")

    try:
        datetime.fromisoformat(str(event["occurred_at"]))
    except ValueError:
        raise EventValidationError("occurred_at is not ISO-8601") from None

    try:
        validated = _PAYLOAD_BY_TYPE[event_type].model_validate(event["data"])
    except ValidationError as exc:
        reason = str(exc.errors()[0]["msg"])
        raise EventValidationError(f"invalid payload: {reason}") from None

    return {**event, "data": validated.model_dump()}
