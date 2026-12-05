"""Transactional-outbox writer.

The outbox row is inserted in the SAME database transaction as the
business record (the single commit lives in api/deps.py:get_db), so a
crash can never persist the transaction without its event or vice
versa. The relay that dispatches PENDING rows to Redis/Celery arrives
in Phase 6 — until then rows accumulate harmlessly with status=PENDING.

Payload contains the 7 raw PaySim fields (the model's raw-input
contract) — no PII beyond the bounded nameOrig/nameDest lengths.
"""

from __future__ import annotations

from ..models.entities import OutboxMessage, TransactionRecord


def build_transaction_ingested_event(record: TransactionRecord) -> OutboxMessage:
    return OutboxMessage(
        aggregate_type="transaction",
        aggregate_id=record.id,
        event_type="transaction.ingested",
        payload={
            "transaction_id": record.transaction_id,
            "step": record.step,
            "type": record.type,
            "amount": record.amount,
            "oldbalanceOrg": record.oldbalance_org,
            "newbalanceOrig": record.newbalance_orig,
            "oldbalanceDest": record.oldbalance_dest,
            "newbalanceDest": record.newbalance_dest,
            "status": record.status,
        },
        status="PENDING",
    )
