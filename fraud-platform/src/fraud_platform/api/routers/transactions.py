"""Transaction ingestion endpoints.

POST /v1/transactions   ingest one transaction — idempotent on the
                        producer-supplied transaction_id (unique index
                        + IntegrityError race guard). New rows: 201,
                        replays: 200 with duplicate=true.
GET  /v1/transactions/{transaction_id}

Idempotency is database-enforced, not just checked: a unique index on
transactions.transaction_id makes concurrent duplicates impossible; a
racing request that loses the insert gets the winner's record back.

Every successful ingest atomically writes three things in ONE commit:
the transaction record, an audit event, and a transactional-outbox
message for the Phase-6 relay.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ...models.entities import AuditEvent, TransactionRecord
from ...outbox.writer import build_transaction_ingested_event
from ...schemas.transaction import TransactionIn, TransactionOut
from ..auth import require_api_key
from ..deps import get_db
from ..metrics import TRANSACTIONS_INGESTED

router = APIRouter(
    prefix="/v1",
    tags=["transactions"],
    dependencies=[Depends(require_api_key)],
)


def _find(session: Session, transaction_id: str) -> TransactionRecord | None:
    return session.execute(
        select(TransactionRecord).where(
            TransactionRecord.transaction_id == transaction_id
        )
    ).scalar_one_or_none()


@router.post("/transactions", status_code=201)
def ingest_transaction(
    body: TransactionIn,
    session: Session = Depends(get_db),
):
    # Idempotent replay: return the original record (HTTP 200).
    existing = _find(session, body.transaction_id)
    if existing is not None:
        return JSONResponse(
            status_code=200,
            content=TransactionOut.from_record(existing, duplicate=True).model_dump(
                mode="json"
            ),
        )

    record = TransactionRecord(
        transaction_id=body.transaction_id,
        step=body.step,
        type=body.type,
        amount=body.amount,
        oldbalance_org=body.oldbalanceOrg,
        newbalance_orig=body.newbalanceOrig,
        oldbalance_dest=body.oldbalanceDest,
        newbalance_dest=body.newbalanceDest,
        name_orig=body.nameOrig,
        name_dest=body.nameDest,
        payload=body.model_dump(),
        status="RECEIVED",
    )
    session.add(record)
    try:
        # Flush assigns record.id (python-side uuid default) and lets the
        # unique index reject racing duplicates here, not at commit.
        session.flush()
    except IntegrityError:
        session.rollback()
        winner = _find(session, body.transaction_id)
        if winner is None:  # pragma: no cover - defensive
            raise HTTPException(status_code=409, detail="Conflicting transaction_id.") from None
        return JSONResponse(
            status_code=200,
            content=TransactionOut.from_record(winner, duplicate=True).model_dump(
                mode="json"
            ),
        )

    # Same-transaction side effects (atomic with the record itself).
    session.add(
        AuditEvent(
            entity_type="transaction",
            entity_id=record.id,
            action="transaction.ingested",
            actor="api-client",
            details={
                "transaction_id": body.transaction_id,
                "type": body.type,
                "amount": body.amount,
            },
        )
    )
    session.add(build_transaction_ingested_event(record))

    # Commit BEFORE the response: FastAPI runs yield-dependency teardown
    # after the response is sent, so relying on get_db's commit would let
    # a client receive the 201 before the row is durable (observed as a
    # count race in the Phase 3 E2E test). Committing here makes the ack
    # a durability guarantee; get_db's commit-on-success is then a no-op
    # second commit of an empty transaction, and any exception before this
    # point still triggers get_db's rollback — atomic outbox intact.
    session.commit()

    TRANSACTIONS_INGESTED.inc()
    return TransactionOut.from_record(record, duplicate=False)


@router.get("/transactions/{transaction_id}", response_model=TransactionOut)
def get_transaction(transaction_id: str, session: Session = Depends(get_db)):
    record = _find(session, transaction_id)
    if record is None:
        raise HTTPException(status_code=404, detail="Transaction not found.")
    return TransactionOut.from_record(record, duplicate=False)
