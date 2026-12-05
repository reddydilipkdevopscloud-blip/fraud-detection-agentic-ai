"""PaySim source reader: CSV rows -> FastAPI request payloads.

Reads the exported PaySim sample (data/paysim_sample.csv, drawn from
fraud_detection.gold.fraud_features_v2) or any PaySim-shaped CSV
(e.g. /Volumes/fraud_detection/bronze/paysim_landing/paysim.csv).

Rows are converted into the exact TransactionIn JSON contract (the 7
raw fields). transaction_id is DETERMINISTIC: a SHA-256 digest of the
row content, prefixed with the run id. Replaying the same source file
twice therefore replays the SAME ids — the API's idempotency returns
them as duplicates instead of double-ingesting, which is exactly how
an external banking application with at-least-once delivery behaves.
"""

from __future__ import annotations

import csv
import hashlib
from dataclasses import dataclass
from pathlib import Path

CSV_HEADER = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
]


def _float(value: str | None) -> float:
    return float(value) if value not in ("", None) else 0.0


@dataclass(frozen=True)
class PaySimRow:
    """One raw PaySim record (7 raw fields + ground-truth labels).

    is_fraud / is_flagged_fraud are NEVER sent to the API — the model
    must not see labels. They stay available for offline analysis.
    """

    step: int
    type: str
    amount: float
    name_orig: str | None
    oldbalance_org: float
    newbalance_orig: float
    name_dest: str | None
    oldbalance_dest: float
    newbalance_dest: float
    is_fraud: int = 0
    is_flagged_fraud: int = 0


def load_paysim_csv(path: str | Path) -> list[PaySimRow]:
    """Load valid rows; malformed rows are skipped and counted."""
    rows: list[PaySimRow] = []
    skipped = 0
    with open(path, newline="", encoding="utf-8") as handle:
        for record in csv.DictReader(handle):
            try:
                rows.append(
                    PaySimRow(
                        step=int(record["step"]),
                        type=record["type"].strip().upper(),
                        amount=float(record["amount"]),
                        name_orig=record.get("nameOrig") or None,
                        oldbalance_org=_float(record.get("oldbalanceOrg")),
                        newbalance_orig=_float(record.get("newbalanceOrig")),
                        name_dest=record.get("nameDest") or None,
                        oldbalance_dest=_float(record.get("oldbalanceDest")),
                        newbalance_dest=_float(record.get("newbalanceDest")),
                        is_fraud=int(record.get("isFraud") or 0),
                        is_flagged_fraud=int(record.get("isFlaggedFraud") or 0),
                    )
                )
            except (KeyError, TypeError, ValueError):
                skipped += 1
    if not rows:
        raise ValueError(f"no valid PaySim rows found in {path}")
    if skipped:
        from ..common.logging import log_event

        log_event("simulator_rows_skipped", status="warn", count=skipped, source=str(path))
    return rows


def transaction_id_for(row: PaySimRow, run_id: str = "PAYSIM") -> str:
    """Deterministic idempotency key from row content (16 hex chars)."""
    digest = hashlib.sha256(
        "|".join(
            [
                run_id,
                str(row.step),
                row.type,
                f"{row.amount:.2f}",
                row.name_orig or "",
                f"{row.oldbalance_org:.2f}",
                f"{row.newbalance_orig:.2f}",
                row.name_dest or "",
                f"{row.oldbalance_dest:.2f}",
                f"{row.newbalance_dest:.2f}",
            ]
        ).encode("utf-8")
    ).hexdigest()[:16]
    return f"{run_id}-{digest}"


def row_to_request(row: PaySimRow, run_id: str = "PAYSIM") -> dict:
    """Map one PaySim row to the POST /v1/transactions JSON body."""
    return {
        "transaction_id": transaction_id_for(row, run_id),
        "step": row.step,
        "type": row.type,
        "amount": row.amount,
        "oldbalanceOrg": row.oldbalance_org,
        "newbalanceOrig": row.newbalance_orig,
        "oldbalanceDest": row.oldbalance_dest,
        "newbalanceDest": row.newbalance_dest,
        "nameOrig": row.name_orig,
        "nameDest": row.name_dest,
    }
