"""Integration tests: serving-audit lifecycle vs real PostgreSQL.

Covers the additive audit-persistence contract on the EXISTING tables
(no new tables, no duplicate audit systems):

1. Successful scoring records a full serving-audit row — request
   durably recorded BEFORE the model call, outcome attached after.
2. A crash mid-scoring leaves the pending request row as durable
   evidence (never a silent gap); a re-drive creates a NEW attempt
   row and the interrupted one is preserved as history.
3. A scoring failure finalizes the SAME row (status='error').
4. A human decision records previous/new status on both the Decision
   row and the investigation.decided audit event.
5. The monitor API exposes the audit lifecycle fields.
6. /metrics exposes the pending-inference gauge.
"""

from __future__ import annotations

import pytest
from sqlalchemy import select, text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}

BENIGN = dict(
    transaction_id="TX-AUDIT-1",
    step=8,
    type="PAYMENT",
    amount=98.60,
    oldbalanceOrg=15000.0,
    newbalanceOrig=14901.40,
    oldbalanceDest=0.0,
    newbalanceDest=98.60,
)

FRAUD = dict(
    transaction_id="TX-AUDIT-4",
    step=8,
    type="TRANSFER",
    amount=696818.48,
    oldbalanceOrg=639814.43,
    newbalanceOrig=0.0,
    oldbalanceDest=10455.28,
    newbalanceDest=2455385.38,
)


class CrashyProvider:
    """Simulates a process crash DURING scoring: the request row was
    already durably committed (status='pending') when the provider
    died. score_and_decide only catches ScoringError, so this raises
    through — exactly like a real crash."""

    name = "serving"

    def score(self, transaction):
        raise RuntimeError("simulated crash during scoring")


class DeadProvider:
    """Serving endpoint unavailable — ScoringError, fail-closed."""

    name = "serving"

    def score(self, transaction):
        from fraud_platform.scoring import ScoringError

        raise ScoringError("endpoint_unavailable")


def _score_with(app, transaction_id: str, provider):
    """Run score_and_decide for an ingested transaction with the given
    provider (mirrors the worker pipeline's scoring step)."""
    from fraud_platform.common.config import get_settings
    from fraud_platform.decision import RiskPolicy, score_and_decide
    from fraud_platform.models.entities import TransactionRecord

    settings = get_settings()
    session = app.state.session_factory()
    try:
        record = session.execute(
            select(TransactionRecord).where(
                TransactionRecord.transaction_id == transaction_id
            )
        ).scalar_one()
        decision, status = score_and_decide(
            session, record, provider, RiskPolicy.from_settings(settings)
        )
        session.commit()
        return decision, status
    finally:
        session.close()


def _crash_mid_score(app, transaction_id: str) -> None:
    """Crash mid-scoring (pending row already committed durably)."""
    from fraud_platform.common.config import get_settings
    from fraud_platform.decision import RiskPolicy, score_and_decide
    from fraud_platform.models.entities import TransactionRecord

    session = app.state.session_factory()
    try:
        record = session.execute(
            select(TransactionRecord).where(
                TransactionRecord.transaction_id == transaction_id
            )
        ).scalar_one()
        with pytest.raises(RuntimeError):
            score_and_decide(
                session,
                record,
                CrashyProvider(),
                RiskPolicy.from_settings(get_settings()),
            )
    finally:
        session.close()


def _predictions(db_engine, transaction_id: str) -> list:
    with db_engine.connect() as conn:
        return conn.execute(
            text(
                "SELECT p.status, p.provider, p.request_id, p.error_class, "
                "p.serving_endpoint, p.source_dataset, "
                "p.request_timestamp, p.response_timestamp, p.updated_at "
                "FROM model_predictions p "
                "JOIN transactions t ON p.transaction_id = t.id "
                "WHERE t.transaction_id = :txid "
                "ORDER BY p.created_at"
            ),
            {"txid": transaction_id},
        ).mappings().all()


def _mock_provider():
    """The default mock provider (traceable as mock, no live calls)."""
    from fraud_platform.common.config import get_settings
    from fraud_platform.scoring import get_provider

    return get_provider(get_settings())


def _fakes():
    """Fake LLM + retriever (never contact live Databricks)."""
    import json

    class FakeLLM:
        def invoke(self, prompt):
            return json.dumps(
                {
                    "evidence_alignment": "consistent",
                    "supporting_evidence": [
                        {
                            "chunk_id": "c1",
                            "source": "fraud-guide.pdf",
                            "relevance": "describes the pattern",
                        }
                    ],
                    "missing_information": [],
                    "reasoning_notes": "indicators corroborate",
                    "proposed_action": "ESCALATE",
                    "confidence": 0.8,
                }
            )

    def retriever(query):
        return {
            "documents": [
                {
                    "chunk_id": "c1",
                    "source": "fraud-guide.pdf",
                    "chunk_text": "Balance drains followed by large transfers "
                    "are a classic fraud pattern.",
                }
            ],
            "sources": ["fraud-guide.pdf"],
        }

    return (lambda: FakeLLM()), retriever


class TestServingAuditLifecycle:
    def test_success_records_full_serving_audit(self, client, app, db_engine):
        assert (
            client.post("/v1/transactions", json=BENIGN, headers=HEADERS).status_code
            == 201
        )
        decision, status = _score_with(app, "TX-AUDIT-1", _mock_provider())
        assert decision.action == "AUTO_CLEAR"
        assert status == "AUTO_CLEARED"

        rows = _predictions(db_engine, "TX-AUDIT-1")
        assert len(rows) == 1
        row = rows[0]
        assert row["status"] == "ok"
        assert row["provider"] == "mock"
        # One row carries BOTH sides of the lifecycle: the request...
        assert row["request_id"]
        assert row["request_timestamp"] is not None
        # ...and the response attached to the SAME row
        assert row["response_timestamp"] is not None
        assert row["request_timestamp"] <= row["response_timestamp"]
        assert row["updated_at"] is not None
        # Mock flow — endpoint/dataset are NULL, never fabricated
        assert row["serving_endpoint"] is None
        assert row["source_dataset"] is None

    def test_crash_mid_scoring_leaves_pending_evidence(
        self, client, app, db_engine
    ):
        tx = dict(BENIGN, transaction_id="TX-AUDIT-2")
        assert client.post("/v1/transactions", json=tx, headers=HEADERS).status_code == 201

        _crash_mid_score(app, "TX-AUDIT-2")

        # A FRESH connection sees the request row — durable evidence of
        # the interrupted inference, not a silent gap.
        rows = _predictions(db_engine, "TX-AUDIT-2")
        assert len(rows) == 1
        assert rows[0]["status"] == "pending"
        assert rows[0]["request_id"]
        assert rows[0]["request_timestamp"] is not None
        assert rows[0]["response_timestamp"] is None
        with db_engine.connect() as conn:
            tx_status = conn.execute(
                text(
                    "SELECT status FROM transactions "
                    "WHERE transaction_id = 'TX-AUDIT-2'"
                )
            ).scalar_one()
        assert tx_status == "RECEIVED"  # re-drive is possible

        # Re-drive with the working mock provider: a NEW attempt row;
        # the interrupted one is preserved as history.
        decision, status = _score_with(app, "TX-AUDIT-2", _mock_provider())
        assert status == "AUTO_CLEARED"
        rows = _predictions(db_engine, "TX-AUDIT-2")
        assert len(rows) == 2
        assert {row["status"] for row in rows} == {"pending", "ok"}

    def test_scoring_error_finalizes_same_row(self, client, app, db_engine):
        tx = dict(BENIGN, transaction_id="TX-AUDIT-3")
        assert client.post("/v1/transactions", json=tx, headers=HEADERS).status_code == 201

        decision, status = _score_with(app, "TX-AUDIT-3", DeadProvider())
        assert decision.action == "HOLD"
        assert status == "ON_HOLD"  # fail-closed

        rows = _predictions(db_engine, "TX-AUDIT-3")
        # finalize updates the SAME pending row — exactly one attempt
        assert len(rows) == 1
        row = rows[0]
        assert row["status"] == "error"
        assert row["provider"] == "error"
        assert row["error_class"] == "endpoint_unavailable"
        assert row["request_id"]
        assert row["response_timestamp"] is not None

    def test_human_decision_records_status_transitions(
        self, client, app, db_engine
    ):
        llm_factory, retriever = _fakes()
        assert (
            client.post("/v1/transactions", json=FRAUD, headers=HEADERS).status_code
            == 201
        )

        from fraud_platform.common.config import Settings
        from fraud_platform.worker import process_pending

        process_pending(app.state.session_factory, settings=Settings())

        from langgraph.checkpoint.memory import MemorySaver

        from fraud_platform.investigation import (
            process_pending_investigations,
            resume_investigation,
        )

        cp = MemorySaver()
        stats = process_pending_investigations(
            app.state.session_factory,
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp,
            settings=Settings(),
        )
        assert stats.reported == 1

        with app.state.session_factory() as session:
            thread_id = session.execute(
                text(
                    "SELECT i.thread_id FROM investigations i "
                    "JOIN transactions t ON i.transaction_id = t.id "
                    "WHERE t.transaction_id = 'TX-AUDIT-4'"
                )
            ).scalar_one()

        outcome = resume_investigation(
            app.state.session_factory,
            thread_id=thread_id,
            decision="DECLINE",
            reviewer="alice@example.com",
            comments="audit transition test",
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp,
            settings=Settings(),
        )
        assert outcome["outcome"] == "decided"

        with db_engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT d.previous_status, d.new_status, "
                    "t.status AS tx_status, d.reviewer "
                    "FROM decisions d "
                    "JOIN investigations i ON d.investigation_id = i.id "
                    "JOIN transactions t ON i.transaction_id = t.id "
                    "WHERE t.transaction_id = 'TX-AUDIT-4'"
                )
            ).mappings().one()
            audit = conn.execute(
                text(
                    "SELECT details FROM audit_events "
                    "WHERE action = 'investigation.decided' "
                    "AND details->>'transaction_id' = 'TX-AUDIT-4'"
                )
            ).scalar_one()
        # Decision row: the authoritative TRANSACTION transition
        assert row["previous_status"] == "ON_HOLD"
        assert row["new_status"] == "DECLINED"
        assert row["tx_status"] == "DECLINED"
        assert row["reviewer"] == "alice@example.com"
        # Audit event: the investigation-level transition
        assert audit["previous_status"] == "AWAITING_REVIEW"
        assert audit["new_status"] == "COMPLETED"

    def test_monitor_exposes_serving_audit_fields(self, client, app, db_engine):
        tx = dict(BENIGN, transaction_id="TX-AUDIT-5")
        assert client.post("/v1/transactions", json=tx, headers=HEADERS).status_code == 201
        _score_with(app, "TX-AUDIT-5", _mock_provider())

        response = client.get("/v1/monitor/recent?limit=50", headers=HEADERS)
        assert response.status_code == 200
        entry = next(
            item
            for item in response.json()["transactions"]
            if item["transaction_id"] == "TX-AUDIT-5"
        )
        prediction = entry["prediction"]
        assert prediction["available"] is True
        assert prediction["status"] == "ok"
        assert prediction["request_id"]
        assert prediction["request_timestamp"]
        assert prediction["response_timestamp"]

    def test_metrics_exposes_pending_gauge(self, client, app, db_engine):
        tx = dict(BENIGN, transaction_id="TX-AUDIT-6")
        assert client.post("/v1/transactions", json=tx, headers=HEADERS).status_code == 201
        _crash_mid_score(app, "TX-AUDIT-6")

        body = client.get("/metrics").text
        assert "fraud_model_predictions_pending" in body
        for line in body.splitlines():
            if line.startswith("fraud_model_predictions_pending "):
                assert float(line.split()[-1]) >= 1.0
                break
        else:
            pytest.fail("fraud_model_predictions_pending gauge not exposed")
