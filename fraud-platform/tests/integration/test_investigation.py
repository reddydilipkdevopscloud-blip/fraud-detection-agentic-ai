"""Integration tests: full HITL chain vs Lakebase PG (Phase 7).

ingest -> worker (score/decide/HOLD + investigations row) -> LangGraph
workflow to the human interrupt -> report persisted (AWAITING_REVIEW)
-> human resume (DECLINE) -> Decision row + transaction status + audit.
Plus duplicate-decision rejection and the durable PG checkpointer
(resume from a FRESH checkpointer instance — i.e. another process)."""

from __future__ import annotations

import os

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}

FRAUD = dict(
    transaction_id="TX-INV-1",
    step=8,
    type="TRANSFER",
    amount=696818.48,
    oldbalanceOrg=639814.43,
    newbalanceOrig=0.0,
    oldbalanceDest=10455.28,
    newbalanceDest=2455385.38,
)

FRAUD2 = dict(FRAUD, transaction_id="TX-INV-2")


def _count(db_engine, sql, params=None):
    with db_engine.connect() as conn:
        return conn.execute(text(sql), params or {}).scalar_one()


def _settings(**kw):
    from fraud_platform.common.config import Settings

    return Settings(**kw)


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
                    "chunk_text": "Balance drains followed by large transfers are a classic fraud pattern.",
                }
            ],
            "sources": ["fraud-guide.pdf"],
        }

    return (lambda: FakeLLM()), retriever


def _ingest_and_investigate(client, app, tx):
    """Ingest -> worker decision -> return the investigations row dict."""
    from fraud_platform.worker import process_pending

    assert client.post("/v1/transactions", json=tx, headers=HEADERS).status_code == 201
    process_pending(app.state.session_factory, settings=_settings())
    with app.state.session_factory() as session:
        row = session.execute(
            text(
                "SELECT i.id::text AS id, i.thread_id, i.status "
                "FROM investigations i "
                "JOIN transactions t ON i.transaction_id = t.id "
                "WHERE t.transaction_id = :txid"
            ),
            {"txid": tx["transaction_id"]},
        ).mappings().one()
        return dict(row)


def _cleanup_checkpoints(db_engine, thread_id):
    """Delete checkpoint rows for one test thread. Real investigation
    checkpoints are never touched. Checks table existence first —
    DELETE FROM a missing table errors at parse time."""
    for table in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
        with db_engine.connect() as conn:
            exists = conn.execute(
                text("SELECT to_regclass(:t) IS NOT NULL"), {"t": table}
            ).scalar_one()
        if exists:
            with db_engine.begin() as conn:
                conn.execute(
                    text(f"DELETE FROM {table} WHERE thread_id = :tid"),
                    {"tid": thread_id},
                )


class TestHumanInTheLoopChain:
    def test_full_chain_decision_persisted(self, client, app, db_engine):
        llm_factory, retriever = _fakes()
        inv = _ingest_and_investigate(client, app, FRAUD)
        assert inv["status"] == "PENDING"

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
            settings=_settings(),
        )
        assert stats.claimed == 1 and stats.reported == 1 and stats.failed == 0

        # Report persisted on the investigation row
        row = db_engine.connect().execute(
            text(
                "SELECT i.status, i.recommended_action, i.requires_human_review, "
                "i.report IS NOT NULL AS has_report, t.status AS tx_status "
                "FROM investigations i "
                "JOIN transactions t ON i.transaction_id = t.id "
                "WHERE i.thread_id = :tid"
            ),
            {"tid": inv["thread_id"]},
        ).mappings().one()
        assert row["status"] == "AWAITING_REVIEW"
        assert row["recommended_action"] == "ESCALATE"  # label=1 + HIGH drain
        assert row["has_report"] and row["tx_status"] == "ON_HOLD"
        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE action = 'investigation.reported' "
            "AND details->>'transaction_id' = 'TX-INV-1'",
        ) == 1

        # HUMAN decision (DECLINE) — resume from the SAME in-process
        # checkpointer (the cross-process variant uses PG, next test)
        outcome = resume_investigation(
            app.state.session_factory,
            thread_id=inv["thread_id"],
            decision="DECLINE",
            reviewer="alice@example.com",
            comments="blocked: balance drain pattern",
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp,
            settings=_settings(),
        )
        assert outcome["outcome"] == "decided"

        row = db_engine.connect().execute(
            text(
                "SELECT i.status, d.decision, d.reviewer, t.status AS tx_status "
                "FROM investigations i "
                "JOIN transactions t ON i.transaction_id = t.id "
                "LEFT JOIN decisions d ON d.investigation_id = i.id "
                "WHERE i.thread_id = :tid"
            ),
            {"tid": inv["thread_id"]},
        ).mappings().one()
        assert row["status"] == "COMPLETED"
        assert row["decision"] == "DECLINE" and row["reviewer"] == "alice@example.com"
        assert row["tx_status"] == "DECLINED"
        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE action = 'investigation.decided' "
            "AND details->>'transaction_id' = 'TX-INV-1'",
        ) == 1

    def test_pg_checkpointer_cross_process_resume(self, client, app, db_engine):
        db_url = os.environ.get("FRAUD_DATABASE_URL")
        if not db_url:
            pytest.skip("FRAUD_DATABASE_URL not set")

        llm_factory, retriever = _fakes()
        inv = _ingest_and_investigate(client, app, FRAUD2)

        from fraud_platform.investigation import (
            process_pending_investigations,
            resume_investigation,
        )
        from fraud_platform.investigation.graph import build_checkpointer

        pg_settings = _settings(
            checkpoint_backend="postgres", database_url=db_url
        )
        cp_a = build_checkpointer(pg_settings)

        stats = process_pending_investigations(
            app.state.session_factory,
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp_a,
            settings=pg_settings,
        )
        assert stats.reported == 1

        # ...and resumes in "process B" with a FRESH PG checkpointer.
        cp_b = build_checkpointer(pg_settings)
        outcome = resume_investigation(
            app.state.session_factory,
            thread_id=inv["thread_id"],
            decision="DECLINE",
            reviewer="bob@example.com",
            comments="cross-process resume verified",
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp_b,
            settings=pg_settings,
        )
        assert outcome["outcome"] == "decided"

        row = db_engine.connect().execute(
            text(
                "SELECT i.status, d.decision, d.reviewer, t.status AS tx_status "
                "FROM investigations i "
                "JOIN transactions t ON i.transaction_id = t.id "
                "LEFT JOIN decisions d ON d.investigation_id = i.id "
                "WHERE i.thread_id = :tid"
            ),
            {"tid": inv["thread_id"]},
        ).mappings().one()
        assert row["status"] == "COMPLETED"
        assert row["decision"] == "DECLINE" and row["reviewer"] == "bob@example.com"
        assert row["tx_status"] == "DECLINED"
        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE action = 'investigation.decided' "
            "AND details->>'transaction_id' = 'TX-INV-2'",
        ) == 1

        _cleanup_checkpoints(db_engine, inv["thread_id"])

    def test_duplicate_decision_rejected(self, client, app, db_engine):
        db_url = os.environ.get("FRAUD_DATABASE_URL")
        if not db_url:
            pytest.skip("FRAUD_DATABASE_URL not set")

        llm_factory, retriever = _fakes()
        inv = _ingest_and_investigate(client, app, dict(FRAUD, transaction_id="TX-INV-3"))

        from fraud_platform.investigation import (
            process_pending_investigations,
            resume_investigation,
        )
        from fraud_platform.investigation.graph import build_checkpointer

        pg_settings = _settings(checkpoint_backend="postgres", database_url=db_url)
        cp = build_checkpointer(pg_settings)
        process_pending_investigations(
            app.state.session_factory,
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp,
            settings=pg_settings,
        )
        first = resume_investigation(
            app.state.session_factory,
            thread_id=inv["thread_id"],
            decision="APPROVE",
            reviewer="carol@example.com",
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp,
            settings=pg_settings,
        )
        assert first["outcome"] == "decided"

        second = resume_investigation(
            app.state.session_factory,
            thread_id=inv["thread_id"],
            decision="DECLINE",
            reviewer="mallory@example.com",
            llm_factory=llm_factory,
            retriever=retriever,
            checkpointer=cp,
            settings=pg_settings,
        )
        assert second["outcome"] == "duplicate"
        assert second["decision"] == "APPROVE"  # first decision stands

        # Exactly ONE decision row — duplicates never double-record
        assert _count(
            db_engine,
            "SELECT count(*) FROM decisions d "
            "JOIN investigations i ON d.investigation_id = i.id "
            "WHERE i.thread_id = :tid",
            {"tid": inv["thread_id"]},
        ) == 1

        _cleanup_checkpoints(db_engine, inv["thread_id"])

    def test_invalid_resume_inputs_are_rejected(self, client, app):
        from fraud_platform.investigation import resume_investigation

        sf = app.state.session_factory
        r1 = resume_investigation(
            sf, thread_id="whatever", decision="MAYBE", reviewer="alice"
        )
        assert r1["outcome"] == "invalid_decision"

        r2 = resume_investigation(
            sf, thread_id="whatever", decision="APPROVE", reviewer="  "
        )
        assert r2["outcome"] == "missing_reviewer"

        r3 = resume_investigation(
            sf, thread_id="inv-does-not-exist", decision="APPROVE", reviewer="alice"
        )
        assert r3["outcome"] == "unknown_thread"
