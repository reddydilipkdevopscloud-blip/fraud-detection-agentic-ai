"""Integration tests: resilience (Phase 11).

Outage behavior at the PIPELINE level: a scoring outage must fail
CLOSED (never approve), and the full worker→investigation→human chain
must survive an in-process run end to end."""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}

FRAUDY = {
    "step": 8,
    "type": "TRANSFER",
    "amount": 696818.48,
    "oldbalanceOrg": 639814.43,
    "newbalanceOrig": 0.0,
    "oldbalanceDest": 10455.28,
    "newbalanceDest": 2455385.38,
    "nameOrig": "C-res-1",
    "nameDest": "C-res-2",
}


class _OutageProvider:
    """Simulates the model-serving endpoint being down."""

    def score(self, payload):  # noqa: ARG002
        from fraud_platform.scoring.base import ScoringError

        raise ScoringError("endpoint_unreachable")


def _fake_facts():
    import json

    correlation = {
        "aligned": False,
        "explanation": "Origin account drained to zero by a single large transfer.",
        "evidence": [
            {"chunk_id": "c1", "source": "fraud-guide.pdf", "relevance": 0.9}
        ],
    }

    class FakeLLM:
        def invoke_structured(self, _prompt, _schema):
            return correlation

        def invoke(self, _prompt, _config=None):
            return type("R", (), {"content": json.dumps(correlation)})()

    def retriever(_query):
        return {
            "documents": [
                {"chunk_id": "c1", "source": "fraud-guide.pdf", "chunk_text": "drain pattern"}
            ],
            "sources": ["fraud-guide.pdf"],
        }

    return FakeLLM(), retriever


class TestCheckpointerLifecycle:
    """Final-remediation pass: connection lifecycle, concurrent
    workflows, and cross-process resume."""

    def test_concurrent_workflows_and_cross_process_resume(
        self, client, clean_db, db_engine
    ):
        """Two investigations processed CONCURRENTLY (two threads, two
        owned checkpointer connections, SKIP LOCKED splits the rows);
        then both resumed with FRESH checkpointer connections (what
        another process would do) after the writers' connections were
        closed — proving durable checkpoint recovery survives the
        connection lifecycle fix."""
        import threading

        from sqlalchemy import select

        from fraud_platform.common.config import Settings
        from fraud_platform.investigation import (
            process_pending_investigations,
            resume_investigation,
        )
        from fraud_platform.models.entities import Investigation, TransactionRecord
        from fraud_platform.worker import process_pending

        session_factory = client.app.state.session_factory
        settings = Settings(checkpoint_backend="postgres")

        # Two fraudy transactions → two PENDING investigations
        for tx_id in ("TX-RES-3", "TX-RES-4"):
            payload = {"transaction_id": tx_id, **FRAUDY}
            assert (
                client.post("/v1/transactions", json=payload, headers=HEADERS).status_code
                == 201
            )
        stats = process_pending(session_factory)
        assert stats.dispatched == 2

        fake_llm, retriever = _fake_facts()
        outcomes = []

        def run_batch():
            # NO checkpointer injected: the service builds one (owned)
            # and MUST close it when the batch finishes.
            result = process_pending_investigations(
                session_factory,
                llm_factory=lambda: fake_llm,
                retriever=retriever,
                settings=settings,
            )
            outcomes.append(result)

        threads = [threading.Thread(target=run_batch) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=120)
        assert not any(t.is_alive() for t in threads)

        # SKIP LOCKED split the rows: no double-claim, none skipped.
        assert sum(o.claimed for o in outcomes) == 2
        assert sum(o.reported for o in outcomes) == 2
        assert sum(o.failed for o in outcomes) == 0

        session = session_factory()
        try:
            invs = (
                session.execute(
                    select(Investigation).where(
                        Investigation.status == "AWAITING_REVIEW"
                    )
                )
                .scalars()
                .all()
            )
            ours = sorted(invs, key=lambda i: i.thread_id)
            assert len(ours) == 2, f"expected 2 fresh investigations, saw {len(ours)}"
            assert len({i.thread_id for i in ours}) == 2  # distinct threads
        finally:
            session.close()

        # "Cross-process" resume: brand-new checkpointer connections,
        # different decisions per investigation.
        results = {}
        for inv, decision in zip(ours, ("APPROVE", "DECLINE"), strict=True):
            result = resume_investigation(
                session_factory,
                thread_id=inv.thread_id,
                decision=decision,
                reviewer="concurrency@example.com",
                comments=f"parallel batch decision {decision}",
                settings=settings,  # no checkpointer → builds + closes its own
            )
            results[inv.thread_id] = (result, decision)

        for _thread_id, (result, decision) in results.items():
            assert result["outcome"] == "decided", result
            assert result["decision"] == decision

        session = session_factory()
        try:
            statuses = set()
            for inv in ours:
                row = session.execute(
                    select(Investigation).where(
                        Investigation.thread_id == inv.thread_id
                    )
                ).scalar_one()
                assert row.status == "COMPLETED"
                statuses.add(session.get(TransactionRecord, row.transaction_id).status)
            assert statuses == {"APPROVED", "DECLINED"}
        finally:
            session.close()

        # Checkpoint cleanup (thread-scoped, guarded)
        from sqlalchemy import text

        for inv in ours:
            for table in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
                with db_engine.begin() as connection:
                    guarded = connection.execute(
                        text("SELECT to_regclass(:t) IS NOT NULL AS exists_"),
                        {"t": f"public.{table}"},
                    ).scalar_one()
                    if guarded:
                        connection.execute(
                            text(f"DELETE FROM {table} WHERE thread_id = :tid"),  # noqa: S608
                            {"tid": inv.thread_id},
                        )

    def test_close_checkpointer_is_safe_noop_for_memory(self):
        from langgraph.checkpoint.memory import MemorySaver

        from fraud_platform.investigation.graph import close_checkpointer

        saver = MemorySaver()
        close_checkpointer(saver)  # must not raise


class TestScoringOutage:
    def test_outage_fails_closed_never_approves(self, client, clean_db, db_engine):
        from sqlalchemy import select

        from fraud_platform.models.entities import Investigation, TransactionRecord
        from fraud_platform.worker import run_transaction_pipeline

        payload = {"transaction_id": "TX-RES-1", **FRAUDY}
        assert (
            client.post("/v1/transactions", json=payload, headers=HEADERS).status_code
            == 201
        )

        outcome = run_transaction_pipeline(
            "TX-RES-1", client.app.state.session_factory, provider=_OutageProvider()
        )

        # Fail-closed: outage can only HOLD, never clear or approve.
        assert outcome["outcome"] == "HOLD"
        assert outcome["status"] == "ON_HOLD"

        session = client.app.state.session_factory()
        try:
            tx = session.execute(
                select(TransactionRecord).where(
                    TransactionRecord.transaction_id == "TX-RES-1"
                )
            ).scalar_one()
            assert tx.status != "APPROVED"
            assert tx.status == "ON_HOLD"
            # Held transactions still get a human look
            inv = (
                session.execute(
                    select(Investigation).where(Investigation.transaction_id == tx.id)
                )
                .scalars()
                .all()
            )
            assert len(inv) == 1 and inv[0].status == "PENDING"
        finally:
            session.close()


class TestFullChainEndToEnd:
    def test_ingest_worker_investigation_human_decision(self, client, clean_db, db_engine):
        """In-process E2E: API ingest → inline worker pipeline (mock
        scoring) → LangGraph investigation to the human interrupt →
        human DECLINE → COMPLETED + DECLINED + audit trail."""
        from sqlalchemy import select

        from fraud_platform.common.config import Settings
        from fraud_platform.investigation import (
            process_pending_investigations,
            resume_investigation,
        )
        from fraud_platform.investigation.graph import build_checkpointer
        from fraud_platform.models.entities import AuditEvent, Decision, Investigation, TransactionRecord
        from fraud_platform.worker import process_pending

        payload = {"transaction_id": "TX-RES-2", **FRAUDY}
        assert (
            client.post("/v1/transactions", json=payload, headers=HEADERS).status_code
            == 201
        )

        # Worker (inline mode: same claim path, no broker needed)
        stats = process_pending(client.app.state.session_factory)
        assert stats.dispatched == 1

        # Investigation workflow runs to the human interrupt
        fake_llm, retriever = _fake_facts()
        settings = Settings(checkpoint_backend="postgres")
        checkpointer = build_checkpointer(settings)
        reported = process_pending_investigations(
            client.app.state.session_factory,
            llm_factory=lambda: fake_llm,
            retriever=retriever,
            checkpointer=checkpointer,
            settings=settings,
        )
        assert reported.reported == 1

        session = client.app.state.session_factory()
        try:
            inv = session.execute(
                select(Investigation).where(
                    Investigation.status == "AWAITING_REVIEW"
                )
            ).scalar_one()
            thread_id = inv.thread_id
            assert (inv.report or {}).get("recommended_action") in {
                "ESCALATE",
                "INVESTIGATE",
                "CLEAR",
            }
        finally:
            session.close()

        # Human makes the final call
        result = resume_investigation(
            client.app.state.session_factory,
            thread_id=thread_id,
            decision="DECLINE",
            reviewer="resilience@example.com",
            comments="drain pattern confirmed",
            checkpointer=checkpointer,
            settings=settings,
        )
        assert result == {
            "outcome": "decided",
            "decision": "DECLINE",
            "transaction_status": "DECLINED",
        }

        session = client.app.state.session_factory()
        try:
            inv = session.execute(
                select(Investigation).where(Investigation.thread_id == thread_id)
            ).scalar_one()
            assert inv.status == "COMPLETED"
            tx = session.get(TransactionRecord, inv.transaction_id)
            assert tx.status == "DECLINED"
            decision = session.execute(
                select(Decision).where(Decision.investigation_id == inv.id)
            ).scalar_one()
            assert decision.decision == "DECLINE"
            actions = (
                session.execute(
                    select(AuditEvent.action)
                    .where(AuditEvent.entity_id == inv.id)
                    .order_by(AuditEvent.created_at)
                )
                .scalars()
                .all()
            )
            assert "investigation.reported" in actions
            assert "investigation.decided" in actions
        finally:
            session.close()

        # Checkpoint cleanup (thread-scoped)
        from sqlalchemy import text

        for table in (
            "checkpoints",
            "checkpoint_blobs",
            "checkpoint_writes",
        ):
            with db_engine.begin() as connection:
                guarded = connection.execute(
                    text(
                        "SELECT to_regclass(:t) IS NOT NULL AS exists_"
                    ),
                    {"t": f"public.{table}"},
                ).scalar_one()
                if guarded:
                    connection.execute(
                        text(f"DELETE FROM {table} WHERE thread_id = :tid"),  # noqa: S608
                        {"tid": thread_id},
                    )


class TestCheckpointCleanupAfterDecision:
    """A final human decision must remove the thread's langgraph
    checkpoint rows: the thread can never be resumed again, so leaving
    them grows the checkpoint tables without bound."""

    def test_decision_cleans_checkpoint_rows(self, client, clean_db, db_engine):
        from sqlalchemy import select, text

        from fraud_platform.common.config import Settings
        from fraud_platform.investigation import (
            process_pending_investigations,
            resume_investigation,
        )
        from fraud_platform.models.entities import Investigation
        from fraud_platform.worker import process_pending

        session_factory = client.app.state.session_factory
        settings = Settings(checkpoint_backend="postgres")

        payload = {"transaction_id": "TX-RES-CP", **FRAUDY}
        assert (
            client.post("/v1/transactions", json=payload, headers=HEADERS).status_code
            == 201
        )
        assert process_pending(session_factory).dispatched == 1

        fake_llm, retriever = _fake_facts()
        # No checkpointer injected: the service builds (and closes) its
        # own — the production beat/API lifecycle.
        out = process_pending_investigations(
            session_factory,
            llm_factory=lambda: fake_llm,
            retriever=retriever,
            settings=settings,
        )
        assert out.reported == 1

        session = session_factory()
        try:
            inv = session.execute(
                select(Investigation).where(
                    Investigation.status == "AWAITING_REVIEW"
                )
            ).scalar_one()
            thread_id = inv.thread_id
        finally:
            session.close()

        # The paused thread HAS durable checkpoint rows
        with db_engine.begin() as c:
            before = c.execute(
                text("SELECT count(*) FROM checkpoints WHERE thread_id = :t"),
                {"t": thread_id},
            ).scalar_one()
        assert before > 0

        # Final decision — again no injected checkpointer (production path)
        result = resume_investigation(
            session_factory,
            thread_id=thread_id,
            decision="ESCALATE",
            reviewer="cleanup@example.com",
            comments="final",
            settings=settings,
        )
        assert result["outcome"] == "decided"

        # Every checkpoint row for the thread is gone
        for table in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
            with db_engine.begin() as c:
                guarded = c.execute(
                    text("SELECT to_regclass(:t) IS NOT NULL AS exists_"),
                    {"t": f"public.{table}"},
                ).scalar_one()
                assert guarded, f"checkpoint table {table} missing"
                n = c.execute(
                    text(f"SELECT count(*) FROM {table} WHERE thread_id = :t"),  # noqa: S608
                    {"t": thread_id},
                ).scalar_one()
                assert n == 0, f"{table} still holds {n} rows for a decided thread"

        # And the decision itself is intact
        session = session_factory()
        try:
            row = session.execute(
                select(Investigation).where(Investigation.thread_id == thread_id)
            ).scalar_one()
            assert row.status == "COMPLETED"
        finally:
            session.close()
