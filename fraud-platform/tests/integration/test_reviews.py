"""Integration tests: reviewer API + console (Phase 9) vs Lakebase PG.

Full HITL over HTTP: ingest → worker HOLD → workflow report →
GET queue/detail → POST human decision (resume from PG checkpoint) →
duplicate 409 · invalid 400 · auth fail-closed · history · /console."""

from __future__ import annotations

import os

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": "test-api-key-1"}  # ingestion key
# C1: reviewer routes require the SEPARATE reviewer key set; the
# conftest app maps it to the identity "alice@example.com".
REVIEWER_HEADERS = {"X-API-Key": "test-reviewer-key-1"}

FRAUD = dict(
    transaction_id="TX-REV-1",
    step=8,
    type="TRANSFER",
    amount=696818.48,
    oldbalanceOrg=639814.43,
    newbalanceOrig=0.0,
    oldbalanceDest=10455.28,
    newbalanceDest=2455385.38,
)


def _count(db_engine, sql, params=None):
    with db_engine.connect() as conn:
        return conn.execute(text(sql), params or {}).scalar_one()


def _fakes():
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
                    "chunk_text": "Balance drains are a fraud pattern.",
                }
            ],
            "sources": ["fraud-guide.pdf"],
        }

    return (lambda: FakeLLM()), retriever


def _cleanup_checkpoints(db_engine, thread_id):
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


@pytest.fixture()
def prepared_case(client, app, db_engine):
    """Ingest fraud → worker HOLD → workflow report → AWAITING_REVIEW.
    Returns (investigation_id, thread_id). The app's decision route
    resumes via the same durable PG checkpointer."""
    db_url = os.environ.get("FRAUD_DATABASE_URL")
    if not db_url:
        pytest.skip("FRAUD_DATABASE_URL not set")

    from fraud_platform.common.config import Settings
    from fraud_platform.investigation import process_pending_investigations
    from fraud_platform.investigation.graph import build_checkpointer
    from fraud_platform.worker import process_pending

    llm_factory, retriever = _fakes()
    assert (
        client.post("/v1/transactions", json=FRAUD, headers=HEADERS).status_code
        == 201
    )
    process_pending(app.state.session_factory, settings=Settings())

    pg_settings = Settings(checkpoint_backend="postgres", database_url=db_url)
    cp = build_checkpointer(pg_settings)
    app.state.review_checkpointer = cp
    stats = process_pending_investigations(
        app.state.session_factory,
        llm_factory=llm_factory,
        retriever=retriever,
        checkpointer=cp,
        settings=pg_settings,
    )
    assert stats.reported == 1

    row = db_engine.connect().execute(
        text(
            "SELECT i.id::text AS id, i.thread_id "
            "FROM investigations i "
            "JOIN transactions t ON i.transaction_id = t.id "
            "WHERE t.transaction_id = 'TX-REV-1'"
        )
    ).mappings().one()
    yield dict(row)
    _cleanup_checkpoints(db_engine, row["thread_id"])


class TestReviewerApi:
    def test_queue_lists_awaiting_review(self, client, prepared_case):
        r = client.get("/v1/reviews", headers=REVIEWER_HEADERS)
        assert r.status_code == 200
        entries = [e for e in r.json()["queue"] if e["transaction_id"] == "TX-REV-1"]
        assert len(entries) == 1
        entry = entries[0]
        assert entry["investigation_id"] == prepared_case["id"]
        assert entry["recommended_action"] == "ESCALATE"
        assert entry["risk_band"] == "HIGH"

    def test_detail_returns_report_and_audit(self, client, prepared_case):
        r = client.get(
            f"/v1/reviews/{prepared_case['id']}", headers=REVIEWER_HEADERS
        )
        assert r.status_code == 200
        body = r.json()
        assert body["status"] == "AWAITING_REVIEW"
        assert body["report"]["recommended_action"] == "ESCALATE"
        assert body["transaction"]["transaction_id"] == "TX-REV-1"
        assert body["decision"] is None
        actions = [e["action"] for e in body["audit_trail"]]
        assert "investigation.reported" in actions
        assert set(body["valid_decisions"]) == {"APPROVE", "DECLINE", "ESCALATE"}

    def test_decision_decides_and_persists(self, client, app, db_engine, prepared_case):
        r = client.post(
            f"/v1/reviews/{prepared_case['id']}/decision",
            headers=REVIEWER_HEADERS,
            json={
                "decision": "DECLINE",
                "reviewer": "alice@example.com",
                "comments": "confirmed drain pattern",
            },
        )
        assert r.status_code == 200
        assert r.json() == {
            "outcome": "decided",
            "decision": "DECLINE",
            "transaction_status": "DECLINED",
        }

        row = db_engine.connect().execute(
            text(
                "SELECT i.status AS inv, d.decision, d.reviewer, t.status AS tx "
                "FROM investigations i "
                "JOIN decisions d ON d.investigation_id = i.id "
                "JOIN transactions t ON i.transaction_id = t.id "
                "WHERE i.id::text = :iid"
            ),
            {"iid": prepared_case["id"]},
        ).mappings().one()
        assert row["inv"] == "COMPLETED" and row["tx"] == "DECLINED"
        assert row["decision"] == "DECLINE" and row["reviewer"] == "alice@example.com"
        assert _count(
            db_engine,
            "SELECT count(*) FROM audit_events WHERE action = 'investigation.decided' "
            "AND details->>'transaction_id' = 'TX-REV-1'",
        ) == 1

        # history reflects the human decision + the advisory recommendation
        hist = client.get(
            "/v1/reviews/history", headers=REVIEWER_HEADERS
        ).json()["history"]
        mine = [h for h in hist if h["transaction_id"] == "TX-REV-1"]
        assert len(mine) == 1 and mine[0]["reviewer"] == "alice@example.com"
        assert mine[0]["ai_recommended"] == "ESCALATE"

    def test_duplicate_decision_rejected_409(self, client, prepared_case):
        payload = {"decision": "DECLINE", "reviewer": "alice@example.com"}
        first = client.post(
            f"/v1/reviews/{prepared_case['id']}/decision",
            headers=REVIEWER_HEADERS,
            json=payload,
        )
        assert first.status_code == 200
        second = client.post(
            f"/v1/reviews/{prepared_case['id']}/decision",
            headers=REVIEWER_HEADERS,
            json={"decision": "APPROVE", "reviewer": "mallory@example.com"},
        )
        assert second.status_code == 409
        assert second.json()["detail"]["outcome"] == "duplicate"

    def test_legacy_reviewer_field_cannot_spoof_audit_identity(
        self, client, app, db_engine, prepared_case
    ):
        """C1: body.reviewer is IGNORED — Decision.reviewer and the audit
        actor come from the authenticated reviewer key identity
        ("alice@example.com"), even when the request claims someone
        else."""
        r = client.post(
            f"/v1/reviews/{prepared_case['id']}/decision",
            headers=REVIEWER_HEADERS,
            json={"decision": "APPROVE", "reviewer": "mallory@example.com"},
        )
        assert r.status_code == 200
        row = _count(
            db_engine,
            "SELECT d.reviewer FROM decisions d JOIN investigations i "
            "ON d.investigation_id = i.id "
            "WHERE i.id = :id",
            {"id": prepared_case["id"]},
        )
        assert row == "alice@example.com"  # authenticated identity, not body
        actor = _count(
            db_engine,
            "SELECT a.actor FROM audit_events a WHERE a.entity_id = :id "
            "AND a.action = 'investigation.decided'",
            {"id": prepared_case["id"]},
        )
        assert actor == "alice@example.com"

    def test_invalid_decision_and_reviewer_rejected(self, client, prepared_case):
        bad = client.post(
            f"/v1/reviews/{prepared_case['id']}/decision",
            headers=REVIEWER_HEADERS,
            json={"decision": "MAYBE", "reviewer": "alice@example.com"},
        )
        assert bad.status_code == 400
        assert bad.json()["detail"]["outcome"] == "invalid_decision"

        # C1 contract change: reviewer identity is authenticated, so a
        # blank legacy body field no longer blocks the decision — it is
        # simply ignored (identity = key owner, see spoof test above).
        blank = client.post(
            f"/v1/reviews/{prepared_case['id']}/decision",
            headers=REVIEWER_HEADERS,
            json={"decision": "APPROVE", "reviewer": "   "},
        )
        assert blank.status_code == 200
        assert blank.json()["outcome"] == "decided"

    def test_unknown_and_malformed_ids_404(self, client, prepared_case):
        assert (
            client.get(
                "/v1/reviews/00000000-0000-0000-0000-000000000000",
                headers=REVIEWER_HEADERS,
            ).status_code
            == 404
        )
        assert (
            client.get("/v1/reviews/not-a-uuid", headers=REVIEWER_HEADERS).status_code
            == 404
        )

    def test_auth_fail_closed(self, client, prepared_case):
        assert client.get("/v1/reviews").status_code == 401  # no key
        assert (
            client.get("/v1/reviews", headers={"X-API-Key": "wrong"}).status_code
            == 403
        )
        # C1 role separation: the INGESTION key is not a reviewer key.
        assert (
            client.get("/v1/reviews", headers=HEADERS).status_code == 403
        )
        assert (
            client.post(
                f"/v1/reviews/{prepared_case['id']}/decision",
                headers={"X-API-Key": "wrong"},
                json={"decision": "APPROVE", "reviewer": "x"},
            ).status_code
            == 403
        )

    def test_console_served(self, client, prepared_case):
        r = client.get("/console")
        assert r.status_code == 200
        assert "text/html" in r.headers["content-type"]
        # XSS-safe by construction: the console never ASSIGNS innerHTML
        # (the word may appear in the security comment; the property
        # write ".innerHTML" must not)
        assert ".innerHTML" not in r.text
