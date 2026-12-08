"""Unit tests: investigation workflow with fakes (no DB, no network).

Covers: run-to-interrupt, resume with a human decision, invalid-decision
re-prompt, validation-error bypass, degraded LLM fallback, fabricated
citation filtering, and the CLEAR-requires-evidence guardrail."""

from __future__ import annotations

import json

from langgraph.checkpoint.memory import MemorySaver
from langgraph.types import Command

from fraud_platform.investigation.graph import build_workflow
from fraud_platform.investigation.reasoning import derive_recommendation

FRAUD_TX = {
    "step": 8,
    "type": "TRANSFER",
    "amount": 696818.48,
    "oldbalanceOrg": 639814.43,
    "newbalanceOrig": 0.0,
    "oldbalanceDest": 10455.28,
    "newbalanceDest": 2455385.38,
}

BENIGN_TX = {
    "step": 8,
    "type": "PAYMENT",
    "amount": 98.60,
    "oldbalanceOrg": 15000.0,
    "newbalanceOrig": 14901.40,
    "oldbalanceDest": 0.0,
    "newbalanceDest": 98.60,
}

DOC = {
    "chunk_id": "c1",
    "source": "fraud-guide.pdf",
    "chunk_text": "Origin accounts drained to zero by large transfers are a classic fraud pattern.",
}


def fake_retriever(query):
    return {"documents": [dict(DOC)], "sources": ["fraud-guide.pdf"]}


def empty_retriever(query):
    return {"documents": [], "sources": []}


class FakeLLM:
    """Returns a valid CorrelationResult JSON (a plain string works
    because invoke_structured falls back to str content)."""

    def __init__(self, alignment="consistent", proposed="ESCALATE", cite="c1", confidence=0.8):
        self.alignment = alignment
        self.proposed = proposed
        self.cite = cite
        self.confidence = confidence

    def invoke(self, prompt):
        return json.dumps(
            {
                "evidence_alignment": self.alignment,
                "supporting_evidence": (
                    [
                        {
                            "chunk_id": self.cite,
                            "source": "fraud-guide.pdf",
                            "relevance": "describes the detected pattern",
                        }
                    ]
                    if self.cite
                    else []
                ),
                "missing_information": ["transaction history"],
                "reasoning_notes": "indicators corroborate the model prediction",
                "proposed_action": self.proposed,
                "confidence": self.confidence,
            }
        )


class GarbageLLM:
    def invoke(self, prompt):
        return "not json at all"


def _workflow(llm=None, retriever=None):
    return build_workflow(
        llm_factory=lambda: llm or FakeLLM(),
        retriever=retriever or fake_retriever,
        checkpointer=MemorySaver(),
    )


def _fraud_initial():
    return {
        "investigation_id": "inv-test-1",
        "thread_id": "thread-1",
        "transaction_id": "TX-UNIT-1",
        "transaction_reference": "TX-UNIT-1",
        "transaction": dict(FRAUD_TX),
        "model_prediction": {"label": 1, "score": 0.66, "provider": "mock"},
        "prediction_status": "ok",
    }


def _config(thread_id):
    return {"configurable": {"thread_id": thread_id}, "recursion_limit": 25}


class TestWorkflowRun:
    def test_runs_to_human_interrupt_and_pauses(self):
        graph = _workflow()
        state = graph.invoke(_fraud_initial(), config=_config("t-run"))

        # Report assembled before the interrupt
        report = state["investigation_report"]
        assert report["recommended_action"] == "ESCALATE"
        assert report["requires_human_review"] is True
        names = [i["indicator"] for i in report["risk_indicators"]]
        assert "FULL_BALANCE_DRAIN" in names
        assert report["retrieval_status"] == "success"

        # Graph is PAUSED at human_approval — nothing auto-decided
        snap = graph.get_state(_config("t-run"))
        assert "human_approval" in snap.next
        assert "human_decision" not in state

    def test_resume_with_valid_decision_completes(self):
        graph = _workflow()
        cfg = _config("t-resume")
        graph.invoke(_fraud_initial(), config=cfg)

        state = graph.invoke(
            Command(resume={"decision": "DECLINE", "comments": "blocked"}),
            config=cfg,
        )
        assert state["human_decision"] == "DECLINE"
        assert state["reviewer_comments"] == "blocked"
        assert graph.get_state(cfg).next == ()

    def test_invalid_decision_reprompts_and_never_decides(self):
        graph = _workflow()
        cfg = _config("t-invalid")
        graph.invoke(_fraud_initial(), config=cfg)

        graph.invoke(Command(resume={"decision": "MAYBE"}), config=cfg)
        snap = graph.get_state(cfg)
        # Re-prompted and still paused — never auto-decided. langgraph >= 1.0
        # no longer lists a resumed node in snap.next; the pending interrupt
        # (invalid_decision payload) lives on the task instead. Assert BOTH
        # surfaces so the check holds on any langgraph version.
        paused_at_approval = "human_approval" in snap.next or any(
            t.name == "human_approval" and getattr(t, "interrupts", None)
            for t in snap.tasks
        )
        assert paused_at_approval  # re-prompted, still paused

        # A valid decision after the re-prompt still completes
        state = graph.invoke(
            Command(resume={"decision": "APPROVE", "comments": "ok"}), config=cfg
        )
        assert state["human_decision"] == "APPROVE"

    def test_validation_error_bypasses_analysis(self):
        graph = _workflow()
        initial = _fraud_initial()
        initial["transaction"] = {"step": 1}  # missing fields
        state = graph.invoke(initial, config=_config("t-invalid-input"))

        report = state["investigation_report"]
        assert report["degraded"] is True
        assert report["retrieval_status"] == "skipped"
        assert report["recommended_action"] == "INVESTIGATE"
        assert report["requires_human_review"] is True
        assert "invalid or missing transaction fields" in state["validation_error"]


class TestSafetyGuardrails:
    def test_degraded_llm_never_recommends_clear(self):
        graph = _workflow(llm=GarbageLLM())
        state = graph.invoke(_fraud_initial(), config=_config("t-degraded"))
        report = state["investigation_report"]
        assert report["degraded"] is True
        assert report["recommended_action"] in ("INVESTIGATE", "ESCALATE")
        assert report["recommended_action"] != "CLEAR"
        assert report["confidence"] <= 0.3  # degraded cap

    def test_fabricated_citations_are_dropped(self):
        graph = _workflow(llm=FakeLLM(cite="fabricated-chunk-99"))
        state = graph.invoke(_fraud_initial(), config=_config("t-citations"))
        report = state["investigation_report"]
        assert report["supporting_evidence"] == []
        assert report["evidence_sources"] == []

    def test_clear_requires_consistent_evidence(self):
        graph = _workflow()
        initial = _fraud_initial()
        initial["transaction"] = dict(BENIGN_TX)
        initial["model_prediction"] = {"label": 0, "score": 0.04, "provider": "mock"}
        state = graph.invoke(initial, config=_config("t-clear"))
        assert state["investigation_report"]["recommended_action"] == "CLEAR"
        assert state["requires_human_review"] is False

    def test_contradictory_alignment_blocks_clear(self):
        graph = _workflow(llm=FakeLLM(alignment="contradictory", proposed="CLEAR"))
        initial = _fraud_initial()
        initial["transaction"] = dict(BENIGN_TX)
        initial["model_prediction"] = {"label": 0, "score": 0.04, "provider": "mock"}
        state = graph.invoke(initial, config=_config("t-contradict"))
        report = state["investigation_report"]
        assert report["recommended_action"] == "INVESTIGATE"
        assert report["requires_human_review"] is True

    def test_empty_retrieval_blocks_clear(self):
        graph = _workflow(retriever=empty_retriever)
        initial = _fraud_initial()
        initial["transaction"] = dict(BENIGN_TX)
        initial["model_prediction"] = {"label": 0, "score": 0.04, "provider": "mock"}
        state = graph.invoke(initial, config=_config("t-empty"))
        report = state["investigation_report"]
        assert report["retrieval_status"] == "empty"
        assert report["recommended_action"] == "INVESTIGATE"


class TestDeterministicGuardrail:
    def test_model_positive_with_high_indicator_escalates(self):
        action, review, _ = derive_recommendation(
            prediction_label=1,
            indicators=[{"severity": "HIGH"}],
            retrieval_status="success",
            correlation={},
            degraded=False,
        )
        assert action == "ESCALATE" and review is True

    def test_degraded_and_model_positive_escalates(self):
        action, _, _ = derive_recommendation(
            prediction_label=1,
            indicators=[],
            retrieval_status="error",
            correlation={},
            degraded=True,
        )
        assert action == "ESCALATE"

    def test_clear_needs_support_alignment_and_health(self):
        ok, review, conf = derive_recommendation(
            prediction_label=0,
            indicators=[],
            retrieval_status="success",
            correlation={
                "evidence_alignment": "consistent",
                "supporting_evidence": [{"chunk_id": "c1"}],
                "confidence": 0.9,
            },
            degraded=False,
        )
        assert ok == "CLEAR" and review is False and conf == 0.9

        blocked, _, _ = derive_recommendation(
            prediction_label=0,
            indicators=[],
            retrieval_status="success",
            correlation={
                "evidence_alignment": "consistent",
                "supporting_evidence": [],
                "confidence": 0.9,
            },
            degraded=False,
        )
        assert blocked == "INVESTIGATE"
