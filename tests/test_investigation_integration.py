"""Phase 2A integration tests: complete parent HITL graph with the
investigation subgraph wired in (thin wrapper).

All dependencies are MOCKED/INJECTED (fake assistant LLM, stub
fraud_prediction tool with the same 7-arg contract, fake subgraph
LLM/retriever, fake parent retriever, MemorySaver checkpointer) —
these are NOT live integration tests. The fraud serving endpoint
does not exist and no Databricks resource is contacted.

Covers the approved Phase 2A matrix: pure-RAG regression + outage
fallback, exactly-once prediction, evidence reuse, retrieval budget,
HITL pause for CLEAR/INVESTIGATE/ESCALATE and every failure mode,
interrupt/resume without re-execution, duplicate-decision guard,
feature flag on/off, sensitive-data protection and the UI payload
contract.
"""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import MemorySaver
from langgraph.types import Command

import agent_graph
import hitl
import investigation_bridge as bridge
from investigation import build_investigation_subgraph
from investigation.schemas import InvestigationReport

# ---------------------------------------------------------------------
# Fixtures and fakes
# ---------------------------------------------------------------------

SUSPICIOUS_TX = {
    "step": 100,
    "type": "TRANSFER",
    "amount": 4_000_000.0,
    "oldbalanceOrg": 4_000_000.0,
    "newbalanceOrig": 0.0,
    "oldbalanceDest": 0.0,
    "newbalanceDest": 4_000_000.0,
}

MEDIUM_TX = {  # LARGE_AMOUNT (>=200k) -> MEDIUM indicator, no HIGH
    "step": 20,
    "type": "PAYMENT",
    "amount": 250_000.0,
    "oldbalanceOrg": 500_000.0,
    "newbalanceOrig": 250_000.0,
    "oldbalanceDest": 0.0,
    "newbalanceDest": 250_000.0,
}

BENIGN_TX = {
    "step": 5,
    "type": "PAYMENT",
    "amount": 100.0,
    "oldbalanceOrg": 5000.0,
    "newbalanceOrig": 4900.0,
    "oldbalanceDest": 0.0,
    "newbalanceDest": 100.0,
}

DOCS = [
    {
        "chunk_id": "c1",
        "source": "FinCEN_Alert_2026.pdf",
        "chunk_text": "Full balance depletion followed by a transfer is a red flag.",
    },
    {
        "chunk_id": "c2",
        "source": "OCC_BSA_Guide.pdf",
        "chunk_text": "Large transaction amounts warrant enhanced review.",
    },
]

VALID_FRAUD = "predictions=[1.0] model_name='fraud_random_forest-1'"
VALID_CLEAR = "predictions=[0.0] model_name='fraud_random_forest-1'"
ENDPOINT_ERR = (
    "Fraud prediction endpoint error: NotFound: Endpoint "
    "fraud-detection-serving does not exist"
)
MALFORMED = "unexpected model output without a predictions field"


class ScriptedAssistant:
    """Fake LLM for the assistant node: first invoke emits the
    fraud_prediction tool call (or a plain answer when tx is None)."""

    def __init__(self, tx=None):
        self.tx = tx
        self.calls = 0

    def bind_tools(self, tools):
        # get_llm_with_tools() calls get_llm().bind_tools(TOOLS)
        return self

    def invoke(self, messages):
        self.calls += 1
        if self.calls == 1 and self.tx is not None:
            return AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "fraud_prediction",
                        "args": dict(self.tx),
                        "id": "call_1",
                        "type": "tool_call",
                    }
                ],
            )
        return AIMessage(content="Knowledge-based answer.")


class FinalLLM:
    """Fake LLM for final_response_node after the reviewer decision."""

    def invoke(self, messages):
        return AIMessage(content="Final case summary. Decision recorded.")


class SubgraphLLM:
    """Fake correlation LLM inside the investigation subgraph."""

    def __init__(self, action="ESCALATE", alignment="consistent"):
        self.action = action
        self.alignment = alignment
        self.calls = 0

    def invoke(self, prompt):
        self.calls += 1
        return AIMessage(
            content=json.dumps(
                {
                    "evidence_alignment": self.alignment,
                    "supporting_evidence": [
                        {
                            "chunk_id": "c1",
                            "source": "FinCEN_Alert_2026.pdf",
                            "relevance": "matches the identified pattern",
                        },
                        {
                            "chunk_id": "c2",
                            "source": "OCC_BSA_Guide.pdf",
                            "relevance": "relevant guidance",
                        },
                    ],
                    "missing_information": ["Transaction velocity"],
                    "reasoning_notes": "Pattern matches cited red flags.",
                    "proposed_action": self.action,
                    "confidence": 0.9,
                }
            )
        )


class FakeRetriever:
    """Fake parent RAG / subgraph retriever with call counting."""

    def __init__(self, fail=False, docs=None):
        self.fail = fail
        self.docs = docs if docs is not None else DOCS
        self.calls = 0

    def __call__(self, query):
        self.calls += 1
        if self.fail:
            raise RuntimeError("vector search unavailable")
        return {
            "documents": [dict(d) for d in self.docs],
            "sources": [d["source"] for d in self.docs],
        }


class BrokenSubgraph:
    """Injected 'compiled subgraph' whose invoke always raises — proves
    the guarded node degrades instead of killing the review thread."""

    def __init__(self):
        self.calls = 0

    def invoke(self, state):
        self.calls += 1
        raise RuntimeError("unexpected internal wiring error")


def make_stub_prediction_tool(responses):
    """Stub tool with the SAME 7-arg contract as fraud_prediction;
    returns canned raw strings and counts executions."""

    holder = {"calls": 0, "i": 0}

    @tool
    def fraud_prediction(
        step: float,
        type: str,
        amount: float,
        oldbalanceOrg: float,
        newbalanceOrig: float,
        oldbalanceDest: float,
        newbalanceDest: float,
    ) -> str:
        """Same contract as the existing fraud_prediction tool."""
        holder["calls"] += 1
        idx = min(holder["i"], len(responses) - 1)
        holder["i"] += 1
        return responses[idx]

    return fraud_prediction, holder


def build_graph(
    monkeypatch,
    *,
    tx=SUSPICIOUS_TX,
    prediction=VALID_FRAUD,
    sub_llm=None,
    sub_retriever=None,
    parent_rag=None,
    investigation_graph=None,
    prediction_tool=None,
):
    """Assemble the full parent graph with ALL dependencies faked."""

    assistant_llm = ScriptedAssistant(tx)
    monkeypatch.setattr(agent_graph, "get_llm", lambda: assistant_llm)
    monkeypatch.setattr(hitl, "get_llm", lambda: FinalLLM())

    parent_rag = parent_rag if parent_rag is not None else FakeRetriever()
    monkeypatch.setattr(agent_graph, "retrieve_documents", parent_rag)

    if investigation_graph is None:
        sub_llm = sub_llm or SubgraphLLM()
        sub_retriever = sub_retriever or FakeRetriever()
        investigation_graph = build_investigation_subgraph(
            llm_factory=lambda: sub_llm, retriever=sub_retriever
        )

    if prediction_tool is None:
        prediction_tool, holder = make_stub_prediction_tool([prediction])
    else:
        holder = None

    graph = bridge.build_hitl_graph_with_investigation(
        checkpointer=MemorySaver(),
        prediction_tool=prediction_tool,
        investigation_graph=investigation_graph,
    )
    return graph, {
        "assistant_llm": assistant_llm,
        "parent_rag": parent_rag,
        "sub_llm": sub_llm,
        "sub_retriever": sub_retriever,
        "tool_holder": holder,
    }


def start(graph, question="Assess this transaction for fraud.", thread_id="t1",
          transaction_reference=None):
    initial = {
        "question": question,
        "messages": [HumanMessage(content=question)],
        "documents": [],
        "sources": [],
        "answer": "",
        "human_decision": "",
        "reviewer_comments": "",
        "review_payload": {},
    }
    if transaction_reference is not None:
        initial["transaction_reference"] = transaction_reference
    return graph.invoke(
        initial,
        config={"configurable": {"thread_id": thread_id}, "recursion_limit": 10},
    ), {"configurable": {"thread_id": thread_id}, "recursion_limit": 10}


def interrupt_payload(result):
    interrupts = result.get("__interrupt__")
    assert interrupts, "expected the graph to pause for human review"
    return getattr(interrupts[0], "value", interrupts[0])


def resume(graph, config, decision="APPROVE", comments="ok"):
    return graph.invoke(
        Command(resume={"decision": decision, "comments": comments}),
        config=config,
    )


# ---------------------------------------------------------------------
# 1-2: pure RAG (regression + deterministic outage fallback)
# ---------------------------------------------------------------------


def test_pure_rag_regression_unchanged(monkeypatch):
    graph, fakes = build_graph(monkeypatch, tx=None)
    result, _ = start(graph, question="What are common laundering indicators?")
    assert "__interrupt__" not in result
    assert result["answer"] == "Knowledge-based answer."
    assert "investigation_report" not in result
    assert fakes["parent_rag"].calls == 1


def test_pure_rag_outage_deterministic_fallback(monkeypatch):
    graph, fakes = build_graph(monkeypatch, tx=None, parent_rag=FakeRetriever(fail=True))
    question = "What are common laundering indicators? SECRET-TOKEN-VALUE"
    result, _ = start(graph, question=question)
    # Deterministic template: no LLM answer, no question echo, completes
    assert "__interrupt__" not in result
    assert result["answer"] == bridge.RAG_OUTAGE_MESSAGE
    assert result["rag_status"] == "error"
    assert result["sources"] == []
    assert "SECRET-TOKEN-VALUE" not in result["answer"]


# ---------------------------------------------------------------------
# 3: parent RAG outage mid transaction flow
# ---------------------------------------------------------------------


def test_parent_rag_failure_transaction_flow_continues(monkeypatch):
    graph, fakes = build_graph(
        monkeypatch,
        parent_rag=FakeRetriever(fail=True),
        sub_retriever=FakeRetriever(fail=True),
    )
    result, _ = start(graph)
    payload = interrupt_payload(result)  # still pauses for review
    assert payload["rag_status"] == "error"
    assert payload["investigation"]["retrieval_status"] == "error"
    assert payload["investigation"]["recommended_action"] in {"INVESTIGATE", "ESCALATE"}
    InvestigationReport.model_validate(payload["investigation"])


# ---------------------------------------------------------------------
# 4-5: prediction handoff + exactly once
# ---------------------------------------------------------------------


def test_prediction_handoff_valid(monkeypatch):
    graph, fakes = build_graph(monkeypatch)
    result, config = start(graph)
    interrupt_payload(result)
    values = graph.get_state(config).values
    assert values["transaction"] == SUSPICIOUS_TX
    assert values["model_prediction"] == {
        "status": "valid",
        "label": 1,
        "model_name": "fraud_random_forest-1",
        "error_category": None,
    }
    assert values["transaction_reference"].startswith("invref-")


def test_transaction_reference_caller_supplied_wins(monkeypatch):
    graph, _ = build_graph(monkeypatch)
    result, config = start(graph, transaction_reference="TX-CALLER-42")
    values = graph.get_state(config).values
    assert values["transaction_reference"] == "TX-CALLER-42"
    assert values["investigation_report"]["transaction_reference"] == "TX-CALLER-42"


def test_prediction_executes_exactly_once(monkeypatch):
    graph, fakes = build_graph(monkeypatch)
    result, config = start(graph)
    interrupt_payload(result)
    assert fakes["tool_holder"]["calls"] == 1
    resume(graph, config)
    assert fakes["tool_holder"]["calls"] == 1  # never re-executed on resume


# ---------------------------------------------------------------------
# 6-7: evidence reuse + retrieval budget
# ---------------------------------------------------------------------


def test_evidence_reused_no_duplicate_retrieval(monkeypatch):
    graph, fakes = build_graph(monkeypatch)
    result, config = start(graph)
    interrupt_payload(result)
    values = graph.get_state(config).values
    assert fakes["parent_rag"].calls == 1
    assert fakes["sub_retriever"].calls == 0  # provided evidence reused
    report = values["investigation_report"]
    assert report["retrieval_status"] == "provided"
    assert set(report["evidence_sources"]) == {"FinCEN_Alert_2026.pdf", "OCC_BSA_Guide.pdf"}


def test_retrieval_budget_never_exceeded(monkeypatch):
    # Healthy: parent 1, subgraph 0 (evidence reused) -> total 1
    graph, fakes = build_graph(monkeypatch)
    result, _ = start(graph, thread_id="t-healthy")
    interrupt_payload(result)
    total = fakes["parent_rag"].calls + fakes["sub_retriever"].calls
    assert total <= 2

    # Outage: parent fails (1), subgraph attempts once and fails (1) -> 2
    graph2, fakes2 = build_graph(
        monkeypatch, parent_rag=FakeRetriever(fail=True),
        sub_retriever=FakeRetriever(fail=True),
    )
    result2, _ = start(graph2, thread_id="t-outage")
    interrupt_payload(result2)
    total2 = fakes2["parent_rag"].calls + fakes2["sub_retriever"].calls
    assert total2 == 2


# ---------------------------------------------------------------------
# 8-10: human-review policy for CLEAR / INVESTIGATE / ESCALATE
# ---------------------------------------------------------------------


def test_clear_still_pauses_for_human_review(monkeypatch):
    graph, fakes = build_graph(
        monkeypatch, tx=BENIGN_TX, prediction=VALID_CLEAR,
        sub_llm=SubgraphLLM(action="CLEAR"),
    )
    result, _ = start(graph, thread_id="t-clear")
    payload = interrupt_payload(result)  # NO auto-clear: still pauses
    # The deterministic guardrail may tighten CLEAR -> INVESTIGATE
    # (e.g. new-destination pattern); either way it NEVER auto-completes.
    assert payload["investigation"]["recommended_action"] in {
        "CLEAR", "INVESTIGATE",
    }
    assert payload["valid_decisions"] == ["APPROVE", "INVESTIGATE", "REJECT"]


def test_investigate_pauses_for_human_review(monkeypatch):
    graph, fakes = build_graph(
        monkeypatch, tx=MEDIUM_TX, prediction=VALID_CLEAR,
        sub_llm=SubgraphLLM(action="INVESTIGATE"),
    )
    result, _ = start(graph, thread_id="t-inv")
    payload = interrupt_payload(result)
    assert payload["investigation"]["recommended_action"] in {
        "INVESTIGATE", "ESCALATE",
    }


def test_escalate_pauses_for_human_review(monkeypatch):
    graph, _ = build_graph(monkeypatch, tx=SUSPICIOUS_TX, prediction=VALID_FRAUD,
                          sub_llm=SubgraphLLM(action="ESCALATE"))
    result, _ = start(graph, thread_id="t-esc")
    payload = interrupt_payload(result)
    assert payload["investigation"]["recommended_action"] == "ESCALATE"


# ---------------------------------------------------------------------
# 11-13: prediction failure modes
# ---------------------------------------------------------------------


def test_endpoint_error_degrades_safely(monkeypatch):
    graph, _ = build_graph(monkeypatch, prediction=ENDPOINT_ERR)
    result, config = start(graph, thread_id="t-ep")
    payload = interrupt_payload(result)
    values = graph.get_state(config).values
    assert values["model_prediction"]["status"] == "endpoint_error"
    assert values["model_prediction"]["error_category"] == "MODEL_SERVING_ERROR"
    # the payload carries the normalized dict, never the raw string
    assert isinstance(payload["model_prediction"], dict)
    InvestigationReport.model_validate(payload["investigation"])


def test_malformed_prediction_degrades(monkeypatch):
    graph, _ = build_graph(monkeypatch, prediction=MALFORMED)
    result, config = start(graph, thread_id="t-mal")
    interrupt_payload(result)
    values = graph.get_state(config).values
    assert values["model_prediction"]["status"] == "malformed_response"
    assert values["model_prediction"]["error_category"] == "MALFORMED_MODEL_RESPONSE"
    InvestigationReport.model_validate(values["investigation_report"])


def test_missing_prediction_routes_directly_to_review(monkeypatch):
    # Router contract: a missing prediction (no ToolMessage) skips the
    # investigation but still reaches the human-review interrupt.
    assert bridge._route_after_handoff(
        {"model_prediction": {"status": "missing"}}
    ) == "human_review"
    assert bridge._route_after_handoff(
        {"model_prediction": {"status": "valid"}}
    ) == "investigation"


# ---------------------------------------------------------------------
# 14: unexpected subgraph exception -> guarded degraded report
# ---------------------------------------------------------------------


def test_unexpected_subgraph_exception_degrades(monkeypatch):
    broken = BrokenSubgraph()
    graph, fakes = build_graph(monkeypatch, investigation_graph=broken)
    result, config = start(graph, thread_id="t-broken")
    payload = interrupt_payload(result)  # thread alive, paused for review
    report = InvestigationReport.model_validate(payload["investigation"])
    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert report.degraded is True
    assert report.model_prediction.label is None  # never invented


# ---------------------------------------------------------------------
# 15-16: sensitive-data protection + schema validity of ALL degraded paths
# ---------------------------------------------------------------------


def test_no_sensitive_data_surfaces(monkeypatch):
    graph, _ = build_graph(monkeypatch, prediction=ENDPOINT_ERR)
    result, _ = start(graph, thread_id="t-leak")
    payload = interrupt_payload(result)
    serialized = json.dumps(payload)
    # raw serving response and its details never reach the reviewer
    assert "predictions=[" not in serialized
    assert "fraud-detection-serving" not in serialized
    assert "NotFound" not in serialized
    prediction = payload["model_prediction"]
    assert set(prediction) == {"status", "label", "model_name", "error_category"}
    # transaction data appears ONLY under its own key
    assert payload["transaction"] == SUSPICIOUS_TX


@pytest.mark.parametrize("scenario", ["endpoint_error", "malformed", "subgraph_crash"])
def test_every_degraded_result_validates_schema(monkeypatch, scenario):
    if scenario == "endpoint_error":
        graph, _ = build_graph(monkeypatch, prediction=ENDPOINT_ERR)
    elif scenario == "malformed":
        graph, _ = build_graph(monkeypatch, prediction=MALFORMED)
    else:
        graph, _ = build_graph(monkeypatch, investigation_graph=BrokenSubgraph())
    result, _ = start(graph, thread_id=f"t-{scenario}")
    payload = interrupt_payload(result)
    report = InvestigationReport.model_validate(payload["investigation"])
    assert report.requires_human_review is True


# ---------------------------------------------------------------------
# 17: UI payload contract (renderReview reads exactly these keys)
# ---------------------------------------------------------------------


def test_ui_payload_contract(monkeypatch):
    graph, _ = build_graph(monkeypatch)
    result, _ = start(graph, thread_id="t-ui")
    payload = interrupt_payload(result)
    investigation = payload["investigation"]
    for key in (
        "recommended_action", "confidence", "degraded", "retrieval_status",
        "model_prediction", "risk_indicators", "evidence_sources",
        "missing_information", "investigation_summary", "reasoning",
        "investigation_id", "transaction_reference", "requires_human_review",
    ):
        assert key in investigation, f"UI key missing: {key}"
    assert "rag_status" in payload


# ---------------------------------------------------------------------
# 18-19: interrupt/resume semantics + duplicate-decision guard
# ---------------------------------------------------------------------


def test_interrupt_resume_no_double_investigation(monkeypatch):
    graph, fakes = build_graph(monkeypatch)
    result, config = start(graph, thread_id="t-resume")
    interrupt_payload(result)
    values_before = graph.get_state(config).values
    sub_llm_calls_before = fakes["sub_llm"].calls
    investigation_id = values_before["investigation_report"]["investigation_id"]

    resumed = resume(graph, config, decision="APPROVE", comments="checked")
    assert "__interrupt__" not in resumed
    assert resumed["human_decision"] == "APPROVE"
    assert resumed["answer"] == "Final case summary. Decision recorded."

    # nothing re-executed: same subgraph LLM calls, same tool calls,
    # same investigation id
    assert fakes["sub_llm"].calls == sub_llm_calls_before
    assert fakes["tool_holder"]["calls"] == 1
    values_after = graph.get_state(config).values
    assert values_after["investigation_report"]["investigation_id"] == investigation_id


def test_duplicate_decision_rejected(monkeypatch):
    graph, _ = build_graph(monkeypatch)
    result, config = start(graph, thread_id="t-dup")
    interrupt_payload(result)
    monkeypatch.setattr(hitl, "get_hitl_graph", lambda **kw: graph)
    first = hitl.resume_with_decision("t-dup", "APPROVE", "first")
    assert first["status"] == "completed"
    with pytest.raises(ValueError, match="already has a recorded"):
        hitl.resume_with_decision("t-dup", "REJECT", "second")


# ---------------------------------------------------------------------
# 20: recursion within the EXISTING limit (10)
# ---------------------------------------------------------------------


def test_recursion_within_existing_limit(monkeypatch):
    # Longest path: retrieve -> assistant -> tools -> handoff ->
    # investigation -> human_review [pause] ... -> final_response
    graph, _ = build_graph(monkeypatch, tx=SUSPICIOUS_TX, prediction=VALID_FRAUD,
                           sub_llm=SubgraphLLM(action="ESCALATE"))
    result, config = start(graph, thread_id="t-rec", transaction_reference="TX-R")
    interrupt_payload(result)
    resumed = resume(graph, config, decision="REJECT", comments="blocked")
    assert "__interrupt__" not in resumed  # completed under limit 10


# ---------------------------------------------------------------------
# 21: feature flag ON/OFF
# ---------------------------------------------------------------------


def _node_names(graph):
    try:
        return set(graph.nodes)
    except Exception:
        return {getattr(n, "id", getattr(n, "name", "?")) for n in graph.get_graph().nodes}


def test_feature_flag_off_restores_legacy_topology(monkeypatch):
    # DEFAULT OFF (approved design): no env var, no explicit argument
    # compiles the LEGACY topology exactly.
    monkeypatch.delenv("FRAUD_INVESTIGATION_ENABLED", raising=False)
    default_names = _node_names(hitl.build_hitl_graph())
    assert "investigation" not in default_names
    assert "prediction_handoff" not in default_names
    assert {"retrieve", "assistant", "tools", "human_review", "final_response"} <= default_names

    legacy = hitl.build_hitl_graph(with_investigation=False)
    names = _node_names(legacy)
    assert "investigation" not in names
    assert "prediction_handoff" not in names
    assert {"retrieve", "assistant", "tools", "human_review", "final_response"} <= names

    monkeypatch.setenv("FRAUD_INVESTIGATION_ENABLED", "false")
    assert "investigation" not in _node_names(hitl.build_hitl_graph())

    monkeypatch.setenv("FRAUD_INVESTIGATION_ENABLED", "true")
    modern = hitl.build_hitl_graph()
    assert "investigation" in _node_names(modern)
    assert "prediction_handoff" in _node_names(modern)
    assert "rag_outage_response" in _node_names(modern)

    # explicit opt-in also works with the env var unset
    monkeypatch.delenv("FRAUD_INVESTIGATION_ENABLED", raising=False)
    assert "investigation" in _node_names(hitl.build_hitl_graph(with_investigation=True))
