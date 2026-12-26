"""Unit tests for the fraud investigation subgraph.

All LLM and RAG dependencies are INJECTED FAKES — no live Databricks
endpoints (LLM, Model Serving, Vector Search) are contacted. Covers the
nine required scenarios plus schema unit tests.

Run from a writable COPY of the fraud_agent root (the workspace FS
rejects __pycache__/pytest-cache writes — Errno 95):

    PYTHONPATH=<isolated-libs> python -m pytest \
        tests/test_investigation_agent.py -v -p no:cacheprovider
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from investigation import build_investigation_subgraph  # noqa: E402
from investigation.schemas import (  # noqa: E402
    InvestigationReport,
    ModelPrediction,
    parse_model_prediction,
)

# ---------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------

EVIDENCE_DOCS = [
    {
        "chunk_id": "c1",
        "source": "FinCEN_Alert_2026.pdf",
        "chunk_text": (
            "Rapid movement of funds through consecutive transfers with full "
            "balance depletion is a red flag ..."
        ),
    },
    {
        "chunk_id": "c2",
        "source": "OCC_Card_Fraud_2025.pdf",
        "chunk_text": (
            "First-time credits to previously empty destination accounts "
            "warrant enhanced monitoring ..."
        ),
    },
]


def _consistent_json(proposed_action="CLEAR", confidence=0.8):
    return json.dumps(
        {
            "evidence_alignment": "consistent",
            "supporting_evidence": [
                {
                    "chunk_id": "c1",
                    "source": "FinCEN_Alert_2026.pdf",
                    "relevance": "describes the detected fund-movement pattern",
                },
                {
                    "chunk_id": "c2",
                    "source": "OCC_Card_Fraud_2025.pdf",
                    "relevance": "covers first credit to empty destination",
                },
            ],
            "missing_information": [],
            "reasoning_notes": (
                "Retrieved guidance covers the detected pattern; the model "
                "prediction aligns with the cited red flags."
            ),
            "proposed_action": proposed_action,
            "confidence": confidence,
        }
    )


def _insufficient_json(confidence=0.4):
    return json.dumps(
        {
            "evidence_alignment": "insufficient",
            "supporting_evidence": [],
            "missing_information": [
                "Transaction history and velocity for the origin account",
                "Customer risk profile",
            ],
            "reasoning_notes": "No retrieved evidence addresses this pattern.",
            "proposed_action": "INVESTIGATE",
            "confidence": confidence,
        }
    )


class FakeLLM:
    """Test double matching the .invoke(prompt) -> .content interface."""

    def __init__(self, content=None, exc=None):
        self.content = content
        self.exc = exc
        self.calls = 0

    def invoke(self, prompt, *args, **kwargs):
        self.calls += 1
        if self.exc is not None:
            raise self.exc
        return SimpleNamespace(content=self.content)


def retriever_with(docs):
    def _retriever(query):
        return {
            "documents": list(docs),
            "sources": sorted({d["source"] for d in docs}),
        }

    return _retriever


def failing_retriever(query):
    raise RuntimeError("vector search unavailable")


def normal_tx():
    return {
        "step": 10,
        "type": "PAYMENT",
        "amount": 128.5,
        "oldbalanceOrg": 5000.0,
        "newbalanceOrig": 4871.5,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
    }


def suspicious_tx():
    # full 4M drain into a previously empty destination
    return {
        "step": 100,
        "type": "TRANSFER",
        "amount": 4_000_000.0,
        "oldbalanceOrg": 4_000_000.0,
        "newbalanceOrig": 0.0,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 4_000_000.0,
    }


def medium_risk_tx():
    # MEDIUM indicators only (large amount + first credit to empty dest)
    return {
        "step": 50,
        "type": "CASH_OUT",
        "amount": 250_000.0,
        "oldbalanceOrg": 900_000.0,
        "newbalanceOrig": 650_000.0,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 250_000.0,
    }


def run_subgraph(tx, prediction, llm, retriever, ref="TX-001", provided=None):
    graph = build_investigation_subgraph(
        llm_factory=lambda: llm, retriever=retriever
    )
    return graph.invoke(
        {
            "transaction": tx,
            "transaction_reference": ref,
            "model_prediction": prediction,
            "provided_evidence": provided or [],
            "messages": [],
            "question": "",
            "documents": [],
            "sources": [],
            "answer": "",
        }
    )


def as_report(result):
    return InvestigationReport.model_validate(result["investigation_report"])


# ---------------------------------------------------------------------
# Scenario 1 — normal transaction
# ---------------------------------------------------------------------


def test_normal_transaction_recommends_clear():
    llm = FakeLLM(_consistent_json())
    result = run_subgraph(
        normal_tx(), {"label": 0}, llm, retriever_with(EVIDENCE_DOCS)
    )
    report = as_report(result)

    assert report.recommended_action == "CLEAR"
    assert report.requires_human_review is False
    assert report.degraded is False
    assert report.confidence == 0.8
    assert {e.chunk_id for e in report.supporting_evidence} == {"c1", "c2"}
    assert report.evidence_sources == [
        "FinCEN_Alert_2026.pdf",
        "OCC_Card_Fraud_2025.pdf",
    ]
    assert report.risk_indicators == []
    assert result["sources"]  # shared key visible to a parent graph


# ---------------------------------------------------------------------
# Scenario 2 — suspicious transaction
# ---------------------------------------------------------------------


def test_suspicious_transaction_escalates():
    llm = FakeLLM(_consistent_json(proposed_action="ESCALATE", confidence=0.9))
    result = run_subgraph(
        suspicious_tx(), {"label": 1}, llm, retriever_with(EVIDENCE_DOCS)
    )
    report = as_report(result)

    assert report.recommended_action == "ESCALATE"
    assert report.requires_human_review is True
    severities = {i.severity for i in report.risk_indicators}
    assert "HIGH" in severities
    assert any(i.indicator == "FULL_BALANCE_DRAIN" for i in report.risk_indicators)
    assert report.supporting_evidence  # evidence retained


# ---------------------------------------------------------------------
# Scenario 3 — model-positive but insufficient evidence
# ---------------------------------------------------------------------


def test_model_positive_insufficient_evidence_investigates():
    llm = FakeLLM(_insufficient_json())
    result = run_subgraph(normal_tx(), {"label": 1}, llm, retriever_with([]))
    report = as_report(result)

    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert report.supporting_evidence == []
    assert report.missing_information  # explicitly lists the gaps
    assert report.confidence <= 0.5


# ---------------------------------------------------------------------
# Scenario 4 — model-negative but suspicious indicators
# ---------------------------------------------------------------------


def test_model_negative_suspicious_indicators_investigates():
    # LLM wrongly proposes CLEAR — the guardrail must override it
    llm = FakeLLM(_consistent_json(proposed_action="CLEAR"))
    result = run_subgraph(
        medium_risk_tx(), {"label": 0}, llm, retriever_with(EVIDENCE_DOCS)
    )
    report = as_report(result)

    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert {i.indicator for i in report.risk_indicators} >= {
        "LARGE_AMOUNT",
        "EMPTY_DESTINATION_FIRST_CREDIT",
    }
    assert all(i.severity != "HIGH" for i in report.risk_indicators)


# ---------------------------------------------------------------------
# Scenario 5 — empty RAG results
# ---------------------------------------------------------------------


def test_empty_rag_results_never_clear():
    llm = FakeLLM(_insufficient_json(confidence=0.6))
    result = run_subgraph(
        normal_tx(), {"label": 0}, llm, retriever_with([])
    )
    report = as_report(result)

    assert report.retrieval_status == "empty"
    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert report.confidence == 0.5  # capped: no evidence available


# ---------------------------------------------------------------------
# Scenario 6 — LLM malformed structured output
# ---------------------------------------------------------------------


def test_malformed_llm_output_degrades_gracefully():
    llm = FakeLLM("I cannot answer that as JSON, sorry.")
    result = run_subgraph(
        normal_tx(), {"label": 0}, llm, retriever_with(EVIDENCE_DOCS)
    )
    report = as_report(result)

    assert llm.calls == 2  # one repair retry, then fallback
    assert report.degraded is True
    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert report.supporting_evidence == []  # no fabricated citations
    assert report.confidence <= 0.3
    assert "no LLM claims" in report.reasoning


# ---------------------------------------------------------------------
# Scenario 7 — missing transaction fields
# ---------------------------------------------------------------------


def test_missing_transaction_fields_routes_to_report():
    llm = FakeLLM(_consistent_json())
    tx = normal_tx()
    tx.pop("amount")
    result = run_subgraph(tx, {"label": 0}, llm, retriever_with(EVIDENCE_DOCS))
    report = as_report(result)

    assert "amount" in result["validation_error"]
    assert llm.calls == 0  # LLM never invoked on invalid input
    assert result["retrieval_status"] == "skipped"
    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert report.degraded is True
    assert "amount" in " ".join(report.missing_information) or (
        "amount" in report.investigation_summary
    )


# ---------------------------------------------------------------------
# Scenario 8 — retrieval failure
# ---------------------------------------------------------------------


def test_retrieval_failure_continues_to_report():
    llm = FakeLLM(_insufficient_json())
    result = run_subgraph(
        normal_tx(), {"label": 0}, llm, failing_retriever
    )
    report = as_report(result)

    assert report.retrieval_status == "error"
    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert report.degraded is False  # pipeline itself stayed healthy
    assert report.supporting_evidence == []


# ---------------------------------------------------------------------
# Scenario 9 — timeout / error handling
# ---------------------------------------------------------------------


def test_llm_timeout_degrades_gracefully():
    llm = FakeLLM(exc=TimeoutError("llm request timed out"))
    result = run_subgraph(
        normal_tx(), {"label": 0}, llm, retriever_with(EVIDENCE_DOCS)
    )
    report = as_report(result)

    assert report.degraded is True
    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True
    assert "llm_invoke_failed" in result["investigation_error"]
    assert report.confidence <= 0.3


def test_llm_factory_failure_degrades_gracefully():
    def broken_factory():
        raise RuntimeError("endpoint config unavailable")

    graph = build_investigation_subgraph(
        llm_factory=broken_factory, retriever=retriever_with(EVIDENCE_DOCS)
    )
    result = graph.invoke(
        {
            "transaction": normal_tx(),
            "transaction_reference": "TX-009",
            "model_prediction": {"label": 0},
            "provided_evidence": [],
            "messages": [],
            "question": "",
            "documents": [],
            "sources": [],
            "answer": "",
        }
    )
    report = as_report(result)
    assert report.degraded is True
    assert report.recommended_action == "INVESTIGATE"
    assert report.requires_human_review is True


# ---------------------------------------------------------------------
# Schema unit tests
# ---------------------------------------------------------------------


def test_parse_model_prediction_raw_serving_string():
    raw = (
        "predictions=[1.0] serving_extensions=None "
        "model_name='fraud_random_forest-1'"
    )
    parsed = parse_model_prediction(raw)
    assert parsed.label == 1
    assert parsed.model_name == "fraud_random_forest-1"

    with pytest.raises(ValueError):
        parse_model_prediction("endpoint error: NotFound")


def test_report_schema_rejects_invalid_values():
    base = {
        "investigation_id": "inv-test",
        "transaction_reference": "TX-000",
        "model_prediction": {"label": 0},
        "investigation_summary": "summary",
        "reasoning": "reasoning",
        "recommended_action": "CLEAR",
        "requires_human_review": False,
    }
    with pytest.raises(ValidationError):  # confidence out of range
        InvestigationReport.model_validate({**base, "confidence": 1.5})
    with pytest.raises(ValidationError):  # action outside the enum
        InvestigationReport.model_validate(
            {**base, "confidence": 0.5, "recommended_action": "APPROVE"}
        )
    with pytest.raises(ValidationError):  # non-binary model label
        ModelPrediction.model_validate({"label": 7})
