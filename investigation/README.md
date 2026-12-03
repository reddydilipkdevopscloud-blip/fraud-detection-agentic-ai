# Fraud Investigation Subgraph

Autonomous, evidence-based investigation agent implemented as an isolated
LangGraph subgraph. It is designed to be added as **one node** to the existing
fraud intelligence agent graph without modifying any existing module.

## Architecture

```mermaid
flowchart TD
    S([START]) --> TCA[transaction_context_analysis<br/>validate inputs + deterministic context]
    TCA -- "validation error" --> IR[investigation_report<br/>deterministic guardrail + Pydantic validation]
    TCA -- "ok" --> SPI[suspicious_pattern_identification<br/>deterministic red-flag rules]
    SPI --> RAG[rag_evidence_retrieval<br/>EXISTING rag_retriever.retrieve_documents]
    RAG --> EC[evidence_correlation<br/>EXISTING Llama 3.3 70B via llm.get_llm<br/>strict-JSON + CorrelationResult validation]
    EC --> IR
    IR --> E([END])
```

One conditional edge only: invalid input bypasses the analysis pipeline and
produces a degraded report routed to human review.

## Design decisions

| Concern | Decision | Why |
| --- | --- | --- |
| Risk indicators | Deterministic rules, computed-metric `basis` strings | Nothing can be asserted without the numbers that triggered it; no LLM fabrication |
| Suspicious-pattern node | No LLM | Rules are auditable; the LLM is reserved for evidence correlation |
| Final action | Deterministic guardrail (`reasoning.derive_recommendation`), LLM only proposes | The agent must never approve/reject or confirm fraud on its own |
| Evidence citations | Filtered against actually-retrieved `chunk_id`s | Fabricated citations cannot survive into the report |
| Confidence | LLM-provided, capped by evidence health (0.3 degraded / 0.5 no-evidence / 0.6 weak-alignment) | Never overstated when the pipeline is unhealthy |
| LLM structured output | Prompted strict-JSON + Pydantic validation + one repair retry + degraded fallback | Foundation-model endpoints do not enforce a JSON schema |
| Reuse | `llm.get_llm()`, `rag_retriever.retrieve_documents`, `observability.py` lazily imported; prediction is an INPUT (with a parser for the raw `predictions=[...]` string) | No duplication of prediction / RAG / auth / observability |

CLEAR is only possible when the model is negative, no MEDIUM+ indicators
exist, retrieval succeeded, cited evidence exists, and alignment is
`consistent`. Everything else routes to INVESTIGATE/ESCALATE with human review.

## Files

| File | Purpose |
| --- | --- |
| `__init__.py` | Public API exports |
| `schemas.py` | Pydantic models (TransactionDetails, ModelPrediction, RiskIndicator, EvidenceReference, CorrelationResult, InvestigationReport) + raw-serving-response parser |
| `state.py` | `InvestigationState` — superset of `FraudAgentState` + investigation keys (input/output contract in the docstring) |
| `patterns.py` | Deterministic context analysis + red-flag rules + RAG query builder |
| `reasoning.py` | Defensive JSON extraction, validated LLM invocation, guardrails, report assembly (never raises) |
| `nodes.py` | The five LangGraph node functions (dependency-injected LLM/retriever) |
| `graph.py` | Subgraph compilation, default (existing) dependencies, `run_investigation` |
| `INTEGRATION.md` | Exact wiring instructions for the existing supervisor/agent graph |

Tests: `tests/test_investigation_agent.py` (all 9 required scenarios + schema
unit tests; fully mocked — no live endpoints).

## Running the tests

```bash
# from a copy of fraud_agent/ (the workspace FS rejects __pycache__ writes)
PYTHONPATH=<isolated-libs> python -m pytest tests/test_investigation_agent.py \
    -v -p no:cacheprovider
```

## Boundaries respected

- No existing file was modified; this package is entirely additive.
- No Databricks resource creation, no endpoint activation, no deployment.
- Unit tests never contact live endpoints (LLM + RAG are injected fakes).
- No credentials in code; observability logs only stages/latencies/statuses.
