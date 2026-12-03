# Integrating the Investigation Subgraph

This document defines the exact contract for wiring the investigation
subgraph into the EXISTING supervisor/agent graph. **No existing file has
been modified** — every change below requires explicit approval first.

## 1. Input state contract (what the parent graph must provide)

| Key | Type | Required | Notes |
| --- | --- | --- | --- |
| `transaction` | dict | yes | The 7 raw PaySim fields: step, type, amount, oldbalanceOrg, newbalanceOrig, oldbalanceDest, newbalanceDest |
| `transaction_reference` | str | yes | Correlation ID from the calling system |
| `model_prediction` | dict \| str | yes | `{"label": 0\|1}` (also accepts `prediction`/`predictions` keys) OR the raw string returned by the existing `fraud_prediction` tool (`predictions=[1.0] ... 'fraud_random_forest-1'` — parsed by `parse_model_prediction`) |
| `provided_evidence` | list | no | `{chunk_id, source, chunk_text}` dicts already retrieved by the parent graph; if present, the subgraph does NOT re-retrieve |
| `question`, `messages`, `documents`, `sources`, `answer` | — | no | Shared `FraudAgentState` keys; synced automatically |

## 2. Output state contract (what the subgraph returns)

| Key | Type | Notes |
| --- | --- | --- |
| `investigation_report` | dict | `InvestigationReport.model_dump()` — the full validated 13-field report (+ `degraded`, `retrieval_status`) |
| `recommended_action` | str | `CLEAR` \| `INVESTIGATE` \| `ESCALATE` (guardrail-derived) |
| `requires_human_review` | bool | True for every non-CLEAR outcome (and always when degraded) |
| `documents`, `sources` | list | Evidence the subgraph retrieved — shared keys, visible to the parent graph |
| `answer` | str | One-paragraph investigation summary (drop-in for the existing `answer` key) |

## 3. Wiring into the existing graph (example)

```python
from investigation import build_investigation_subgraph

investigation_node = build_investigation_subgraph()  # real llm.get_llm + rag_retriever
builder.add_node("investigation", investigation_node)

# e.g. route after the existing prediction step:
builder.add_edge("fraud_prediction", "investigation")
```

Because `InvestigationState` is a superset of `FraudAgentState`, shared keys
(`messages`, `question`, `documents`, `sources`, `answer`) sync automatically
when the subgraph runs as a node inside the parent graph.

## 4. Required integration changes (each needs approval)

1. **Parent state schema**: `FraudAgentState` (agent_state.py) must gain the
   investigation keys (or be replaced by `InvestigationState`) — otherwise
   LangGraph drops the subgraph's investigation-only outputs when writing
   back to the parent state. `InvestigationState` is a drop-in superset:
   existing keys and semantics are unchanged, so `agent_graph.py`, `hitl.py`
   and `api.py` keep working.
2. **Routing**: add the `investigation` node and an edge from wherever the
   prediction becomes available (e.g. after `tools`/`fraud_prediction` in
   `agent_graph.py`, or in a supervisor's router).
3. **Input marshalling**: build the input keys (`transaction`,
   `transaction_reference`, `model_prediction`, optionally
   `provided_evidence` from an earlier `retrieve` step) in the parent state
   before invoking the subgraph. The raw `ToolMessage` content from the
   existing `fraud_prediction` tool can be passed to `model_prediction`
   as-is (parsed by `parse_model_prediction`).
4. **HITL hook** (optional): in `hitl.py`, a decision of `INVESTIGATE` or a
   subgraph `requires_human_review=True` can interrupt before final response
   — the existing `interrupt()`/`Command(resume=...)` mechanism works
   unchanged because the subgraph never interrupts itself.

## 5. What was NOT changed (Phase 1)

`agent_state.py`, `agent_graph.py`, `fraud_tools.py`, `rag_retriever.py`,
`llm.py`, `config.py`, `observability.py`, `api.py`, `mcp_server.py` — all
untouched. The investigation package is purely additive and independently
testable (`tests/test_investigation_agent.py`).

## 5b. Implementation status: INTEGRATED (Phase 2A)

The wiring above is now implemented via a **thin wrapper module**,
`investigation_bridge.py` — the existing nodes are reused unchanged:

* **New topology** (OPT-IN — `hitl.build_hitl_graph(with_investigation=True)`
  or `FRAUD_INVESTIGATION_ENABLED=true|1|yes|on`; the flag DEFAULTS TO
  OFF, so the default build remains the legacy topology):
  `retrieve -> assistant -> tools (fraud_prediction, exactly once) ->
  prediction_handoff -> investigation -> human_review -> final_response`.
  Pure-RAG questions keep the original `assistant -> END` path; during a
  Vector Search outage they get a deterministic, no-LLM degraded answer
  (`rag_outage_response`) instead of an ungrounded one.
* **Human authority preserved**: every outcome (CLEAR / INVESTIGATE /
  ESCALATE / degraded / prediction failure) routes to the SAME existing
  `human_review` interrupt — the recommendation is advisory context in the
  review payload (`investigation` key) and never auto-decides.
* **Prediction errors** are surfaced only as closed categories
  (`endpoint_error` / `tool_input_rejected` / `malformed_response` /
  `missing` -> `MODEL_SERVING_ERROR` / `INVALID_TRANSACTION_INPUT` /
  `MALFORMED_MODEL_RESPONSE` / `NO_PREDICTION_AVAILABLE`); raw serving
  responses, exception messages and stack traces never enter state,
  payloads, logs or the UI.
* **Retrieval budget**: at most 2 Vector Search attempts per transaction
  (parent `retrieve` once; the subgraph re-retrieves only if the parent
  found nothing — parent evidence is reused via `provided_evidence`).
* **Unexpected subgraph exceptions** degrade to a schema-valid fallback
  `InvestigationReport` (never invents a label; always INVESTIGATE +
  human review) — the review thread never dies.
* **Feature flag**: `FRAUD_INVESTIGATION_ENABLED` defaults to OFF —
  `hitl.build_hitl_graph()` with neither argument nor env var compiles
  the legacy topology exactly (single graph, original tests, old
  checkpoints). Set `FRAUD_INVESTIGATION_ENABLED=true` (or pass
  `with_investigation=True`) to enable the investigation topology.
* **hitl.py changes are additive only**: builder delegation + flag,
  `investigation` / `rag_status` review-payload keys (only when present),
  `recommended_action` in `get_review_state`. The decision vocabulary
  (APPROVE | REJECT | INVESTIGATE) and interrupt/resume semantics are
  unchanged.
* **Reviewer UI** (`static/index.html`) renders the investigation report
  additively (advisory, `textContent`-only, no new security surface).
* **Tests**: `tests/test_investigation_integration.py` (24 tests, all
  dependencies faked/injected — no live endpoint is contacted). Full suite:
  117 passed (93 pre-existing + 24 new).

Known integration nuance: this langgraph version filters a node's input
state to the keys declared by its function's `state` annotation. The
bridge therefore wraps `human_review_node` with an
`InvestigationAgentState`-annotated delegate (`_human_review_bridge`) so
the existing node (annotated `ReviewAgentState`) receives the new keys
without any change to `hitl.py`.

## 6. Known limitation at integration time

The fraud serving endpoint `fraud-detection-serving` referenced by
`config.FRAUD_MODEL_ENDPOINT` is currently DELETED in this workspace, so a
live end-to-end run needs it recreated first (user approval; possibly paid).
The subgraph itself only needs the prediction VALUE, which the parent graph
supplies — unit tests are unaffected.
