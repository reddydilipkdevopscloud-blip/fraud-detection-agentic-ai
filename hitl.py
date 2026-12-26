"""Human-in-the-Loop (HITL) review workflow for the fraud intelligence agent.

Extends the modular fraud agent with a human approval step. After the
fraud_prediction tool runs, execution genuinely PAUSES (langgraph
interrupt) and waits for a human decision before the final response.

Graph:
    START -> retrieve -> assistant --(no tool call)--> END
                            |                         (pure RAG questions, unchanged)
                            +-(tool call)-> tools -> human_review [PAUSE]
                                                            |
                                                            v
                                                       final_response -> END

Decisions: APPROVE | REJECT | INVESTIGATE

PERSISTENCE:
    By default the shared graph (get_hitl_graph()) falls back to
    MemorySaver — thread state then lives in process memory and is
    lost on kernel restart. For durable persistence, pass the Lakebase
    PostgresSaver to get_hitl_graph(checkpointer=...); review threads
    are then stored in PostgreSQL and survive restarts.
"""

import os
import re

from langchain_core.messages import HumanMessage, SystemMessage
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition
from langgraph.types import Command, interrupt

from agent_graph import assistant_node, retrieval_node
from agent_state import FraudAgentState
from config import RECURSION_LIMIT
from fraud_tools import fraud_prediction
from llm import get_llm
import audit
import observability

APPROVE = "APPROVE"
REJECT = "REJECT"
INVESTIGATE = "INVESTIGATE"
VALID_DECISIONS = {APPROVE, REJECT, INVESTIGATE}

# RAG chunk text is truncated in the review payload for readability
REVIEW_CHUNK_PREVIEW_CHARS = 800


class ReviewAgentState(FraudAgentState):
    """FraudAgentState extended with human review fields."""

    human_decision: str
    reviewer_comments: str
    review_payload: dict


def _extract_review_context(messages: list) -> tuple:
    """Pull the fraud_prediction transaction args and model output
    from the message history (ToolMessage result + AIMessage tool_call)."""

    transaction = None
    prediction = None

    for message in reversed(messages):
        if prediction is None and type(message).__name__ == "ToolMessage":
            prediction = str(getattr(message, "content", ""))

        if transaction is None and getattr(message, "tool_calls", None):
            for tool_call in message.tool_calls:
                if tool_call.get("name") == "fraud_prediction":
                    transaction = tool_call.get("args", {})

        if transaction is not None and prediction is not None:
            break

    return transaction, prediction


def human_review_node(state: ReviewAgentState):
    """Pause execution and present the case to a human reviewer.

    interrupt() halts the graph here. It returns only when the workflow
    is resumed with Command(resume={"decision": ..., "comments": ...}).
    Invalid decisions re-prompt; nothing is ever auto-approved.
    """

    transaction, prediction = _extract_review_context(state["messages"])

    review_payload = {
        "transaction": transaction or {},
        # Phase 2A: prefer the normalized, closed-enum prediction
        # (dict) produced by prediction_handoff; legacy threads keep the
        # raw tool string path. Raw serving responses are never surfaced
        # to reviewers when the investigation integration is active.
        "model_prediction": (
            state.get("model_prediction") or prediction or "No prediction returned"
        ),
        "rag_findings": [
            {
                "source": doc["source"],
                "chunk_text": doc["chunk_text"][:REVIEW_CHUNK_PREVIEW_CHARS],
            }
            for doc in state.get("documents", [])
        ],
        "sources": state.get("sources", []),
        "valid_decisions": sorted(VALID_DECISIONS),
    }

    # Phase 2A additive advisory context (present ONLY when the
    # investigation subgraph ran; legacy reviews are unchanged). The
    # recommendation NEVER auto-decides — the human decision is
    # authoritative.
    if state.get("investigation_report"):
        review_payload["investigation"] = state["investigation_report"]
    if state.get("rag_status"):
        review_payload["rag_status"] = state["rag_status"]

    prompt = review_payload

    while True:
        decision_data = interrupt(prompt)

        if (
            isinstance(decision_data, dict)
            and decision_data.get("decision") in VALID_DECISIONS
        ):
            break

        prompt = {
            "status": "invalid_decision",
            "message": (
                "Decision must be APPROVE, REJECT or INVESTIGATE. "
                "Resubmit via resume_with_decision()."
            ),
            "review_payload": review_payload,
        }

    return {
        "human_decision": decision_data["decision"],
        "reviewer_comments": decision_data.get("comments", ""),
        "review_payload": review_payload,
    }


def final_response_node(state: ReviewAgentState):
    """Synthesize the final case summary after the human decision."""

    context = "\n\n".join(
        f"Source: {doc['source']}\n{doc['chunk_text']}"
        for doc in state.get("documents", [])
    )

    system_message = SystemMessage(
        content=f"""
        You are a Fraud Intelligence Assistant producing the final
        case summary after a human review.

        The fraud prediction model produced a result, and a human
        reviewer has now made a decision.

        Human decision: {state.get("human_decision")}
        Reviewer comments: {state.get("reviewer_comments") or "None provided"}

        In your summary:
        1. State the transaction and the model prediction.
        2. State the human decision clearly — it is authoritative and
           overrides the model score.
        3. For REJECT, note that the transaction should be blocked or
           declined, citing the reviewer's reasons.
        4. For INVESTIGATE, list the specific follow-up checks
           suggested by the reviewer comments and the retrieved
           documents.
        5. For APPROVE, note that the transaction may proceed.
        6. Cite source filenames where relevant.

        Retrieved knowledge:
        {context}
        """
    )

    with observability.timed("llm_invoke"):
        response = get_llm().invoke(
            [system_message] + state["messages"]
        )

    return {
        "messages": [response],
        "answer": response.content,
    }


def build_hitl_graph(checkpointer=None, with_investigation=None):
    """Compile the HITL fraud intelligence graph.

    Pass a durable checkpointer (e.g. Postgres) for production use.

    Phase 2A: OPT-IN — the investigation topology is enabled ONLY via
    with_investigation=True or FRAUD_INVESTIGATION_ENABLED in
    "true"/"1"/"yes"/"on". The flag DEFAULTS TO OFF (approved design),
    so build_hitl_graph() with neither argument nor env var compiles
    the LEGACY topology exactly as before. When enabled, transactions
    route through the fraud investigation subgraph after the prediction
    and then to the SAME human_review interrupt — the investigation
    recommendation is advisory context only and never auto-decides.
    """

    if with_investigation is None:
        with_investigation = os.environ.get(
            "FRAUD_INVESTIGATION_ENABLED", "false"
        ).strip().lower() in ("true", "1", "yes", "on")

    if with_investigation:
        from investigation_bridge import build_hitl_graph_with_investigation

        return build_hitl_graph_with_investigation(checkpointer)

    builder = StateGraph(ReviewAgentState)

    builder.add_node("retrieve", retrieval_node)
    builder.add_node("assistant", assistant_node)
    builder.add_node("tools", ToolNode([fraud_prediction]))
    builder.add_node("human_review", human_review_node)
    builder.add_node("final_response", final_response_node)

    builder.add_edge(START, "retrieve")
    builder.add_edge("retrieve", "assistant")

    # No tool call -> END (pure RAG questions). Tool call -> tools.
    builder.add_conditional_edges("assistant", tools_condition)

    # After prediction, pause for human review instead of answering.
    builder.add_edge("tools", "human_review")
    builder.add_edge("human_review", "final_response")
    builder.add_edge("final_response", END)

    return builder.compile(
        checkpointer=checkpointer if checkpointer is not None else MemorySaver()
    )


_hitl_graph = None


def get_hitl_graph(checkpointer=None):
    """Return the shared HITL graph.

    Pass a durable checkpointer (e.g. the Lakebase PostgresSaver) so
    review threads persist in PostgreSQL and survive restarts.
    Falls back to MemorySaver only when no checkpointer is supplied
    (development only). Passing a DIFFERENT checkpointer re-wires the
    graph (e.g. after a pool was recreated in the same process).
    """
    global _hitl_graph
    if _hitl_graph is None or (
        checkpointer is not None
        and checkpointer is not getattr(_hitl_graph, "checkpointer", None)
    ):
        _hitl_graph = build_hitl_graph(
            checkpointer if checkpointer is not None else MemorySaver()
        )
    return _hitl_graph


def _thread_config(thread_id: str) -> dict:
    return {
        "configurable": {"thread_id": thread_id},
        "recursion_limit": RECURSION_LIMIT,
    }


def _extract_interrupt(result: dict):
    interrupts = result.get("__interrupt__")
    if not interrupts:
        return None
    first = interrupts[0]
    return getattr(first, "value", first)


def start_transaction_review(question: str, thread_id: str) -> dict:
    """Start a fraud transaction review.

    Runs the agent (RAG + fraud prediction) until it pauses at the
    human review node. Returns the review payload for the reviewer.
    Pure RAG questions (no prediction requested) complete without
    pausing.
    """

    # Bind the thread to the observability context so audit writes made
    # inside the graph (fraud_tools) resolve the thread id even when
    # this entry point is called directly (notebook / MCP / batch)
    # rather than through the API layer. Without it, record_transaction
    # skips and downstream inserts fail on NOT NULL / FK constraints.
    observability.set_context(request_id=thread_id, thread_id=thread_id)

    try:
        result = get_hitl_graph().invoke(
            {
                "question": question,
                "messages": [HumanMessage(content=question)],
                "documents": [],
                "sources": [],
                "answer": "",
                "human_decision": "",
                "reviewer_comments": "",
                "review_payload": {},
            },
            config=_thread_config(thread_id),
        )
    except Exception as exc:
        # Audit: a LangGraph failure must NEVER erase a successful
        # Model Serving audit record — it only advances the agent
        # status on the audit record to 'failed' (UPDATE, no deletes).
        audit.record_event(
            "thread", "agent.failed",
            details={"error": type(exc).__name__},
        )
        audit.mark_investigation_failed(thread_id)
        raise

    interrupt_value = _extract_interrupt(result)

    if interrupt_value is not None:
        observability.METRICS.record("hitl_review_started", status="paused")
        observability.log_event("hitl_review_started", status="paused")
        # Audit: the thread is durably paused for human review — the
        # investigation row records awaiting-review + the full review
        # payload (transaction, model prediction, RAG findings).
        audit.record_investigation(
            thread_id, "awaiting_review",
            requires_human_review=True,
            report=(
                interrupt_value
                if isinstance(interrupt_value, dict) else None
            ),
        )
        audit.record_event("thread", "hitl.awaiting_review")
        return {
            "status": "awaiting_review",
            "thread_id": thread_id,
            "review": interrupt_value,
        }

    observability.METRICS.record("hitl_review_started", status="completed_no_review")
    observability.log_event("hitl_review_started", status="completed_no_review")
    # Audit: pure RAG question — no transaction was analyzed, so there
    # is intentionally no transactions/investigations row; the
    # lifecycle is still durably logged in audit_events.
    audit.record_event("thread", "agent.completed_no_review")
    return {
        "status": "completed_no_review_needed",
        "thread_id": thread_id,
        "answer": result.get("answer", ""),
        "sources": result.get("sources", []),
    }


def resume_with_decision(
    thread_id: str,
    decision: str,
    comments: str = "",
    reviewer: str = "",
) -> dict:
    """Resume a paused review with the human decision.

    decision must be APPROVE, REJECT or INVESTIGATE. comments are
    stored in graph state alongside the decision. Returns the final
    case summary. Invalid decisions raise ValueError without
    touching the paused thread.

    DUPLICATE-DECISION GUARD: a thread that already has a recorded
    (completed) human decision is rejected with ValueError instead of
    being silently re-decided by langgraph. The API layer maps this
    to HTTP 409. Decisions remain authoritative and are never
    overwritten.
    """

    # Bind the thread to the observability context (see
    # start_transaction_review) so direct-path decision audit writes
    # carry the thread id.
    observability.set_context(request_id=thread_id, thread_id=thread_id)

    normalized = decision.strip().upper()

    if normalized not in VALID_DECISIONS:
        raise ValueError(
            f"Invalid decision '{decision}'. "
            f"Must be one of: {sorted(VALID_DECISIONS)}"
        )

    # Fail fast on duplicate decisions BEFORE invoking the graph, so
    # an earlier human decision can never be silently replaced.
    state = get_review_state(thread_id)
    if state["human_decision"] and not state["paused_for_review"]:
        observability.METRICS.record(
            "hitl_decision", status="rejected_duplicate",
            decision=normalized,
        )
        # Audit: the rejected duplicate decision is durably logged
        # (identity + attempted decision) — nothing is overwritten.
        audit.record_event(
            "thread", "decision.rejected_duplicate",
            actor=reviewer or audit.ACTOR_AGENT,
            details={"attempted_decision": normalized,
                     "existing_decision": state["human_decision"]},
        )
        raise ValueError(
            f"Review thread '{thread_id}' already has a recorded "
            f"decision ({state['human_decision']}); duplicate or "
            f"conflicting decisions are rejected."
        )

    observability.METRICS.record(
        "hitl_decision", status="submitted", decision=normalized
    )
    observability.log_event(
        "hitl_decision", status="submitted", decision=normalized
    )

    result = get_hitl_graph().invoke(
        Command(resume={"decision": normalized, "comments": comments}),
        config=_thread_config(thread_id),
    )

    interrupt_value = _extract_interrupt(result)

    if interrupt_value is not None:
        return {
            "status": "awaiting_review",
            "thread_id": thread_id,
            "review": interrupt_value,
        }

    observability.METRICS.record("hitl_review_completed", status="completed",
                                 decision=normalized)
    observability.log_event("hitl_review_completed", status="completed",
                            decision=normalized)
    # Audit: durable reviewer decision on the transaction's audit
    # record — actual reviewer identity, decision, comments, timestamp,
    # previous -> new status. Unique(investigation_id) prevents
    # duplicate/conflicting decisions at the DB level as well.
    audit.record_decision(
        thread_id, normalized,
        reviewer or audit.ACTOR_AGENT, comments,
    )
    return {
        "status": "completed",
        "thread_id": thread_id,
        "human_decision": result.get("human_decision", ""),
        "reviewer_comments": result.get("reviewer_comments", ""),
        "answer": result.get("answer", ""),
        "sources": result.get("sources", []),
    }


def _prediction_text(prediction) -> str:
    """Normalize a stored model prediction (string or object) to text.

    Checkpoints store the Model Serving QueryEndpointResponse either as
    its repr string or as the object itself; both carry a
    `predictions=[<float>]` fragment. Never fabricated — empty string
    when nothing was stored.
    """
    if prediction is None:
        return ""
    if isinstance(prediction, str):
        return prediction
    if isinstance(prediction, dict):
        preds = prediction.get("predictions")
        if isinstance(preds, list) and preds:
            return f"predictions={preds}"
        return str(prediction)
    return repr(prediction)


_PREDICTION_SCORE_RE = re.compile(
    r"predictions=\[(-?[0-9]+(?:\.[0-9]+)?(?:[eE][-+]?[0-9]+)?)\]"
)


def _risk_score_from_prediction(prediction):
    """Best-effort numeric fraud risk score from the stored prediction.

    Returns (score, available): the parsed model fraud probability, or
    (None, False) when the stored payload has no numeric prediction —
    displayed honestly as unavailable, never fabricated.
    """
    match = _PREDICTION_SCORE_RE.search(_prediction_text(prediction))
    if match:
        try:
            return float(match.group(1)), True
        except ValueError:
            pass
    return None, False


def _review_payload_from_state(values: dict, snapshot) -> dict:
    """Return a thread's review payload READ-ONLY from checkpoints.

    Preference order (checkpoint contents are never modified):
      1. the committed `review_payload` channel value — threads whose
         human_review node completed its write (decided threads);
      2. the payload carried by the human_review interrupt — threads
         currently PAUSED at the human_review node (the node's write is
         still pending, so the payload only exists as the interrupt
         value);
      3. empty dict — threads that never reached human review (pure RAG
         / non-review graphs); callers display an honest N/A.
    """
    payload = values.get("review_payload")
    if isinstance(payload, dict) and payload:
        return payload
    tasks = getattr(snapshot, "tasks", None) or []
    if isinstance(tasks, dict):  # older langgraph exposes tasks as a dict
        tasks = list(tasks.values())
    for task in tasks:
        for intr in (getattr(task, "interrupts", None) or []):
            value = getattr(intr, "value", None)
            if isinstance(value, dict) and value.get("transaction"):
                return value
    return payload if isinstance(payload, dict) else {}


def get_review_state(thread_id: str) -> dict:
    """Inspect the paused/completed state of a review thread.

    Exposes the transaction-level review payload (transaction,
    model prediction, RAG findings, sources) that is already persisted
    in the thread's LangGraph checkpoints — read-only, additive, and
    empty (never fabricated) for threads that never produced one.
    """

    snapshot = get_hitl_graph().get_state(_thread_config(thread_id))

    values = snapshot.values or {}
    review_payload = _review_payload_from_state(values, snapshot)
    risk_score, risk_available = _risk_score_from_prediction(
        review_payload.get("model_prediction")
    )

    return {
        "thread_id": thread_id,
        "next_node": list(snapshot.next) if snapshot.next else [],
        "paused_for_review": "human_review" in (snapshot.next or []),
        "human_decision": values.get("human_decision", ""),
        "reviewer_comments": values.get("reviewer_comments", ""),
        "answer": values.get("answer", ""),
        # Phase 2A additive: advisory recommendation (empty on legacy
        # threads — never authoritative).
        "recommended_action": values.get("recommended_action", ""),
        # Transaction-level data, READ-ONLY from the existing checkpoints
        # (committed review_payload or the human_review interrupt value).
        "review_payload": review_payload,
        "risk_score": risk_score if risk_available else None,
        "sources": values.get("sources", []),
        # Existence discriminator: threads with NO persisted checkpoints
        # at all have empty snapshot metadata. The API uses this to 404
        # truly unknown thread IDs while returning honest N/A for real
        # threads that merely lack a decision/answer.
        "thread_exists": snapshot.metadata is not None,
    }
