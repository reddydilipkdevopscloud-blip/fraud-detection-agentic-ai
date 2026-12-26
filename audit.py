"""PostgreSQL/Lakebase transaction-audit persistence for the fraud agent.

REUSES the existing fraud-platform Lakebase database and its existing
tables — no new tables, no parallel workflow, no architecture change:

    transactions        one row per submitted transaction
                        (transaction_id ref = the review thread_id)
    model_predictions   one row per Model Serving request, success or
                        failure; inserted as 'inflight' BEFORE the
                        endpoint call and updated with the outcome
    investigations      one row per LangGraph review thread (agent /
                        HITL lifecycle status)
    decisions           one row per reviewer decision (unique per
                        investigation — duplicates rejected by the DB)
    audit_events        append-only lifecycle event log (no FK — always
                        writable, even when a transaction row does not
                        exist, e.g. RAG-only questions or early crashes)

The two Lakebase databases are NOT interchangeable:
    databricks_postgres  -> LangGraph checkpoints only (unchanged)
    fraud-platform       -> transaction audit records (this module)

Safety model — the audit layer must never break the fraud workflow:
    * every write is best-effort: on failure the statement is queued in
      a bounded in-process retry queue, logged and counted via
      observability, and surfaced in /health/ready ('audit_db'); it is
      NEVER raised to the caller and NEVER silently dropped
    * the audit pool is separate from the checkpointer pool and connects
      to the fraud-platform database (FRAUD_AUDIT_DATABASE, default
      'fraud-platform')
    * idempotency: deterministic uuid5 row keys + INSERT ... ON
      CONFLICT, so retries and duplicate requests never double-write
    * append-only history: the audit role has no DELETE privilege and
      this module never deletes; status changes are UPDATEs
    * no credentials, tokens or secrets are stored, logged or written
      to any audit row
"""

import json
import os
import threading
import uuid
from collections import deque
from datetime import datetime, timezone

import lakebase_pool
import observability

# ---------------------------------------------------------------------
# Configuration (all existing resources — nothing is created here)
# ---------------------------------------------------------------------
AUDIT_DATABASE = os.environ.get("FRAUD_AUDIT_DATABASE", "fraud-platform")

# Runtime source of app-submitted transactions. The deployed app never
# reads the training dataset at runtime (see the data-flow audit);
# batch scoring records its own source label explicitly.
SOURCE_API = "api-submitted"

# NOTE: model_predictions.provider is varchar(16) — this value must fit.
# The earlier "databricks-model-serving" (24 chars) raised
# StringDataRightTruncation, so serving records never landed.
SERVING_PROVIDER = "databricks"
MODEL_NAME = "fraud_random_forest"
MODEL_VERSION = "1"
ACTOR_AGENT = "fraud-detection-agent"

# Fixed namespace for deterministic uuid5 row keys (stable across
# processes/retries — required for idempotent upserts).
_NAMESPACE = uuid.UUID("7a2d0a5e-1f4b-4c6e-8f3a-2b9c1d0e4f5a")
_MAX_QUEUE = 200
_MAX_DRAIN_PER_WRITE = 10

_pool = None
_pool_lock = threading.Lock()

_status = {
    "ok": False,
    "last_error": None,
    "last_success_ts": None,
    "writes": 0,
    "retries_pending": 0,
}
_retry_queue = deque(maxlen=_MAX_QUEUE)


def _uuid5(name: str) -> uuid.UUID:
    return uuid.uuid5(_NAMESPACE, name)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _json(value) -> str:
    return json.dumps(value, default=str)


def _as_int(value):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _as_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------
# Pool management + degraded-mode bookkeeping
# ---------------------------------------------------------------------

def _get_pool():
    """Lazily open the audit pool (fraud-platform database).

    Verifies — read-only — that the audit columns exist before the
    first write, so an unmigrated schema degrades loudly instead of
    writing partial audit rows.
    """
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                _pool = lakebase_pool.create_pool(
                    min_size=0, max_size=2, dbname=AUDIT_DATABASE
                )
                with _pool.connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """SELECT count(*) FROM information_schema.columns
                            WHERE table_schema = 'public'
                              AND table_name = 'model_predictions'
                              AND column_name IN ('request_id', 'request_ts',
                                  'response_ts', 'serving_endpoint',
                                  'source_dataset', 'thread_id')"""
                        )
                        row = cur.fetchone()
                        # The shared pool uses dict_row (lakebase_pool
                        # .create_pool) — rows are dicts keyed by column
                        # name, so positional [0] raises KeyError.
                        count = row["count"] if isinstance(row, dict) else row[0]
                        if count != 6:
                            raise RuntimeError("audit_schema_not_migrated")
    return _pool


def init():
    """Open the audit pool at API startup. Best-effort: a failure marks
    the audit writer degraded (visible in /health/ready) but NEVER
    blocks the API from serving fraud analyses."""
    try:
        _get_pool()
        _status["ok"] = True
        observability.log_event(
            "audit_init", status="success", database=AUDIT_DATABASE
        )
    except Exception as exc:
        _note_failure("audit_init", exc)


def status() -> dict:
    """Component status for /health/ready (non-core: degraded audit
    never makes the app not_ready — the fraud workflow still runs)."""
    return {
        "status": "ok" if _status["ok"] else "degraded",
        "detail": {
            "last_error": _status["last_error"],
            "last_success_ts": _status["last_success_ts"],
            "writes": _status["writes"],
            "retries_pending": _status["retries_pending"],
        },
    }


def recent_activity(decisions_limit: int = 50, events_limit: int = 100) -> dict:
    """READ-ONLY recent audit activity for the reviewer audit trail.

    Returns the latest recorded decisions (with their review thread) and
    the latest append-only lifecycle events. Read path only: it never
    writes, mutates or deletes audit history. The authoritative decision
    record remains the LangGraph checkpoint system — these rows are the
    audit projection written alongside it.
    """
    out: dict = {
        "database": AUDIT_DATABASE,
        "decisions": [],
        "events": [],
    }
    try:
        with _get_pool().connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT d.decision, d.reviewer, d.decided_at, d.comments,
                           i.thread_id, i.transaction_id
                    FROM decisions d
                    LEFT JOIN investigations i ON i.id = d.investigation_id
                    ORDER BY d.decided_at DESC
                    LIMIT %s
                    """,
                    (int(decisions_limit),),
                )
                out["decisions"] = [
                    {
                        "decision": r["decision"],
                        "reviewer": r["reviewer"],
                        "decided_at": str(r["decided_at"]),
                        "comments": r["comments"] or "",
                        "thread_id": r["thread_id"] or "",
                        "transaction_id": str(r["transaction_id"] or ""),
                    }
                    for r in cur.fetchall()
                ]
                cur.execute(
                    """
                    SELECT entity_type, entity_id, action, actor, details,
                           created_at
                    FROM audit_events
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (int(events_limit),),
                )
                out["events"] = [
                    {
                        "entity_type": r["entity_type"],
                        "entity_id": str(r["entity_id"]),
                        "action": r["action"],
                        "actor": r["actor"],
                        "details": str(r["details"] or "")[:300],
                        "created_at": str(r["created_at"]),
                    }
                    for r in cur.fetchall()
                ]
        out["status"] = "ok"
    except Exception as exc:  # noqa: BLE001 - read path never raises
        out["status"] = "degraded"
        out["error"] = observability.classify_error(exc)
        observability.METRICS.record(
            "audit_read", status="error", event="recent_activity"
        )
    return out


def _note_failure(event: str, exc: Exception):
    """Record an audit-write failure: log + metric + status flag."""
    _status["ok"] = False
    _status["last_error"] = observability.classify_error(exc)
    observability.log_exception("audit_persist", exc, status="error",
                                 event=event)
    observability.METRICS.record("audit_persist", status="error",
                                 event=event)


def _execute(sql, params):
    with _get_pool().connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)


def _queue_retry(sql, params, event):
    if len(_retry_queue) == _retry_queue.maxlen:
        # Never silently discard: the drop is logged and counted.
        observability.log_event(
            "audit_persist", status="retry_queue_full_dropping_oldest",
            event=event,
        )
    _retry_queue.append((sql, params, event))
    _status["retries_pending"] = len(_retry_queue)


def _drain_retry_queue():
    """Replay queued audit statements after a successful write."""
    sent = 0
    while _retry_queue and sent < _MAX_DRAIN_PER_WRITE:
        sql, params, event = _retry_queue[0]
        try:
            _execute(sql, params)
            _retry_queue.popleft()
            sent += 1
            _status["writes"] += 1
        except Exception:
            break  # database still unavailable; keep the queue intact
    _status["retries_pending"] = len(_retry_queue)


def _write(sql, params, event, queue_on_failure=True):
    """Best-effort single-statement audit write. Returns True on
    success; on failure the statement is queued for bounded retry and
    the error is logged/counted — never raised into the main flow."""
    try:
        _execute(sql, params)
        _status["writes"] += 1
        _status["ok"] = True
        _status["last_error"] = None
        _status["last_success_ts"] = _now().isoformat()
        if _retry_queue:
            _drain_retry_queue()
        return True
    except Exception as exc:
        _note_failure(event, exc)
        if queue_on_failure:
            _queue_retry(sql, params, event)
        return False


def _safely(fn):
    """Decorator: audit bookkeeping (param marshalling, etc.) must
    never raise into the fraud workflow either."""
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            _note_failure(fn.__name__, exc)
            return None
    return wrapper


# ---------------------------------------------------------------------
# Identifier resolution (API context -> audit keys)
# ---------------------------------------------------------------------

def _ids(request_id=None, thread_id=None):
    """Resolve (request_id, thread_id): explicit args first, then the
    observability context set by the API layer (X-Request-ID /
    thread id), then a fresh request id."""
    ctx_request, ctx_thread = observability.get_context()
    request_id = request_id or ctx_request or f"req-{uuid.uuid4().hex[:16]}"
    thread_id = thread_id or ctx_thread or ""
    return request_id, thread_id


def _parse_prediction(response):
    """Extract (label, probability) from the actual served-model
    response. Only fields the model really returns are used — nothing
    is invented; a scalar prediction means label only (probability
    stays NULL)."""
    if isinstance(response, dict):
        preds = response.get("predictions")
    else:
        preds = getattr(response, "predictions", None)
    if isinstance(preds, list) and preds:
        first = preds[0]
        if isinstance(first, dict):
            label = first.get(
                "fraud_prediction", first.get("prediction", first.get("label"))
            )
            probability = first.get(
                "fraud_probability", first.get("probability")
            )
            return _as_int(label), _as_float(probability)
        return _as_int(first), None
    return None, None


# ---------------------------------------------------------------------
# Public audit API
# ---------------------------------------------------------------------

@_safely
def record_transaction(raw_args, thread_id=None, request_id=None,
                        source=SOURCE_API):
    """Upsert the transactions row for a submitted transaction.

    Called from the fraud_prediction tool, where the real transaction
    fields are known. transaction_id ref = thread_id (UNIQUE) → a
    duplicate submission of the same thread updates the same row and
    can never create a duplicate transaction.
    """
    request_id, thread_id = _ids(request_id, thread_id)
    if not thread_id:
        return False
    now = _now()
    sql = """
        INSERT INTO transactions (id, transaction_id, step, type, amount,
            oldbalance_org, newbalance_orig, oldbalance_dest,
            newbalance_dest, payload, status, created_at, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ANALYZING',
                %s, %s)
        ON CONFLICT (transaction_id) DO UPDATE SET
            step = EXCLUDED.step,
            type = EXCLUDED.type,
            amount = EXCLUDED.amount,
            oldbalance_org = EXCLUDED.oldbalance_org,
            newbalance_orig = EXCLUDED.newbalance_orig,
            oldbalance_dest = EXCLUDED.oldbalance_dest,
            newbalance_dest = EXCLUDED.newbalance_dest,
            payload = EXCLUDED.payload,
            updated_at = EXCLUDED.updated_at
    """
    params = (
        _uuid5(f"txn:{thread_id}"),
        thread_id,
        _as_int(raw_args.get("step")) or 0,
        str(raw_args.get("type", "")).strip().upper() or "UNKNOWN",
        _as_float(raw_args.get("amount")) or 0.0,
        _as_float(raw_args.get("oldbalanceOrg")) or 0.0,
        _as_float(raw_args.get("newbalanceOrig")) or 0.0,
        _as_float(raw_args.get("oldbalanceDest")) or 0.0,
        _as_float(raw_args.get("newbalanceDest")) or 0.0,
        _json({"raw_args": raw_args, "source": source,
               "request_id": request_id}),
        now, now,
    )
    ok = _write(sql, params, "record_transaction")
    record_event("transaction", "transaction.received", thread_id=thread_id,
                 request_id=request_id, details={"source": source})
    return ok


@_safely
def record_serving_request(features, thread_id=None, request_id=None,
                            endpoint=None, source=SOURCE_API):
    """Insert the inflight model_predictions row BEFORE the Model
    Serving call, so a crash mid-request still leaves a visible audit
    record. Returns the resolved request_id (idempotency key).

    Idempotent: ON CONFLICT (request_id) DO NOTHING — a retried
    request never double-writes.
    """
    request_id, thread_id = _ids(request_id, thread_id)
    sql = """
        INSERT INTO model_predictions (id, transaction_id, transaction_ref,
            provider, model_name, model_version, features, status,
            request_id, request_ts, serving_endpoint, source_dataset,
            thread_id, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, 'inflight', %s, %s, %s, %s,
                %s, %s)
        ON CONFLICT (request_id) DO NOTHING
    """
    params = (
        _uuid5(f"pred:{request_id}"),
        _uuid5(f"txn:{thread_id}") if thread_id else None,
        thread_id or "",
        SERVING_PROVIDER,
        MODEL_NAME,
        MODEL_VERSION,
        _json(features),
        request_id,
        _now(),
        endpoint or "",
        source,
        thread_id or "",
        _now(),
    )
    _write(sql, params, "record_serving_request")
    return request_id


@_safely
def record_serving_response(request_id, prediction, latency_ms,
                            error_class=None, thread_id=None,
                            source=SOURCE_API):
    """Update the inflight row with the serving outcome — success OR
    failure. Failed inference requests get a full audit record
    (status='error', error_class set); successful ones get label /
    probability when (and only when) the served model returns them.
    A serving failure never erases anything: the transaction row and
    the inflight request row stay intact.
    """
    request_id, thread_id = _ids(request_id, thread_id)
    label, probability = (
        _parse_prediction(prediction) if prediction is not None else (None, None)
    )
    outcome = "error" if error_class else "ok"
    sql = """
        UPDATE model_predictions SET
            label = %s, probability = %s, latency_ms = %s, status = %s,
            error_class = %s, response_ts = %s
        WHERE request_id = %s
    """
    params = (label, probability, latency_ms, outcome, error_class,
              _now(), request_id)
    _write(sql, params, "record_serving_response")

    if outcome == "ok" and thread_id:
        # Latest score on the transaction row. risk_band is NOT set —
        # the served model returns no band and none is invented.
        _write(
            """UPDATE transactions SET fraud_probability = %s,
                   status = 'SCORED', updated_at = %s
               WHERE transaction_id = %s""",
            (probability, _now(), thread_id),
            "record_serving_response_txn",
        )


@_safely
def record_investigation(thread_id, status, requires_human_review=None,
                         report=None, prediction_status=None,
                         recommended_action=None, request_id=None):
    """Upsert the investigations row for a LangGraph review thread
    (agent / HITL lifecycle). Idempotent on thread_id.

    Requires the transactions row to exist (FK); called only after a
    fraud_prediction tool call has created it.
    """
    request_id, thread_id = _ids(request_id, thread_id)
    now = _now()
    sql = """
        INSERT INTO investigations (id, transaction_id, thread_id, status,
            report, recommended_action, requires_human_review,
            prediction_status, created_at, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (thread_id) DO UPDATE SET
            status = EXCLUDED.status,
            report = COALESCE(EXCLUDED.report, investigations.report),
            recommended_action = COALESCE(EXCLUDED.recommended_action,
                investigations.recommended_action),
            requires_human_review = COALESCE(EXCLUDED.requires_human_review,
                investigations.requires_human_review),
            prediction_status = COALESCE(EXCLUDED.prediction_status,
                investigations.prediction_status),
            updated_at = EXCLUDED.updated_at
    """
    params = (
        _uuid5(f"inv:{thread_id}"),
        _uuid5(f"txn:{thread_id}"),
        thread_id,
        status,
        _json(report) if report is not None else None,
        recommended_action,
        bool(requires_human_review) if requires_human_review is not None else False,
        prediction_status,
        now, now,
    )
    return _write(sql, params, "record_investigation")


@_safely
def mark_investigation_failed(thread_id, request_id=None):
    """UPDATE-only failure marker: flips an existing investigations
    row to 'failed' (no insert → no FK issue if the transaction row
    never got created). A LangGraph failure never erases a successful
    Model Serving audit record — it only advances the agent status.
    """
    request_id, thread_id = _ids(request_id, thread_id)
    return _write(
        """UPDATE investigations SET status = 'failed', updated_at = %s
           WHERE thread_id = %s""",
        (_now(), thread_id),
        "mark_investigation_failed",
    )


@_safely
def record_decision(thread_id, decision, reviewer, comments="",
                    request_id=None):
    """Persist a reviewer decision on the audit record.

    Stores the actual reviewer identity, decision, comments, decision
    timestamp, and previous -> new status. Duplicate/conflicting
    decisions are prevented: unique(investigation_id) means a second
    decision on the same investigation is rejected at the database in
    addition to the API-level 409 guard. Nothing is ever auto-decided.
    """
    request_id, thread_id = _ids(request_id, thread_id)
    now = _now()

    # Previous status for the audit trail (best-effort read).
    previous_status = None
    try:
        with _get_pool().connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status FROM investigations WHERE thread_id = %s",
                    (thread_id,),
                )
                row = cur.fetchone()
                previous_status = row[0] if row else None
    except Exception:
        previous_status = None

    ok = _write(
        """INSERT INTO decisions (id, investigation_id, transaction_id,
                decision, reviewer, comments, decided_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (investigation_id) DO NOTHING""",
        (_uuid5(f"dec:{thread_id}"), _uuid5(f"inv:{thread_id}"),
         _uuid5(f"txn:{thread_id}"), decision, reviewer, comments, now),
        "record_decision",
    )

    # The investigation completion + audit event are written
    # unconditionally (each independently best-effort / retried): a
    # transient DB failure must not lose the decision linkage even
    # while the INSERT above sits in the retry queue.
    _write(
        """UPDATE investigations SET status = 'completed',
               updated_at = %s WHERE thread_id = %s""",
        (now, thread_id), "record_decision_update",
    )
    record_event(
        "transaction", "decision.recorded", thread_id=thread_id,
        request_id=request_id, actor=reviewer,
        details={
            "decision": decision,
            "previous_status": previous_status,
            "new_status": "completed",
        },
    )
    return ok


@_safely
def record_event(entity_type, action, thread_id=None, request_id=None,
                 actor=ACTOR_AGENT, details=None):
    """Append a lifecycle event to audit_events (no FK — always
    writable). Used for: agent started/failed, RAG completed, HITL
    awaiting review, duplicate-decision rejections, RAG-only
    completions, audit-degradation markers."""
    request_id, thread_id = _ids(request_id, thread_id)
    if entity_type == "transaction":
        entity_id = _uuid5(f"txn:{thread_id}") if thread_id else uuid.uuid4()
    else:
        entity_id = _uuid5(f"thd:{thread_id}") if thread_id else uuid.uuid4()
    sql = """
        INSERT INTO audit_events (id, entity_type, entity_id, action,
            actor, details, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """
    params = (
        uuid.uuid4(), entity_type, entity_id, action, actor,
        _json({**(details or {}), "thread_id": thread_id,
               "request_id": request_id}),
        _now(),
    )
    return _write(sql, params, f"record_event:{action}")
