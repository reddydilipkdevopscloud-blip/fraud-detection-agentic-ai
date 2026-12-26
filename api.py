"""FastAPI backend for the agentic fraud-detection HITL workflow.

Endpoints:
    GET  /health                              liveness + wiring check
    POST /fraud/analyze                       start a fraud review thread
    GET  /fraud/review/{thread_id}           inspect review state
    POST /fraud/review/{thread_id}/decision  submit APPROVE/REJECT/INVESTIGATE
    GET  /                                    reviewer interface (static)

All review threads persist in Lakebase PostgreSQL via PostgresSaver.
OAuth credentials are minted dynamically per connection — never
hardcoded. Run standalone: uvicorn api:app --host 0.0.0.0 --port 8000
(see DEPLOYMENT.md for Databricks Apps GUI deployment).

Reviewer authentication/authorization: the reviewer endpoints require
the Databricks Apps trusted identity headers (X-Forwarded-*) AND an
identity listed in the AUTHORIZED_REVIEWERS allow-list — see
require_authorized_reviewer() below. / and /health remain open.
"""

import os
import sys
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

import audit
import hitl
import lakebase_pool
import observability

# ---------------------------------------------------------------------
# Reviewer authentication & authorization (Databricks Apps native)
# ---------------------------------------------------------------------
# Databricks Apps terminates user authentication (OAuth 2.0 / SSO) at
# the platform reverse proxy; the app is only reachable through that
# proxy, which forwards the VERIFIED caller identity to the app in
# trusted headers:
#   X-Forwarded-Email               user email provided by the IdP
#   X-Forwarded-User                user identifier provided by the IdP
#   X-Forwarded-Preferred-Username  user name provided by the IdP
#
# Authorization: the forwarded identity must be listed in the
# AUTHORIZED_REVIEWERS environment variable (comma-separated emails
# or user identifiers), configured at deployment time in the
# Databricks Apps environment settings. Fail-closed:
#   - no identity headers forwarded  -> 401 (unauthenticated)
#   - AUTHORIZED_REVIEWERS unset    -> 503 (authorization unconfigured)
#   - identity not in the allow-list -> 403 (not an authorized reviewer)
# Reviewer identities are never logged.
#
# TRUST BOUNDARY: these headers are only trustworthy on requests that
# arrive through the Databricks Apps proxy (all production traffic).
# A standalone `uvicorn` run (development) accepts headers directly
# from the client and must NOT be treated as an authenticated
# production deployment.

AUTHORIZED_REVIEWERS_ENV = "AUTHORIZED_REVIEWERS"


def _authorized_reviewers() -> frozenset:
    """Parse the AUTHORIZED_REVIEWERS allow-list (empty when unset)."""
    raw = os.environ.get(AUTHORIZED_REVIEWERS_ENV, "")
    return frozenset(
        ident.strip().lower()
        for ident in raw.split(",")
        if ident.strip()
    )


def require_authorized_reviewer(
    x_forwarded_email: Optional[str] = Header(default=None),
    x_forwarded_user: Optional[str] = Header(default=None),
    x_forwarded_preferred_username: Optional[str] = Header(
        default=None
    ),
) -> str:
    """Reject requests that are not from an authorized reviewer.

    Identity is taken exclusively from the Databricks Apps trusted
    X-Forwarded-* headers; no client-supplied token, password or
    identity is accepted.
    """
    identity = next(
        (
            value.strip()
            for value in (
                x_forwarded_email,
                x_forwarded_user,
                x_forwarded_preferred_username,
            )
            if value and value.strip()
        ),
        None,
    )

    if identity is None:
        observability.METRICS.record(
            "api_auth", status="unauthenticated"
        )
        raise HTTPException(
            status_code=401,
            detail=(
                "Authentication required: no reviewer identity "
                "was forwarded with the request."
            ),
        )

    allowed = _authorized_reviewers()
    if not allowed:
        observability.METRICS.record(
            "api_auth", status="unconfigured"
        )
        raise HTTPException(
            status_code=503,
            detail="Reviewer authorization is not configured.",
        )

    if identity.lower() not in allowed:
        observability.METRICS.record("api_auth", status="forbidden")
        raise HTTPException(
            status_code=403,
            detail="Reviewer is not authorized for this action.",
        )

    observability.METRICS.record("api_auth", status="success")
    return identity


_pool = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Open the Lakebase pool and wire the durable HITL graph."""
    global _pool
    _pool = lakebase_pool.create_pool(min_size=1, max_size=2)
    hitl.get_hitl_graph(
        checkpointer=lakebase_pool.create_checkpointer(_pool)
    )
    # Audit persistence (existing fraud-platform DB) — best-effort init:
    # a failure degrades the audit writer (visible in /health/ready)
    # but never blocks the API from serving fraud analyses.
    audit.init()
    observability.METRICS.record("api_startup", status="success")
    observability.log_event("api_startup", status="success")
    yield
    _pool.close()
    observability.METRICS.record("api_shutdown", status="success")
    observability.log_event("api_shutdown", status="success")


app = FastAPI(title="Fraud Agent HITL API", version="1.0.0", lifespan=lifespan)


# ---------------------------------------------------------------------
# Request middleware: correlation IDs + request received/completed logs
# ---------------------------------------------------------------------

@app.middleware("http")
async def request_middleware(request: Request, call_next):
    """Attach a request ID, log request start/end, record latency.

    The request path appears ONLY in log fields (never as a metric
    label); metric labels are bounded to status codes.
    """
    request_id = request.headers.get("X-Request-ID") or observability.new_request_id()
    observability.set_context(request_id=request_id)
    started = time.perf_counter()
    observability.log_event(
        "api_request",
        status="received",
        method=request.method,
        path=request.url.path,
    )
    try:
        response = await call_next(request)
    except Exception as exc:
        observability.METRICS.record(
            "api_request",
            latency_ms=round((time.perf_counter() - started) * 1000.0, 1),
            status="error",
        )
        observability.log_event(
            "api_request", status="error", method=request.method,
            path=request.url.path, error=observability.classify_error(exc),
        )
        raise
    latency_ms = round((time.perf_counter() - started) * 1000.0, 1)
    observability.METRICS.record(
        "api_request",
        latency_ms=latency_ms,
        status=str(response.status_code),
    )
    observability.log_event(
        "api_request",
        status="completed",
        method=request.method,
        path=request.url.path,
        status_code=response.status_code,
    )
    response.headers["X-Request-ID"] = request_id
    observability.clear_context()
    return response


# ---------------------------------------------------------------------
# Per-thread decision locks: serialize concurrent decisions on the
# same review thread so an earlier human decision is never overwritten
# (second submitter gets 409 after the first completes).
# ---------------------------------------------------------------------

_decision_locks_guard = threading.Lock()
_decision_locks: dict = {}


def _thread_decision_lock(thread_id: str) -> threading.Lock:
    with _decision_locks_guard:
        lock = _decision_locks.get(thread_id)
        if lock is None:
            lock = threading.Lock()
            _decision_locks[thread_id] = lock
        return lock


def _release_thread_lock(thread_id: str, lock: threading.Lock):
    with _decision_locks_guard:
        if _decision_locks.get(thread_id) is lock:
            del _decision_locks[thread_id]


class AnalyzeRequest(BaseModel):
    question: str = Field(
        min_length=5,
        description="Fraud question or transaction to analyze",
    )


class DecisionRequest(BaseModel):
    decision: str = Field(description="APPROVE, REJECT or INVESTIGATE")
    comments: str = ""


def _unknown_thread(thread_id: str) -> bool:
    """True only when the thread has NO persisted checkpoints at all.

    Real threads that merely lack a decision or final answer (pure
    RAG questions, non-review graphs) are returned by the API with
    honest N/A fields — not as 404 — so they remain visible in the
    review console queue.
    """
    state = hitl.get_review_state(thread_id)
    return not state.get("thread_exists", False)


# ---------------------------------------------------------------------
# Health: alive (cheap, no external calls) vs ready (component probes)
# ---------------------------------------------------------------------


def _safe_probe(probe):
    """Run a component probe; a failing dependency NEVER crashes health.
    Only the exception class name is reported (no hosts, no secrets)."""
    started = time.perf_counter()
    try:
        probe()
        return {
            "status": "ok",
            "latency_ms": round((time.perf_counter() - started) * 1000.0, 1),
        }
    except Exception as exc:
        return {
            "status": "unavailable",
            "error": type(exc).__name__,
        }


def _probe_lakebase():
    if _pool is None:
        raise RuntimeError("pool_not_initialized")
    if _pool.closed:
        raise RuntimeError("pool_closed")
    with _pool.connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()


def _probe_llm():
    from config import LLM_ENDPOINT, get_workspace_client

    get_workspace_client().serving_endpoints.get(name=LLM_ENDPOINT)


def _probe_vector_search():
    from config import VECTOR_SEARCH_INDEX, get_workspace_client

    get_workspace_client().vector_search_indexes.get_index(
        index_name=VECTOR_SEARCH_INDEX
    )


def _probe_model_serving():
    from config import FRAUD_MODEL_ENDPOINT, get_workspace_client

    get_workspace_client().serving_endpoints.get(name=FRAUD_MODEL_ENDPOINT)


def _checkpointer_status() -> dict:
    name = type(hitl.get_hitl_graph().checkpointer).__name__
    return {
        "status": "ok" if name == "PostgresSaver" else "degraded",
        "detail": name,
    }


@app.get("/health")
def health():
    """Liveness: the API process is answering. No external calls,
    safe to call under load and never fails on dependency outages."""
    return {
        "status": "alive",
        "api": "ok",
        "checkpointer": type(
            hitl.get_hitl_graph().checkpointer
        ).__name__,
        "pool_open": (not _pool.closed) if _pool else False,
    }


@app.get("/health/ready")
def health_ready():
    """Readiness: per-component probes with graceful degradation.

    Core (Lakebase + durable checkpointer) down => 503 not_ready.
    Non-core dependencies (LLM, Vector Search, Model Serving) down =>
    the app stays ready but each is reported individually. Probes are
    exception-safe; no credentials, hostnames or endpoint URLs leak."""
    components = {
        "lakebase": _safe_probe(_probe_lakebase),
        "checkpointer": _checkpointer_status(),
        "audit_db": audit.status(),
        "llm": _safe_probe(_probe_llm),
        "vector_search": _safe_probe(_probe_vector_search),
        "model_serving": _safe_probe(_probe_model_serving),
    }
    core_ok = (
        components["lakebase"]["status"] == "ok"
        and components["checkpointer"]["status"] == "ok"
    )
    degraded = any(c["status"] != "ok" for c in components.values())
    status = "ready" if core_ok else "not_ready"
    if core_ok and degraded:
        status = "ready-degraded"
    body = {
        "status": status,
        "components": components,
    }
    return JSONResponse(body, status_code=200 if core_ok else 503)


@app.get(
    "/metrics",
    dependencies=[Depends(require_authorized_reviewer)],
)
def metrics(format: str = "prometheus"):
    """Operational metrics: Prometheus text (default) or JSON summary.

    Authenticated (reviewer-only) so operational counters are not
    exposed anonymously. Labels are bounded (stage/status) — no
    thread IDs, transaction IDs or customer data are ever labels.
    """
    if format == "json":
        return observability.METRICS.summary()
    return PlainTextResponse(
        observability.METRICS.prometheus_text(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


@app.post(
    "/fraud/analyze",
    dependencies=[Depends(require_authorized_reviewer)],
)
def analyze(req: AnalyzeRequest):
    """Analyze a fraud question/transaction; pauses for human review
    when a fraud prediction is made (RAG-only questions complete)."""
    thread_id = f"review-{uuid.uuid4().hex[:12]}"
    observability.set_context(request_id=thread_id, thread_id=thread_id)
    try:
        with observability.timed("api_analyze", thread_id=thread_id):
            result = hitl.start_transaction_review(req.question, thread_id)
        return result
    except Exception as exc:
        observability.METRICS.record(
            "api_analyze", status="error", error=type(exc).__name__
        )
        raise HTTPException(
            status_code=500,
            detail=f"Analysis failed: {type(exc).__name__}",
        ) from exc


@app.get(
    "/fraud/review/{thread_id}",
    dependencies=[Depends(require_authorized_reviewer)],
)
def get_review(thread_id: str):
    """Inspect the state of a review thread."""
    try:
        with observability.timed("api_get_review", thread_id=thread_id):
            if _unknown_thread(thread_id):
                raise HTTPException(
                    status_code=404, detail="Unknown review thread"
                )
            return hitl.get_review_state(thread_id)
    except HTTPException:
        raise
    except Exception as exc:
        observability.METRICS.record(
            "api_get_review", status="error", error=type(exc).__name__
        )
        raise HTTPException(
            status_code=500,
            detail=f"Review lookup failed: {type(exc).__name__}",
        ) from exc


@app.post("/fraud/review/{thread_id}/decision")
def decide(
    thread_id: str,
    req: DecisionRequest,
    reviewer: str = Depends(require_authorized_reviewer),
):
    """Submit the reviewer's decision and resume the paused thread.

    Concurrency/duplicate protection: decisions on the same thread are
    serialized by a per-thread lock; once a thread has a completed
    human decision, later or concurrent submissions are rejected with
    409 instead of silently overwriting the earlier (authoritative)
    decision. Human decisions always win over the model score.
    """
    normalized = req.decision.strip().upper()
    if normalized not in hitl.VALID_DECISIONS:
        raise HTTPException(
            status_code=422,
            detail=f"decision must be one of {sorted(hitl.VALID_DECISIONS)}",
        )
    if _unknown_thread(thread_id):
        raise HTTPException(status_code=404, detail="Unknown review thread")
    observability.set_context(request_id=thread_id, thread_id=thread_id)
    lock = _thread_decision_lock(thread_id)
    try:
        with lock:
            # State is re-checked inside hitl.resume_with_decision
            # AFTER the lock is held, so a concurrent submitter that
            # waited on the lock sees the recorded decision and gets 409.
            try:
                with observability.timed("api_decision", thread_id=thread_id):
                    result = hitl.resume_with_decision(
                        thread_id, normalized, req.comments, reviewer=reviewer
                    )
                return result
            except ValueError as exc:
                message = str(exc)
                if "already has a recorded decision" in message:
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            "This review thread already has a recorded "
                            "human decision; conflicting or duplicate "
                            "decisions are rejected."
                        ),
                    ) from exc
                raise HTTPException(status_code=422, detail=message) from exc
            except Exception as exc:
                observability.METRICS.record(
                    "api_decision", status="error", error=type(exc).__name__
                )
                raise HTTPException(
                    status_code=500,
                    detail=f"Decision failed: {type(exc).__name__}",
                ) from exc
    finally:
        _release_thread_lock(thread_id, lock)


# ---------------------------------------------------------------------
# Primary console surfaces: review queue + audit trail (READ-ONLY)
# ---------------------------------------------------------------------
# The primary operational console experience. The pending review
# queue is derived from THIS app's own authoritative LangGraph
# checkpointer (no external mirror, no warehouse dependency, no new
# grants), and each thread's live state is read with the same
# get_review_state() used by GET /fraud/review/{thread_id} — one source
# of truth, no duplicated state or decision logic. Decision history is
# derived from the same live states; the audit trail is a read-only
# projection of the existing fraud-platform audit tables. Nothing in
# this section writes or mutates review state.

QUEUE_MAX_THREADS = 200


@app.get(
    "/fraud/queue",
    dependencies=[Depends(require_authorized_reviewer)],
)
def review_queue():
    """All review threads with live state, from the checkpointer.

    Discovery: thread IDs grouped from the checkpoints table (the same
    authoritative store the workflow writes). State: per-thread
    get_review_state(), identical to GET /fraud/review/{thread_id}, so
    the queue can never disagree with the review endpoint. Threads are
    ordered awaiting-review first, then decided, then other.
    """
    with observability.timed("api_queue"):
        if _pool is None or _pool.closed:
            raise HTTPException(
                status_code=503, detail="Checkpointer pool unavailable."
            )
        try:
            with _pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT thread_id, COUNT(*) AS checkpoint_count
                        FROM checkpoints
                        GROUP BY thread_id
                        """
                    )
                    discovered = [
                        (r["thread_id"], int(r["checkpoint_count"]))
                        for r in cur.fetchall()
                    ]
        except Exception as exc:
            observability.METRICS.record(
                "api_queue", status="error", error=type(exc).__name__
            )
            raise HTTPException(
                status_code=503,
                detail=f"Thread discovery failed: {type(exc).__name__}",
            ) from exc

        entries = []
        fetch_errors = 0
        for thread_id, checkpoint_count in discovered[:QUEUE_MAX_THREADS]:
            entry = {
                "thread_id": thread_id,
                "checkpoint_count": checkpoint_count,
            }
            try:
                state = hitl.get_review_state(thread_id)
            except Exception as exc:  # noqa: BLE001 - per-thread isolation
                fetch_errors += 1
                entry["live_state"] = None
                entry["lookup_error"] = type(exc).__name__
                entries.append(entry)
                continue
            if not state.get("thread_exists", True):
                fetch_errors += 1
                entry["live_state"] = None
                entry["lookup_error"] = "missing"
            else:
                entry["live_state"] = state
                entry["lookup_error"] = None
            entries.append(entry)

        def _rank(e):
            ls = e.get("live_state")
            if ls and ls.get("paused_for_review"):
                return 0
            if ls and ls.get("human_decision"):
                return 1
            return 2

        entries.sort(key=_rank)
        observability.METRICS.record(
            "api_queue",
            status="success",
            threads=len(entries),
            fetch_errors=fetch_errors,
        )
        return {
            "threads": entries,
            "fetch_errors": fetch_errors,
            "discovery_source": "langgraph_checkpointer",
        }


@app.get(
    "/fraud/audit",
    dependencies=[Depends(require_authorized_reviewer)],
)
def review_audit():
    """Read-only audit trail: recent decisions + lifecycle events.

    The authoritative decision record is this app's LangGraph
    checkpoint system; this endpoint surfaces the accompanying audit
    projection (fraud-platform tables) for the reviewer UI. Read-only —
    it can never create, change or delete audit history.
    """
    with observability.timed("api_audit"):
        result = audit.recent_activity()
        if result.get("status") != "ok":
            observability.METRICS.record(
                "api_audit", status="error", error=result.get("error")
            )
            raise HTTPException(
                status_code=503,
                detail=f"Audit store unavailable: {result.get('error')}",
            )
        observability.METRICS.record("api_audit", status="success")
        result["note"] = (
            "Authoritative decisions live in this app's LangGraph "
            "checkpoints; these rows are the audit projection."
        )
        return result


@app.get("/", response_class=HTMLResponse)
def index():
    """Serve the reviewer interface (static/index.html)."""
    return (Path(__file__).parent / "static" / "index.html").read_text()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
