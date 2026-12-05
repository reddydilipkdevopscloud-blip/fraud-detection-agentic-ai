"""Liveness + readiness endpoints (unauthenticated by design).

/health never touches the database (liveness). /ready verifies the
database round-trips (readiness) and fails with 503 when it does not.
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

router = APIRouter(tags=["health"])


@router.get("/health")
def health() -> dict:
    return {"status": "ok"}


@router.get("/ready")
def ready(request: Request) -> dict:
    try:
        with request.app.state.engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Database not reachable.") from exc
    return {"status": "ready"}
