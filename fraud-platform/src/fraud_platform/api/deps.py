"""Shared FastAPI dependencies.

get_db: one session per request; commit on success, rollback on any
exception, always close. Because commit happens exactly once at the
end, everything added during the request (transaction record + audit
event + outbox row) is persisted ATOMICALLY — the transactional-outbox
guarantee.
"""

from __future__ import annotations

from fastapi import Request


def get_db(request: Request):
    session = request.app.state.session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
