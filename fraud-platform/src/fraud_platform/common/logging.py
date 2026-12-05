"""Structured JSON logging with request-scoped context.

Adapted from the proven fraud_agent/observability.py log_event
pattern: one JSON line per event, bounded fields, error classification
by exception type only (never messages, which can leak data).

Never logged: API keys, OAuth tokens, raw request payloads.
"""

from __future__ import annotations

import json
import logging
import sys
import time
import uuid
from contextvars import ContextVar

_LOGGER = logging.getLogger("fraud_platform")
_request_id: ContextVar[str] = ContextVar("request_id", default="")


def new_request_id() -> str:
    return uuid.uuid4().hex[:12]


def set_request_id(request_id: str) -> None:
    _request_id.set(request_id)


def get_request_id() -> str:
    return _request_id.get()


def configure_logging(level: str = "INFO") -> None:
    """Route fraud_platform JSON lines to stdout, no propagation."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    _LOGGER.handlers[:] = [handler]
    _LOGGER.setLevel(level.upper())
    _LOGGER.propagate = False


def log_event(event: str, status: str = "ok", **fields) -> None:
    """Emit one structured JSON log line with request context."""
    entry = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z",
        "level": "INFO",
        "event": event,
        "status": status,
        "request_id": get_request_id(),
        **fields,
    }
    _LOGGER.info(json.dumps(entry, default=str))


def classify_error(exc: BaseException) -> str:
    """Bounded, safe error category (exception type name only)."""
    return type(exc).__name__
