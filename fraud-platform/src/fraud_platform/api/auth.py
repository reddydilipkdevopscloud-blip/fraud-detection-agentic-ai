"""API-key authentication for machine-to-machine ingestion (fail-closed).

Adapted from the proven fraud_agent/api.py reviewer-auth pattern:

  - FRAUD_API_KEYS unset/empty  -> 503 (authentication unconfigured;
    the service refuses to serve open rather than closed)
  - missing X-API-Key header    -> 401 (unauthenticated)
  - unknown key                -> 403 (forbidden)

Keys are compared in constant time and never logged. The authenticated
principal is a bounded, non-secret label ("api-client"), not the key.

require_reviewer_key (C1 hardening): the SEPARATE reviewer-role set
FRAUD_REVIEWER_API_KEYS ("name:key" entries). It returns the
AUTHENTICATED identity for the audit trail — never request input.
Ingestion keys belong to a disjoint set and are rejected here (403);
reviewer keys are likewise rejected by require_api_key.
"""

from __future__ import annotations

import hmac

from fastapi import Header, HTTPException, Request


def require_api_key(
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> str:
    settings = request.app.state.settings
    keys = settings.api_keys

    if not keys:
        raise HTTPException(
            status_code=503,
            detail="API authentication is not configured (FRAUD_API_KEYS).",
        )
    if not x_api_key:
        raise HTTPException(
            status_code=401,
            detail="Authentication required: missing X-API-Key header.",
        )
    if not any(hmac.compare_digest(str(key), x_api_key) for key in keys):
        raise HTTPException(status_code=403, detail="Invalid API key.")

    return "api-client"


def require_reviewer_key(
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> str:
    """Reviewer-role gate for the review/decision API (fail-closed).

    Returns the authenticated identity derived from the matching
    "name:key" entry (bare keys -> "reviewer-client"). The identity is
    a bounded config-validated label — it is the Decision.reviewer and
    AuditEvent.actor, and request input can never override it.
    """
    settings = request.app.state.settings
    entries = settings.reviewer_api_keys

    if not entries:
        raise HTTPException(
            status_code=503,
            detail="Reviewer authentication is not configured (FRAUD_REVIEWER_API_KEYS).",
        )
    if not x_api_key:
        raise HTTPException(
            status_code=401,
            detail="Authentication required: missing X-API-Key header.",
        )

    for entry in entries:
        if ":" in entry:
            name, _, key = entry.partition(":")
        else:
            name, key = "", entry
        if key and hmac.compare_digest(key, x_api_key):
            # name is pattern-validated at Settings load; never the raw
            # key, never request input.
            return name or "reviewer-client"

    raise HTTPException(status_code=403, detail="Invalid reviewer API key.")
