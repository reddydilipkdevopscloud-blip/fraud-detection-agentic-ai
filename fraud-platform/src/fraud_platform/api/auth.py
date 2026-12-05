"""API-key authentication for machine-to-machine ingestion (fail-closed).

Adapted from the proven fraud_agent/api.py reviewer-auth pattern:

  - FRAUD_API_KEYS unset/empty  -> 503 (authentication unconfigured;
    the service refuses to serve open rather than closed)
  - missing X-API-Key header    -> 401 (unauthenticated)
  - unknown key                -> 403 (forbidden)

Keys are compared in constant time and never logged. The authenticated
principal is a bounded, non-secret label ("api-client"), not the key.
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
