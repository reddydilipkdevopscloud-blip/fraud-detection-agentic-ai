# Security — Fraud Detection Agent
> **Scope note (repository consolidation, 2026-12):** this document covers the
> **Agentic AI application** at the repository root (`fraud_agent`). The canonical
> platform implementation lives in [fraud-platform/](fraud-platform/README.md); see the
> repository [README.md](README.md) for the full map.

All hardening below is implemented and verified by the test suite
(81/81 passing, 2026-12-02).

## Reviewer authentication (api.py — fail-closed)

* Identity comes EXCLUSIVELY from the Databricks Apps trusted proxy
  headers (`X-Forwarded-Email`, `X-Forwarded-User`,
  `X-Forwarded-Preferred-Username`). No client-supplied token,
  password or identity header other than these is accepted.
* Enforced via the `require_authorized_reviewer` dependency on every
  sensitive route (`/fraud/analyze`, `/fraud/review/*`, `/metrics`):
  * no identity forwarded → **401**
  * `AUTHORIZED_REVIEWERS` env unset/empty → **503** (fail-closed —
    the app refuses to run “open” when authorization is unconfigured)
  * identity present but not on the allow-list → **403**
* The allow-list is comma-separated, case-insensitive
  (`_authorized_reviewers`).
* Intentionally public: `/health`, `/health/ready`, `/` (UI shell).
  `/metrics` is reviewer-authenticated so operational counters are
  not exposed anonymously.
* TRUST BOUNDARY: the X-Forwarded-* headers are only trustworthy on
  traffic arriving through the Databricks Apps reverse proxy (which
  sets them from the VERIFIED caller identity and strips client
  spoofing attempts). A standalone `uvicorn` dev run has no proxy —
  never treat it as an authenticated production deployment; the app
  is deployed only via Databricks Apps.

## UI security (static/index.html — XSS-safe by construction)

* Zero `innerHTML` / `insertAdjacentHTML` / `document.write` in
  executable code (comment text stripped when scanning). ALL dynamic
  content — questions, comments, thread IDs, model answers, RAG
  chunks, sources — renders via `createElement` + `textContent`.
* No inline event handlers: the five former `onclick=` buttons were
  removed and wired via `addEventListener` (CSP-compatible).
* Handles 401 (session expired → re-auth prompt), 403 (not an
  authorized reviewer), 404, 409 (duplicate decision), 503 explicitly.
* All fetch calls use same-origin relative paths only.

## MCP server (mcp_server.py — separate, hardened)

* Clients only ever receive `Tool execution failed: <ClassName>` —
  never a traceback, never the exception's own message (which can
  contain hostnames or credentials). Full detail goes server-side to
  `observability.log_exception`.
* Input validation: RAG questions must be non-empty and ≤ 2000
  chars; thread IDs ≤ 120 chars with no whitespace.
* Lazy initialization — no connections opened at import time.
* Runs as a SEPARATE stdio process; `api.py` never imports or
  launches it.

## HITL decision integrity (hitl.py / api.py)

* Decisions restricted to APPROVE / REJECT / INVESTIGATE; anything
  else raises `ValueError` BEFORE the graph is invoked.
* Duplicate-decision guard: a thread that already has a recorded
  (completed) human decision raises `ValueError` instead of being
  silently re-decided; the API maps this to **409**. Earlier
  decisions are never overwritten.
* Concurrent submissions on the same thread are serialized by a
  per-thread lock; the second submitter sees the recorded decision
  and gets 409 (verified by a two-thread race test).
* Human decisions always override the model score.

## Secrets & logging

* Lakebase OAuth credentials are minted dynamically per connection
  via the Databricks SDK; never hardcoded, stored or logged.
* Central redaction (`observability._redact`) scrubs
  credential-like keys (token/password/authorization/api_key/
  bearer/access_token/cookie/…) from every log field and metric tag;
  strings capped at 300 chars.
* Error classification (`classify_error`) exposes exception CLASS
  NAMES only — no hosts, no endpoints, no credentials in any client-
  visible surface.
* `.gitignore` excludes `.env*`, `*.token`, `*.pem`, `*.key`,
  `secrets*.json`; the CI secret scan fails the build on
  credential-shaped strings.

## Fixed bug (2026-12-02)

`fraud_tools.py` except-handler used `type(e).__name__` where `type`
is the tool's transaction-type input parameter (model input contract) —
the shadowed builtin made every serving error raise a SECOND
exception (TypeError) that masked the real failure. Fixed with
`builtins.type(e).__name__`; regression-tested against success,
endpoint-unavailable, auth failure, invalid input, unexpected
response, and no-second-exception cases.