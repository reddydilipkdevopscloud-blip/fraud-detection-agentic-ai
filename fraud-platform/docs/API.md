# API reference

All /v1 routes require `X-API-Key`. Auth is fail-closed: no keys
configured → 503; missing header → 401; unknown key → 403.

## Health

* `GET /health` — liveness, no DB touch.
* `GET /ready` — readiness, one DB round-trip; 503 if unreachable.
* `GET /metrics` — Prometheus exposition (request rate, latency,
  ingestion counter, human-decision counter, review-queue gauge).
  Internal endpoint; network policy / ingress control exposure.

## Ingestion

* `POST /v1/transactions` — body: transaction_id (idempotency key,
  `^[A-Za-z0-9._:-]+$`, ≤64 chars), step, type (PAYMENT | TRANSFER |
  CASH_OUT | CASH_IN | DEBIT), amount ≥ 0, oldbalanceOrg,
  newbalanceOrig, oldbalanceDest, newbalanceDest, nameOrig?, nameDest?
  New → 201; replay of the same id → 200 with `duplicate: true`.
* `GET /v1/transactions/{transaction_id}` — 200 or 404.

## Reviewer (Phase 9)

* `GET /v1/reviews` — queue of AWAITING_REVIEW investigations with
  transaction summary, risk band, model probability and the AI
  recommendation.
* `GET /v1/reviews/history` — past decisions with reviewer and the
  AI recommendation side by side.
* `GET /v1/reviews/{investigation_id}` — full case file: workflow
  report (summary, risk indicators with numeric basis, evidence with
  chunk ids + sources, recommendation, confidence), transaction,
  prediction status, existing decision (if any), audit trail,
  valid_decisions.
* `POST /v1/reviews/{investigation_id}/decision` — body:
  `decision` (APPROVE | DECLINE | ESCALATE), `reviewer` (email),
  `comments` (≤2000 chars). Resumes the LangGraph workflow from its
  durable checkpoint and persists the human Decision atomically.

  | Outcome | HTTP |
  | --- | --- |
  | decided (returns decision + transaction_status) | 200 |
  | duplicate decision (first stands) | 409 |
  | investigation not awaiting review | 409 |
  | invalid decision value | 400 |
  | whitespace-only reviewer | 400 |
  | unknown investigation / thread | 404 |
  | processing failure (case NOT decided) | 503 |

## Console

`GET /console` — investigator UI (static HTML/JS). XSS-safe by
construction: no innerHTML, createElement/textContent only; the API
key is held in memory for the session and never persisted.
