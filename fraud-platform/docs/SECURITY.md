# Security posture

## Authentication — fail-closed

* `X-API-Key` on every /v1 route. No keys configured → 503 (the
  service refuses to run open); missing header → 401; unknown key →
  403. Keys compared with `hmac.compare_digest` (constant time).
* Keys arrive via `FRAUD_API_KEYS` (comma-separated) — secret store /
  K8s Secret, never in the repo. `.gitignore` blocks `.env` and the
  filled `02-secrets.yaml`.

## XSS-safe console

The investigator console renders ALL dynamic content (transaction
fields, LLM reports, evidence sources, reviewer comments) via
`createElement`/`textContent` — no innerHTML anywhere (enforced by
unit test). The API key lives in browser memory only.

## Model safety guardrails

* Mock scoring is hard-blocked when `environment=production` unless
  `FRAUD_ALLOW_MOCK_IN_PRODUCTION` is explicitly set by an operator.
* A positive fraud label NEVER auto-clears, regardless of probability;
  label/probability conflicts resolve to HOLD.
* Scoring outages fail closed → HOLD (never approve) with the failure
  recorded on the prediction row.
* The LLM proposes; the deterministic guardrail decides. CLEAR requires
  cited evidence + consistent alignment + label 0 + no indicators;
  degraded confidence is capped (0.3/0.5/0.6).
* Fabricated citations are filtered against retrieved chunk ids.

## Data integrity

* Ingestion, audit event and outbox row are one atomic commit
  (transactional outbox — no dual-write anomaly).
* First human decision stands: UNIQUE(investigation_id) + duplicate
  pre-check → 409 on the second decision.
* Every state transition writes an audit event (actor, action,
  bounded details).

## Secrets hygiene

* No secrets in code or config; env-driven only.
* Prometheus labels use route templates, not raw paths (cardinality
  and log-injection hygiene).
* Scoring client logs latency + status only — never document content
  or credentials; RAG client logs latency only.

## Deployment hardening

Containers run as non-root uid 10001, no privilege escalation;
K8s pods disable service-account token automount; default-deny
ingress NetworkPolicy; least-privilege SA with an empty Role.
