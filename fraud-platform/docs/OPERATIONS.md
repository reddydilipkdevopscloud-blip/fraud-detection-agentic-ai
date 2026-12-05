# Operations runbook

## Monitoring

* Prometheus scrapes `api:8000/metrics` (`deploy/prometheus/`).
* Grafana (compose) auto-loads the **Fraud Platform — Operations**
  dashboard: request rate by status, ingestion rate, p50/p95 latency,
  human decisions by type, queue-depth stat (green <25 / yellow <100 /
  red ≥100), error rate.
* Series: `fraud_http_requests_total{method,route,status}` (route
  TEMPLATES only), `fraud_http_request_duration_seconds`,
  `fraud_transactions_ingested_total`,
  `fraud_review_decisions_total{decision}`,
  `fraud_investigations_awaiting_review` (pull-time DB gauge — a
  scrape never fails on DB outage, the gauge just holds its value).

## Health & probes

`/health` (liveness, no DB), `/ready` (readiness, DB round-trip),
worker liveness via `celery inspect ping`. Beat: singleton Recreate.

## Common incidents

| Symptom | Cause / action |
| --- | --- |
| Queue depth climbing, no reports | Beat down (single replica) or LLM/RAG errors — check `investigations` rows stuck PENDING; reports marked `degraded` mean Databricks auth missing (fail-safe by design). |
| `worker.dead_letter` audit events | Task retry budget exhausted (DB down?). Transaction stays RECEIVED for manual re-drive: re-POST the outbox row or re-run dispatcher after fixing the DB. |
| `outbox.dead_lettered` | Publishing failed `dispatch_max_attempts` times — check Redis. |
| Scoring 5xx / breaker open | Serving endpoint unavailable — decision engine fails closed to HOLD; nothing is auto-approved. Restore the endpoint or switch provider. |
| 409 on a review decision | Case already decided — the first human decision stands by design. |
| 503 `Decision processing failed` | Workflow resume crashed — the case was NOT decided; safe to retry. |

## Graceful shutdown

SIGTERM → uvicorn drains in-flight requests; Celery warm-shutdown
finishes in-flight tasks before exiting (compose `stop_grace_period`
30s, K8s `terminationGracePeriodSeconds` 30–60s). At-least-once
delivery + idempotent pipeline make kill-and-restart safe.

## Migrations

Alembic to head on every release (compose `migrate` service gates
app startup; K8s Job before rollout). Checkpointer tables are
`PostgresSaver.setup()`-managed (idempotent).
