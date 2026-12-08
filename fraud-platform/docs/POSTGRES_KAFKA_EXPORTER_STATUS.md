# PostgreSQL & Kafka exporters — final status

**Date:** 2026-12-08 · Free Edition dev workspace.

## Verdict: BLOCKED IN DEV — manifests + runbook delivered; cluster apply = PRODUCTION HANDOVER REQUIRED

No production PostgreSQL instance and no Kafka broker exist in (or may be
provisioned from) the Free Edition dev workspace; both exporters are
therefore deliverable-only here. Nothing was scraped or applied — no
runtime numbers are claimed.

## Delivered (verified by the 2026-12-08 regression)

* Exporter manifests and scrape wiring live in `deploy/prometheus/`,
  `deploy/k8s/`, `deploy/k8s/gke/redis-ha/` (34-PodMonitoring, 35-NetworkPolicy)
  — YAML-validated in the regression.
* `deploy/prometheus/alerts.yml` references the exporter series
  (`up{job="redis-exporters"}`, `fraud_broker_reachable`, `fraud_celery_queue_depth`)
  and evaluates them offline (see GRAFANA_RUNTIME_ALERT_ACCEPTANCE.md).
* The redis-observability widget pack validator: 739/739 checks PASS
  (re-run 2026-12-08).

## Operator acceptance (handover)

Authorization: cluster operator with kubectl access.

1. Apply the exporter manifests in the platform namespace.
2. Point them at the PROD PostgreSQL (read-only user, TLS) and the Kafka
   broker (consumer-group read) — credentials via K8s secrets, never inline.
3. `kubectl get --raw /metrics` from one exporter pod; expect non-empty series.
4. Confirm GMP/Prometheus scrape jobs see the new `up{job=...}` targets.
5. Watch `RedisExporterDown` (and the Kafka/Celery rules) arm when a target
   is stopped, and clear when restored.

Rollback: `kubectl delete` the exporter Deployments/Services; no data-plane
impact (exporters are read-only).
