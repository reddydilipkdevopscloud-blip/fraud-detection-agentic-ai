# GMP / GCP monitoring integration — final status

**Date:** 2026-12-08 · Free Edition dev workspace.

## Verdict: PARTIAL — code fixed + validated; live GMP ingestion = PRODUCTION HANDOVER REQUIRED (auth)

## Verified here

* `deploy/databricks/telemetry/gcp_monitoring_to_uc.py`: the typed-value defect
  found in the earlier session is FIXED and covered by the regression
  (type-safe GCP Monitoring payload mapping into UC).
* Unit tests: telemetry suites passed inside the 2026-12-08 full run
  (235 passed / 97 skipped / 0 failed).
* The GKE cluster is operator-side; nothing in this workspace touched it.

## What cannot run here and why

GMP ingestion requires GCP credentials (service account with Monitoring
Viewer) and the GKE cluster's managed Prometheus — none of which exist in
the Free Edition dev workspace, and which the rules forbid provisioning.
No GMP datapoints were read; no UC mirror rows were produced.

## Operator acceptance (handover)

Authorization: GCP project owner grants the service account.

1. Provision the service account + key in the project's secret manager.
2. Set the credentials env/secret referenced by `gcp_monitoring_to_uc.py`.
3. Run the ingestion against the real GMP project → UC tables populate.
4. Verify row counts > 0 for the scraped series windows; then bind the
   `redis-observability` widget pack (`{{KAFKA_EVENTS_TABLE}}` /
   `{{VIEW}}` placeholders) to the mirrored tables in Grafana.
5. Rollback: drop the dev-mirror UC tables only; GMP source untouched
   (the job is read-only against GCP Monitoring).
