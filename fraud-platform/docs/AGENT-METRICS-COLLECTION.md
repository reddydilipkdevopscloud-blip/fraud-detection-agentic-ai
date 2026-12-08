# Agent metrics collection — design (auth + network limits)

Status: AUTHORED / NOT DEPLOYED. Design for how collection agents gather
fraud-platform metrics end-to-end. Two collection legs exist; both are
documented here, neither is provisioned in the dev workspace.

## Leg 1 — GKE Managed Prometheus (in-cluster agent)

The GMP managed collection agent runs in `gmp-system` (Google-operated) and
scrapes ONLY what a PodMonitoring/ClusterPodMonitoring selects — pod
annotations are ignored.

* Targets: `api` on 8000 (`/metrics`, C2-protected); redis exporters on 9121
  (`34-podmonitoring-redis-exporters.yaml` selects them).
* Auth (C2): `/metrics` requires a scraper key when `FRAUD_METRICS_API_KEYS`
  is set. The agent must present it via `authorization.credentials`
  referencing a Kubernetes Secret (`secretKeyRef`) — the key is NEVER
  committed to the repo; the compose stack injects it via the
  `FRAUD_METRICS_API_KEY` env var instead.
* Network limits: `70-networkpolicies.yaml` default-denies ingress;
  GMP namespaces may reach `api:8000` only, and
  `35-networkpolicy-redis-exporter.yaml` opens TCP 9121 to the same
  namespaces for the exporter pods. Nothing else is admitted — no
  broad allow-alls, and agents cannot reach worker/beat pods (they are
  instrumented through the API `/metrics` series instead).
* Scrape cadence: 60s (PodMonitoring `interval: 60s`); per-series retention
  and GMP quota limits are set by the operator in GCP — not in scope here.

## Leg 2 — Databricks pull agent (out-of-cluster)

`deploy/databricks/telemetry/gcp_monitoring_to_uc.py` pulls GMP time series
into Unity Catalog.

* Auth: runs as the workspace identity with a service account granted Cloud
  Monitoring read (`roles/monitoring.viewer`) — TODO-PROD for the operator;
  the notebook carries explicit TODO-PROD markers for project/series paging
  setup. No credentials are hardcoded or committed.
* Paging: the Cloud Monitoring SDK iterator pages `list_time_series`
  automatically; the notebook syncs a bounded window and MERGEs idempotently
  on (ts, series, target, role, label) so reruns never double-count.
* Network: Databricks serverless egress must be allowlisted (FE egress rules
  / private access) to reach `monitoring.googleapis.com` — an operator
  network action, never assumed.
* Timestamps: Cloud Monitoring `end_time` (seconds + nanos) converted to
  UTC — int64-valued points (prometheus counters) are handled explicitly.

## What is NOT collected (honest N/A)

* Broker-side Kafka lag — requires a real broker's metrics; no environment
  here has one (docs/KAFKA-INTEGRATION.md §9). DB-side outcomes only.
* PostgreSQL exporter — not installed or configured anywhere.
* Replica read distribution — no application read instrumentation.
