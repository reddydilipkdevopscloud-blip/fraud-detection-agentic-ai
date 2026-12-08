# Grafana / Prometheus runtime alert acceptance — final status

**Date:** 2026-12-08 · Free Edition dev workspace.

## Verdict: QUERY VALIDATED (offline) — runtime firing/pending/recovery = PRODUCTION HANDOVER REQUIRED (no Prometheus in dev)

## Offline expression harness (executed 2026-12-08)

All 10 rules in `deploy/prometheus/alerts.yml` were parsed and their
expressions evaluated against three synthetic frames (bad / healthy /
missing-series) with an offline evaluator mirroring the PromQL semantics
each expression uses (instant vector comparison, absent(), histogram_quantile
cumulative-bucket reconstruction, ratio rates, max/increase, staleness).

| Alert | bad frame | healthy frame | missing series |
| --- | --- | --- | --- |
| FraudApiDown | FIRES | ok | no-data |
| FraudApiTargetAbsent | ok (target present) | ok | FIRES (by design) |
| FraudApiLatencyP95High | FIRES | ok | no-data |
| FraudApiErrorRateHigh | FIRES | ok | no-data |
| RedisExporterDown | FIRES | ok | no-data |
| ScrapeTargetDown | FIRES | ok | no-data |
| CeleryBrokerDown | FIRES | ok | no-data |
| CeleryQueueBuildup | FIRES | ok | no-data |
| KafkaDlqSpike | FIRES | ok | no-data |
| KafkaTelemetryStale | FIRES | ok | no-data |

Every rule fires on the bad sample and is quiet on the healthy sample; on a
missing series the instant-vector rules are no-data (correct Prometheus
absence semantics — only `FraudApiTargetAbsent` fires on absence, by design).

The 6 Grafana rules in `deploy/grafana/alerting/fraud-platform-alerts.yaml`
remain offline-validated only (YAML parse + expression string checks; prior
session), same handover classification.

## Operator runtime acceptance (handover)

Authorization: monitoring owner applies the rule files.

1. `promtool check rules deploy/prometheus/alerts.yml` → expect 0 errors.
2. Load into Prometheus; confirm all 10 rules ACTIVE (not error/pending).
3. Negative tests: stop the API target → FraudApiDown + FraudApiTargetAbsent
   both trip within `for:` windows; restart → both recover.
4. Load the Grafana rules; confirm the 6 evaluated in the Grafana alerting UI.
5. Rollback: remove the rule files / disable the Grafana rules — no data impact.

No firing/recovery timings are claimed from this workspace — no Prometheus
exists here and none was provisioned.
