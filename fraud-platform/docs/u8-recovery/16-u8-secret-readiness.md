# U8 A2 v2 - Secret Readiness (names and KEY NAMES only - values never read or printed) (2026-12-22, corrected per finding F5)

## 1. Databricks Secret contract - CORRECTED (F5)
The actual application OAuth implementation on EKS uses M2M client credentials. Expected keys in
fraud-platform-secrets:
| Key | Notes |
| --- | --- |
| DATABRICKS_HOST | https://dbc-24c77984-6ca3.cloud.databricks.com |
| DATABRICKS_CLIENT_ID | OAuth client id of the EKS service principal 509f6d0d-2890-4417-abe5-0ce60f5a572c (SP id 71283974514011 - already granted CAN_QUERY direct on fraud-detection-serving) |
| DATABRICKS_CLIENT_SECRET | credential value - NEVER printed or read into chat |

DO NOT assume DATABRICKS_TOKEN (supersedes v1 of this doc). The repo template
02-secrets.template.yaml still lists DATABRICKS_TOKEN - that template is STALE versus the live
implementation and must NOT drive the readiness check; correcting the template is a separate
repo task (not part of this correction pass).

## 2. Full expected key sets (live check targets)
* fraud-platform-secrets (SEVEN keys): FRAUD_DATABASE_URL, FRAUD_API_KEYS, FRAUD_REVIEWER_API_KEYS,
  FRAUD_METRICS_API_KEYS, DATABRICKS_HOST, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET
* fraud-platform-postgres: POSTGRES_PASSWORD + FRAUD_PG_MONITOR_USER + FRAUD_PG_MONITOR_PASSWORD
  (monitor role consumed by 13-monitoring's postgres-exporter env) + user/db keys per RUNBOOK
* grafana-admin: GF_SECURITY_ADMIN_USER, GF_SECURITY_ADMIN_PASSWORD
* prometheus-scraper-key: metrics-key (value = ONE of the FRAUD_METRICS_API_KEYS entries)
* Kafka: PLAINTEXT listeners only - NO kafka-specific secret keys exist by design.

## 3. WSL inspection commands (KEY NAMES ONLY - never values)
    kubectl -n fraud-platform get secrets
    kubectl -n fraud-platform get secret fraud-platform-secrets -o jsonpath='{.data}' | tr ',' '\n' | cut -d'"' -f2
    kubectl -n fraud-platform get secret fraud-platform-postgres -o jsonpath='{.data}' | tr ',' '\n' | cut -d'"' -f2
    kubectl -n fraud-platform get secret grafana-admin -o jsonpath='{.data}' | tr ',' '\n' | cut -d'"' -f2
    kubectl -n fraud-platform get secret prometheus-scraper-key -o jsonpath='{.data}' | tr ',' '\n' | cut -d'"' -f2
NEVER run -o yaml on a Secret into chat (values are base64-readable).

## 4. Acceptance criteria
All four Secrets exist in ns fraud-platform; fraud-platform-secrets contains all seven keys including
the OAuth pair (CLIENT_ID/CLIENT_SECRET); grafana-admin and prometheus-scraper-key key names match
section 2. Report ACTUAL key names if different (names are not secret). Missing key -> human
credential configuration step (user-supplied values, never pasted into chat).

## 5. Confirmations
No secret was created, modified or deleted; no cluster access from the session; no values read.
