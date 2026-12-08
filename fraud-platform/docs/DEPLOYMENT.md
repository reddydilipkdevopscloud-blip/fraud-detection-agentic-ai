# Deployment

## Docker Compose (local, full stack)

```bash
cd deploy
cp .env.example .env        # edit: API keys, DB URL stays compose-internal
docker compose --env-file .env up -d --build
```

Services: postgres:16, redis:7, migrate (one-shot alembic, gates the
rest), api (uvicorn :8000), worker (celery --concurrency=2), beat
(5s dispatch / 15s investigations), prometheus (:9090), grafana
(:3000, dashboard auto-provisioned). Graceful shutdown windows 30s;
healthchecks on postgres/redis/api/worker/prometheus.

NOTE: the Dockerfile is `deploy/Dockerfile` (this workspace tooling
cannot author extension-less filenames); rename to `Dockerfile` in Git
if preferred and update compose + CI.

## Kubernetes

```bash
kubectl apply -f deploy/k8s/00-namespace.yaml
# create real secrets from the template (NEVER commit the filled file):
cp deploy/k8s/02-secrets.template.yaml deploy/k8s/02-secrets.yaml
$EDITOR deploy/k8s/02-secrets.yaml
kubectl apply -f deploy/k8s/01-configmap.yaml -f deploy/k8s/02-secrets.yaml -f deploy/k8s/06-rbac.yaml
kubectl apply -f deploy/k8s/03-api-deployment.yaml -f deploy/k8s/04-worker-deployment.yaml
kubectl apply -f deploy/k8s/07-networkpolicy.yaml -f deploy/k8s/08-ingress-hpa.yaml
# every release: re-run migrations, then roll the images
kubectl delete job fraud-platform-migrate --ignore-not-found
kubectl apply -f deploy/k8s/05-migrate-job.yaml
kubectl wait --for=condition=complete job/fraud-platform-migrate
```

Includes: zero-downtime rolling api (2 replicas, maxUnavailable 0),
worker ×2, beat singleton (Recreate), liveness/readiness probes,
resource requests/limits, non-root securityContext, default-deny
NetworkPolicy + ingress-nginx allow, CPU HPA 2→6, least-privilege
ServiceAccount (token automount disabled).

Validated by unit tests (YAML parse + structure) — no cluster exists
in this workspace, so no live dry-run was executed.

## CI/CD

* `.github/workflows/ci.yml` — ruff (rules in pyproject), full test
  suite against a postgres:16 service container, docker build +
  import smoke, pip-audit.
* `.github/workflows/deploy.yml` — gated on the `production`
  GitHub environment (human approval); rollout sequence documented
  in the workflow.

## Environment variables

See `deploy/.env.example` — every knob with PROD notes (scoring
provider, mock-in-production guard, checkpoint backend, RAG index,
Databricks host/token for live LLM + RAG).

Without Databricks credentials the investigation workflow degrades
fail-safe: reports are marked degraded and CLEAR is impossible.

## GKE (development) — automated deployment

The gated CD workflow `.github/workflows/fraud-platform-cd.yml` builds
the image, pushes it to Artifact Registry, and (opt-in `apply=true`)
rolls out the isolated dev overlay `deploy/k8s/overlays/dev` (namespace
`fraud-platform-dev`: in-cluster dev PostgreSQL, mock scoring, Istio
edge, GMP scraping). Prerequisites, one-time setup and the full runbook:
`docs/GKE_DEPLOYMENT.md`.
