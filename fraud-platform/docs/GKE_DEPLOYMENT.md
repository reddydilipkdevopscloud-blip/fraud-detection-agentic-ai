# GKE Deployment (development)

Automated dev deployment of fraud-platform to the GKE cluster via the
gated CD workflow `.github/workflows/fraud-platform-cd.yml`. This path
deploys ONLY the isolated dev overlay (`fraud-platform-dev` namespace):
in-cluster throwaway PostgreSQL 16, in-cluster Redis, mock scoring
provider, single api/worker replicas, Istio edge, GMP scraping.

Production rollout is a separate, explicitly-approved change that
reuses the same base manifests with a production overlay (external
managed database, serving provider, metrics keys, HA sizing).

## Topology (dev)

| Component | Resource | Notes |
| --- | --- | --- |
| Namespace | `fraud-platform-dev` | Istio sidecar injection (see caveat below) |
| API | `fraud-platform-api` Deployment + Service :80 | uvicorn :8000, `/health` `/ready` probes |
| Worker + Beat | Deployments | Celery via in-cluster Redis broker |
| Redis | Deployment + 1Gi PVC | AOF persistence |
| PostgreSQL (dev-only) | Deployment + 2Gi PVC | `postgres:16`, credentials from the dev Secret |
| Migrations | `fraud-platform-migrate` Job | `alembic upgrade head` against the dev DB only |
| Edge | Istio Gateway + VirtualService | external `/metrics` answered 404 |
| Monitoring | GMP PodMonitoring | scrapes `/metrics` keylessly (dev) |
| PDB | `fraud-platform-api` | minAvailable 1 |
| NetworkPolicy | default-deny + allows | gateway, gmp-system, in-namespace Redis/Postgres |

## One-time prerequisites (owner, GCP + GitHub)

The workflow never provisions paid infrastructure — create these once:

1. **Artifact Registry** (if it does not exist):
   ```bash
   gcloud artifacts repositories create fraud-platform \
     --repository-format=docker --location=asia-south1
   ```
   Image: `asia-south1-docker.pkg.dev/<PROJECT>/fraud-platform/fraud-platform-api`

2. **Workload Identity Federation** (keyless GitHub Actions auth):
   ```bash
   gcloud iam workload-identity-pools create github \
     --location=global --display-name="GitHub Actions"
   gcloud iam workload-identity-pools providers create-oidc github-oidc \
     --location=global --workload-identity-pool=github \
     --issuer-uri="https://token.actions.githubusercontent.com" \
     --attribute-mapping="google.subject=assertion.sub" \
     --attribute-condition="assertion.repository=='<GITHUB_OWNER>/<GITHUB_REPO>'"
   ```
   Grant the deploy SA `artifactregistry.writer` + GKE access
   (`roles/container.developer` on the cluster), then note:
   `projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/github/providers/github-oidc`.

3. **GitHub `dev` environment** (Settings -> Environments):
   * create `dev`, add REQUIRED REVIEWERS (every CD run stalls here)
   * add variables: `GCP_PROJECT_ID`, `GCP_LOCATION` (e.g. `asia-south1`),
     `GCP_WIF_PROVIDER`, `GCP_DEPLOY_SA`, `GKE_CLUSTER`, `GKE_LOCATION`

4. **Istio ingress gateway** must exist (default `istio: ingressgateway`
   selector; the NetworkPolicy allows `istio-system` — adjust if the
   gateway runs elsewhere). Replace `REPLACE_ME_dev.example.com` in
   `10-istio-gateway.yaml` with the dev hostname, and DNS-record it.

5. **GMP managed collection** enabled on the cluster (collectors run in
   `gmp-system`).

6. **One-time dev Secret** (required before the first apply):
   ```bash
   cd fraud-platform/deploy/k8s/overlays/dev
   cp 02-secrets-dev.template.yaml /tmp/02-secrets-dev.yaml
   $EDITOR /tmp/02-secrets-dev.yaml       # fill every REPLACE_ME
   kubectl apply -n fraud-platform-dev -f /tmp/02-secrets-dev.yaml
   ```
   Keep `FRAUD_METRICS_API_KEYS` OUT of the dev secret (keyless in-cluster
   scraping; external `/metrics` is 404'd at the edge).

   Note the namespace is created by the workflow (or `kubectl apply -f
   00-namespace-dev.yaml`) before the Secret can be applied.

7. **Istio mode caveat**: `00-namespace-dev.yaml` carries
   `istio-injection: enabled`. If the cluster runs Istio **ambient**
   mode, remove the label (ambient captures traffic without sidecars).

## Running the deployment

Manual dispatch from the Actions tab — two modes:

* `apply=false` (default): builds + pushes the image to Artifact
  Registry, renders the overlay, client dry-run, and STOPS.
* `apply=true`: same build, then ordered rollout — namespace, preflight
  (dev secret must exist), delete stale migrate Job, server dry-run,
  `kubectl apply -k`, wait for migrate completion, wait for
  api/worker/beat/postgres availability, then a `/health` + `/ready`
  smoke exec.

First rollout races the migrate Job (pods restart until alembic
finishes — readiness only checks `SELECT 1`); subsequent rollouts delete
the completed Job first because Job specs are immutable.

### Manual fallback (no CD)

```bash
kubectl apply -f fraud-platform/deploy/k8s/overlays/dev/00-namespace-dev.yaml
kubectl apply -n fraud-platform-dev -f <filled 02-secrets-dev.yaml>
cd fraud-platform/deploy/k8s/overlays/dev
kustomize edit set image fraud-platform=asia-south1-docker.pkg.dev/<PROJECT>/fraud-platform/fraud-platform-api@sha256:<digest>
kubectl apply -k .
kubectl -n fraud-platform-dev wait --for=condition=complete job/fraud-platform-migrate --timeout=600s
```

## Rollback

```bash
kubectl -n fraud-platform-dev rollout undo deploy/fraud-platform-api
kubectl -n fraud-platform-dev rollout undo deploy/fraud-platform-worker
```

Wipe dev entirely (fresh database): delete the namespace.

## Wiping / resetting dev data

The dev PostgreSQL data lives on PVC `postgres-dev-data`; delete that
PVC (and the Deployment) to reset, then re-run CD — migrations re-run
against the empty database.

## Validation coverage

* `tests/unit/test_deploy_overlay.py` — static structure/semantics of
  the overlay, dev resources, and CD workflow gates (runs in normal CI).
* CI `validate-k8s` job — `kustomize build` + `kubectl --dry-run=client`
  of the rendered overlay on every change.
* CD itself renders + dry-runs (client prep mode, server in apply mode)
  before mutating anything.
