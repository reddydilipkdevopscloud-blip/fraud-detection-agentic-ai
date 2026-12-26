# Quality-Gated CI/CD — Architecture & Gate Reference

This document describes the quality-gated promotion pipelines defined in
`.github/workflows/` and the reusable gate components in
`fraud-platform/scripts/ci/`. **Nothing here changes the fraud model, its
thresholds, or any running system** — the pipelines are configuration,
ready to enable after review.

## 1. Pipelines at a glance

| Workflow | Plane | Purpose | Deploys? |
| --- | --- | --- | --- |
| `ci.yml` | Agent app (repo root) | Pins → compile → ruff → security → hermetic tests (coverage floor) | Never |
| `fraud-platform-ci.yml` | Platform (`fraud-platform/`) | 13-stage gated promotion chain: quality → build → image security → ECR → DEV → QA → PROD | Only when manually dispatched AND enabled |
| `sast.yml` | Repo-wide | CodeQL Python SAST on every push/PR to main + weekly | Never |
| `reusable-security-scan.yml` | Shared | pip-audit + trivy secret scan, called by both CI planes | Never |
| `deploy.yml` | Agent app | Manual Databricks source packaging (unchanged) | Manual, as before |

The two CI planes stay path-separated (ci.yml ignores `fraud-platform/**`,
platform CI triggers only on `fraud-platform/**` and its own workflow files).

## 2. The 13-stage platform promotion chain

Every stage chains via `needs`; a **failed mandatory gate blocks promotion**
(all the way to deploy-production). The DAG and blocking semantics are pinned
by `fraud-platform/scripts/ci/test_cicd_gates.py` — run locally with:

```
pip install pyyaml pytest
python -m pytest fraud-platform/scripts/ci/test_cicd_gates.py -v
```

| # | Stage (job) | Gate content | Blocking? |
| --- | --- | --- | --- |
| 1 | `source-validation` | Workflow YAML parse + DAG/gate-logic test suite | Mandatory |
| 2 | `lint` | ruff, rules from `fraud-platform/pyproject.toml` (E4/E7/E9/F/B, B008 ignored, line 100) | Mandatory |
| 3 | `test` | Unit + integration suite vs isolated PostgreSQL 16; LangGraph `>=1.1,<2` guard | Mandatory |
| 4 | `security` | pip-audit (locked reqs) + trivy secret scan — via the reusable workflow | Mandatory |
| 5 | `dvc-data-quality` | **Optional** — auto-activates when DVC files are present. Runs `dvc dag` validation + DQ unit tests. Tolerated SKIPPED, never FAILED | Optional |
| 6 | `model-quality-gates` | **AUTHORITATIVE** training gates + retraining gate-logic unit tests (32 pinned tests) | Mandatory |
| 7 | `rag-eval` | RAG evaluation mechanism verify + mocked unit tests (+ measured results when supplied) | Mandatory |
| 8 | `build` | Docker build (deploy/Dockerfile) + import smoke test; image exported as artifact | Mandatory |
| 9 | `image-security` | CycloneDX SBOM (syft) + trivy image vulnerability scan | Mandatory |
| 10 | `publish-ecr` | ECR push via AWS OIDC role; manual dispatch + `DEPLOY_PIPELINE_ENABLED` | Manual |
| 11 | `deploy-dev` | DEV deploy, rollout wait, health smoke, **automatic rollback** | Manual |
| 12 | `deploy-qa` | QA deploy, smoke, locust load profile + fail-ratio/p95 gates, **rollback** | Manual |
| 13 | `deploy-production` | GitHub `production` environment approval → deploy → canary health soak → **rollback** | Manual + human approval |

**No push or PR event can ever reach a deploy job**: every deploy job requires
BOTH `workflow_dispatch` AND `vars.DEPLOY_PIPELINE_ENABLED == 'true'`, and is
also enforced by `test_no_workflow_deploys_on_push_or_pr`.

## 3. Authoritative gates vs. proposed thresholds

**Never invented, never duplicated.** The five fraud-model quality gates live
in exactly one place — `deploy/databricks/pipeline2/training_gates.py`
(`GATES = {precision_min: 0.60, recall_min: 0.60, f1_min: 0.60,
pr_auc_min: 0.70, roc_auc_min: 0.80}`) — and CI loads them through
`fraud_platform.mlops.retraining.load_gates` (fail-closed). The gate scripts
in `scripts/ci/` contain **no threshold literals of their own**; a test
(`test_gate_scripts_do_not_redefine_thresholds`) enforces that.

CI cannot know real model metrics: they are produced on Databricks by the
gated retraining run (cross-validated, out-of-sample). When a metrics JSON is
supplied (workflow_dispatch input `model-metrics-file`), `model_gate_eval.py`
evaluates it fail-closed: **missing or unreadable metrics = gate failure,
never a pass**. Same contract as the retraining trigger: a failed gate blocks
promotion; nothing is registered or promoted automatically by CI.

**Proposed (not yet authoritative) thresholds**, implemented as explicit CLI
defaults and documented for review — override them only via repo variables,
which is visible in the CI log:

| Gate | Default | Where |
| --- | --- | --- |
| RAG retrieval hits | ≥ 1 chunk per question | `RAG_GATE_MIN_HITS` |
| RAG retrieval latency | ≤ 3000 ms per question | `RAG_GATE_MAX_LATENCY_MS` |
| RAG question-set size | ≥ 5 questions | `RAG_GATE_MIN_QUESTIONS` (script constant) |
| QA load failure ratio | ≤ 1% | `QA_LOAD_MAX_FAIL_RATIO` |
| QA load p95 latency | ≤ 2000 ms | `QA_LOAD_MAX_P95_MS` |
| Image scan blocking severity | CRITICAL | `IMAGE_SCAN_BLOCKING_SEVERITY` |
| Agent coverage floor | 0 (report-only until baselined) | `AGENT_COVERAGE_MIN` |

The ragops evaluation notebook intentionally ships UNGRADED questions; scores
exist only after a real run and are appended to `fraud_detection.ragops.retrieval_eval_runs`.
CI verifies the mechanism (question set present, append-only results table
declared) and evaluates measured rows only when supplied.

## 4. DVC gate status

The DVC pipeline work (`dvc.yaml`, `params.yaml`, `.dvc/config` mirroring the
fraud.dataset.dq thresholds) currently lives on the `kafka/real-broker-path`
branch, **not on main**. The CI gate therefore activates **only when DVC files
are present** (job-level `hashFiles` condition) — on today's main it is
SKIPPED, and once the platform branch merges, the gate turns on automatically.
A skipped DVC gate is tolerated; a failed one always blocks the build. Data
validation itself (validate_dataset, fail-closed per trigger mode) runs in the
Databricks orchestration job (`fraud-dataset-engineering`); CI enforces the DVC
graph validity and the DQ unit tests.

## 5. GitHub secrets and variables required (names only)

### Secrets (Settings → Secrets → Actions)

| Name | Used for |
| --- | --- |
| `AWS_CI_DEPLOY_ROLE_ARN` | OIDC role assumed by publish/deploy jobs (ECR push + EKS access). No long-lived AWS keys are stored anywhere. |

### Variables (Settings → Secrets → Variables → Actions)

| Name | Default if unset | Used for |
| --- | --- | --- |
| `DEPLOY_PIPELINE_ENABLED` | unset → deploys off | Master switch for stages 10–13 |
| `ECR_REGISTRY` | — (required for deploy) | e.g. `<account>.dkr.ecr.ap-southeast-2.amazonaws.com` |
| `ECR_REPOSITORY` | — (required for deploy) | e.g. `fraud-platform` |
| `AWS_REGION` | `ap-southeast-2` | OIDC + kubectl configuration |
| `EKS_CLUSTER_NAME` | `fraud-platform-sydney` | `aws eks update-kubeconfig` |
| `DEV_HEALTH_URL` / `QA_HEALTH_URL` / `PROD_HEALTH_URL` | — (required for deploy) | Full smoke/canary health URL per environment |
| `QA_BASE_URL` | — (required for QA load stage) | locust host for the load profile |
| `QA_LOAD_USERS` / `QA_LOAD_SPAWN_RATE` / `QA_LOAD_DURATION` | 10 / 2 / 30s | Load profile shape |
| `QA_LOAD_MAX_FAIL_RATIO` / `QA_LOAD_MAX_P95_MS` | 0.01 / 2000 | QA load gates |
| `PROD_CANARY_SOAK_SECONDS` | 300 | Production soak window |
| `IMAGE_SCAN_BLOCKING_SEVERITY` | CRITICAL | Trivy image scan blocking |
| `AGENT_COVERAGE_MIN` | 0 | Agent coverage floor (report-only until baselined) |
| `RAG_GATE_MIN_HITS` / `RAG_GATE_MAX_LATENCY_MS` | 1 / 3000 | RAG results evaluation |

### GitHub environments (Settings → Environments)

* `dev`, `qa` — optional protection rules.
* `production` — **required reviewers** must be configured here; that is the
  human approval gate stage 13 waits on.

## 6. How the deploy stages work (and their limits)

1. AWS access exclusively via OIDC (`configure-aws-credentials` with
   `AWS_CI_DEPLOY_ROLE_ARN`); no static keys.
2. Deploy = `kubectl apply -k deploy/k8s/eks` (DEV) then `kubectl set image` on
   `fraud-platform-api` / `-worker` / `-beat` (one multi-role image tagged by
   commit SHA), `rollout status`, then health smoke.
3. **Rollback** = `kubectl rollout undo` on any failure (smoke, load gate,
   canary soak) — automatic, per environment.
4. QA adds the locust load profile (read-only endpoints: `/health`, `/`)
   gated by fail-ratio + p95 via `scripts/ci/load_check.py`.

Known follow-ups (deliberately out of scope here):

* **Canary is verify-then-rollback**, not percentage-based traffic splitting.
  True canary needs per-env canary manifests (a second api Deployment + traffic
  split). No per-env (dev/qa/prod) overlays exist yet — a recommended next step.
* The EKS kustomization pins an existing ECR digest; the deploy stages roll
  new images via `kubectl set image`, which takes precedence at deploy time.
* The prod ECR currently lives in AWS account `523109313332`; confirm the OIDC
  role's account and the `ECR_REGISTRY` variable target before first enable.
* `deploy.yml` (agent plane, Databricks packaging) is intentionally untouched.

## 7. Local validation performed

* `ruff check` calibrated on both planes — the agent app and its tests were
  brought to **0 violations** under the same rule set the platform enforces
  (behavior-preserving fixes only: unused imports removed, `raise ... from
  exc` added, two intentional `sys.path` bootstrap imports annotated
  `# noqa: E402`).
* `scripts/ci/test_cicd_gates.py` — YAML/DAG/gate-behavior tests, all passing
  locally (see PR for the exact run).
* `tests/unit/test_retraining.py` (32 tests, gate logic) passes standalone
  with no platform dependencies.
