# Fraud Detection Agentic AI

One repository, one coherent system, two deployment units: the **canonical
fraud-detection platform** in `fraud-platform/`, and the **retained agentic
AI application** (`fraud_agent`) at the repository root. They do not
compete — the platform is the enterprise pipeline; the root app is the
deployed agentic front-end.

| Component | Location | Status | Runtime |
| --- | --- | --- | --- |
| **Fraud platform (canonical)** | `fraud-platform/` | Actively developed, fully tested | FastAPI + Celery + LangGraph (compose / Kubernetes) |
| **Agentic app `fraud_agent` (retained)** | repository root | Working, deployed Databricks App | Databricks Apps (own pinned lockfile) |

## The canonical platform — `fraud-platform/`

Production-style real-time fraud detection: FastAPI ingestion with an atomic
outbox, Celery/Redis workers, a fail-closed decision engine, LangGraph
human-in-the-loop investigations with PostgreSQL checkpoints, RAG via
Databricks Vector Search, a Kafka event-streaming layer (disabled by
default; no broker required), Alembic migrations, Docker Compose,
Kubernetes manifests, Prometheus/Grafana observability with alerting, four
Lakeview dashboard definitions, and Databricks pipelines 1–3 (incremental
ingestion, training gates, RAG operations).

* Docs: [`fraud-platform/README.md`](fraud-platform/README.md) and
  [`fraud-platform/docs/`](fraud-platform/docs/) (ARCHITECTURE, API,
  DEPLOYMENT, SECURITY, OPERATIONS, KAFKA-INTEGRATION, MODEL-LIFECYCLE,
  RAG-OPERATIONS, REDIS-SCALING, per-pipeline acceptance records).
* Install (locked): `pip install -r requirements-prod.txt -r requirements-dev.txt`
  then `pip install -e . --no-deps` — all from `fraud-platform/`.
* Tests: `pytest tests -q` — 200 passed / 81 environment-gated skips at the
  consolidation commit (unit + integration; **not** live-infrastructure
  validation). Lint: `ruff check src tests`.
* Lockfile invariant: `langgraph>=1.1,<2` (currently `1.2.25`) — 1.0.x
  breaks the interrupt re-prompt safety contract.

## The retained agentic app — repository root (`fraud_agent`)

The deployed Databricks App front-end: RAG-grounded LangGraph agent,
Model-Serving fraud-scoring tool, durable HITL review persisted in Lakebase
PostgreSQL (`PostgresSaver`), an investigation subgraph, an MCP stdio
server, a FastAPI backend with fail-closed reviewer auth, the reviewer
console UI, and ops telemetry. It has its own hermetic test suite (81
tests), its own pinned runtime (`langgraph==1.0.10` +
`langgraph-prebuilt==1.0.8` — required for `ToolNode` imports under
langgraph 1.0.x) and its own docs:

[ARCHITECTURE](ARCHITECTURE.md) · [DEPLOYMENT](DEPLOYMENT.md) ·
[TESTING](TESTING.md) · [SECURITY](SECURITY.md) ·
[OBSERVABILITY](OBSERVABILITY.md) · [CI_CD](CI_CD.md)

The two runtimes intentionally differ only in the LangGraph line
(agent 1.0.x for `langgraph-prebuilt` 1.0.8 compatibility; platform
>=1.1,<2 for interrupt safety) and share `databricks-langchain==0.23.0`
and `langgraph-checkpoint-postgres==3.2.1`. Do not "unify" these pins
without re-validating both suites.

## How they fit together

* The agent is the **agentic interface layer**: RAG answers, fraud-scoring
  tool calls, and human review conversations for investigators.
* The platform is the **enterprise system**: ingestion, scoring pipeline,
  decision engine, review queues, observability, and deployment.
* Both persist HITL state in PostgreSQL (agent: Lakebase `PostgresSaver`;
  platform: configurable `FRAUD_CHECKPOINT_BACKEND`).
* No shared process: each deploys and scales independently; integration
  is at the data/resource level (shared Databricks workspace resources —
  Vector Search index, Model Serving, Lakebase).

## Repository layout

```
.
├── fraud-platform/          # CANONICAL platform (src, tests, deploy, docs,
│                            #   migrations, dashboards, .github CI lives at repo root)
├── api.py … hitl.py …       # retained fraud_agent app (Databricks Apps source)
├── investigation/           # agent investigation subgraph + bridge docs
├── static/                  # agent reviewer console UI
├── tests/                   # agent hermetic tests (81)
├── requirements.txt / -lock.txt  # agent pinned runtime
├── app.yaml                 # Databricks Apps manifest (agent)
├── .github/workflows/       # ci.yml (agent) · fraud-platform-ci.yml (platform)
│                            #   deploy.yml (agent, MANUAL gated)
└── ARCHITECTURE.md …        # agent documentation set (see scope banners)
```

## Configuration — development vs production stay separate

* **Templates only in Git**: `.env.example` and `deploy/.env.example`
  (bare-metal dev vs compose deployment) and
  `deploy/k8s/02-secrets.template.yaml` contain placeholders only — never
  real credentials. `.gitignore` blocks `.env*`, keys and tokens.
* **Production values** come from your secret store / Kubernetes Secrets —
  never from the repository. Auth is fail-closed: unset keys mean 503, not
  open access (ingestion, reviewer, and metrics keys are SEPARATE lists).
* Kafka is disabled by default (`FRAUD_KAFKA_ENABLED=false`) and only
  enabled against an approved external broker.

## CI/CD

* `ci.yml` — agent pipeline: pinned installs, compile, hermetic tests,
  secret/XSS scans. Ignores `fraud-platform/**`.
* `fraud-platform-ci.yml` — platform pipeline (canonical): ruff, full test
  suite against an isolated PostgreSQL 16 service, Docker build + import
  smoke (uses `deploy/Dockerfile.py`), and pip-audit on both lockfiles.
* Neither workflow ever deploys. The only deploy workflow (`deploy.yml`)
  is `workflow_dispatch`-only against the `production` environment with
  required reviewers — manual gating by design. No automatic production
  deployment exists anywhere in this repository.

## Deployment

* **Agent**: Databricks Apps GUI per [DEPLOYMENT.md](DEPLOYMENT.md)
  (manual; no auto-deploy).
* **Platform (dev)**: `docker compose --env-file .env up -d --build`
  from `fraud-platform/deploy/`.
* **Platform (prod)**: Kubernetes manifests under
  `fraud-platform/deploy/k8s/` (human-run); Databricks-side pipelines are
  imported as notebooks per each pipeline's acceptance doc (widgets set
  per environment). No migration runs without separate approval.

## Pending decisions (Dec 2026 integration branch)

1. `deploy/Dockerfile.py` filename (rename policy pending approval; CI and
   compose reference the current name).
2. Alembic `0004_prod` adoption into `migrations/versions/` at migration
   time (production chain currently ends at `0002`; migrations are never
   auto-run).
3. Two REQUIRES_REVIEW docs not yet imported (DASHBOARD-REDESIGN-AUDIT,
   DATABRICKS-LIVE-INTEGRATIONS).
4. Lakeview dashboard definitions still reference the development catalog
   (`workspace.fraud_platform_dev.*`) — rebind to `fraud_detection` before
   importing as NEW dashboards; the four existing production dashboards
   are never overwritten.
5. Databricks orchestration fragment (`deploy/databricks/orchestration/`)
   awaits the approved bundle merge.
6. Stage A Kubernetes remediation edits (`00-namespace.yaml`,
   `03-api-deployment.yaml`) remain deliberately uncommitted and separate
   from this branch.
