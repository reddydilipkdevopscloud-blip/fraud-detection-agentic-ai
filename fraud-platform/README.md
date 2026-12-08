# fraud-platform
> **Canonical platform.** `fraud-platform/` is this repository's canonical
> implementation; the root `fraud_agent` Databricks App is the retained
> agentic front-end. See the repository [README.md](../README.md) for the
> full map.

Production-style real-time banking fraud detection platform —
complete pipeline from PaySim simulation to a human investigator
console with an auditable decision trail.

**All 11 phases implemented and tested (200 tests passed + 81 environment-gated skips on the integration branch; live-infrastructure validation is separately approval-gated).**

## Architecture (as built)

```
PaySim CSV -> Simulator --HTTP--> FastAPI ingestion (X-API-Key, idempotent)
    -> PostgreSQL (transactions + audit + transactional outbox, one commit)
    -> Dispatcher (SKIP LOCKED) -> Redis -> Celery worker
    -> Scoring (Databricks model serving | deterministic mock, fail-closed)
    -> Decision engine (demo-v1 policy: AUTO_CLEAR / INVESTIGATE / HOLD)
        AUTO_CLEAR  -> AUTO_CLEARED (low risk, simulation-only approval)
        INVESTIGATE -> LangGraph 6-node investigation:
                        context -> red flags -> RAG evidence (Vector Search)
                        -> LLM correlation (Llama 3.3 70B)
                        -> report (citations filtered) -> HUMAN interrupt
        HOLD        -> same human queue (fail-closed path)
    -> Investigator console /v1/reviews + /console (XSS-safe)
    -> Human APPROVE / DECLINE / ESCALATE (durable PG checkpoint resume)
    -> PostgreSQL audit trail (every state transition recorded)
```

The LLM only PROPOSES: a deterministic guardrail derives the final
recommendation, and CLEAR is impossible without cited evidence,
consistent alignment, label 0, no indicators and successful retrieval.
**Humans always retain final authority.**

## Layout

```
src/fraud_platform/common/       config (env), JSON logging, dual-mode DB engine
src/fraud_platform/models/       SQLAlchemy entities (6 tables)
src/fraud_platform/schemas/     Pydantic request/response models
src/fraud_platform/api/          FastAPI app, auth, routers, Prometheus metrics
src/fraud_platform/outbox/       transactional-outbox writer
src/fraud_platform/simulator/   PaySim simulator (reader/client/engine)
src/fraud_platform/scoring/     features, serving client (backoff+breaker),
                                 deterministic mock, prediction store
src/fraud_platform/decision/    policy demo-v1, fail-closed engine, service
src/fraud_platform/worker/       dispatcher (SKIP LOCKED), pipeline, celery entry
src/fraud_platform/investigation/ LangGraph workflow, HITL resume, reasoning
src/fraud_platform/rag/          Vector Search retriever (read-only)
src/fraud_platform/dashboard/   XSS-safe investigator console (static)
deploy/                          Dockerfile, compose, Prometheus, Grafana,
                                 K8s manifests (9)
.github/workflows/               CI (lint/test/build/audit) + gated Deploy
migrations/                      Alembic (0001 schema, 0002 predictions)
docs/                            ARCHITECTURE, API, DEPLOYMENT, SECURITY,
                                 OPERATIONS
```

## Quickstart (local stack)

```bash
cd deploy
cp .env.example .env                  # edit values
docker compose --env-file .env up -d --build
# API       http://localhost:8000/health  (+ /console, /metrics)
# Grafana   http://localhost:3000          (admin credentials from
#                                       GRAFANA_ADMIN_USER/_PASSWORD in .env)
# Prometheus http://localhost:9090
```

## Quickstart (bare metal)

```bash
pip install -e ".[dev]"
alembic upgrade head                 # FRAUD_DATABASE_URL from env/.env
uvicorn fraud_platform.api.app:app --reload
python -m fraud_platform.simulator --url http://localhost:8000/v1/transactions
```

## Testing

```bash
pytest tests/unit -q                       # no DB needed
FRAUD_DATABASE_URL=... pytest tests -q   # full run incl. integration
ruff check src tests                       # defect-focused rule set
```

Integration tests apply Alembic migrations automatically, then clean
only test-prefixed rows between tests. Docker PostgreSQL and Databricks
Lakebase both work.

## API

| Method | Path | Auth | Purpose |
| --- | --- | --- | --- |
| GET | /health | none | liveness |
| GET | /ready | none | readiness (DB round-trip) |
| GET | /metrics | metrics key (X-Metrics-Key or Bearer) | Prometheus exposition |
| POST | /v1/transactions | X-API-Key | ingest (idempotent; 201 new / 200 replay) |
| GET | /v1/transactions/{id} | X-API-Key (ingest) | fetch one |
| GET | /v1/reviews | reviewer key (X-API-Key) | review queue (AWAITING_REVIEW) |
| GET | /v1/reviews/history | reviewer key (X-API-Key) | past human decisions |
| GET | /v1/reviews/{investigation_id} | reviewer key (X-API-Key) | full case file |
| POST | /v1/reviews/{investigation_id}/decision | reviewer key (X-API-Key) | human APPROVE/DECLINE/ESCALATE |

Review endpoints send the X-API-Key header but authenticate against
`FRAUD_REVIEWER_API_KEYS` (C1) — a separate set from ingestion keys; the
authenticated key identity is recorded as the decision's reviewer.

See docs/ for the full picture: [ARCHITECTURE](docs/ARCHITECTURE.md) ·
[API](docs/API.md) · [DEPLOYMENT](docs/DEPLOYMENT.md) ·
[SECURITY](docs/SECURITY.md) · [OPERATIONS](docs/OPERATIONS.md) ·
[WINDOWS-RUNBOOK](docs/WINDOWS-RUNBOOK.md) (first local startup) ·
[RECOVERY](docs/RECOVERY.md) (workspace-independent recovery) ·
DATABRICKS-LIVE-INTEGRATIONS (doc pending import approval on this branch)
(approval-gated activation) ·
[IMPLEMENTATION_TRACKER](IMPLEMENTATION_TRACKER.md)
