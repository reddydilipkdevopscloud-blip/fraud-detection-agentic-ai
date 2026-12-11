# Dependency Audit — fraud-platform (2026-12-10)

Scope: pyproject.toml, requirements-prod.txt, requirements-dev.txt, installed
stack, module imports, Dockerfiles, Compose files, k8s manifests, CI workflows,
Alembic migrations. Validated by executing the complete unit + integration
suite (344 passed / 6 skipped) on the exact committed lockfile stack.

## Matrix (declared / installed / status)

| Dependency | Declared (pyproject) | Pinned (prod lock) | Installed & verified | Status |
| --- | --- | --- | --- | --- |
| fastapi | >=0.115 | 0.165.2 | yes | OK |
| uvicorn | >=0.32 | 0.55.0 | yes | OK |
| pydantic / pydantic-settings | >=2.10 / >=2.7 | pinned | yes | OK |
| SQLAlchemy | >=2.0.36 | pinned | yes | OK |
| alembic | >=1.14 | pinned | yes | OK |
| psycopg[binary] | >=3.2 | 3.3.9 | yes | OK |
| httpx | >=0.28 | 0.29.0 | yes | OK (see httpx2 note) |
| celery[redis] / redis | >=5.4 / >=5.0 | pinned | yes | OK |
| langgraph | >=1.1,<2 | 1.2.25 | yes | OK (see note 1) |
| langgraph-checkpoint-postgres | >=2.0 | 3.2.1 | yes | OK |
| databricks-langchain | >=0.23,<0.24 | 0.23.0 | yes | OK |
| databricks-sdk | >=0.118 | 0.172.0 | yes | OK |
| prometheus-client | >=0.21 | pinned | yes | OK |
| confluent-kafka | `kafka` extra (NEW) + dev extra | dev lock 2.16.2 | yes (2.16.2) | NEW — see note 2 |
| pytest / ruff / mypy / PyYAML | dev extra | dev lock | yes | OK |

- **Undeclared runtime dependencies: none found.** The application, Kafka
  modules, investigation graph, Celery/Redis integration and RAG paths all
  import cleanly on the lockfile stack; ruff's F-rule set (unused imports)
  is clean.
- **Declared-but-unused dependencies: none found.** Every declared
  dependency has import references (e.g. redis → api/metrics.py queue-depth
  gauge; prometheus-client → kafka/metrics.py).
- **ML dependencies** (scikit-learn, mlflow) are transitives of the
  databricks-langchain chain, pinned in the prod lock.

## Findings

1. **langgraph constraint**: pyproject pins `>=1.1,<2`, NOT the looser
   `>=0.4` sometimes quoted. langgraph 1.0.x breaks the invalid-decision
   re-prompt safety contract (verified 2026-12-06); the lock pins 1.2.25.
2. **confluent-kafka now declared** (2026-12-10): the Kafka transport
   always implemented lazy confluent adapters whose error message said
   `pip install '.[kafka]'`, but no `kafka` extra existed. Added
   `kafka = ["confluent-kafka>=2.16"]` to pyproject and
   `confluent-kafka==2.16.2` to the dev lock (client construction,
   SASL/TLS key acceptance and the manual-commit contract are unit-tested
   without a broker; librdkafka 2.16.0). Production deployments that use
   a broker install the `kafka` extra; the prod runtime lock is unchanged.
3. **httpx / httpx2 dual distribution**: starlette 1.10's TestClient binds
   httpx2 (parallel class hierarchy). Kafka consumer tests bridge
   TestClient into the sink's genuine httpx client via
   `_TestClientBridgeTransport` (commit cb339fa) — see
   tests/integration/test_kafka_consumer.py.
4. **Alembic was silently disabling the application logger** (fixed
   2026-12-10): migrations/env.py called `fileConfig()` with the stdlib
   default `disable_existing_loggers=True`; alembic.ini declares only its
   own loggers, so any process running migrations (pytest session,
   migrate Job) permanently disabled the `fraud_platform` logger. Root
   cause reproduced empirically; fixed with
   `disable_existing_loggers=False`.
5. **Lockfile drift (documented, NOT relocked)**: a fresh resolution today
   differs from the committed 2026-12-06 lock by 22 upstream version bumps
   (notably langgraph 1.2.25→1.3.1, fastapi 0.165.2→0.166.0,
   scikit-learn 1.9.1→1.10.0, psycopg 3.3.9→3.3.10, uvicorn 0.55→0.56,
   httpx2/httpcore2 2.18.0→2.18.1, mlflow 3.18.0→3.18.1). The committed
   lock is the validated stack (344 tests green) and is preserved;
   re-locking should be a deliberate, separately-validated change.
6. **docker-compose had no Kafka service**: added an optional local
   single-node broker override (deploy/docker-compose.kafka.yml, dev-only,
   no cloud cost) for real-broker validation — see
   docs/KAFKA-LIVE-VALIDATION.md.
7. **Docker image** installs requirements-prod.txt only (runtime-only
   lock); dev tools and the confluent client are intentionally excluded —
   broker-enabled deployments must add the `kafka` extra at build time.
