# syntax=docker/dockerfile:1
# Production image for the fraud platform — one image, several roles:
#   api:       uvicorn fraud_platform.api.app:app
#   worker:    celery -A fraud_platform.worker.celery_entry worker --concurrency=2
#   beat:      celery -A fraud_platform.worker.celery_entry beat
#   producer:  python -m fraud_platform.kafka.produce  (U7.2 generator)
#   consumer:  python -m fraud_platform.kafka.consume  (U7.2 streaming)
# (docker-compose and the K8s Deployments pick the command per service.
# The Kafka entrypoints need confluent_kafka — pinned in
# requirements-prod.txt since 2026-12-13, so nothing else changes here.)

FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Dependencies first (layer cache: source changes don't bust deps).
# Exact pins from the PRODUCTION lockfile (runtime deps only — no dev
# tools). See requirements-prod.txt header for regeneration. A stub
# package makes the project installable before src is copied.
COPY pyproject.toml alembic.ini requirements-prod.txt ./
RUN mkdir -p src/fraud_platform && touch src/fraud_platform/__init__.py \
    && pip install --no-cache-dir -r requirements-prod.txt

# Application source (reinstall without deps to refresh the code)
COPY src ./src
COPY migrations ./migrations
COPY data ./data
RUN pip install --no-cache-dir --no-deps .

# Non-root runtime user
RUN useradd --system --uid 10001 --no-create-home fraud
USER fraud

EXPOSE 8000

# Built-in healthcheck (curl is not present in slim; use stdlib urllib)
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import urllib.request,sys; \
        sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=4).status==200 else 1)"

# Default role: API server
CMD ["uvicorn", "fraud_platform.api.app:app", "--host", "0.0.0.0", "--port", "8000"]
