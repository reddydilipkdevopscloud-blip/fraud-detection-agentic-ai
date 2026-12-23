"""Application configuration (environment-driven, no hardcoded secrets).

Pydantic-settings with the FRAUD_ prefix. Two database modes:

  url      - FRAUD_DATABASE_URL is a full SQLAlchemy URL (Docker/local
             PostgreSQL, e.g. postgresql+psycopg://fraud:fraud@localhost:5432/fraud_platform)
  lakebase - Databricks Lakebase PostgreSQL; OAuth credentials are minted
             per connection by the Databricks SDK and never stored.

FRAUD_API_KEYS is a comma-separated list of ingestion API keys
(fail-closed: see api/auth.py).
"""

from __future__ import annotations

import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Annotated, List, Optional

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


# --- file-backed secrets (Kubernetes volume mounts) --------------------
# Settings whose values may arrive via a mounted Secret file instead of
# a direct environment variable. The DIRECT variable always wins; the
# file is read ONLY when the direct variable is absent.
FILE_BACKED_SETTINGS = {
    "database_url": "FRAUD_DATABASE_URL_FILE",
    "api_keys": "FRAUD_API_KEYS_FILE",
    "reviewer_api_keys": "FRAUD_REVIEWER_API_KEYS_FILE",
    "metrics_api_keys": "FRAUD_METRICS_API_KEYS_FILE",
}


def read_secret_file(path: str) -> str:
    """Read one mounted secret file (stripped). Errors carry the file
    path and OS reason ONLY — never the contents (they may be a full
    database URL or credentials), and the value is never logged."""
    try:
        content = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        reason = exc.strerror or type(exc).__name__
        raise RuntimeError(f"secret file {path!r} cannot be read ({reason})") from exc
    value = content.strip()
    if not value:
        raise RuntimeError(f"secret file {path!r} is empty")
    return value


def resolve_database_url() -> Optional[str]:
    """Database URL resolution order: FRAUD_DATABASE_URL (direct,
    preferred) then FRAUD_DATABASE_URL_FILE (mounted secret file).
    Returns None when neither is configured — callers apply their own
    fallbacks. The URL itself is never logged."""
    direct = os.environ.get("FRAUD_DATABASE_URL")
    if direct:
        return direct
    path = os.environ.get("FRAUD_DATABASE_URL_FILE")
    if not path:
        return None
    return read_secret_file(path)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="FRAUD_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "fraud-platform"
    environment: str = "development"
    log_level: str = "INFO"

    # --- database ---------------------------------------------------------
    # url | lakebase
    db_auth_mode: str = "url"
    database_url: Optional[str] = None
    lakebase_endpoint: str = (
        "projects/fraud-agent-checkpoints/"
        "branches/production/endpoints/primary"
    )
    # lakebase mode: auto-discovered from the endpoint when unset
    db_host: Optional[str] = None
    db_port: int = 5432
    db_name: str = "fraud-platform"
    # lakebase mode: the caller identity (email); injected as PGUSER by
    # Databricks Apps in deployments.
    db_user: Optional[str] = None

    # --- api auth (fail-closed) ------------------------------------------
    # Comma-separated in env: FRAUD_API_KEYS="key1,key2". NoDecode keeps
    # pydantic-settings from JSON-parsing the value; the validator splits it.
    api_keys: Annotated[List[str], NoDecode] = Field(default_factory=list)

    @field_validator("api_keys", mode="before")
    @classmethod
    def _split_csv(cls, value):
        if isinstance(value, str):
            return [k.strip() for k in value.split(",") if k.strip()]
        return value

    @property
    def auth_configured(self) -> bool:
        return bool(self.api_keys)

    # --- reviewer-role authentication (fail-closed, separate from
    # ingestion). Entries are "name:key" pairs — the name is the
    # AUTHENTICATED audit identity (never request input) — or bare
    # keys (generic identity "reviewer-client"). Never reuse an
    # ingestion key here: the sets are disjoint by design.
    reviewer_api_keys: Annotated[List[str], NoDecode] = Field(default_factory=list)

    @field_validator("reviewer_api_keys", mode="before")
    @classmethod
    def _split_reviewer_csv(cls, value):
        if isinstance(value, str):
            return [k.strip() for k in value.split(",") if k.strip()]
        return value

    # --- /metrics scraper authentication (C2). Comma-separated
    # keys for Prometheus (Authorization: Bearer or X-Metrics-Key).
    # Unset means: open in development, 503 fail-closed in production.
    metrics_api_keys: Annotated[List[str], NoDecode] = Field(default_factory=list)

    @field_validator("metrics_api_keys", mode="before")
    @classmethod
    def _split_metrics_csv(cls, value):
        if isinstance(value, str):
            return [k.strip() for k in value.split(",") if k.strip()]
        return value

    @field_validator("reviewer_api_keys")
    @classmethod
    def _valid_reviewer_entries(cls, value):
        """Named entries must carry a bounded, audit-safe identity:
        free-text names would let a config value inject an arbitrary
        audit actor. Bare entries (no colon) are keys with no name."""
        for entry in value:
            if ":" not in entry:
                if not entry:
                    raise ValueError("empty reviewer API key entry")
                continue
            name, _, key = entry.partition(":")
            if not key:
                raise ValueError("empty reviewer API key in FRAUD_REVIEWER_API_KEYS")
            if not re.fullmatch(r"[A-Za-z0-9._@-]{1,64}", name):
                raise ValueError(
                    "reviewer identity must match [A-Za-z0-9._@-]{1,64}: "
                    f"{name!r}"
                )
        return value

    @model_validator(mode="before")
    @classmethod
    def _load_file_backed_secrets(cls, values):
        """Kubernetes volume-mounted secrets: when the direct env
        variable is absent and a *_FILE variable is set, read the value
        from the mounted file. Direct variables always take precedence
        (FRAUD_X beats FRAUD_X_FILE); failures raise with the file path
        only — never the contents."""
        if not isinstance(values, dict):
            return values
        for field_name, env_name in FILE_BACKED_SETTINGS.items():
            if values.get(field_name) is None and env_name in os.environ:
                values[field_name] = read_secret_file(os.environ[env_name])
        return values

    # --- fraud model scoring (Phase 4) -----------------------------------
    # mock | serving. The serving endpoint fraud-detection-serving was
    # deleted; serving mode fails closed (ScoringError) until it is
    # re-created with explicit approval.
    scoring_provider: str = "mock"
    model_serving_endpoint: str = "fraud-detection-serving"
    # U7.3 (2026-12-19): 60s per attempt — with scale_to_zero_enabled the
    # endpoint can be cold; the observed cold start (~75s) exceeded the
    # previous 10s envelope. The factory (scoring/provider.py) passes this
    # value explicitly to ServingModelProvider, so this default AND the
    # constructor default must agree (both 60.0).
    model_timeout_seconds: float = 60.0
    model_max_retries: int = 3
    # Circuit breaker (see scoring/fallback.py)
    model_breaker_failures: int = 5
    model_breaker_reset_seconds: float = 60.0
    # Mock scoring is dev/test-only. get_provider() fails closed in
    # production unless this explicit override is set by an operator.
    allow_mock_in_production: bool = False

    # --- decision policy (Phase 5) ---------------------------------------
    # DEMO thresholds — not validated production values. Every recorded
    # decision carries policy_version for auditability of later tuning.
    policy_version: str = "demo-v1"
    low_risk_max: float = 0.20
    medium_risk_max: float = 0.60

    # --- worker / queue (Phase 6) ----------------------------------------
    # inline: dispatcher processes each claimed outbox message directly
    #       (dev / tests / no-Redis fallback — same code path, no broker)
    # celery: publish to the Celery task over the configured broker
    worker_mode: str = "inline"
    broker_url: str = "memory://"
    result_backend: str = "cache+memory://"
    task_default_queue: str = "fraud.transactions"
    dispatch_batch_size: int = 100
    # attempts before an outbox row is parked as FAILED (dead-lettered
    # in the data; audit event recorded; never silently dropped)
    dispatch_max_attempts: int = 5
    # worker-task retry budget for transient failures (DB down, etc.)
    task_max_retries: int = 3

    # --- Redis read scaling (additive, HA initiative) --------------------
    # Comma-separated READ-REPLICA URLs (FRAUD_REDIS_READ_URLS), used
    # ONLY for safe reads: per-replica health probes now; read-heavy
    # cache lookups later. The Celery broker/result-backend and every
    # consistency-sensitive operation stay on broker_url (the PRIMARY)
    # — replication is asynchronous, so read-after-write must never hit
    # a replica. Empty (default): behavior is identical to before.
    redis_read_urls: Annotated[List[str], NoDecode] = Field(default_factory=list)

    @field_validator("redis_read_urls", mode="before")
    @classmethod
    def _split_redis_read_csv(cls, value):
        if isinstance(value, str):
            return [u.strip() for u in value.split(",") if u.strip()]
        return value

    # --- investigation workflow (Phase 7) -------------------------------
    # Llama 3.3 70B via ChatDatabricks (live calls cost tokens; tests
    # inject a fake LLM and never touch this endpoint).
    llm_model_endpoint: str = "databricks-meta-llama-3-3-70b-instruct"
    graph_recursion_limit: int = 25
    # memory (in-process; tests) | postgres (durable: interrupted
    # workflows resume from ANY process via the fraud-platform DB)
    checkpoint_backend: str = "memory"

    # --- RAG evidence retrieval (Phase 8) ------------------------------
    # EXISTING Vector Search index (read-only queries; never re-created):
    # hybrid index over 43 fraud-policy docs, qwen3-embedding-0-6b,
    # served by the existing fraud-rag-vs-endpoint.
    rag_index_name: str = "fraud_detection.rag.fraud_detectionrag"
    rag_num_results: int = 5

    # --- Kafka event-streaming layer (additive) ------------------------
    # DISABLED by default: the platform runs unchanged with no broker.
    # Enable only after an external broker is approved and reachable
    # (Databricks Free Edition cannot host one — see
    # docs/KAFKA-INTEGRATION.md).
    kafka_enabled: bool = False
    # Bootstrap servers of the EXTERNAL broker (required when enabled).
    kafka_bootstrap_servers: str = ""
    # Consumer group owning fraud.transactions.raw consumption.
    kafka_group_id: str = "fraud-transaction-consumer"
    # Reliability knobs (bounded retries, exponential backoff).
    kafka_max_retries: int = 3
    kafka_backoff_base_seconds: float = 0.2
    kafka_poll_timeout_seconds: float = 1.0
    kafka_batch_size: int = 100
    # Consecutive durable-audit failures before the consumer stops
    # (never a hot loop, never silently dropping events).
    kafka_max_audit_failures: int = 5
    # JSON file holding confluent-kafka client options (TLS/SASL),
    # sourced from a secret scope or mounted secret — NEVER committed.
    # Keys map 1:1 to client config, e.g. security.protocol,
    # sasl.mechanisms, sasl.username, sasl.password. Contents are
    # never logged.
    kafka_security_config_file: Optional[str] = None

    # --- MLOps retraining trigger (U6, additive) ------------------------
    # Safety is never configurable: dataset validation and the five
    # training gates run for EVERY mode. These knobs only shape the
    # trigger (src/fraud_platform/mlops/retraining.py).
    # scheduled | data-quality (default, gate on gold health) | manual
    retraining_default_mode: str = "data-quality"
    # TTL of the single-flight retraining lock (stale takeover after)
    retraining_lock_ttl_seconds: float = 3600.0
    # Dataset validation bounds (fail-closed outside them)
    retraining_min_training_rows: int = 1000
    retraining_max_null_rate: float = 0.05
    # Lock file location (operator overridable; tmp default)
    retraining_lock_path: Optional[str] = None
    # Explicit path to the authoritative GATES notebook source; the
    # default resolves the repo checkout beside the installed package
    retraining_gates_path: Optional[str] = None


@lru_cache
def get_settings() -> Settings:
    """Cached settings accessor for the module-level `app` entrypoint."""
    return Settings()
