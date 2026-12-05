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

from functools import lru_cache
from typing import Annotated, List, Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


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

    # --- fraud model scoring (Phase 4) -----------------------------------
    # mock | serving. The serving endpoint fraud-detection-serving was
    # deleted; serving mode fails closed (ScoringError) until it is
    # re-created with explicit approval.
    scoring_provider: str = "mock"
    model_serving_endpoint: str = "fraud-detection-serving"
    model_timeout_seconds: float = 10.0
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


@lru_cache
def get_settings() -> Settings:
    """Cached settings accessor for the module-level `app` entrypoint."""
    return Settings()
