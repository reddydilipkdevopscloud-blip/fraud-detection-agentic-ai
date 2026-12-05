"""Database engine + session factory (dual-mode: url | lakebase).

url mode      - standard SQLAlchemy URL from FRAUD_DATABASE_URL
                (local Docker PostgreSQL / any standard Postgres).

lakebase mode - adapted from the proven fraud_agent/lakebase_pool.py
                pattern: every connection mints a fresh short-lived OAuth
                credential via the Databricks SDK. Nothing is stored,
                printed or logged. The host is auto-discovered from the
                Lakebase endpoint when FRAUD_DB_HOST is unset.

Both modes target PostgreSQL, so the same models and migrations run
unchanged against either.
"""

from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker

from .config import Settings


def build_engine(settings: Settings) -> Engine:
    if settings.db_auth_mode == "lakebase":
        return _lakebase_engine(settings)
    if not settings.database_url:
        raise RuntimeError(
            "FRAUD_DATABASE_URL is required when FRAUD_DB_AUTH_MODE=url"
        )
    return create_engine(
        settings.database_url, pool_pre_ping=True, pool_recycle=1800, future=True
    )


def _lakebase_engine(settings: Settings) -> Engine:
    import psycopg
    from databricks.sdk import WorkspaceClient

    if not settings.db_user:
        raise RuntimeError(
            "FRAUD_DB_USER (caller identity email) is required in lakebase mode"
        )

    workspace = WorkspaceClient()
    host = settings.db_host
    if not host:
        endpoint = workspace.postgres.get_endpoint(
            name=settings.lakebase_endpoint
        )
        host = endpoint.status.hosts.host

    def creator():
        # Fresh token per connection; tokens expire after ~1 hour, so a
        # pool_recycle well below that keeps every connection valid.
        credential = workspace.postgres.generate_database_credential(
            endpoint=settings.lakebase_endpoint
        )
        return psycopg.connect(
            host=host,
            port=settings.db_port,
            dbname=settings.db_name,
            user=settings.db_user,
            password=credential.token,
            sslmode="require",
        )

    return create_engine(
        "postgresql+psycopg://",
        creator=creator,
        pool_pre_ping=True,
        pool_recycle=1800,
        future=True,
    )


def build_session_factory(engine: Engine) -> sessionmaker:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)
