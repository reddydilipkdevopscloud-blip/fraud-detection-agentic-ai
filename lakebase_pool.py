"""Lakebase PostgreSQL connection pool + LangGraph PostgresSaver factory.

Shared by the notebook, the FastAPI backend (api.py) and the MCP
server (mcp_server.py). OAuth credentials are minted per connection
via the Databricks SDK — never stored, printed or logged.

Why these pool settings:
  - autocommit=True      PostgresSaver.setup() runs CREATE INDEX
                         CONCURRENTLY, which cannot execute inside a
                         transaction block.
  - row_factory=dict_row matches the row access pattern used by
                         langgraph-checkpoint-postgres.
  - prepare_threshold=0 avoids prepared-statement errors when pooled
                         connections are recycled behind the endpoint.
  - max_lifetime=1800    recycles connections well before the ~1 hour
                         OAuth token expiry; every new connection mints
                         a fresh token.

When deployed as a Databricks App, PGHOST/PGUSER/PGDATABASE and
LAKEBASE_ENDPOINT are injected by the platform (see DEPLOYMENT.md);
the literals below are the notebook/development defaults.
"""

import os

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from databricks.sdk import WorkspaceClient

LAKEBASE_ENDPOINT = os.environ.get(
    "LAKEBASE_ENDPOINT",
    "projects/fraud-agent-checkpoints/"
    "branches/production/endpoints/primary",
)

DB_HOST = os.environ.get(
    "PGHOST", "ep-proud-cell-d8qzi82k.database.us-east-2.cloud.databricks.com"
)
DB_NAME = os.environ.get("PGDATABASE", "databricks_postgres")
DB_USER = os.environ.get(
    "PGUSER", "dilipreddyk.platformengineer@gmail.com"
)

_w = None


def _workspace_client():
    """Return a shared WorkspaceClient for OAuth credential minting."""
    global _w
    if _w is None:
        _w = WorkspaceClient()
    return _w


class LakebaseOAuthConnection(psycopg.Connection):
    """Connection subclass that mints a fresh OAuth credential per
    connection — nothing is hardcoded or persisted."""

    @classmethod
    def connect(cls, conninfo="", **kwargs):
        credential = _workspace_client().postgres.generate_database_credential(
            endpoint=LAKEBASE_ENDPOINT
        )
        kwargs["password"] = credential.token
        return super().connect(conninfo, **kwargs)


def create_pool(min_size=1, max_size=2, dbname=None):
    """Create a Lakebase connection pool for the existing project.

    dbname defaults to the LangGraph checkpointer database
    (databricks_postgres). The audit layer (audit.py) passes the
    fraud-platform database explicitly — the two databases are NOT
    interchangeable (checkpoints vs transaction audit records).
    """
    return ConnectionPool(
        conninfo=(
            f"host={DB_HOST} "
            f"port=5432 "
            f"dbname={dbname or DB_NAME} "
            f"user={DB_USER} "
            f"sslmode=require"
        ),
        connection_class=LakebaseOAuthConnection,
        kwargs={
            "autocommit": True,
            "row_factory": dict_row,
            "prepare_threshold": 0,
        },
        min_size=min_size,
        max_size=max_size,
        max_lifetime=1800,
        open=True,
        timeout=60,
    )


def create_checkpointer(pool):
    """Create a LangGraph PostgresSaver bound to the given pool."""
    from langgraph.checkpoint.postgres import PostgresSaver

    return PostgresSaver(pool)
