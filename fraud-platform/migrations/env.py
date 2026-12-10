"""Alembic migration environment.

The database URL comes from FRAUD_DATABASE_URL (direct, preferred) or —
only when that variable is absent — FRAUD_DATABASE_URL_FILE (a mounted
secret file, e.g. the Kubernetes volume mounts in deploy/k8s/gke/).
The value in alembic.ini is only a placeholder fallback. The URL and
its credentials are never logged. The model metadata is imported from
src/ so autogenerate diffs stay in sync with entities.py.
"""

from __future__ import annotations

import os
import sys
from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, engine_from_config, pool

config = context.config

if config.config_file_name is not None:
    # disable_existing_loggers=False: the stdlib default (True) would
    # permanently disable the application's 'fraud_platform' logger in any
    # process that runs migrations (pytest session, migrate Job) — verified
    # root cause of silent log loss; alembic.ini only declares its own loggers.
    fileConfig(config.config_file_name, disable_existing_loggers=False)

# Make fraud_platform importable when alembic runs from the repo root.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from fraud_platform.common.config import resolve_database_url  # noqa: E402
from fraud_platform.models.entities import Base  # noqa: E402

target_metadata = Base.metadata

# The migration URL is the application URL: FRAUD_DATABASE_URL (direct,
# preferred) or FRAUD_DATABASE_URL_FILE (mounted secret file; read only
# when the direct variable is absent — see common/config.py).
# NOTE: it is used DIRECTLY (never written into the ini section) —
# Lakebase usernames contain URL-encoded '@' (%40) which configparser's
# interpolation would reject — and it is NEVER logged.
db_url = resolve_database_url()


def run_migrations_offline() -> None:
    """Emit SQL to stdout without a live connection."""
    context.configure(
        url=db_url or config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations against a live connection."""
    if db_url:
        # Build directly from the env var to avoid ini percent-escaping
        # issues (Lakebase usernames contain '@').
        connectable = create_engine(db_url, poolclass=pool.NullPool)
    else:
        connectable = engine_from_config(
            config.get_section(config.config_ini_section, {}),
            prefix="sqlalchemy.",
            poolclass=pool.NullPool,
        )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
