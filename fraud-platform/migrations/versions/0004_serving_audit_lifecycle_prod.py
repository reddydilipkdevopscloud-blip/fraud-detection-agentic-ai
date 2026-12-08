"""PRODUCTION variant of the serving-audit lifecycle migration.

Revision ID: 0004_prod
Revises: 0002 (the LAST revision in the production chain)
Create Date: 2026-12-08

WHY THIS FILE EXISTS (verified against the repository 2026-12-08):
the development chain is 0001 -> 0002 -> 0003_kafka_events ->
0004_serving_audit_lifecycle, i.e. the dev 0004's down_revision is
"0003". Production's migration history is 0001 -> 0002 only, and the
Kafka migration must NOT be dragged into production just to make the
chain apply. This file is the serving-audit change re-pointed to
descend from 0002 — the ONLY difference from dev 0004 is the lineage
(revision "0004_prod", down_revision "0002"); the upgrade()/
downgrade() bodies are copied VERBATIM from 0004 so the two can never
drift silently (re-diff them if either changes).

Like dev 0004: ADDITIVE ONLY, nothing dropped/renamed/narrowed, every
new column nullable (or default-backed), no new tables — the EXISTING
model_predictions and decisions tables absorb the audit lifecycle.

Operational notes:
* Target database: the OPERATIONAL fraud-platform PostgreSQL
  (`fraud-platform`), NOT the LangGraph checkpoint database
  (`databricks_postgres`) — checkpointer state is out of scope.
* Apply after backing up (see deploy/db/README-PROD-MIGRATION.md).
* Do NOT place this file in migrations/versions/ of a checkout that
  also contains 0003/0004 — that would branch the chain into two
  heads. It is meant for the production checkout whose versions/
  directory ends at 0002.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0004_prod"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "model_predictions",
        sa.Column("request_id", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "model_predictions",
        sa.Column("source_dataset", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "model_predictions",
        sa.Column("serving_endpoint", sa.String(length=128), nullable=True),
    )
    op.add_column(
        "model_predictions",
        sa.Column(
            "request_timestamp", sa.DateTime(timezone=True), nullable=True
        ),
    )
    op.add_column(
        "model_predictions",
        sa.Column(
            "response_timestamp", sa.DateTime(timezone=True), nullable=True
        ),
    )
    op.add_column(
        "model_predictions",
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_model_predictions_request_id",
        "model_predictions",
        ["request_id"],
    )
    op.add_column(
        "decisions",
        sa.Column("previous_status", sa.String(length=32), nullable=True),
    )
    op.add_column(
        "decisions",
        sa.Column("new_status", sa.String(length=32), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("decisions", "new_status")
    op.drop_column("decisions", "previous_status")
    op.drop_index(
        "ix_model_predictions_request_id", table_name="model_predictions"
    )
    op.drop_column("model_predictions", "updated_at")
    op.drop_column("model_predictions", "response_timestamp")
    op.drop_column("model_predictions", "request_timestamp")
    op.drop_column("model_predictions", "serving_endpoint")
    op.drop_column("model_predictions", "source_dataset")
    op.drop_column("model_predictions", "request_id")
