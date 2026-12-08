"""Kafka consumer-side event audit table (additive).

Revision ID: 0005_kafka_events
Revises: 0004_prod
Create Date: 2026-12-08

Creates kafka_events: one append-only row per CONSUMED
fraud.transactions.raw event (outcome ingested | duplicate | dlq,
attempts, broker coordinates for replay). It is a NEW, separate
consumer-delivery audit — NOT a duplicate transaction/prediction
system: the authoritative records stay in the existing transactions /
model_predictions / investigations / decisions tables, written by the
existing pipeline behind POST /v1/transactions.

event_id is UNIQUE: broker redelivery can never double-audit.

LINEAGE NOTE (integration branch, 2026-12-08): imported from the dev
chain as the kafka_events consumer-audit migration, RE-POINTED to
descend from 0004_prod so the production chain keeps a single head
(0001 -> 0002 -> 0004_prod -> 0005_kafka_events); the upgrade()/
downgrade() bodies are copied VERBATIM from the dev 0003 so the two
can never drift silently. The historical note below described the
earlier partial-import state and is kept for provenance.

SELECTIVE-IMPORT NOTE: Kafka integration is out of scope for the
serving-audit change (0004). When importing ONLY 0004 into a chain
that has no 0003, re-point 0004's down_revision to "0002" and skip
this file.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0005_kafka_events"
down_revision = "0004_prod"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "kafka_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("topic", sa.String(length=64), nullable=False),
        sa.Column("transaction_id", sa.String(length=64), nullable=True),
        sa.Column("source_dataset", sa.String(length=64), nullable=True),
        # ingested | duplicate | dlq
        sa.Column("outcome", sa.String(length=16), nullable=False),
        sa.Column("dlq_reason", sa.String(length=64), nullable=True),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("topic_partition", sa.Integer(), nullable=False),
        sa.Column("kafka_offset", sa.BigInteger(), nullable=False),
        sa.Column("produced_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_kafka_events")),
    )
    op.create_index(
        "ux_kafka_events_event_id",
        "kafka_events",
        ["event_id"],
        unique=True,
    )
    op.create_index(
        "ix_kafka_events_topic_created",
        "kafka_events",
        ["topic", "created_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_kafka_events_topic_created", table_name="kafka_events"
    )
    op.drop_index("ux_kafka_events_event_id", table_name="kafka_events")
    op.drop_table("kafka_events")
