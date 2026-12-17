"""Schedule per-event outbox retries and retain terminal failures.

Revision ID: 0002_outbox_retry_schedule
Revises: 0001_content_initial_schema
"""
import sqlalchemy as sa

from alembic import op

revision = "0002_outbox_retry_schedule"
down_revision = "0001_content_initial_schema"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("outbox_events", sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("outbox_events", sa.Column("failed_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("outbox_events", "failed_at")
    op.drop_column("outbox_events", "next_attempt_at")
