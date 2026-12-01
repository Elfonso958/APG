"""Retain charter requests in a reversible archive.

Revision ID: 12a3b4c5d6e7
Revises: bc1713db2a8e
"""
from alembic import op
import sqlalchemy as sa

revision = "12a3b4c5d6e7"
down_revision = "bc1713db2a8e"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("charter_requests", sa.Column("archived_at", sa.DateTime(), nullable=True))
    op.add_column("charter_requests", sa.Column("archived_by", sa.String(255), nullable=True))


def downgrade():
    with op.batch_alter_table("charter_requests") as batch:
        batch.drop_column("archived_by")
        batch.drop_column("archived_at")
