"""Retain charter amendment proposals and Operations decisions."""
from alembic import op
import sqlalchemy as sa

revision = "13b4c5d6e7f8"
down_revision = "12a3b4c5d6e7"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("charter_requests", sa.Column("change_history_json", sa.Text(), nullable=False, server_default="[]"))


def downgrade():
    with op.batch_alter_table("charter_requests") as batch:
        batch.drop_column("change_history_json")
