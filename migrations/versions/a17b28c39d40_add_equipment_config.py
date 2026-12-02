"""Add automatic equipment settings."""
from alembic import op
import sqlalchemy as sa

revision = "a17b28c39d40"
down_revision = "17f8091a2b3c"
branch_labels = None
depends_on = None

def upgrade():
    with op.batch_alter_table("app_config") as batch:
        batch.add_column(sa.Column("equipment_config_json", sa.Text(), nullable=False, server_default="{}"))

def downgrade():
    with op.batch_alter_table("app_config") as batch:
        batch.drop_column("equipment_config_json")
