"""Save manual jumpseat occupancy and configured weight."""
from alembic import op
import sqlalchemy as sa
revision = "14c5d6e7f809"
down_revision = "bc1713db2a8e"
branch_labels = None
depends_on = None
def upgrade():
    op.add_column("app_config", sa.Column("jumpseat_weight_kg", sa.Float(), nullable=False, server_default="86"))
    op.add_column("flight_cargo_allocations", sa.Column("jumpseat_occupied", sa.Boolean(), nullable=False, server_default=sa.false()))
def downgrade():
    op.drop_column("flight_cargo_allocations", "jumpseat_occupied")
    op.drop_column("app_config", "jumpseat_weight_kg")
