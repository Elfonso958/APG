"""Save the manual jumpseat passenger name."""
from alembic import op
import sqlalchemy as sa
revision = "16e7f8091a2b"
down_revision = "15d6e7f8091a"
branch_labels = None
depends_on = None
def upgrade():
    op.add_column("flight_cargo_allocations", sa.Column("jumpseat_name", sa.String(200), nullable=True))
def downgrade():
    op.drop_column("flight_cargo_allocations", "jumpseat_name")
