"""Identify a Zenith passenger assigned to the jumpseat."""
from alembic import op
import sqlalchemy as sa
revision = "17f8091a2b3c"
down_revision = "16e7f8091a2b"
branch_labels = None
depends_on = None
def upgrade():
    op.add_column("flight_cargo_allocations", sa.Column("jumpseat_passenger_json", sa.Text(), nullable=True))
def downgrade():
    op.drop_column("flight_cargo_allocations", "jumpseat_passenger_json")
