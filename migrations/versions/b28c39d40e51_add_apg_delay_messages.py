"""Track APG delay submissions and uncertain outcomes."""
from alembic import op
import sqlalchemy as sa

revision = 'b28c39d40e51'
down_revision = 'a17b28c39d40'
branch_labels = None
depends_on = None


def upgrade():
    op.create_table('apg_delay_messages',
        sa.Column('id', sa.Integer(), primary_key=True),
        sa.Column('apg_plan_id', sa.Integer(), nullable=False),
        sa.Column('envision_flight_id', sa.String(32), nullable=False),
        sa.Column('target_eobt', sa.String(32), nullable=False),
        sa.Column('state', sa.String(24), nullable=False),
        sa.Column('response_json', sa.Text()),
        sa.Column('created_at', sa.DateTime(), nullable=False),
        sa.Column('updated_at', sa.DateTime(), nullable=False))
    op.create_index('ix_apg_delay_messages_apg_plan_id', 'apg_delay_messages', ['apg_plan_id'], unique=True)
    op.create_index('ix_apg_delay_messages_envision_flight_id', 'apg_delay_messages', ['envision_flight_id'])


def downgrade():
    op.drop_index('ix_apg_delay_messages_envision_flight_id', table_name='apg_delay_messages')
    op.drop_index('ix_apg_delay_messages_apg_plan_id', table_name='apg_delay_messages')
    op.drop_table('apg_delay_messages')
