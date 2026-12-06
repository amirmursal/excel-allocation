"""Add allocation_outbound_sends for management upload digest

Revision ID: f1a2b3c4d5e6
Revises: e68a6acf924e
Create Date: 2026-04-07

"""
from alembic import op
import sqlalchemy as sa


revision = "f1a2b3c4d5e6"
down_revision = "e68a6acf924e"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "allocation_outbound_sends",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("process_key", sa.String(length=64), nullable=False),
        sa.Column("person_name", sa.String(length=200), nullable=False),
        sa.Column("recipient_email", sa.String(length=200), nullable=False),
        sa.Column("agent_id", sa.Integer(), nullable=True),
        sa.Column("sent_at", sa.DateTime(), nullable=False),
        sa.ForeignKeyConstraint(["agent_id"], ["users.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_allocation_outbound_sends_process_key",
        "allocation_outbound_sends",
        ["process_key"],
        unique=False,
    )
    op.create_index(
        "ix_allocation_outbound_sends_agent_id",
        "allocation_outbound_sends",
        ["agent_id"],
        unique=False,
    )
    op.create_index(
        "ix_allocation_outbound_sends_sent_at",
        "allocation_outbound_sends",
        ["sent_at"],
        unique=False,
    )


def downgrade():
    op.drop_index("ix_allocation_outbound_sends_sent_at", table_name="allocation_outbound_sends")
    op.drop_index("ix_allocation_outbound_sends_agent_id", table_name="allocation_outbound_sends")
    op.drop_index("ix_allocation_outbound_sends_process_key", table_name="allocation_outbound_sends")
    op.drop_table("allocation_outbound_sends")
