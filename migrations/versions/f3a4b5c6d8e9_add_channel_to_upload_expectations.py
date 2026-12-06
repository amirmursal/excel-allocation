"""Add channel to day_shift_upload_expectations

Revision ID: f3a4b5c6d8e9
Revises: e2f3a4b5c6d7
Create Date: 2026-12-06

"""
from alembic import op
import sqlalchemy as sa


revision = "f3a4b5c6d8e9"
down_revision = "e2f3a4b5c6d7"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "day_shift_upload_expectations",
        sa.Column(
            "channel",
            sa.String(length=64),
            nullable=False,
            server_default="imagen_day_shift",
        ),
    )
    op.create_index(
        "ix_day_shift_upload_expectations_report_date_agent_channel",
        "day_shift_upload_expectations",
        ["report_date", "agent_name", "channel"],
        unique=False,
    )


def downgrade():
    op.drop_index(
        "ix_day_shift_upload_expectations_report_date_agent_channel",
        table_name="day_shift_upload_expectations",
    )
    op.drop_column("day_shift_upload_expectations", "channel")
