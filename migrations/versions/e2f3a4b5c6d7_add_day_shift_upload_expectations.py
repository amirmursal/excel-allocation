"""Add day_shift_upload_expectations for Upload Status report

Revision ID: e2f3a4b5c6d7
Revises: d1e2f3a4b5c6
Create Date: 2026-12-05

"""
from alembic import op
import sqlalchemy as sa


revision = "e2f3a4b5c6d7"
down_revision = "d1e2f3a4b5c6"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "day_shift_upload_expectations",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("report_date", sa.Date(), nullable=False),
        sa.Column("agent_name", sa.String(length=200), nullable=False),
        sa.Column("patient_name", sa.String(length=255), nullable=False),
        sa.Column("patient_id", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_day_shift_upload_expectations_report_date",
        "day_shift_upload_expectations",
        ["report_date"],
        unique=False,
    )
    op.create_index(
        "ix_day_shift_upload_expectations_report_date_agent",
        "day_shift_upload_expectations",
        ["report_date", "agent_name"],
        unique=False,
    )


def downgrade():
    op.drop_index(
        "ix_day_shift_upload_expectations_report_date_agent",
        table_name="day_shift_upload_expectations",
    )
    op.drop_index(
        "ix_day_shift_upload_expectations_report_date",
        table_name="day_shift_upload_expectations",
    )
    op.drop_table("day_shift_upload_expectations")
