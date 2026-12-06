"""Add dental_ar_files table for agent consolidation

Revision ID: b4e6f8a1c2d3
Revises: 9c7d8e1a2b3c
Create Date: 2026-05-14

"""
from alembic import op
import sqlalchemy as sa


revision = "b4e6f8a1c2d3"
down_revision = "9c7d8e1a2b3c"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "dental_ar_files",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("agent_id", sa.Integer(), nullable=False),
        sa.Column("filename", sa.String(length=255), nullable=False),
        sa.Column("file_data", sa.Text(), nullable=True),
        sa.Column("upload_date", sa.DateTime(), nullable=True),
        sa.Column("status", sa.String(length=50), nullable=True),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(["agent_id"], ["users.id"]),
        sa.PrimaryKeyConstraint("id"),
    )


def downgrade():
    op.drop_table("dental_ar_files")
