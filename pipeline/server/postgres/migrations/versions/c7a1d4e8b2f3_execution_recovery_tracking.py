"""execution recovery tracking and external submissions

Revision ID: c7a1d4e8b2f3
Revises: 4b7c2d9e6f10
Create Date: 2026-12-21 18:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "c7a1d4e8b2f3"
down_revision = "4b7c2d9e6f10"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "execution_attempts",
        sa.Column(
            "recovery_state",
            sa.String(length=32),
            server_default="ACTIVE",
            nullable=False,
        ),
    )
    op.add_column(
        "execution_attempts", sa.Column("recovery_reason", sa.Text(), nullable=True)
    )
    op.add_column(
        "execution_attempts", sa.Column("submission_id", sa.Text(), nullable=True)
    )
    op.add_column(
        "execution_attempts", sa.Column("slurm_job_id", sa.Text(), nullable=True)
    )
    op.add_column(
        "execution_attempts",
        sa.Column(
            "execution_identity",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
    )
    op.add_column(
        "execution_attempts",
        sa.Column("reconciled_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_table(
        "execution_submissions",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("attempt_id", sa.Text(), nullable=False),
        sa.Column("work_item_id", sa.BigInteger(), nullable=False),
        sa.Column("kind", sa.String(length=128), nullable=False),
        sa.Column("record_id", sa.Text(), nullable=False),
        sa.Column("submission_kind", sa.String(length=64), nullable=False),
        sa.Column(
            "state", sa.String(length=32), server_default="INTENDED", nullable=False
        ),
        sa.Column("job_name", sa.Text(), nullable=True),
        sa.Column("slurm_job_id", sa.Text(), nullable=True),
        sa.Column("work_dir", sa.Text(), nullable=True),
        sa.Column(
            "execution_identity",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
        sa.Column(
            "command_summary",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column(
            "result", postgresql.JSONB(astext_type=sa.Text()), nullable=True
        ),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("submitted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("reconciled_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["attempt_id"], ["execution_attempts.id"]),
        sa.ForeignKeyConstraint(["work_item_id"], ["work_items.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_execution_submissions_attempt",
        "execution_submissions",
        ["attempt_id"],
    )
    op.create_index(
        "ix_execution_submissions_state",
        "execution_submissions",
        ["state"],
    )
    op.create_index(
        "ix_execution_submissions_slurm",
        "execution_submissions",
        ["slurm_job_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_execution_submissions_slurm", table_name="execution_submissions"
    )
    op.drop_index(
        "ix_execution_submissions_state", table_name="execution_submissions"
    )
    op.drop_index(
        "ix_execution_submissions_attempt", table_name="execution_submissions"
    )
    op.drop_table("execution_submissions")
    op.drop_column("execution_attempts", "reconciled_at")
    op.drop_column("execution_attempts", "execution_identity")
    op.drop_column("execution_attempts", "slurm_job_id")
    op.drop_column("execution_attempts", "submission_id")
    op.drop_column("execution_attempts", "recovery_reason")
    op.drop_column("execution_attempts", "recovery_state")
