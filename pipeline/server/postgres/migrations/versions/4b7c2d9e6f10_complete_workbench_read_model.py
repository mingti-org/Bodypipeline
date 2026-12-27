"""complete workbench read model

Revision ID: 4b7c2d9e6f10
Revises: 9d2f4e8a1c7b
Create Date: 2026-12-21 16:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "4b7c2d9e6f10"
down_revision = "9d2f4e8a1c7b"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "jobs",
        sa.Column("dataset_metadata", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    )
    op.add_column(
        "jobs",
        sa.Column("summary_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    )
    op.create_index(
        "ix_jobs_candidate_order",
        "jobs",
        ["robot_type", sa.literal_column("created_at DESC"), sa.literal_column("id DESC")],
        unique=False,
        postgresql_where=sa.text("is_ready AND dataset_available"),
    )

    for column in (
        sa.Column("collection_id", sa.Text(), nullable=True),
        sa.Column("dataset_name", sa.Text(), nullable=True),
        sa.Column("collection_date", sa.Text(), nullable=True),
        sa.Column("batch_id", sa.Text(), nullable=True),
        sa.Column("project_id", sa.Text(), nullable=True),
        sa.Column("capture_mode", sa.Text(), nullable=True),
        sa.Column("target", sa.Text(), nullable=True),
        sa.Column("prefix", sa.Text(), nullable=True),
        sa.Column("total_bytes", sa.BigInteger(), nullable=True),
        sa.Column("raw_path", sa.Text(), nullable=True),
        sa.Column("display_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("slim_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("listing_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    ):
        op.add_column("uploads", column)

    op.create_table(
        "collections",
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("created_at", sa.Double(), nullable=False),
        sa.Column("latest_upload_id", sa.Text(collation="C"), nullable=False),
        sa.Column("search_text", sa.Text(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("variants", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("robot_type", "id"),
    )
    op.create_index(
        "ix_collections_robot_order",
        "collections",
        ["robot_type", sa.literal_column("created_at DESC"), sa.literal_column("id DESC")],
    )
    op.create_table(
        "datasets",
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("created_at", sa.Double(), nullable=False),
        sa.Column("search_text", sa.Text(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("robot_type", "kind", "id"),
    )
    op.create_index(
        "ix_datasets_robot_order",
        "datasets",
        [
            "robot_type",
            "kind",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_table(
        "dataset_deletions",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("created_at", sa.Double(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_dataset_deletions_robot_order",
        "dataset_deletions",
        [
            "robot_type",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_table(
        "annotations",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("job_id", sa.Text(), nullable=True),
        sa.Column("state", sa.Text(), nullable=True),
        sa.Column("created_at", sa.Double(), nullable=False),
        sa.Column("search_text", sa.Text(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_annotations_robot_order",
        "annotations",
        [
            "robot_type",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index("ix_annotations_job", "annotations", ["job_id"])


def downgrade() -> None:
    op.drop_index("ix_annotations_job", table_name="annotations")
    op.drop_index("ix_annotations_robot_order", table_name="annotations")
    op.drop_table("annotations")
    op.drop_index(
        "ix_dataset_deletions_robot_order", table_name="dataset_deletions"
    )
    op.drop_table("dataset_deletions")
    op.drop_index("ix_datasets_robot_order", table_name="datasets")
    op.drop_table("datasets")
    op.drop_index("ix_collections_robot_order", table_name="collections")
    op.drop_table("collections")
    for name in (
        "listing_payload",
        "slim_payload",
        "display_payload",
        "raw_path",
        "total_bytes",
        "prefix",
        "target",
        "capture_mode",
        "project_id",
        "batch_id",
        "collection_date",
        "dataset_name",
        "collection_id",
    ):
        op.drop_column("uploads", name)
    op.drop_index("ix_jobs_candidate_order", table_name="jobs")
    op.drop_column("jobs", "summary_payload")
    op.drop_column("jobs", "dataset_metadata")
