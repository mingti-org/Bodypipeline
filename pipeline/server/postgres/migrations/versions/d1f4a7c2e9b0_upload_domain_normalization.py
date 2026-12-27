"""upload domain normalization

Revision ID: d1f4a7c2e9b0
Revises: b3c8e1f4a6d2
Create Date: 2026-12-22 12:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "d1f4a7c2e9b0"
down_revision = "b3c8e1f4a6d2"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "upload_records",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("created_at", sa.Double(), server_default=sa.text("0"), nullable=False),
        sa.Column("session_id", sa.Text(), nullable=True),
        sa.Column("robot_id", sa.Text(), nullable=True),
        sa.Column("project_id", sa.Text(), nullable=True),
        sa.Column("runtime_id", sa.Text(), nullable=True),
        sa.Column("provider", sa.Text(), nullable=True),
        sa.Column("profile_hash", sa.Text(), nullable=True),
        sa.Column("data_layout", sa.Text(), nullable=True),
        sa.Column("collection_id", sa.Text(), nullable=True),
        sa.Column("dataset_name", sa.Text(), nullable=True),
        sa.Column("collection_date", sa.Text(), nullable=True),
        sa.Column("batch_id", sa.Text(), nullable=True),
        sa.Column(
            "collection_layout",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("target", sa.Text(), nullable=True),
        sa.Column("prefix", sa.Text(), nullable=True),
        sa.Column("raw_path", sa.Text(), nullable=True),
        sa.Column("manifest_hash", sa.Text(), nullable=True),
        sa.Column("manifest_path", sa.Text(), nullable=True),
        sa.Column("source_kind", sa.Text(), nullable=True),
        sa.Column(
            "imported",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("import_path", sa.Text(), nullable=True),
        sa.Column("total_bytes", sa.BigInteger(), nullable=True),
        sa.Column("file_count", sa.Integer(), nullable=True),
        sa.Column("instruction", sa.Text(), nullable=True),
        sa.Column("capture_mode", sa.Text(), nullable=True),
        sa.Column("committed_at", sa.Double(), nullable=True),
        sa.Column(
            "extra_payload",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "payload_fields",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "payload_types",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("version", sa.BigInteger(), server_default=sa.text("1"), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_upload_records_robot_state",
        "upload_records",
        ["robot_type", "state"],
    )
    op.create_index(
        "ix_upload_records_robot_order",
        "upload_records",
        [
            "robot_type",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index(
        "ix_upload_records_state_order",
        "upload_records",
        [
            "state",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index(
        "ix_upload_records_collection_order",
        "upload_records",
        [
            "collection_id",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index(
        "ix_upload_records_manifest_hash",
        "upload_records",
        ["manifest_hash"],
    )

    op.create_table(
        "upload_collections",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("dataset_name", sa.Text(), nullable=True),
        sa.Column("collection_date", sa.Text(), nullable=True),
        sa.Column("batch_id", sa.Text(), nullable=True),
        sa.Column("project_id", sa.Text(), nullable=True),
        sa.Column("capture_mode", sa.Text(), nullable=True),
        sa.Column("target", sa.Text(), nullable=True),
        sa.Column("prefix", sa.Text(), nullable=True),
        sa.Column("created_at", sa.Double(), server_default=sa.text("0"), nullable=False),
        sa.Column("latest_upload_id", sa.Text(collation="C"), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_upload_collections_robot_order",
        "upload_collections",
        [
            "robot_type",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )

    op.create_table(
        "upload_collection_members",
        sa.Column("collection_id", sa.Text(collation="C"), nullable=False),
        sa.Column("upload_id", sa.Text(collation="C"), nullable=False),
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("created_at", sa.Double(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "added_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["collection_id"], ["upload_collections.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["upload_id"], ["upload_records.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("collection_id", "upload_id"),
        sa.UniqueConstraint("upload_id"),
    )

    op.create_table(
        "upload_files",
        sa.Column("upload_id", sa.Text(collation="C"), nullable=False),
        sa.Column("file_index", sa.Integer(), nullable=False),
        sa.Column("path", sa.Text(), nullable=False),
        sa.Column("size_bytes", sa.BigInteger(), nullable=False),
        sa.Column("sha256", sa.String(length=64), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["upload_id"], ["upload_records.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("upload_id", "file_index"),
        sa.UniqueConstraint("upload_id", "path", name="uq_upload_files_upload_path"),
    )

    op.create_table(
        "upload_file_progress",
        sa.Column("upload_id", sa.Text(collation="C"), nullable=False),
        sa.Column("file_index", sa.Integer(), nullable=False),
        sa.Column("received_bytes", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("chunk_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("last_chunk_sha256", sa.String(length=64), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["upload_id", "file_index"],
            ["upload_files.upload_id", "upload_files.file_index"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("upload_id", "file_index"),
        sa.CheckConstraint("received_bytes >= 0", name="ck_upload_progress_offset"),
        sa.CheckConstraint("chunk_count >= 0", name="ck_upload_progress_chunks"),
    )


def downgrade() -> None:
    op.drop_table("upload_file_progress")
    op.drop_table("upload_files")
    op.drop_table("upload_collection_members")
    op.drop_index(
        "ix_upload_collections_robot_order", table_name="upload_collections"
    )
    op.drop_table("upload_collections")
    op.drop_index("ix_upload_records_manifest_hash", table_name="upload_records")
    op.drop_index(
        "ix_upload_records_collection_order", table_name="upload_records"
    )
    op.drop_index("ix_upload_records_state_order", table_name="upload_records")
    op.drop_index("ix_upload_records_robot_order", table_name="upload_records")
    op.drop_index("ix_upload_records_robot_state", table_name="upload_records")
    op.drop_table("upload_records")
