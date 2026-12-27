"""task execution domain normalization

Revision ID: e2a6b9c4d7f1
Revises: d1f4a7c2e9b0
Create Date: 2026-12-22 14:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "e2a6b9c4d7f1"
down_revision = "d1f4a7c2e9b0"
branch_labels = None
depends_on = None

JSONB = postgresql.JSONB(astext_type=sa.Text())


def _json_default(value: str):
    return sa.text(f"'{value}'::jsonb")


def _now():
    return sa.text("now()")


def upgrade() -> None:
    op.create_table(
        "task_records",
        sa.Column("kind", sa.String(length=128), nullable=False),
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("robot_type", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("operation", sa.Text(), nullable=True),
        sa.Column("stage", sa.Text(), nullable=True),
        sa.Column("created_at", sa.Double(), server_default=sa.text("0"), nullable=False),
        sa.Column("payload_updated_at", sa.Double(), nullable=True),
        sa.Column("started_at", sa.Double(), nullable=True),
        sa.Column("finished_at", sa.Double(), nullable=True),
        sa.Column("dataset_name", sa.Text(), nullable=True),
        sa.Column("dataset_path", sa.Text(), nullable=True),
        sa.Column("dataset_ready", sa.Boolean(), nullable=True),
        sa.Column("dataset_available", sa.Boolean(), nullable=True),
        sa.Column("immutable_delivery", sa.Boolean(), nullable=True),
        sa.Column("upload_id", sa.Text(), nullable=True),
        sa.Column("source_job_id", sa.Text(), nullable=True),
        sa.Column("job_id", sa.Text(), nullable=True),
        sa.Column("collection_id", sa.Text(), nullable=True),
        sa.Column("runtime_id", sa.Text(), nullable=True),
        sa.Column("provider", sa.Text(), nullable=True),
        sa.Column("profile_hash", sa.Text(), nullable=True),
        sa.Column("target_format", sa.Text(), nullable=True),
        sa.Column("processing_mode", sa.Text(), nullable=True),
        sa.Column("capture_mode", sa.Text(), nullable=True),
        sa.Column("instruction", sa.Text(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("dataset_key", sa.Text(), nullable=True),
        sa.Column("dedup_key", sa.Text(), nullable=True),
        sa.Column("work_path", sa.Text(), nullable=True),
        sa.Column("output_path", sa.Text(), nullable=True),
        sa.Column("delivery_id", sa.Text(), nullable=True),
        sa.Column("annotation_id", sa.Text(), nullable=True),
        sa.Column("preview_id", sa.Text(), nullable=True),
        sa.Column("source_annotation_id", sa.Text(), nullable=True),
        sa.Column("source_kind", sa.Text(), nullable=True),
        sa.Column("source_format", sa.Text(), nullable=True),
        sa.Column("source_path", sa.Text(), nullable=True),
        sa.Column("owner_user_id", sa.Text(), nullable=True),
        sa.Column("owner_uid", sa.Text(), nullable=True),
        sa.Column("submitted_as", sa.Text(), nullable=True),
        sa.Column("slurm_user", sa.Text(), nullable=True),
        sa.Column("slurm_execution_id", sa.Text(), nullable=True),
        sa.Column("submission_auth", sa.Text(), nullable=True),
        sa.Column("cancel_requested", sa.Boolean(), nullable=True),
        sa.Column("run_doctor", sa.Boolean(), nullable=True),
        sa.Column("trim_idle_frames", sa.Boolean(), nullable=True),
        sa.Column("trim_static_intervals", sa.Boolean(), nullable=True),
        sa.Column("source_count", sa.Integer(), nullable=True),
        sa.Column("episode_count", sa.Integer(), nullable=True),
        sa.Column("frame_count", sa.Integer(), nullable=True),
        sa.Column("file_count", sa.Integer(), nullable=True),
        sa.Column(
            "extra_payload", JSONB, server_default=_json_default("{}"), nullable=False
        ),
        sa.Column(
            "payload_fields", JSONB, server_default=_json_default("[]"), nullable=False
        ),
        sa.Column(
            "payload_types", JSONB, server_default=_json_default("{}"), nullable=False
        ),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "version", sa.BigInteger(), server_default=sa.text("1"), nullable=False
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("kind", "id"),
    )
    op.create_index(
        "ix_task_records_kind_order",
        "task_records",
        [
            "kind",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index(
        "ix_task_records_state_order",
        "task_records",
        [
            "kind",
            "state",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index(
        "ix_task_records_robot", "task_records", ["kind", "robot_type"]
    )
    op.create_index(
        "ix_task_records_dataset", "task_records", ["kind", "dataset_name"]
    )
    op.create_index(
        "ix_task_records_dataset_path", "task_records", ["dataset_path"]
    )
    op.create_index("ix_task_records_upload", "task_records", ["upload_id"])
    op.create_index(
        "ix_task_records_source_job", "task_records", ["source_job_id"]
    )
    op.create_index(
        "ix_task_records_job", "task_records", ["kind", "job_id"]
    )
    op.create_index(
        "ix_task_records_extra_gin",
        "task_records",
        ["extra_payload"],
        postgresql_using="gin",
        postgresql_ops={"extra_payload": "jsonb_path_ops"},
    )

    op.create_table(
        "task_inputs",
        sa.Column("task_kind", sa.String(length=128), nullable=False),
        sa.Column("task_id", sa.Text(collation="C"), nullable=False),
        sa.Column("input_kind", sa.String(length=128), nullable=False),
        sa.Column("input_id", sa.Text(collation="C"), nullable=False),
        sa.Column("role", sa.String(length=64), nullable=False),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column(
            "added_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["task_kind", "task_id"],
            ["task_records.kind", "task_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "task_kind", "task_id", "input_kind", "input_id", "role"
        ),
    )
    op.create_index(
        "ix_task_inputs_target", "task_inputs", ["input_kind", "input_id"]
    )

    op.create_table(
        "task_lineage",
        sa.Column("task_kind", sa.String(length=128), nullable=False),
        sa.Column("task_id", sa.Text(collation="C"), nullable=False),
        sa.Column("parent_kind", sa.String(length=128), nullable=False),
        sa.Column("parent_id", sa.Text(collation="C"), nullable=False),
        sa.Column("relation", sa.String(length=64), nullable=False),
        sa.Column("parent_version", sa.BigInteger(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["task_kind", "task_id"],
            ["task_records.kind", "task_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "task_kind", "task_id", "parent_kind", "parent_id", "relation"
        ),
    )
    op.create_index(
        "ix_task_lineage_parent", "task_lineage", ["parent_kind", "parent_id"]
    )

    op.create_table(
        "task_events",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("task_kind", sa.String(length=128), nullable=False),
        sa.Column("task_id", sa.Text(collation="C"), nullable=False),
        sa.Column("version", sa.BigInteger(), nullable=False),
        sa.Column("attempt_id", sa.Text(), server_default="", nullable=False),
        sa.Column("event", sa.String(length=64), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("stage", sa.Text(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["task_kind", "task_id"],
            ["task_records.kind", "task_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "task_kind", "task_id", "version", name="uq_task_events_task_version"
        ),
    )
    op.create_index(
        "ix_task_events_task_order",
        "task_events",
        ["task_kind", "task_id", "id"],
    )
    op.create_index(
        "ix_task_events_state", "task_events", ["state", "created_at"]
    )

    op.create_table(
        "assets",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("path", sa.Text(), nullable=False),
        sa.Column(
            "kind",
            sa.Text(),
            server_default="filesystem_path",
            nullable=False,
        ),
        sa.Column("size_bytes", sa.BigInteger(), nullable=True),
        sa.Column("sha256", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("path"),
    )
    op.create_index("ix_assets_kind", "assets", ["kind"])

    op.create_table(
        "task_outputs",
        sa.Column("task_kind", sa.String(length=128), nullable=False),
        sa.Column("task_id", sa.Text(collation="C"), nullable=False),
        sa.Column("role", sa.String(length=64), nullable=False),
        sa.Column("asset_id", sa.Text(collation="C"), nullable=False),
        sa.Column("attempt_id", sa.Text(), server_default="", nullable=False),
        sa.Column("status", sa.Text(), server_default="PENDING", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["asset_id"], ["assets.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["task_kind", "task_id"],
            ["task_records.kind", "task_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("task_kind", "task_id", "role", "asset_id"),
    )
    op.create_index("ix_task_outputs_asset", "task_outputs", ["asset_id"])
    op.create_index("ix_task_outputs_status", "task_outputs", ["status"])

    op.create_table(
        "task_partial_results",
        sa.Column("task_kind", sa.String(length=128), nullable=False),
        sa.Column("task_id", sa.Text(collation="C"), nullable=False),
        sa.Column("attempt_id", sa.Text(), server_default="", nullable=False),
        sa.Column("item_key", sa.Text(collation="C"), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column(
            "payload", JSONB, server_default=_json_default("{}"), nullable=False
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=_now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["task_kind", "task_id"],
            ["task_records.kind", "task_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("task_kind", "task_id", "attempt_id", "item_key"),
    )
    op.create_index(
        "ix_task_partials_status",
        "task_partial_results",
        ["task_kind", "task_id", "status"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_task_partials_status", table_name="task_partial_results"
    )
    op.drop_table("task_partial_results")
    op.drop_index("ix_task_outputs_status", table_name="task_outputs")
    op.drop_index("ix_task_outputs_asset", table_name="task_outputs")
    op.drop_table("task_outputs")
    op.drop_index("ix_assets_kind", table_name="assets")
    op.drop_table("assets")
    op.drop_index("ix_task_events_state", table_name="task_events")
    op.drop_index("ix_task_events_task_order", table_name="task_events")
    op.drop_table("task_events")
    op.drop_index("ix_task_lineage_parent", table_name="task_lineage")
    op.drop_table("task_lineage")
    op.drop_index("ix_task_inputs_target", table_name="task_inputs")
    op.drop_table("task_inputs")
    op.drop_index("ix_task_records_extra_gin", table_name="task_records")
    op.drop_index("ix_task_records_job", table_name="task_records")
    op.drop_index("ix_task_records_source_job", table_name="task_records")
    op.drop_index("ix_task_records_upload", table_name="task_records")
    op.drop_index("ix_task_records_dataset_path", table_name="task_records")
    op.drop_index("ix_task_records_dataset", table_name="task_records")
    op.drop_index("ix_task_records_robot", table_name="task_records")
    op.drop_index("ix_task_records_state_order", table_name="task_records")
    op.drop_index("ix_task_records_kind_order", table_name="task_records")
    op.drop_table("task_records")
