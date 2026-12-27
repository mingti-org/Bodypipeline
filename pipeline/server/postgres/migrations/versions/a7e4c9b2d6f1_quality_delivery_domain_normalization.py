"""quality and delivery domain normalization

Revision ID: a7e4c9b2d6f1
Revises: e2a6b9c4d7f1
Create Date: 2026-12-22 18:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "a7e4c9b2d6f1"
down_revision = "e2a6b9c4d7f1"
branch_labels = None
depends_on = None

JSONB = postgresql.JSONB(astext_type=sa.Text())


def _json_default(value: str):
    return sa.text(f"'{value}'::jsonb")


def _now():
    return sa.text("now()")


def _common_extension_columns():
    return [
        sa.Column(
            "extra_payload", JSONB, server_default=_json_default("{}"), nullable=False
        ),
        sa.Column(
            "payload_fields", JSONB, server_default=_json_default("[]"), nullable=False
        ),
        sa.Column(
            "payload_types", JSONB, server_default=_json_default("{}"), nullable=False
        ),
    ]


def _common_metadata_columns():
    return [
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
    ]


def upgrade() -> None:
    op.create_table(
        "episode_score_records",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("signature", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("finished_at", sa.Double(), nullable=True),
        sa.Column("owner_user_id", sa.Text(), nullable=True),
        sa.Column("owner_uid", sa.Text(), nullable=True),
        sa.Column("submitted_as", sa.Text(), nullable=True),
        sa.Column("slurm_user", sa.Text(), nullable=True),
        sa.Column("slurm_execution_id", sa.Text(), nullable=True),
        sa.Column("submission_auth", sa.Text(), nullable=True),
        sa.Column("report_adapter", sa.Text(), nullable=True),
        sa.Column("report_algorithm", sa.Text(), nullable=True),
        sa.Column("report_doctor_commit", sa.Text(), nullable=True),
        sa.Column("report_drop_threshold", sa.Double(), nullable=True),
        sa.Column("report_mean_score", sa.Double(), nullable=True),
        sa.Column("report_total_frames", sa.BigInteger(), nullable=True),
        sa.Column("report_total_episodes", sa.BigInteger(), nullable=True),
        sa.Column("report_scored_episodes", sa.BigInteger(), nullable=True),
        sa.Column(
            "report_extra", JSONB, server_default=_json_default("{}"), nullable=False
        ),
        sa.Column(
            "report_fields", JSONB, server_default=_json_default("[]"), nullable=False
        ),
        sa.Column(
            "report_types", JSONB, server_default=_json_default("{}"), nullable=False
        ),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_episode_score_records_order",
        "episode_score_records",
        [
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index(
        "ix_episode_score_records_state",
        "episode_score_records",
        ["state", sa.literal_column("created_at DESC")],
    )
    op.create_index(
        "ix_episode_score_records_signature",
        "episode_score_records",
        ["signature"],
    )

    op.create_table(
        "episode_score_results",
        sa.Column("score_id", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("episode_index", sa.BigInteger(), nullable=True),
        sa.Column("frames", sa.BigInteger(), nullable=True),
        sa.Column("status", sa.Text(), nullable=True),
        sa.Column("overall_score", sa.Double(), nullable=True),
        sa.Column("coverage", sa.Double(), nullable=True),
        sa.Column("smoothness", sa.Double(), nullable=True),
        sa.Column("consistency", sa.Double(), nullable=True),
        sa.Column("length_score", sa.Double(), nullable=True),
        sa.Column("is_outlier", sa.Boolean(), nullable=True),
        sa.Column("reasons", JSONB, nullable=True),
        sa.Column(
            "object_payload",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.Column("raw_payload", JSONB, nullable=True),
        *_common_extension_columns(),
        sa.ForeignKeyConstraint(
            ["score_id"],
            ["episode_score_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("score_id", "position"),
    )
    op.create_index(
        "ix_episode_score_results_episode",
        "episode_score_results",
        ["score_id", "episode_index"],
    )

    op.create_table(
        "episode_rating_records",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("dataset_id", sa.Text(), nullable=True),
        sa.Column(
            "generation", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("payload_updated_at", sa.Double(), nullable=True),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_episode_rating_records_dataset",
        "episode_rating_records",
        ["dataset_id"],
    )
    op.create_index(
        "ix_episode_rating_records_order",
        "episode_rating_records",
        [
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )

    op.create_table(
        "episode_rating_entries",
        sa.Column("rating_id", sa.Text(collation="C"), nullable=False),
        sa.Column("episode_key", sa.Text(collation="C"), nullable=False),
        sa.Column("episode", sa.BigInteger(), nullable=True),
        sa.Column("code", sa.Text(), nullable=True),
        sa.Column("score", sa.BigInteger(), nullable=True),
        sa.Column("revision", sa.BigInteger(), nullable=True),
        sa.Column("generation", sa.BigInteger(), nullable=True),
        sa.Column("updated_at", sa.Double(), nullable=True),
        sa.Column("updated_by", sa.Text(), nullable=True),
        sa.Column(
            "object_payload",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.Column("raw_payload", JSONB, nullable=True),
        *_common_extension_columns(),
        sa.ForeignKeyConstraint(
            ["rating_id"],
            ["episode_rating_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("rating_id", "episode_key"),
    )
    op.create_index(
        "ix_episode_rating_entries_episode",
        "episode_rating_entries",
        ["episode"],
    )

    op.create_table(
        "episode_rating_history",
        sa.Column("rating_id", sa.Text(collation="C"), nullable=False),
        sa.Column("episode_key", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("code", sa.Text(), nullable=True),
        sa.Column("score", sa.BigInteger(), nullable=True),
        sa.Column("updated_at", sa.Double(), nullable=True),
        sa.Column("updated_by", sa.Text(), nullable=True),
        sa.Column("generation", sa.BigInteger(), nullable=True),
        sa.Column(
            "object_payload",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.Column("raw_payload", JSONB, nullable=True),
        *_common_extension_columns(),
        sa.ForeignKeyConstraint(
            ["rating_id"],
            ["episode_rating_records.id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["rating_id", "episode_key"],
            [
                "episode_rating_entries.rating_id",
                "episode_rating_entries.episode_key",
            ],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("rating_id", "episode_key", "position"),
    )

    op.create_table(
        "episode_rating_retired",
        sa.Column("rating_id", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("episode", sa.BigInteger(), nullable=True),
        sa.Column("code", sa.Text(), nullable=True),
        sa.Column("score", sa.BigInteger(), nullable=True),
        sa.Column("revision", sa.BigInteger(), nullable=True),
        sa.Column("generation", sa.BigInteger(), nullable=True),
        sa.Column("updated_at", sa.Double(), nullable=True),
        sa.Column("updated_by", sa.Text(), nullable=True),
        sa.Column("retired_generation", sa.BigInteger(), nullable=True),
        sa.Column("history", JSONB, nullable=True),
        sa.Column(
            "object_payload",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.Column("raw_payload", JSONB, nullable=True),
        *_common_extension_columns(),
        sa.ForeignKeyConstraint(
            ["rating_id"],
            ["episode_rating_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("rating_id", "position"),
    )

    op.create_table(
        "annotation_records",
        sa.Column("kind", sa.String(length=128), nullable=False),
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("dataset_id", sa.Text(), nullable=True),
        sa.Column("episode", sa.BigInteger(), nullable=True),
        sa.Column("episode_id", sa.Text(), nullable=True),
        sa.Column("revision", sa.BigInteger(), nullable=True),
        sa.Column("source_signature", sa.Text(), nullable=True),
        sa.Column("complete", sa.Boolean(), nullable=True),
        sa.Column("operation", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("payload_updated_at", sa.Double(), nullable=True),
        sa.Column("base_revision", sa.BigInteger(), nullable=True),
        sa.Column("template_signature", sa.Text(), nullable=True),
        sa.Column("run_created_at", sa.Double(), nullable=True),
        sa.Column("document", JSONB, nullable=True),
        sa.Column("provenance", JSONB, nullable=True),
        sa.Column("run", JSONB, nullable=True),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("kind", "id"),
    )
    op.create_index(
        "ix_annotation_records_dataset_episode",
        "annotation_records",
        ["kind", "dataset_id", "episode"],
    )
    op.create_index(
        "ix_annotation_records_episode",
        "annotation_records",
        ["kind", "episode_id"],
    )
    op.create_index(
        "ix_annotation_records_run",
        "annotation_records",
        ["kind", sa.literal_column("run_created_at DESC")],
    )
    op.create_index(
        "ix_annotation_records_order",
        "annotation_records",
        [
            "kind",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )

    op.create_table(
        "instruction_records",
        sa.Column("kind", sa.String(length=128), nullable=False),
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("draft_id", sa.Text(), nullable=True),
        sa.Column("dataset_path", sa.Text(), nullable=True),
        sa.Column("source_signature", sa.Text(), nullable=True),
        sa.Column("revision", sa.BigInteger(), nullable=True),
        sa.Column("template_id", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("payload_updated_at", sa.Double(), nullable=True),
        sa.Column("last_applied_at", sa.Double(), nullable=True),
        sa.Column("template", JSONB, nullable=True),
        sa.Column("template_snapshot", JSONB, nullable=True),
        sa.Column("atoms", JSONB, nullable=True),
        sa.Column("task_documents", JSONB, nullable=True),
        sa.Column("last_apply_report", JSONB, nullable=True),
        sa.Column("last_recycle_rebase", JSONB, nullable=True),
        sa.Column("last_manual_trim_rebase", JSONB, nullable=True),
        sa.Column("data", JSONB, nullable=True),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("kind", "id"),
    )
    op.create_index(
        "ix_instruction_records_source",
        "instruction_records",
        ["kind", "source_signature"],
    )
    op.create_index(
        "ix_instruction_records_draft",
        "instruction_records",
        ["draft_id"],
    )
    op.create_index(
        "ix_instruction_records_order",
        "instruction_records",
        [
            "kind",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )

    op.create_table(
        "instruction_record_episodes",
        sa.Column("record_kind", sa.String(length=128), nullable=False),
        sa.Column("record_id", sa.Text(collation="C"), nullable=False),
        sa.Column("episode_key", sa.Text(collation="C"), nullable=False),
        sa.Column("selections", JSONB, nullable=True),
        sa.ForeignKeyConstraint(
            ["record_kind", "record_id"],
            ["instruction_records.kind", "instruction_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("record_kind", "record_id", "episode_key"),
    )

    op.create_table(
        "subtask_records",
        sa.Column("kind", sa.String(length=128), nullable=False),
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("draft_id", sa.Text(), nullable=True),
        sa.Column("dataset_path", sa.Text(), nullable=True),
        sa.Column("source_signature", sa.Text(), nullable=True),
        sa.Column("revision", sa.BigInteger(), nullable=True),
        sa.Column("template_id", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("payload_updated_at", sa.Double(), nullable=True),
        sa.Column("template_snapshot", JSONB, nullable=True),
        sa.Column("atoms", JSONB, nullable=True),
        sa.Column("task_documents", JSONB, nullable=True),
        sa.Column("data", JSONB, nullable=True),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("kind", "id"),
    )
    op.create_index(
        "ix_subtask_records_source",
        "subtask_records",
        ["kind", "source_signature"],
    )
    op.create_index(
        "ix_subtask_records_draft",
        "subtask_records",
        ["draft_id"],
    )
    op.create_index(
        "ix_subtask_records_order",
        "subtask_records",
        [
            "kind",
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )

    op.create_table(
        "subtask_record_episodes",
        sa.Column("record_kind", sa.String(length=128), nullable=False),
        sa.Column("record_id", sa.Text(collation="C"), nullable=False),
        sa.Column("episode_key", sa.Text(collation="C"), nullable=False),
        sa.Column("segments", JSONB, nullable=True),
        sa.ForeignKeyConstraint(
            ["record_kind", "record_id"],
            ["subtask_records.kind", "subtask_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("record_kind", "record_id", "episode_key"),
    )

    op.create_table(
        "preview_registrations",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("job_id", sa.Text(), nullable=True),
        sa.Column("repo_id", sa.Text(), nullable=True),
        sa.Column("dataset_path", sa.Text(), nullable=True),
        sa.Column("page_path", sa.Text(), nullable=True),
        sa.Column("asset_generation", sa.Text(), nullable=True),
        sa.Column("expires_at", sa.Double(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_preview_registrations_expiry",
        "preview_registrations",
        ["expires_at"],
    )
    op.create_index(
        "ix_preview_registrations_order",
        "preview_registrations",
        [
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )
    op.create_index(
        "ix_preview_registrations_job",
        "preview_registrations",
        ["job_id"],
    )

    op.create_table(
        "delivery_sources",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("root", sa.Text(), nullable=True),
        sa.Column("robot_type", sa.Text(), nullable=True),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("checked_at", sa.Double(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_delivery_sources_robot_state",
        "delivery_sources",
        ["robot_type", "state"],
    )

    op.create_table(
        "delivery_records",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("delivery_id", sa.Text(), nullable=True),
        sa.Column("dataset_id", sa.Text(), nullable=True),
        sa.Column("job_id", sa.Text(), nullable=True),
        sa.Column("batch_path", sa.Text(), nullable=True),
        sa.Column("robot_type", sa.Text(), nullable=True),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("schema_key", sa.Text(), nullable=True),
        sa.Column("feature_digest", sa.Text(), nullable=True),
        sa.Column("manifest_sha256", sa.Text(), nullable=True),
        sa.Column("supersedes_delivery_id", sa.Text(), nullable=True),
        sa.Column("claimed", sa.Boolean(), nullable=True),
        sa.Column("attempts", sa.BigInteger(), nullable=True),
        sa.Column(
            "created_at", sa.Double(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("payload_updated_at", sa.Double(), nullable=True),
        sa.Column("next_retry_at", sa.Double(), nullable=True),
        sa.Column("instruction_source_warmed_at", sa.Double(), nullable=True),
        sa.Column(
            "instruction_source_warm_next_retry_at", sa.Double(), nullable=True
        ),
        sa.Column("instruction_source_warm_error", sa.Text(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("conflict", sa.Text(), nullable=True),
        *_common_extension_columns(),
        *_common_metadata_columns(),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_delivery_records_state",
        "delivery_records",
        ["state", sa.literal_column("created_at DESC")],
    )
    op.create_index("ix_delivery_records_claimed", "delivery_records", ["claimed"])
    op.create_index("ix_delivery_records_robot", "delivery_records", ["robot_type"])
    op.create_index(
        "ix_delivery_records_delivery_id", "delivery_records", ["delivery_id"]
    )
    op.create_index("ix_delivery_records_job", "delivery_records", ["job_id"])
    op.create_index(
        "ix_delivery_records_order",
        "delivery_records",
        [
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )

    op.create_table(
        "delivery_validations",
        sa.Column("delivery_id", sa.Text(collation="C"), nullable=False),
        sa.Column("frames", sa.BigInteger(), nullable=True),
        sa.Column("episodes", sa.BigInteger(), nullable=True),
        sa.Column("video_files", sa.BigInteger(), nullable=True),
        *_common_extension_columns(),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            ["delivery_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("delivery_id"),
    )

    op.create_table(
        "delivery_episode_ids",
        sa.Column("delivery_id", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("episode_id", sa.Text(), nullable=True),
        sa.Column(
            "is_string",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.Column("raw_value", JSONB, nullable=True),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            ["delivery_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("delivery_id", "position"),
    )
    op.create_index(
        "ix_delivery_episode_ids_value",
        "delivery_episode_ids",
        ["episode_id"],
    )

    op.create_table(
        "delivery_inventory",
        sa.Column("delivery_id", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("path", sa.Text(), nullable=True),
        sa.Column("entry", JSONB, nullable=False),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            ["delivery_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("delivery_id", "position"),
    )
    op.create_index(
        "ix_delivery_inventory_path",
        "delivery_inventory",
        ["path"],
    )


def downgrade() -> None:
    op.drop_index("ix_delivery_inventory_path", table_name="delivery_inventory")
    op.drop_table("delivery_inventory")
    op.drop_index(
        "ix_delivery_episode_ids_value", table_name="delivery_episode_ids"
    )
    op.drop_table("delivery_episode_ids")
    op.drop_table("delivery_validations")
    op.drop_index("ix_delivery_records_order", table_name="delivery_records")
    op.drop_index("ix_delivery_records_job", table_name="delivery_records")
    op.drop_index("ix_delivery_records_delivery_id", table_name="delivery_records")
    op.drop_index("ix_delivery_records_robot", table_name="delivery_records")
    op.drop_index("ix_delivery_records_claimed", table_name="delivery_records")
    op.drop_index("ix_delivery_records_state", table_name="delivery_records")
    op.drop_table("delivery_records")
    op.drop_index(
        "ix_delivery_sources_robot_state", table_name="delivery_sources"
    )
    op.drop_table("delivery_sources")
    op.drop_index(
        "ix_preview_registrations_job", table_name="preview_registrations"
    )
    op.drop_index(
        "ix_preview_registrations_order", table_name="preview_registrations"
    )
    op.drop_index(
        "ix_preview_registrations_expiry", table_name="preview_registrations"
    )
    op.drop_table("preview_registrations")
    op.drop_table("subtask_record_episodes")
    op.drop_index("ix_subtask_records_order", table_name="subtask_records")
    op.drop_index("ix_subtask_records_draft", table_name="subtask_records")
    op.drop_index("ix_subtask_records_source", table_name="subtask_records")
    op.drop_table("subtask_records")
    op.drop_table("instruction_record_episodes")
    op.drop_index(
        "ix_instruction_records_order", table_name="instruction_records"
    )
    op.drop_index(
        "ix_instruction_records_draft", table_name="instruction_records"
    )
    op.drop_index(
        "ix_instruction_records_source", table_name="instruction_records"
    )
    op.drop_table("instruction_records")
    op.drop_index(
        "ix_annotation_records_order", table_name="annotation_records"
    )
    op.drop_index("ix_annotation_records_run", table_name="annotation_records")
    op.drop_index(
        "ix_annotation_records_episode", table_name="annotation_records"
    )
    op.drop_index(
        "ix_annotation_records_dataset_episode",
        table_name="annotation_records",
    )
    op.drop_table("annotation_records")
    op.drop_table("episode_rating_retired")
    op.drop_table("episode_rating_history")
    op.drop_index(
        "ix_episode_rating_entries_episode",
        table_name="episode_rating_entries",
    )
    op.drop_table("episode_rating_entries")
    op.drop_index(
        "ix_episode_rating_records_order", table_name="episode_rating_records"
    )
    op.drop_index(
        "ix_episode_rating_records_dataset", table_name="episode_rating_records"
    )
    op.drop_table("episode_rating_records")
    op.drop_index(
        "ix_episode_score_results_episode",
        table_name="episode_score_results",
    )
    op.drop_table("episode_score_results")
    op.drop_index(
        "ix_episode_score_records_signature", table_name="episode_score_records"
    )
    op.drop_index(
        "ix_episode_score_records_state", table_name="episode_score_records"
    )
    op.drop_index(
        "ix_episode_score_records_order", table_name="episode_score_records"
    )
    op.drop_table("episode_score_records")
