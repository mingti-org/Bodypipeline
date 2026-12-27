"""lifecycle, operation receipt and audit normalization

Revision ID: c4d8e2f1a9b3
Revises: a7e4c9b2d6f1
Create Date: 2026-12-22 20:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "c4d8e2f1a9b3"
down_revision = "a7e4c9b2d6f1"
branch_labels = None
depends_on = None

JSONB = postgresql.JSONB(astext_type=sa.Text())


def _json_default(value: str):
    return sa.text(f"'{value}'::jsonb")


def _common_extension_columns():
    return [
        sa.Column(
            "extra_payload",
            JSONB,
            server_default=_json_default("{}"),
            nullable=False,
        ),
        sa.Column(
            "payload_fields",
            JSONB,
            server_default=_json_default("[]"),
            nullable=False,
        ),
        sa.Column(
            "payload_types",
            JSONB,
            server_default=_json_default("{}"),
            nullable=False,
        ),
    ]


def upgrade() -> None:
    op.create_table(
        "recycle_records",
        sa.Column("id", sa.Text(collation="C"), nullable=False),
        sa.Column("state", sa.Text(), server_default="", nullable=False),
        sa.Column("dataset_path", sa.Text(), nullable=True),
        sa.Column("revision", sa.BigInteger(), nullable=True),
        sa.Column("cleanup_generation", sa.BigInteger(), nullable=True),
        sa.Column(
            "created_at",
            sa.Double(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        *_common_extension_columns(),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "version",
            sa.BigInteger(),
            server_default=sa.text("1"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_recycle_records_dataset_path",
        "recycle_records",
        ["dataset_path"],
    )
    op.create_index(
        "ix_recycle_records_order",
        "recycle_records",
        [
            sa.literal_column("created_at DESC"),
            sa.literal_column("id DESC"),
        ],
    )

    op.create_table(
        "recycle_entries",
        sa.Column("recycle_id", sa.Text(collation="C"), nullable=False),
        sa.Column("episode_key", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("episode", sa.BigInteger(), nullable=True),
        sa.Column("deleted_at", sa.Double(), nullable=True),
        sa.Column("value", JSONB, nullable=True),
        sa.ForeignKeyConstraint(
            ["recycle_id"],
            ["recycle_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("recycle_id", "episode_key"),
    )
    op.create_index(
        "ix_recycle_entries_episode",
        "recycle_entries",
        ["recycle_id", "episode"],
    )

    op.create_table(
        "recycle_cleanup_history",
        sa.Column("recycle_id", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("history_id", sa.Text(), nullable=True),
        sa.Column("from_generation", sa.BigInteger(), nullable=True),
        sa.Column("to_generation", sa.BigInteger(), nullable=True),
        sa.Column("mapping", JSONB, nullable=True),
        sa.Column("from_signature", sa.Text(), nullable=True),
        sa.Column("to_signature", sa.Text(), nullable=True),
        sa.Column("started_at", sa.Double(), nullable=True),
        sa.Column("finished_at", sa.Double(), nullable=True),
        sa.Column("value", JSONB, nullable=True),
        sa.ForeignKeyConstraint(
            ["recycle_id"],
            ["recycle_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("recycle_id", "position"),
    )
    op.create_index(
        "ix_recycle_cleanup_history_generation",
        "recycle_cleanup_history",
        ["recycle_id", "to_generation"],
    )

    op.create_table(
        "recycle_operations",
        sa.Column("recycle_id", sa.Text(collation="C"), nullable=False),
        sa.Column("id", sa.Text(), nullable=True),
        sa.Column("state", sa.Text(), nullable=True),
        sa.Column("progress", sa.Text(), nullable=True),
        sa.Column("started_at", sa.Double(), nullable=True),
        sa.Column("finished_at", sa.Double(), nullable=True),
        sa.Column("pid", sa.BigInteger(), nullable=True),
        sa.Column("remaining_episodes", sa.BigInteger(), nullable=True),
        sa.Column("deleted_frames", sa.BigInteger(), nullable=True),
        sa.Column("from_signature", sa.Text(), nullable=True),
        sa.Column("to_signature", sa.Text(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("mapping", JSONB, nullable=True),
        *_common_extension_columns(),
        sa.ForeignKeyConstraint(
            ["recycle_id"],
            ["recycle_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("recycle_id"),
    )
    op.create_index(
        "ix_recycle_operations_operation_id",
        "recycle_operations",
        ["id"],
    )

    op.create_table(
        "recycle_operation_episodes",
        sa.Column("recycle_id", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("episode", JSONB, nullable=True),
        sa.ForeignKeyConstraint(
            ["recycle_id"],
            ["recycle_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("recycle_id", "position"),
    )

    op.create_table(
        "recycle_operation_entries",
        sa.Column("recycle_id", sa.Text(collation="C"), nullable=False),
        sa.Column("episode_key", sa.Text(collation="C"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("value", JSONB, nullable=True),
        sa.ForeignKeyConstraint(
            ["recycle_id"],
            ["recycle_records.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("recycle_id", "episode_key"),
    )

    op.add_column(
        "storage_operations",
        sa.Column(
            "version",
            sa.BigInteger(),
            server_default=sa.text("1"),
            nullable=False,
        ),
    )
    op.create_index(
        "ix_storage_operations_record",
        "storage_operations",
        [
            "kind",
            "record_id",
            sa.literal_column("created_at DESC"),
        ],
    )

    op.create_table(
        "storage_operation_receipts",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("operation_id", sa.Text(), nullable=False),
        sa.Column(
            "generation",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("payload", JSONB, nullable=True),
        sa.Column("result", JSONB, nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("receipt_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["operation_id"],
            ["storage_operations.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "operation_id",
            "receipt_hash",
            name="uq_storage_operation_receipts_hash",
        ),
    )
    op.create_index(
        "ix_storage_operation_receipts_operation",
        "storage_operation_receipts",
        ["operation_id", "id"],
    )

    op.add_column("audit_events", sa.Column("operation_id", sa.Text(), nullable=True))
    op.add_column(
        "audit_events",
        sa.Column("record_kind", sa.String(length=128), nullable=True),
    )
    op.add_column("audit_events", sa.Column("record_id", sa.Text(), nullable=True))
    op.add_column(
        "audit_events",
        sa.Column("actor_reference", sa.Text(), nullable=True),
    )
    op.add_column(
        "audit_events",
        sa.Column("permission_reference", sa.Text(), nullable=True),
    )
    op.add_column(
        "audit_events",
        sa.Column("content_hash", sa.String(length=64), nullable=True),
    )
    op.create_unique_constraint(
        "uq_audit_events_operation_hash",
        "audit_events",
        ["event", "operation_id", "content_hash"],
    )
    op.create_index(
        "ix_audit_events_record",
        "audit_events",
        [
            "record_kind",
            "record_id",
            sa.literal_column("created_at DESC"),
        ],
    )
    op.create_index(
        "ix_audit_events_operation",
        "audit_events",
        ["operation_id"],
    )

    op.create_table(
        "permission_references",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("audit_event_id", sa.BigInteger(), nullable=True),
        sa.Column("record_kind", sa.String(length=128), nullable=True),
        sa.Column("record_id", sa.Text(), nullable=True),
        sa.Column("operation_id", sa.Text(), nullable=True),
        sa.Column("principal_reference", sa.Text(), nullable=True),
        sa.Column("permission_reference", sa.Text(), nullable=True),
        sa.Column("allowed", sa.Boolean(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["audit_event_id"],
            ["audit_events.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_permission_references_record",
        "permission_references",
        [
            "record_kind",
            "record_id",
            sa.literal_column("created_at DESC"),
        ],
    )
    op.create_index(
        "ix_permission_references_operation",
        "permission_references",
        ["operation_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_permission_references_operation",
        table_name="permission_references",
    )
    op.drop_index(
        "ix_permission_references_record",
        table_name="permission_references",
    )
    op.drop_table("permission_references")

    op.drop_index("ix_audit_events_operation", table_name="audit_events")
    op.drop_index("ix_audit_events_record", table_name="audit_events")
    op.drop_constraint(
        "uq_audit_events_operation_hash",
        "audit_events",
        type_="unique",
    )
    op.drop_column("audit_events", "content_hash")
    op.drop_column("audit_events", "permission_reference")
    op.drop_column("audit_events", "actor_reference")
    op.drop_column("audit_events", "record_id")
    op.drop_column("audit_events", "record_kind")
    op.drop_column("audit_events", "operation_id")

    op.drop_index(
        "ix_storage_operation_receipts_operation",
        table_name="storage_operation_receipts",
    )
    op.drop_table("storage_operation_receipts")
    op.drop_index(
        "ix_storage_operations_record",
        table_name="storage_operations",
    )
    op.drop_column("storage_operations", "version")

    op.drop_table("recycle_operation_entries")
    op.drop_table("recycle_operation_episodes")
    op.drop_index(
        "ix_recycle_operations_operation_id",
        table_name="recycle_operations",
    )
    op.drop_table("recycle_operations")
    op.drop_index(
        "ix_recycle_cleanup_history_generation",
        table_name="recycle_cleanup_history",
    )
    op.drop_table("recycle_cleanup_history")
    op.drop_index("ix_recycle_entries_episode", table_name="recycle_entries")
    op.drop_table("recycle_entries")
    op.drop_index("ix_recycle_records_order", table_name="recycle_records")
    op.drop_index(
        "ix_recycle_records_dataset_path",
        table_name="recycle_records",
    )
    op.drop_table("recycle_records")
