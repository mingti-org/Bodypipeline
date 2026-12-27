"""state_records query indexes

Revision ID: b3c8e1f4a6d2
Revises: c7a1d4e8b2f3
Create Date: 2026-12-22 10:45:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "b3c8e1f4a6d2"
down_revision = "c7a1d4e8b2f3"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_state_records_payload_gin "
        "ON state_records USING gin (payload jsonb_path_ops)"
    )
    op.create_index(
        "ix_state_records_kind_state_order",
        "state_records",
        [
            "kind",
            sa.text("(payload ->> 'state')"),
            sa.literal_column("created_at DESC"),
            sa.literal_column("record_id DESC"),
        ],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_state_records_kind_state_order", table_name="state_records"
    )
    op.execute("DROP INDEX IF EXISTS ix_state_records_payload_gin")
