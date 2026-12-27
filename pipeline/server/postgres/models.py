"""PostgreSQL tables for the read-only workbench rollout."""

from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Double,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData()

sync_records = Table(
    "sync_records",
    metadata,
    Column("kind", String(128), primary_key=True),
    Column("legacy_id", Text, primary_key=True),
    Column("robot_type", Text),
    Column("content_hash", String(64), nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Index("ix_sync_records_kind_robot", "kind", "robot_type"),
)

jobs = Table(
    "jobs",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("robot_type", Text, nullable=False),
    Column("state", Text, nullable=False),
    Column("operation", Text),
    Column("created_at", Double, nullable=False),
    Column("dataset_name", Text),
    Column("instruction", Text),
    Column("collection_date", Text),
    Column("batch_name", Text),
    Column("search_text", Text, nullable=False),
    Column("is_ready", Boolean, nullable=False),
    Column("dataset_available", Boolean, nullable=False),
    Column("dataset_path", Text),
    Column("dataset_metadata", JSONB),
    Column("display_payload", JSONB, nullable=False),
    Column("summary_payload", JSONB),
    Column("content_hash", String(64), nullable=False),
    Column(
        "availability_checked_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Index("ix_jobs_operation", "robot_type", "operation"),
)
Index(
    "ix_jobs_robot_created",
    jobs.c.robot_type,
    jobs.c.created_at.desc(),
    jobs.c.id.desc(),
)
Index(
    "ix_jobs_candidate_order",
    jobs.c.robot_type,
    jobs.c.created_at.desc(),
    jobs.c.id.desc(),
    postgresql_where=(jobs.c.is_ready.is_(True)) & (jobs.c.dataset_available.is_(True)),
)

uploads = Table(
    "uploads",
    metadata,
    Column("id", Text, primary_key=True),
    Column("robot_type", Text, nullable=False),
    Column("state", Text, nullable=False),
    Column("created_at", Double, nullable=False),
    Column("collection_id", Text),
    Column("dataset_name", Text),
    Column("collection_date", Text),
    Column("batch_id", Text),
    Column("project_id", Text),
    Column("capture_mode", Text),
    Column("target", Text),
    Column("prefix", Text),
    Column("total_bytes", BigInteger),
    Column("raw_path", Text),
    Column("display_payload", JSONB),
    Column("slim_payload", JSONB),
    Column("listing_payload", JSONB),
    Column("content_hash", String(64), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Index("ix_uploads_robot_state", "robot_type", "state"),
)

# D1 upload domain: authoritative normalized tables.  The legacy ``uploads``
# table above remains a rebuildable display read model, and ``state_records``
# keeps a compatibility projection until G6 removes it.
upload_records = Table(
    "upload_records",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("robot_type", Text, nullable=False),
    Column("state", Text, nullable=False, server_default=""),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("session_id", Text),
    Column("robot_id", Text),
    Column("project_id", Text),
    Column("runtime_id", Text),
    Column("provider", Text),
    Column("profile_hash", Text),
    Column("data_layout", Text),
    Column("collection_id", Text),
    Column("dataset_name", Text),
    Column("collection_date", Text),
    Column("batch_id", Text),
    Column("collection_layout", Boolean, nullable=False, server_default=text("false")),
    Column("target", Text),
    Column("prefix", Text),
    Column("raw_path", Text),
    Column("manifest_hash", Text),
    Column("manifest_path", Text),
    Column("source_kind", Text),
    Column("imported", Boolean, nullable=False, server_default=text("false")),
    Column("import_path", Text),
    Column("total_bytes", BigInteger),
    Column("file_count", Integer),
    Column("instruction", Text),
    Column("capture_mode", Text),
    Column("committed_at", Double),
    Column("extra_payload", JSONB, nullable=False, server_default=text("'{}'::jsonb")),
    Column("payload_fields", JSONB, nullable=False, server_default=text("'[]'::jsonb")),
    Column("payload_types", JSONB, nullable=False, server_default=text("'{}'::jsonb")),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index("ix_upload_records_robot_state", upload_records.c.robot_type, upload_records.c.state)
Index(
    "ix_upload_records_robot_order",
    upload_records.c.robot_type,
    upload_records.c.created_at.desc(),
    upload_records.c.id.desc(),
)
Index(
    "ix_upload_records_state_order",
    upload_records.c.state,
    upload_records.c.created_at.desc(),
    upload_records.c.id.desc(),
)
Index(
    "ix_upload_records_collection_order",
    upload_records.c.collection_id,
    upload_records.c.created_at.desc(),
    upload_records.c.id.desc(),
)
Index("ix_upload_records_manifest_hash", upload_records.c.manifest_hash)

upload_collections = Table(
    "upload_collections",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("robot_type", Text, nullable=False),
    Column("dataset_name", Text),
    Column("collection_date", Text),
    Column("batch_id", Text),
    Column("project_id", Text),
    Column("capture_mode", Text),
    Column("target", Text),
    Column("prefix", Text),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("latest_upload_id", Text(collation="C")),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index(
    "ix_upload_collections_robot_order",
    upload_collections.c.robot_type,
    upload_collections.c.created_at.desc(),
    upload_collections.c.id.desc(),
)

upload_collection_members = Table(
    "upload_collection_members",
    metadata,
    Column(
        "collection_id",
        Text(collation="C"),
        ForeignKey("upload_collections.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column(
        "upload_id",
        Text(collation="C"),
        ForeignKey("upload_records.id", ondelete="CASCADE"),
        primary_key=True,
        unique=True,
    ),
    Column("robot_type", Text, nullable=False),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("added_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)

upload_files = Table(
    "upload_files",
    metadata,
    Column(
        "upload_id",
        Text(collation="C"),
        ForeignKey("upload_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("file_index", Integer, primary_key=True),
    Column("path", Text, nullable=False),
    Column("size_bytes", BigInteger, nullable=False),
    Column("sha256", String(64), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint("upload_id", "path", name="uq_upload_files_upload_path"),
)

upload_file_progress = Table(
    "upload_file_progress",
    metadata,
    Column("upload_id", Text(collation="C"), primary_key=True),
    Column("file_index", Integer, primary_key=True),
    Column("received_bytes", BigInteger, nullable=False, server_default=text("0")),
    Column("chunk_count", Integer, nullable=False, server_default=text("0")),
    Column("last_chunk_sha256", String(64)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    ForeignKeyConstraint(
        ["upload_id", "file_index"],
        ["upload_files.upload_id", "upload_files.file_index"],
        ondelete="CASCADE",
    ),
)

collections = Table(
    "collections",
    metadata,
    Column("robot_type", Text, primary_key=True),
    Column("id", Text(collation="C"), primary_key=True),
    Column("created_at", Double, nullable=False),
    Column("latest_upload_id", Text(collation="C"), nullable=False),
    Column("search_text", Text, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("variants", JSONB, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index(
    "ix_collections_robot_order",
    collections.c.robot_type,
    collections.c.created_at.desc(),
    collections.c.id.desc(),
)

datasets = Table(
    "datasets",
    metadata,
    Column("robot_type", Text, primary_key=True),
    Column("kind", Text, primary_key=True),
    Column("id", Text(collation="C"), primary_key=True),
    Column("created_at", Double, nullable=False),
    Column("search_text", Text, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index(
    "ix_datasets_robot_order",
    datasets.c.robot_type,
    datasets.c.kind,
    datasets.c.created_at.desc(),
    datasets.c.id.desc(),
)

dataset_deletions = Table(
    "dataset_deletions",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("robot_type", Text, nullable=False),
    Column("created_at", Double, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index(
    "ix_dataset_deletions_robot_order",
    dataset_deletions.c.robot_type,
    dataset_deletions.c.created_at.desc(),
    dataset_deletions.c.id.desc(),
)

annotations = Table(
    "annotations",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("robot_type", Text, nullable=False),
    Column("job_id", Text),
    Column("state", Text),
    Column("created_at", Double, nullable=False),
    Column("search_text", Text, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index(
    "ix_annotations_robot_order",
    annotations.c.robot_type,
    annotations.c.created_at.desc(),
    annotations.c.id.desc(),
)
Index("ix_annotations_job", annotations.c.job_id)

dataset_descriptions = Table(
    "dataset_descriptions",
    metadata,
    Column("job_id", Text, primary_key=True),
    Column("description", Text, nullable=False, server_default=""),
    Column("source_revision", Text),
    Column("content_hash", String(64), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)

robot_status = Table(
    "robot_status",
    metadata,
    Column("robot_type", Text, primary_key=True),
    Column("payload", JSONB, nullable=False),
    Column("datasets_revision", String(64), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)

sync_revisions = Table(
    "sync_revisions",
    metadata,
    Column("kind", String(128), primary_key=True),
    Column("scope", Text, primary_key=True),
    Column("version", BigInteger, nullable=False, server_default=text("0")),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)

sync_runs = Table(
    "sync_runs",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("trigger", Text, nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("completed_at", DateTime(timezone=True)),
    Column("records_seen", Integer, nullable=False, server_default=text("0")),
    Column("records_changed", Integer, nullable=False, server_default=text("0")),
    Column("records_removed", Integer, nullable=False, server_default=text("0")),
    Column("error", Text),
)

# Authoritative business state after the P5 cutover.  The legacy JSON Store
# remains available in tests and during the read-replica rollout, while this
# table is the sole writable copy when ``state_backend=postgres`` is enabled.
state_records = Table(
    "state_records",
    metadata,
    Column("kind", String(128), primary_key=True),
    Column("record_id", Text(collation="C"), primary_key=True),
    Column("payload", JSONB, nullable=False),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index(
    "ix_state_records_kind_order",
    state_records.c.kind,
    state_records.c.created_at.desc(),
    state_records.c.record_id.desc(),
)
Index(
    "ix_state_records_payload_gin",
    state_records.c.payload,
    postgresql_using="gin",
    postgresql_ops={"payload": "jsonb_path_ops"},
)
Index(
    "ix_state_records_kind_state_order",
    state_records.c.kind,
    text("(payload ->> 'state')"),
    state_records.c.created_at.desc(),
    state_records.c.record_id.desc(),
)

# D2 execution domain: authoritative task rows covering every task kind.
# Child tables keep declared inputs, lifecycle events, produced assets,
# lineage and partial per-item outcomes (including the attempt boundary so a
# retry can tell which items already succeeded).
task_records = Table(
    "task_records",
    metadata,
    Column("kind", String(128), primary_key=True),
    Column("id", Text(collation="C"), primary_key=True),
    Column("robot_type", Text, nullable=False),
    Column("state", Text, nullable=False, server_default=""),
    Column("operation", Text),
    Column("stage", Text),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("payload_updated_at", Double),
    Column("started_at", Double),
    Column("finished_at", Double),
    Column("dataset_name", Text),
    Column("dataset_path", Text),
    Column("dataset_ready", Boolean),
    Column("dataset_available", Boolean),
    Column("immutable_delivery", Boolean),
    Column("upload_id", Text),
    Column("source_job_id", Text),
    Column("job_id", Text),
    Column("collection_id", Text),
    Column("runtime_id", Text),
    Column("provider", Text),
    Column("profile_hash", Text),
    Column("target_format", Text),
    Column("processing_mode", Text),
    Column("capture_mode", Text),
    Column("instruction", Text),
    Column("error", Text),
    Column("dataset_key", Text),
    Column("dedup_key", Text),
    Column("work_path", Text),
    Column("output_path", Text),
    Column("delivery_id", Text),
    Column("annotation_id", Text),
    Column("preview_id", Text),
    Column("source_annotation_id", Text),
    Column("source_kind", Text),
    Column("source_format", Text),
    Column("source_path", Text),
    Column("owner_user_id", Text),
    Column("owner_uid", Text),
    Column("submitted_as", Text),
    Column("slurm_user", Text),
    Column("slurm_execution_id", Text),
    Column("submission_auth", Text),
    Column("cancel_requested", Boolean),
    Column("run_doctor", Boolean),
    Column("trim_idle_frames", Boolean),
    Column("trim_static_intervals", Boolean),
    Column("source_count", Integer),
    Column("episode_count", Integer),
    Column("frame_count", Integer),
    Column("file_count", Integer),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_task_records_kind_order",
    task_records.c.kind,
    task_records.c.created_at.desc(),
    task_records.c.id.desc(),
)
Index(
    "ix_task_records_state_order",
    task_records.c.kind,
    task_records.c.state,
    task_records.c.created_at.desc(),
    task_records.c.id.desc(),
)
Index("ix_task_records_robot", task_records.c.kind, task_records.c.robot_type)
Index("ix_task_records_dataset", task_records.c.kind, task_records.c.dataset_name)
Index("ix_task_records_dataset_path", task_records.c.dataset_path)
Index("ix_task_records_upload", task_records.c.upload_id)
Index("ix_task_records_source_job", task_records.c.source_job_id)
Index("ix_task_records_job", task_records.c.kind, task_records.c.job_id)
Index(
    "ix_task_records_extra_gin",
    task_records.c.extra_payload,
    postgresql_using="gin",
    postgresql_ops={"extra_payload": "jsonb_path_ops"},
)

task_inputs = Table(
    "task_inputs",
    metadata,
    Column("task_kind", String(128), primary_key=True),
    Column("task_id", Text(collation="C"), primary_key=True),
    Column("input_kind", String(128), primary_key=True),
    Column("input_id", Text(collation="C"), primary_key=True),
    Column("role", String(64), primary_key=True),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column(
        "added_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    ForeignKeyConstraint(
        ["task_kind", "task_id"],
        ["task_records.kind", "task_records.id"],
        ondelete="CASCADE",
    ),
)
Index("ix_task_inputs_target", task_inputs.c.input_kind, task_inputs.c.input_id)

task_lineage = Table(
    "task_lineage",
    metadata,
    Column("task_kind", String(128), primary_key=True),
    Column("task_id", Text(collation="C"), primary_key=True),
    Column("parent_kind", String(128), primary_key=True),
    Column("parent_id", Text(collation="C"), primary_key=True),
    Column("relation", String(64), primary_key=True),
    Column("parent_version", BigInteger),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column(
        "recorded_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    ForeignKeyConstraint(
        ["task_kind", "task_id"],
        ["task_records.kind", "task_records.id"],
        ondelete="CASCADE",
    ),
)
Index(
    "ix_task_lineage_parent",
    task_lineage.c.parent_kind,
    task_lineage.c.parent_id,
)

task_events = Table(
    "task_events",
    metadata,
    Column("id", BigInteger, Identity(), primary_key=True),
    Column("task_kind", String(128), nullable=False),
    Column("task_id", Text(collation="C"), nullable=False),
    Column("version", BigInteger, nullable=False),
    Column("attempt_id", Text, nullable=False, server_default=""),
    Column("event", String(64), nullable=False),
    Column("state", Text, nullable=False, server_default=""),
    Column("stage", Text),
    Column("error", Text),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    ForeignKeyConstraint(
        ["task_kind", "task_id"],
        ["task_records.kind", "task_records.id"],
        ondelete="CASCADE",
    ),
    UniqueConstraint(
        "task_kind", "task_id", "version", name="uq_task_events_task_version"
    ),
)
Index("ix_task_events_task_order", task_events.c.task_kind, task_events.c.task_id, task_events.c.id)
Index("ix_task_events_state", task_events.c.state, task_events.c.created_at)

assets = Table(
    "assets",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("path", Text, nullable=False, unique=True),
    Column("kind", Text, nullable=False, server_default="filesystem_path"),
    Column("size_bytes", BigInteger),
    Column("sha256", String(64)),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index("ix_assets_kind", assets.c.kind)

task_outputs = Table(
    "task_outputs",
    metadata,
    Column("task_kind", String(128), primary_key=True),
    Column("task_id", Text(collation="C"), primary_key=True),
    Column("role", String(64), primary_key=True),
    Column(
        "asset_id",
        Text(collation="C"),
        ForeignKey("assets.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("attempt_id", Text, nullable=False, server_default=""),
    Column("status", Text, nullable=False, server_default="PENDING"),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    ForeignKeyConstraint(
        ["task_kind", "task_id"],
        ["task_records.kind", "task_records.id"],
        ondelete="CASCADE",
    ),
)
Index("ix_task_outputs_asset", task_outputs.c.asset_id)
Index("ix_task_outputs_status", task_outputs.c.status)

task_partial_results = Table(
    "task_partial_results",
    metadata,
    Column("task_kind", String(128), primary_key=True),
    Column("task_id", Text(collation="C"), primary_key=True),
    Column("attempt_id", Text, nullable=False, primary_key=True, server_default=""),
    Column("item_key", Text(collation="C"), primary_key=True),
    Column("status", Text, nullable=False),
    Column("error", Text),
    Column(
        "payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    ForeignKeyConstraint(
        ["task_kind", "task_id"],
        ["task_records.kind", "task_records.id"],
        ondelete="CASCADE",
    ),
)
Index(
    "ix_task_partials_status",
    task_partial_results.c.task_kind,
    task_partial_results.c.task_id,
    task_partial_results.c.status,
)

# D3 quality and delivery domain.  These tables are authoritative for scores,
# human ratings, annotation/instruction workspaces, preview authorization and
# immutable deliveries.  Detailed report items, ratings, history entries and
# delivery inventories live in typed child relations.  ``state_records``
# remains a transactionally consistent compatibility projection until G6.
episode_score_records = Table(
    "episode_score_records",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("state", Text, nullable=False, server_default=""),
    Column("signature", Text),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("finished_at", Double),
    Column("owner_user_id", Text),
    Column("owner_uid", Text),
    Column("submitted_as", Text),
    Column("slurm_user", Text),
    Column("slurm_execution_id", Text),
    Column("submission_auth", Text),
    Column("report_adapter", Text),
    Column("report_algorithm", Text),
    Column("report_doctor_commit", Text),
    Column("report_drop_threshold", Double),
    Column("report_mean_score", Double),
    Column("report_total_frames", BigInteger),
    Column("report_total_episodes", BigInteger),
    Column("report_scored_episodes", BigInteger),
    Column(
        "report_extra",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "report_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "report_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_episode_score_records_order",
    episode_score_records.c.created_at.desc(),
    episode_score_records.c.id.desc(),
)
Index(
    "ix_episode_score_records_state",
    episode_score_records.c.state,
    episode_score_records.c.created_at.desc(),
)
Index(
    "ix_episode_score_records_signature",
    episode_score_records.c.signature,
)

episode_score_results = Table(
    "episode_score_results",
    metadata,
    Column(
        "score_id",
        Text(collation="C"),
        ForeignKey("episode_score_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("position", Integer, primary_key=True),
    Column("episode_index", BigInteger),
    Column("frames", BigInteger),
    Column("status", Text),
    Column("overall_score", Double),
    Column("coverage", Double),
    Column("smoothness", Double),
    Column("consistency", Double),
    Column("length_score", Double),
    Column("is_outlier", Boolean),
    Column("reasons", JSONB),
    Column("object_payload", Boolean, nullable=False, server_default=text("true")),
    Column("raw_payload", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
)
Index(
    "ix_episode_score_results_episode",
    episode_score_results.c.score_id,
    episode_score_results.c.episode_index,
)

episode_rating_records = Table(
    "episode_rating_records",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("state", Text, nullable=False, server_default=""),
    Column("dataset_id", Text),
    Column("generation", BigInteger, nullable=False, server_default=text("0")),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("payload_updated_at", Double),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_episode_rating_records_dataset",
    episode_rating_records.c.dataset_id,
)
Index(
    "ix_episode_rating_records_order",
    episode_rating_records.c.created_at.desc(),
    episode_rating_records.c.id.desc(),
)

episode_rating_entries = Table(
    "episode_rating_entries",
    metadata,
    Column(
        "rating_id",
        Text(collation="C"),
        ForeignKey("episode_rating_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("episode_key", Text(collation="C"), primary_key=True),
    Column("episode", BigInteger),
    Column("code", Text),
    Column("score", BigInteger),
    Column("revision", BigInteger),
    Column("generation", BigInteger),
    Column("updated_at", Double),
    Column("updated_by", Text),
    Column("object_payload", Boolean, nullable=False, server_default=text("true")),
    Column("raw_payload", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
)
Index(
    "ix_episode_rating_entries_episode",
    episode_rating_entries.c.episode,
)

episode_rating_history = Table(
    "episode_rating_history",
    metadata,
    Column(
        "rating_id",
        Text(collation="C"),
        ForeignKey("episode_rating_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("episode_key", Text(collation="C"), primary_key=True),
    Column("position", Integer, primary_key=True),
    Column("code", Text),
    Column("score", BigInteger),
    Column("updated_at", Double),
    Column("updated_by", Text),
    Column("generation", BigInteger),
    Column("object_payload", Boolean, nullable=False, server_default=text("true")),
    Column("raw_payload", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    ForeignKeyConstraint(
        ["rating_id", "episode_key"],
        [
            "episode_rating_entries.rating_id",
            "episode_rating_entries.episode_key",
        ],
        ondelete="CASCADE",
    ),
)

episode_rating_retired = Table(
    "episode_rating_retired",
    metadata,
    Column(
        "rating_id",
        Text(collation="C"),
        ForeignKey("episode_rating_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("position", Integer, primary_key=True),
    Column("episode", BigInteger),
    Column("code", Text),
    Column("score", BigInteger),
    Column("revision", BigInteger),
    Column("generation", BigInteger),
    Column("updated_at", Double),
    Column("updated_by", Text),
    Column("retired_generation", BigInteger),
    Column("history", JSONB),
    Column("object_payload", Boolean, nullable=False, server_default=text("true")),
    Column("raw_payload", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
)

annotation_records = Table(
    "annotation_records",
    metadata,
    Column("kind", String(128), primary_key=True),
    Column("id", Text(collation="C"), primary_key=True),
    Column("state", Text, nullable=False, server_default=""),
    Column("dataset_id", Text),
    Column("episode", BigInteger),
    Column("episode_id", Text),
    Column("revision", BigInteger),
    Column("source_signature", Text),
    Column("complete", Boolean),
    Column("operation", Text),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("payload_updated_at", Double),
    Column("base_revision", BigInteger),
    Column("template_signature", Text),
    Column("run_created_at", Double),
    Column("document", JSONB),
    Column("provenance", JSONB),
    Column("run", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_annotation_records_dataset_episode",
    annotation_records.c.kind,
    annotation_records.c.dataset_id,
    annotation_records.c.episode,
)
Index(
    "ix_annotation_records_episode",
    annotation_records.c.kind,
    annotation_records.c.episode_id,
)
Index(
    "ix_annotation_records_run",
    annotation_records.c.kind,
    annotation_records.c.run_created_at.desc(),
)
Index(
    "ix_annotation_records_order",
    annotation_records.c.kind,
    annotation_records.c.created_at.desc(),
    annotation_records.c.id.desc(),
)

instruction_records = Table(
    "instruction_records",
    metadata,
    Column("kind", String(128), primary_key=True),
    Column("id", Text(collation="C"), primary_key=True),
    Column("state", Text, nullable=False, server_default=""),
    Column("draft_id", Text),
    Column("dataset_path", Text),
    Column("source_signature", Text),
    Column("revision", BigInteger),
    Column("template_id", Text),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("payload_updated_at", Double),
    Column("last_applied_at", Double),
    Column("template", JSONB),
    Column("template_snapshot", JSONB),
    Column("atoms", JSONB),
    Column("task_documents", JSONB),
    Column("last_apply_report", JSONB),
    Column("last_recycle_rebase", JSONB),
    Column("last_manual_trim_rebase", JSONB),
    Column("data", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_instruction_records_source",
    instruction_records.c.kind,
    instruction_records.c.source_signature,
)
Index(
    "ix_instruction_records_draft",
    instruction_records.c.draft_id,
)
Index(
    "ix_instruction_records_order",
    instruction_records.c.kind,
    instruction_records.c.created_at.desc(),
    instruction_records.c.id.desc(),
)

instruction_record_episodes = Table(
    "instruction_record_episodes",
    metadata,
    Column("record_kind", String(128), primary_key=True),
    Column("record_id", Text(collation="C"), primary_key=True),
    Column("episode_key", Text(collation="C"), primary_key=True),
    Column("selections", JSONB),
    ForeignKeyConstraint(
        ["record_kind", "record_id"],
        ["instruction_records.kind", "instruction_records.id"],
        ondelete="CASCADE",
    ),
)

subtask_records = Table(
    "subtask_records",
    metadata,
    Column("kind", String(128), primary_key=True),
    Column("id", Text(collation="C"), primary_key=True),
    Column("state", Text, nullable=False, server_default=""),
    Column("draft_id", Text),
    Column("dataset_path", Text),
    Column("source_signature", Text),
    Column("revision", BigInteger),
    Column("template_id", Text),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("payload_updated_at", Double),
    Column("template_snapshot", JSONB),
    Column("atoms", JSONB),
    Column("task_documents", JSONB),
    Column("data", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_subtask_records_source",
    subtask_records.c.kind,
    subtask_records.c.source_signature,
)
Index(
    "ix_subtask_records_draft",
    subtask_records.c.draft_id,
)
Index(
    "ix_subtask_records_order",
    subtask_records.c.kind,
    subtask_records.c.created_at.desc(),
    subtask_records.c.id.desc(),
)

subtask_record_episodes = Table(
    "subtask_record_episodes",
    metadata,
    Column("record_kind", String(128), primary_key=True),
    Column("record_id", Text(collation="C"), primary_key=True),
    Column("episode_key", Text(collation="C"), primary_key=True),
    Column("segments", JSONB),
    ForeignKeyConstraint(
        ["record_kind", "record_id"],
        ["subtask_records.kind", "subtask_records.id"],
        ondelete="CASCADE",
    ),
)

preview_registrations = Table(
    "preview_registrations",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("state", Text, nullable=False, server_default=""),
    Column("job_id", Text),
    Column("repo_id", Text),
    Column("dataset_path", Text),
    Column("page_path", Text),
    Column("asset_generation", Text),
    Column("expires_at", Double),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_preview_registrations_expiry",
    preview_registrations.c.expires_at,
)
Index(
    "ix_preview_registrations_order",
    preview_registrations.c.created_at.desc(),
    preview_registrations.c.id.desc(),
)
Index(
    "ix_preview_registrations_job",
    preview_registrations.c.job_id,
)

delivery_sources = Table(
    "delivery_sources",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("root", Text),
    Column("robot_type", Text),
    Column("state", Text, nullable=False, server_default=""),
    Column("checked_at", Double),
    Column("error", Text),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_delivery_sources_robot_state",
    delivery_sources.c.robot_type,
    delivery_sources.c.state,
)

delivery_records = Table(
    "delivery_records",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("delivery_id", Text),
    Column("dataset_id", Text),
    Column("job_id", Text),
    Column("batch_path", Text),
    Column("robot_type", Text),
    Column("state", Text, nullable=False, server_default=""),
    Column("schema_key", Text),
    Column("feature_digest", Text),
    Column("manifest_sha256", Text),
    Column("supersedes_delivery_id", Text),
    Column("claimed", Boolean),
    Column("attempts", BigInteger),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column("payload_updated_at", Double),
    Column("next_retry_at", Double),
    Column("instruction_source_warmed_at", Double),
    Column("instruction_source_warm_next_retry_at", Double),
    Column("instruction_source_warm_error", Text),
    Column("error", Text),
    Column("conflict", Text),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_delivery_records_state",
    delivery_records.c.state,
    delivery_records.c.created_at.desc(),
)
Index(
    "ix_delivery_records_claimed",
    delivery_records.c.claimed,
)
Index(
    "ix_delivery_records_robot",
    delivery_records.c.robot_type,
)
Index(
    "ix_delivery_records_delivery_id",
    delivery_records.c.delivery_id,
)
Index(
    "ix_delivery_records_job",
    delivery_records.c.job_id,
)
Index(
    "ix_delivery_records_order",
    delivery_records.c.created_at.desc(),
    delivery_records.c.id.desc(),
)

delivery_validations = Table(
    "delivery_validations",
    metadata,
    Column(
        "delivery_id",
        Text(collation="C"),
        ForeignKey("delivery_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("frames", BigInteger),
    Column("episodes", BigInteger),
    Column("video_files", BigInteger),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
)

delivery_episode_ids = Table(
    "delivery_episode_ids",
    metadata,
    Column(
        "delivery_id",
        Text(collation="C"),
        ForeignKey("delivery_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("position", Integer, primary_key=True),
    Column("episode_id", Text),
    Column("is_string", Boolean, nullable=False, server_default=text("true")),
    Column("raw_value", JSONB),
)
Index(
    "ix_delivery_episode_ids_value",
    delivery_episode_ids.c.episode_id,
)

delivery_inventory = Table(
    "delivery_inventory",
    metadata,
    Column(
        "delivery_id",
        Text(collation="C"),
        ForeignKey("delivery_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("position", Integer, primary_key=True),
    Column("path", Text),
    Column("entry", JSONB, nullable=False),
)
Index(
    "ix_delivery_inventory_path",
    delivery_inventory.c.path,
)

recycle_records = Table(
    "recycle_records",
    metadata,
    Column("id", Text(collation="C"), primary_key=True),
    Column("state", Text, nullable=False, server_default=""),
    Column("dataset_path", Text),
    Column("revision", BigInteger),
    Column("cleanup_generation", BigInteger),
    Column("created_at", Double, nullable=False, server_default=text("0")),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column("content_hash", String(64), nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index("ix_recycle_records_dataset_path", recycle_records.c.dataset_path)
Index(
    "ix_recycle_records_order",
    recycle_records.c.created_at.desc(),
    recycle_records.c.id.desc(),
)

recycle_entries = Table(
    "recycle_entries",
    metadata,
    Column(
        "recycle_id",
        Text(collation="C"),
        ForeignKey("recycle_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("episode_key", Text(collation="C"), primary_key=True),
    Column("position", Integer, nullable=False),
    Column("episode", BigInteger),
    Column("deleted_at", Double),
    Column("value", JSONB),
)
Index("ix_recycle_entries_episode", recycle_entries.c.recycle_id, recycle_entries.c.episode)

recycle_cleanup_history = Table(
    "recycle_cleanup_history",
    metadata,
    Column(
        "recycle_id",
        Text(collation="C"),
        ForeignKey("recycle_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("position", Integer, primary_key=True),
    Column("history_id", Text),
    Column("from_generation", BigInteger),
    Column("to_generation", BigInteger),
    Column("mapping", JSONB),
    Column("from_signature", Text),
    Column("to_signature", Text),
    Column("started_at", Double),
    Column("finished_at", Double),
    Column("value", JSONB),
)
Index(
    "ix_recycle_cleanup_history_generation",
    recycle_cleanup_history.c.recycle_id,
    recycle_cleanup_history.c.to_generation,
)

recycle_operations = Table(
    "recycle_operations",
    metadata,
    Column(
        "recycle_id",
        Text(collation="C"),
        ForeignKey("recycle_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("id", Text),
    Column("state", Text),
    Column("progress", Text),
    Column("started_at", Double),
    Column("finished_at", Double),
    Column("pid", BigInteger),
    Column("remaining_episodes", BigInteger),
    Column("deleted_frames", BigInteger),
    Column("from_signature", Text),
    Column("to_signature", Text),
    Column("error", Text),
    Column("mapping", JSONB),
    Column(
        "extra_payload",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
    Column(
        "payload_fields",
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    ),
    Column(
        "payload_types",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    ),
)
Index("ix_recycle_operations_operation_id", recycle_operations.c.id)

recycle_operation_episodes = Table(
    "recycle_operation_episodes",
    metadata,
    Column(
        "recycle_id",
        Text(collation="C"),
        ForeignKey("recycle_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("position", Integer, primary_key=True),
    Column("episode", JSONB),
)

recycle_operation_entries = Table(
    "recycle_operation_entries",
    metadata,
    Column(
        "recycle_id",
        Text(collation="C"),
        ForeignKey("recycle_records.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("episode_key", Text(collation="C"), primary_key=True),
    Column("position", Integer, nullable=False),
    Column("value", JSONB),
)

work_items = Table(
    "work_items",
    metadata,
    Column("id", BigInteger, Identity(), primary_key=True),
    Column("kind", String(128), nullable=False),
    Column("record_id", Text, nullable=False),
    Column("state", String(32), nullable=False, server_default="QUEUED"),
    Column("priority", Double, nullable=False, server_default=text("0")),
    Column("available_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("attempts", Integer, nullable=False, server_default=text("0")),
    Column("generation", BigInteger, nullable=False, server_default=text("0")),
    Column("claimed_by", Text),
    Column("attempt_id", Text),
    Column("resource_keys", JSONB, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("completed_at", DateTime(timezone=True)),
    Column("last_error", Text),
    UniqueConstraint("kind", "record_id", name="uq_work_items_kind_record"),
)
Index(
    "ix_work_items_claim",
    work_items.c.available_at,
    work_items.c.priority,
    work_items.c.id,
    postgresql_where=work_items.c.state == "QUEUED",
)
Index(
    "ix_work_items_kind_state",
    work_items.c.kind,
    work_items.c.state,
)

execution_attempts = Table(
    "execution_attempts",
    metadata,
    Column("id", Text, primary_key=True),
    Column("work_item_id", BigInteger, ForeignKey("work_items.id"), nullable=False),
    Column("kind", String(128), nullable=False),
    Column("record_id", Text, nullable=False),
    Column("generation", BigInteger, nullable=False),
    Column("worker_id", Text, nullable=False),
    Column("state", String(32), nullable=False, server_default="RUNNING"),
    Column("recovery_state", String(32), nullable=False, server_default="ACTIVE"),
    Column("recovery_reason", Text),
    Column("submission_id", Text),
    Column("slurm_job_id", Text),
    Column("execution_identity", JSONB),
    Column("started_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("heartbeat_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("lease_until", DateTime(timezone=True)),
    Column("finished_at", DateTime(timezone=True)),
    Column("reconciled_at", DateTime(timezone=True)),
    Column("error", Text),
    UniqueConstraint(
        "work_item_id", "generation", name="uq_execution_attempts_work_generation"
    ),
)
Index(
    "ix_execution_attempts_active",
    execution_attempts.c.kind,
    execution_attempts.c.state,
)

resource_claims = Table(
    "resource_claims",
    metadata,
    Column("resource_key", Text, primary_key=True),
    Column("work_item_id", BigInteger, ForeignKey("work_items.id"), nullable=False),
    Column("attempt_id", Text, ForeignKey("execution_attempts.id"), nullable=False),
    Column("generation", BigInteger, nullable=False),
    Column("acquired_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("lease_until", DateTime(timezone=True)),
)
Index("ix_resource_claims_attempt", resource_claims.c.attempt_id)

execution_submissions = Table(
    "execution_submissions",
    metadata,
    Column("id", Text, primary_key=True),
    Column(
        "attempt_id",
        Text,
        ForeignKey("execution_attempts.id"),
        nullable=False,
    ),
    Column("work_item_id", BigInteger, ForeignKey("work_items.id"), nullable=False),
    Column("kind", String(128), nullable=False),
    Column("record_id", Text, nullable=False),
    Column("submission_kind", String(64), nullable=False),
    Column("state", String(32), nullable=False, server_default="INTENDED"),
    Column("job_name", Text),
    Column("slurm_job_id", Text),
    Column("work_dir", Text),
    Column("execution_identity", JSONB),
    Column("command_summary", JSONB, nullable=False),
    Column("result", JSONB),
    Column("error", Text),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("submitted_at", DateTime(timezone=True)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("finished_at", DateTime(timezone=True)),
    Column("reconciled_at", DateTime(timezone=True)),
)
Index("ix_execution_submissions_attempt", execution_submissions.c.attempt_id)
Index("ix_execution_submissions_state", execution_submissions.c.state)
Index("ix_execution_submissions_slurm", execution_submissions.c.slurm_job_id)

storage_operations = Table(
    "storage_operations",
    metadata,
    Column("id", Text, primary_key=True),
    Column("kind", String(128), nullable=False),
    Column("record_id", Text, nullable=False),
    Column("action", Text, nullable=False),
    Column("state", String(32), nullable=False, server_default="PENDING"),
    Column("expected_generation", BigInteger, nullable=False, server_default=text("0")),
    Column("payload", JSONB, nullable=False),
    Column("result", JSONB),
    Column("error", Text),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("completed_at", DateTime(timezone=True)),
)
Index("ix_storage_operations_state", storage_operations.c.state)
Index(
    "ix_storage_operations_record",
    storage_operations.c.kind,
    storage_operations.c.record_id,
    storage_operations.c.created_at.desc(),
)

storage_operation_receipts = Table(
    "storage_operation_receipts",
    metadata,
    Column("id", BigInteger, Identity(), primary_key=True),
    Column(
        "operation_id",
        Text,
        ForeignKey("storage_operations.id", ondelete="CASCADE"),
        nullable=False,
    ),
    Column("generation", BigInteger, nullable=False, server_default=text("0")),
    Column("state", String(32), nullable=False),
    Column("payload", JSONB),
    Column("result", JSONB),
    Column("error", Text),
    Column("receipt_hash", String(64), nullable=False),
    Column(
        "received_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    UniqueConstraint(
        "operation_id",
        "receipt_hash",
        name="uq_storage_operation_receipts_hash",
    ),
)
Index(
    "ix_storage_operation_receipts_operation",
    storage_operation_receipts.c.operation_id,
    storage_operation_receipts.c.id,
)

audit_events = Table(
    "audit_events",
    metadata,
    Column("id", BigInteger, Identity(), primary_key=True),
    Column("event", String(128), nullable=False),
    Column("subject", Text),
    Column("operation_id", Text),
    Column("record_kind", String(128)),
    Column("record_id", Text),
    Column("actor_reference", Text),
    Column("permission_reference", Text),
    Column("content_hash", String(64)),
    Column("payload", JSONB, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint(
        "event",
        "operation_id",
        "content_hash",
        name="uq_audit_events_operation_hash",
    ),
)
Index(
    "ix_audit_events_record",
    audit_events.c.record_kind,
    audit_events.c.record_id,
    audit_events.c.created_at.desc(),
)
Index("ix_audit_events_operation", audit_events.c.operation_id)

permission_references = Table(
    "permission_references",
    metadata,
    Column("id", BigInteger, Identity(), primary_key=True),
    Column(
        "audit_event_id",
        BigInteger,
        ForeignKey("audit_events.id", ondelete="CASCADE"),
    ),
    Column("record_kind", String(128)),
    Column("record_id", Text),
    Column("operation_id", Text),
    Column("principal_reference", Text),
    Column("permission_reference", Text),
    Column("allowed", Boolean),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
)
Index(
    "ix_permission_references_record",
    permission_references.c.record_kind,
    permission_references.c.record_id,
    permission_references.c.created_at.desc(),
)
Index(
    "ix_permission_references_operation",
    permission_references.c.operation_id,
)
