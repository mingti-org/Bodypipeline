"""Backfill and incrementally project legacy Store records into PostgreSQL."""

from __future__ import annotations

import copy
import json
import logging
import threading
from datetime import datetime, timedelta, timezone

from sqlalchemy import (
    and_,
    delete,
    false,
    func,
    insert,
    literal,
    or_,
    select,
    text,
    tuple_,
    union_all,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert

from pipeline.shared.collections import group_uploads, visible_collection_uploads
from pipeline.shared.core import DomainError, digest

from ..dataset_management import DELETION_STATES
from ..datasets import batch_name_for_job, dataset_for_job
from ..listings import (
    ACTIVE,
    COLLECTION_UPLOAD_FIELDS,
    INDEX_KINDS,
    JOB_SUMMARY_OMIT,
    UNKNOWN_ROBOT,
    UPLOAD_LIST_FIELDS,
    ready,
    record_robot,
)
from .models import annotations as annotation_rows_table
from .models import collections as collection_rows_table
from .models import dataset_deletions as deletion_rows_table
from .models import (
    dataset_descriptions,
    jobs,
    recycle_records,
    robot_status,
    state_records,
    sync_records,
    sync_revisions,
    sync_runs,
    task_records,
    upload_records,
    uploads,
)
from .models import datasets as dataset_rows_table
from .task_domain import TASK_KINDS as TASK_DOMAIN_KINDS
from .task_domain import deserialize_task_row
from .upload_domain import deserialize_upload_row

UTC = timezone.utc

logger = logging.getLogger(__name__)

ALL_SCOPE = "__all__"
SYNC_LOCK_KEY = 318420430001
PRIVATE_UPLOAD_FIELDS = frozenset({"image_validation_v1"})
LEAF_KINDS = frozenset(
    {
        "annotation",
        "check",
        "dataset_deletion",
        "dataset_description",
        "recycle",
    }
)


class WorkbenchProjector:
    def __init__(
        self,
        settings,
        legacy,
        store,
        session_factory,
        runtime_catalog,
        *,
        availability_ttl=None,
        upload_rows=None,
        subscribe=True,
    ):
        self.settings = settings
        self.legacy = legacy
        self.store = store
        self.session_factory = session_factory
        self.runtime_catalog = runtime_catalog
        self.availability_ttl = (
            settings.database_availability_seconds
            if availability_ttl is None
            else availability_ttl
        )
        self.upload_rows = upload_rows
        self._lock = threading.Lock()
        self._status_lock = threading.Lock()
        self._last_success_at = None
        self._last_error = None
        self._pending = set()
        self._pending_lock = threading.Lock()
        self._wake = threading.Event()
        self._closed = threading.Event()
        self._due_batches = 0
        self._due_rows = 0
        self._due_backlog = False
        self._last_due_batch_at = None
        if subscribe:
            store.subscribe(self.changed)

    def changed(self, kind, identifier):
        if kind not in INDEX_KINDS:
            return
        with self._pending_lock:
            self._pending.add((kind, identifier))
        self._wake.set()

    def close(self):
        self._closed.set()
        self._wake.set()

    def pending_count(self):
        with self._pending_lock:
            return len(self._pending)

    def due_backlog(self):
        with self._status_lock:
            return self._due_backlog

    def status(self):
        with self._status_lock:
            return {
                "last_success_at": (
                    self._last_success_at.isoformat()
                    if self._last_success_at is not None
                    else None
                ),
                "last_error": self._last_error,
                "pending": self.pending_count(),
                "due_backlog": self._due_backlog,
                "due_batches": self._due_batches,
                "due_rows": self._due_rows,
                "last_due_batch_at": (
                    self._last_due_batch_at.isoformat()
                    if self._last_due_batch_at is not None
                    else None
                ),
            }

    def wait(self, timeout):
        self._wake.wait(timeout)
        self._wake.clear()

    def sync_once(self, *, trigger="manual"):
        with self._pending_lock:
            self._pending.clear()
        with self._lock:
            return self._sync(trigger, full=True, pending=None)

    def sync_dirty(self):
        with self._pending_lock:
            if not self._pending:
                return None
            pending = set(self._pending)
            self._pending.clear()
        with self._lock:
            try:
                return self._sync("change", full=False, pending=pending)
            except Exception:
                with self._pending_lock:
                    self._pending.update(pending)
                raise

    def sync_periodic(self, *, trigger="periodic", now=None):
        """Refresh external dataset availability without a full table scan.

        PostgreSQL authority mode already receives in-process writes through
        ``sync_dirty``. The periodic pass therefore only revalidates a bounded
        page of jobs whose filesystem availability lease expired. The legacy
        JSON compatibility backend keeps the full projection path until G6.
        """

        if getattr(self.store, "backend", None) != "postgres":
            return self.sync_once(trigger=trigger)
        with self._lock:
            synced = {
                "seen": 0,
                "changed": 0,
                "removed": 0,
                "jobs_updated": 0,
            }
            if getattr(self.settings, "runtime_role", "all") != "all":
                drift = self._drift_keys()
                if drift:
                    synced = self._sync_incremental(trigger, drift)
            refreshed = self._sync_due_availability(trigger, now=now)
            with self._status_lock:
                self._due_batches += 1
                self._due_rows += int(refreshed.get("seen", 0))
                self._due_backlog = bool(refreshed.get("batch_limited", False))
                self._last_due_batch_at = datetime.now(UTC)
            return {
                "seen": synced.get("seen", 0) + refreshed.get("seen", 0),
                "changed": synced.get("changed", 0)
                + refreshed.get("changed", 0),
                "removed": synced.get("removed", 0)
                + refreshed.get("removed", 0),
                "jobs_updated": synced.get("jobs_updated", 0)
                + refreshed.get("jobs_updated", 0),
                "batch_limited": refreshed.get("batch_limited", False),
            }

    def sync_startup(self, *, trigger="startup", now=None):
        """Recover projection drift and due availability without full reads."""

        if getattr(self.store, "backend", None) != "postgres":
            return self.sync_once(trigger=trigger)
        with self._lock:
            drift = self._drift_keys()
            synced = (
                self._sync_incremental(trigger, drift)
                if drift
                else {
                    "seen": 0,
                    "changed": 0,
                    "removed": 0,
                    "jobs_updated": 0,
                }
            )
            refreshed = self._sync_due_availability(trigger, now=now)
            with self._status_lock:
                self._due_batches += 1
                self._due_rows += int(refreshed.get("seen", 0))
                self._due_backlog = bool(refreshed.get("batch_limited", False))
                self._last_due_batch_at = datetime.now(UTC)
            return {
                "seen": synced.get("seen", 0) + refreshed.get("seen", 0),
                "changed": synced.get("changed", 0) + refreshed.get("changed", 0),
                "removed": synced.get("removed", 0) + refreshed.get("removed", 0),
                "jobs_updated": synced.get("jobs_updated", 0)
                + refreshed.get("jobs_updated", 0),
                "batch_limited": refreshed.get("batch_limited", False),
            }

    def _drift_keys(self):
        task_kinds = [
            kind
            for kind in (
                "job",
                "check",
                "annotation",
                "dataset_deletion",
            )
            if kind in TASK_DOMAIN_KINDS
        ]
        sources = [
            select(
                literal(kind).label("kind"),
                task_records.c.id.label("legacy_id"),
                task_records.c.content_hash.label("content_hash"),
                task_records.c.robot_type.label("robot_type"),
            ).where(task_records.c.kind == kind)
            for kind in task_kinds
        ]
        sources.extend(
            [
                select(
                    literal("upload").label("kind"),
                    upload_records.c.id.label("legacy_id"),
                    upload_records.c.content_hash.label("content_hash"),
                    upload_records.c.robot_type.label("robot_type"),
                ),
                select(
                    literal("recycle").label("kind"),
                    recycle_records.c.id.label("legacy_id"),
                    recycle_records.c.content_hash.label("content_hash"),
                    literal(None).label("robot_type"),
                ),
                select(
                    literal("dataset_description").label("kind"),
                    state_records.c.record_id.label("legacy_id"),
                    state_records.c.content_hash.label("content_hash"),
                    literal(None).label("robot_type"),
                ).where(state_records.c.kind == "dataset_description"),
            ]
        )
        authoritative = union_all(*sources).subquery("authoritative")
        projected = (
            select(
                sync_records.c.kind,
                sync_records.c.legacy_id,
                sync_records.c.content_hash,
                sync_records.c.robot_type,
            )
            .where(sync_records.c.kind.in_(INDEX_KINDS))
            .subquery("projected")
        )
        match = and_(
            authoritative.c.kind == projected.c.kind,
            authoritative.c.legacy_id == projected.c.legacy_id,
        )
        missing_or_changed = (
            select(authoritative.c.kind, authoritative.c.legacy_id)
            .select_from(authoritative.outerjoin(projected, match))
            .where(
                or_(
                    projected.c.legacy_id.is_(None),
                    authoritative.c.content_hash != projected.c.content_hash,
                    and_(
                        authoritative.c.robot_type.is_not(None),
                        authoritative.c.robot_type.is_distinct_from(
                            projected.c.robot_type
                        ),
                    ),
                )
            )
        )
        removed = (
            select(projected.c.kind, projected.c.legacy_id)
            .select_from(projected.outerjoin(authoritative, match))
            .where(authoritative.c.legacy_id.is_(None))
        )
        with self.session_factory() as session:
            keys = set(session.execute(missing_or_changed).all())
            keys.update(session.execute(removed).all())
        return {(str(kind), str(identifier)) for kind, identifier in keys}

    def _start_run(self, trigger):
        with self.session_factory.begin() as session:
            run_id = session.execute(
                insert(sync_runs).values(trigger=trigger).returning(sync_runs.c.id)
            ).scalar_one()
        return run_id

    def _finish_run(self, run_id, *, seen=0, changed=0, removed=0, error=None):
        values = {
            "completed_at": datetime.now(UTC),
            "records_seen": seen,
            "records_changed": changed,
            "records_removed": removed,
            "error": error,
        }
        with self.session_factory.begin() as session:
            session.execute(
                update(sync_runs).where(sync_runs.c.id == run_id).values(**values)
            )

    def _sync(self, trigger, *, full, pending):
        if not full and getattr(self.store, "backend", None) == "postgres":
            return self._sync_incremental(trigger, pending)
        run_id = self._start_run(trigger)
        try:
            with self.session_factory() as session:
                old_records = {
                    (row.kind, row.legacy_id): {
                        "robot_type": row.robot_type,
                        "content_hash": row.content_hash,
                        "payload": row.payload,
                    }
                    for row in session.execute(select(sync_records)).all()
                }
                old_jobs = {
                    row.id: dict(row._mapping)
                    for row in session.execute(select(jobs)).all()
                }
                old_uploads = {
                    row.id: dict(row._mapping)
                    for row in session.execute(select(uploads)).all()
                }
                old_descriptions = {
                    row.job_id: dict(row._mapping)
                    for row in session.execute(select(dataset_descriptions)).all()
                }
                old_statuses = {
                    row.robot_type: row.payload
                    for row in session.execute(select(robot_status)).all()
                }
                old_collections = {
                    (row.robot_type, row.id): dict(row._mapping)
                    for row in session.execute(select(collection_rows_table)).all()
                }
                old_datasets = {
                    (row.robot_type, row.kind, row.id): dict(row._mapping)
                    for row in session.execute(select(dataset_rows_table)).all()
                }
                old_deletions = {
                    row.id: dict(row._mapping)
                    for row in session.execute(select(deletion_rows_table)).all()
                }
                old_annotations = {
                    row.id: dict(row._mapping)
                    for row in session.execute(select(annotation_rows_table)).all()
                }
                old_versions = {
                    (row.kind, row.scope): row.version
                    for row in session.execute(select(sync_revisions)).all()
                }

            if full:
                rows_by_kind = self._read_all(old_records)
            else:
                rows_by_kind = self._read_dirty(old_records, pending)

            new_records = self._resolve_records(rows_by_kind)
            versions = dict(old_versions)
            changed_records = []
            removed_records = []
            for key, record in new_records.items():
                old = old_records.get(key)
                if (
                    old is not None
                    and old["content_hash"] == record["content_hash"]
                    and old["robot_type"] == record["robot_type"]
                ):
                    continue
                changed_records.append((key, record))
                self._bump_versions(versions, key[0], old, record)
            for key, old in old_records.items():
                if key not in new_records:
                    removed_records.append((key, old))
                    self._bump_versions(versions, key[0], old, None)

            now = datetime.now(UTC)
            job_rows, changed_jobs, removed_jobs, available_jobs = self._project_jobs(
                rows_by_kind["job"], new_records, old_jobs, now
            )
            changed_keys = {key for key, _record in changed_records}
            for identifier, row in job_rows.items():
                old = old_jobs.get(identifier)
                key = ("job", identifier)
                if old is None:
                    if key not in changed_keys:
                        self._bump_versions(
                            versions, "job", None, {"robot_type": row["robot_type"]}
                        )
                    continue
                old_display = old.get("display_payload") or {}
                new_display = row.get("display_payload") or {}
                visibility_changed = (
                    bool(old.get("dataset_available"))
                    != bool(row.get("dataset_available"))
                    or bool(old_display.get("dataset_available"))
                    != bool(new_display.get("dataset_available"))
                    or old_display.get("dataset_unavailable_reason")
                    != new_display.get("dataset_unavailable_reason")
                    or old_display.get("dataset_path")
                    != new_display.get("dataset_path")
                )
                if visibility_changed:
                    self._bump_versions(
                        versions,
                        "job",
                        {"robot_type": old.get("robot_type")},
                        {"robot_type": row["robot_type"]},
                    )
            upload_rows = self._project_uploads(
                rows_by_kind["upload"], new_records, old_uploads, now
            )
            description_rows = self._project_descriptions(
                rows_by_kind["dataset_description"], new_records, old_descriptions, now
            )
            status_rows = self._build_statuses(
                rows_by_kind,
                new_records,
                available_jobs,
                versions,
                old_statuses,
                now,
            )
            (
                collection_rows,
                dataset_rows,
                deletion_rows,
                annotation_rows,
            ) = self._build_listing_rows(
                rows_by_kind,
                new_records,
                job_rows,
                upload_rows,
                now,
            )

            with self.session_factory.begin() as session:
                locked = session.execute(
                    text("SELECT pg_try_advisory_xact_lock(:key)"),
                    {"key": SYNC_LOCK_KEY},
                ).scalar_one()
                if not locked:
                    raise RuntimeError("另一个 PostgreSQL 同步任务正在运行")
                for key, record in changed_records:
                    session.execute(
                        pg_insert(sync_records)
                        .values(
                            kind=key[0],
                            legacy_id=key[1],
                            robot_type=record["robot_type"],
                            content_hash=record["content_hash"],
                            payload=record["payload"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["kind", "legacy_id"],
                            set_={
                                "robot_type": record["robot_type"],
                                "content_hash": record["content_hash"],
                                "payload": record["payload"],
                                "updated_at": now,
                            },
                        )
                    )
                for key, _old in removed_records:
                    session.execute(
                        delete(sync_records).where(
                            sync_records.c.kind == key[0],
                            sync_records.c.legacy_id == key[1],
                        )
                    )
                self._replace_rows(session, jobs, job_rows, removed_jobs, old_jobs)
                self._replace_rows(
                    session, uploads, upload_rows, set(old_uploads) - set(upload_rows), old_uploads
                )
                self._replace_rows(
                    session,
                    dataset_descriptions,
                    description_rows,
                    set(old_descriptions) - set(description_rows),
                    old_descriptions,
                    key_column="job_id",
                )
                self._replace_rows(
                    session,
                    collection_rows_table,
                    collection_rows,
                    set(old_collections) - set(collection_rows),
                    old_collections,
                    key_columns=("robot_type", "id"),
                )
                self._replace_rows(
                    session,
                    dataset_rows_table,
                    dataset_rows,
                    set(old_datasets) - set(dataset_rows),
                    old_datasets,
                    key_columns=("robot_type", "kind", "id"),
                )
                self._replace_rows(
                    session,
                    deletion_rows_table,
                    deletion_rows,
                    set(old_deletions) - set(deletion_rows),
                    old_deletions,
                )
                self._replace_rows(
                    session,
                    annotation_rows_table,
                    annotation_rows,
                    set(old_annotations) - set(annotation_rows),
                    old_annotations,
                )
                for (kind, scope), version in versions.items():
                    if old_versions.get((kind, scope)) == version:
                        continue
                    session.execute(
                        pg_insert(sync_revisions)
                        .values(kind=kind, scope=scope, version=version, updated_at=now)
                        .on_conflict_do_update(
                            index_elements=["kind", "scope"],
                            set_={"version": version, "updated_at": now},
                        )
                    )
                for robot, row in status_rows.items():
                    payload = row["payload"]
                    if old_statuses.get(robot) == payload:
                        continue
                    session.execute(
                        pg_insert(robot_status)
                        .values(
                            robot_type=robot,
                            payload=payload,
                            datasets_revision=row["datasets_revision"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["robot_type"],
                            set_={
                                "payload": payload,
                                "datasets_revision": row["datasets_revision"],
                                "updated_at": now,
                            },
                        )
                    )
            seen = sum(len(rows) for rows in rows_by_kind.values())
            self._finish_run(
                run_id,
                seen=seen,
                changed=len(changed_records),
                removed=len(removed_records),
            )
            with self._status_lock:
                self._last_success_at = datetime.now(UTC)
                self._last_error = None
            return {
                "seen": seen,
                "changed": len(changed_records),
                "removed": len(removed_records),
                "jobs_updated": changed_jobs,
            }
        except Exception as exc:
            with self._status_lock:
                self._last_error = f"{type(exc).__name__}: {exc}"[:2000]
            try:
                self._finish_run(run_id, error=f"{type(exc).__name__}: {exc}"[:2000])
            except Exception:
                logger.exception("failed to record PostgreSQL sync failure")
            raise

    @staticmethod
    def _sync_key_rows(rows):
        return {
            (row.kind, row.legacy_id): {
                "robot_type": row.robot_type,
                "content_hash": row.content_hash,
                "payload": row.payload,
            }
            for row in rows
        }

    @staticmethod
    def _chunks(values, size=500):
        values = list(values)
        for index in range(0, len(values), size):
            yield values[index : index + size]

    def _store_record(self, kind, identifier):
        try:
            row = self.store.get(kind, identifier)
        except DomainError as exc:
            if exc.code == 404:
                return None
            raise
        if "id" not in row:
            row = {**row, "id": identifier}
        return row

    def _scope_rows(self, robots):
        """Load only records that resolve to the affected robot types."""

        robot_list = sorted(robots)
        rows_by_kind = {kind: {} for kind in INDEX_KINDS}
        if not robot_list:
            return rows_by_kind
        with self.session_factory() as session:
            task_kinds = [
                kind
                for kind in ("job", "dataset_deletion", "check", "annotation")
                if kind in INDEX_KINDS and kind in TASK_DOMAIN_KINDS
            ]
            if task_kinds:
                task_rows = session.execute(
                    select(task_records).where(
                        task_records.c.kind.in_(task_kinds),
                        task_records.c.robot_type.in_(robot_list),
                    )
                ).mappings().all()
                for row in task_rows:
                    rows_by_kind[row["kind"]][row["id"]] = deserialize_task_row(
                        row, with_id=True
                    )
            upload_rows = session.execute(
                select(upload_records).where(
                    upload_records.c.robot_type.in_(robot_list)
                )
            ).mappings().all()
            for row in upload_rows:
                rows_by_kind["upload"][row["id"]] = deserialize_upload_row(row)
            job_ids = list(rows_by_kind["job"])
            job_id_subquery = select(task_records.c.id).where(
                task_records.c.kind == "job"
            )
            child_kinds = [
                kind
                for kind in ("check", "annotation")
                if kind in task_kinds
            ]
            if child_kinds:
                orphan_condition = or_(
                    task_records.c.job_id.is_(None),
                    ~task_records.c.job_id.in_(job_id_subquery),
                )
                parent_condition = (
                    task_records.c.job_id.in_(job_ids)
                    if job_ids
                    else false()
                )
                orphan_rows = session.execute(
                    select(task_records).where(
                        task_records.c.kind.in_(child_kinds),
                        task_records.c.robot_type == UNKNOWN_ROBOT,
                        or_(parent_condition, orphan_condition),
                    )
                ).mappings().all()
                for row in orphan_rows:
                    rows_by_kind[row["kind"]][row["id"]] = deserialize_task_row(
                        row, with_id=True
                    )
            owner = func.coalesce(
                func.nullif(state_records.c.payload["robot_type"].astext, ""),
                func.nullif(
                    state_records.c.payload["profile"]["robot_type"].astext, ""
                ),
                UNKNOWN_ROBOT,
            )
            if "dataset_description" in INDEX_KINDS:
                raw_job = state_records.c.payload["job_id"].astext
                parent = func.coalesce(
                    func.nullif(raw_job, ""), state_records.c.record_id
                )
                parent_condition = parent.in_(job_ids) if job_ids else false()
                orphan_condition = or_(
                    parent.is_(None),
                    ~parent.in_(job_id_subquery),
                )
                statement = select(
                    state_records.c.record_id, state_records.c.payload
                ).where(
                    state_records.c.kind == "dataset_description",
                    or_(
                        owner.in_(robot_list),
                        and_(
                            owner == UNKNOWN_ROBOT,
                            or_(parent_condition, orphan_condition),
                        ),
                    ),
                )
                for identifier, payload in session.execute(statement).all():
                    rows_by_kind["dataset_description"][identifier] = dict(payload)
        return rows_by_kind

    def _load_scoped_projection(self, robots, description_ids):
        robot_list = sorted(robots)
        with self.session_factory() as session:
            def by_robot(table):
                if not robot_list:
                    return {}
                rows = session.execute(
                    select(table).where(table.c.robot_type.in_(robot_list))
                ).all()
                if table is collection_rows_table:
                    return {
                        (row.robot_type, row.id): dict(row._mapping)
                        for row in rows
                    }
                if table is dataset_rows_table:
                    return {
                        (row.robot_type, row.kind, row.id): dict(row._mapping)
                        for row in rows
                    }
                return {row.id: dict(row._mapping) for row in rows}

            old_jobs = by_robot(jobs)
            old_uploads = by_robot(uploads)
            old_collections = by_robot(collection_rows_table)
            old_datasets = by_robot(dataset_rows_table)
            old_deletions = by_robot(deletion_rows_table)
            old_annotations = by_robot(annotation_rows_table)
            old_descriptions = {}
            for chunk in self._chunks(description_ids):
                rows = session.execute(
                    select(dataset_descriptions).where(
                        dataset_descriptions.c.job_id.in_(chunk)
                    )
                ).all()
                for row in rows:
                    old_descriptions[row.job_id] = dict(row._mapping)
            old_status_maps = {
                row.robot_type: dict(row._mapping)
                for row in session.execute(select(robot_status)).all()
            }
        return {
            "jobs": old_jobs,
            "uploads": old_uploads,
            "collections": old_collections,
            "datasets": old_datasets,
            "deletions": old_deletions,
            "annotations": old_annotations,
            "descriptions": old_descriptions,
            "statuses": old_status_maps,
        }

    def _load_jobs_by_ids(self, identifiers):
        rows = {}
        with self.session_factory() as session:
            for chunk in self._chunks(sorted(set(identifiers))):
                task_rows = session.execute(
                    select(task_records).where(
                        task_records.c.kind == "job",
                        task_records.c.id.in_(chunk),
                    )
                ).mappings().all()
                for row in task_rows:
                    rows[row["id"]] = deserialize_task_row(row, with_id=True)
        return rows

    def _load_upload_records_by_ids(self, identifiers):
        rows = {}
        with self.session_factory() as session:
            for chunk in self._chunks(sorted(set(identifiers))):
                records = session.execute(
                    select(upload_records).where(upload_records.c.id.in_(chunk))
                ).mappings().all()
                for row in records:
                    rows[row["id"]] = deserialize_upload_row(row)
        return rows

    def _load_upload_group_members(self, group_keys):
        identifiers = set()
        collections_by_robot = {}
        for robot, collection_id in group_keys:
            if collection_id.startswith("unavailable-"):
                identifiers.add(collection_id.removeprefix("unavailable-"))
            else:
                collections_by_robot.setdefault(robot, set()).add(collection_id)
        with self.session_factory() as session:
            for robot, collection_ids in collections_by_robot.items():
                for chunk in self._chunks(sorted(collection_ids)):
                    identifiers.update(
                        session.execute(
                            select(upload_records.c.id).where(
                                upload_records.c.robot_type == robot,
                                upload_records.c.collection_id.in_(chunk),
                            )
                        ).scalars()
                    )
        return self._load_upload_records_by_ids(identifiers)

    def _statuses_for_robots(self, session, robots, versions, now):
        """Rebuild robot aggregates from minimal projection metadata only."""

        robot_list = sorted(
            robot for robot in set(robots or ()) if isinstance(robot, str)
        )
        if not robot_list:
            return {}
        payload = sync_records.c.payload
        rows_by_kind = {
            "job": {},
            "upload": {},
            "annotation": {},
            "check": {},
        }
        new_records = {}

        job_rows = session.execute(
            select(
                sync_records.c.legacy_id,
                sync_records.c.robot_type,
                payload["state"].astext.label("state"),
                payload["operation"].astext.label("operation"),
                payload["in_place"].label("in_place"),
                payload["dataset_ready"].label("dataset_ready"),
                payload["dataset_path"].astext.label("dataset_path"),
                payload["created_at"].label("created_at"),
                payload["stage"].astext.label("stage"),
                payload["progress"].label("progress"),
                payload["error"].astext.label("error"),
                payload["started_at"].label("started_at"),
                payload["finished_at"].label("finished_at"),
                payload["dataset_name"].astext.label("dataset_name"),
            ).where(
                sync_records.c.kind == "job",
                sync_records.c.robot_type.in_(robot_list),
            )
        ).mappings()
        for row in job_rows:
            identifier = row["legacy_id"]
            created_at = row["created_at"]
            rows_by_kind["job"][identifier] = {
                "id": identifier,
                "robot_type": row["robot_type"],
                "state": row["state"] or "",
                "operation": row["operation"],
                "in_place": row["in_place"],
                "dataset_ready": row["dataset_ready"],
                "dataset_path": row["dataset_path"],
                "created_at": created_at
                if type(created_at) in (int, float)
                else 0,
                "stage": row["stage"],
                "progress": row["progress"],
                "error": row["error"],
                "started_at": row["started_at"],
                "finished_at": row["finished_at"],
                "dataset_name": row["dataset_name"],
            }
            new_records[("job", identifier)] = {"robot_type": row["robot_type"]}

        upload_rows = session.execute(
            select(
                sync_records.c.legacy_id,
                sync_records.c.robot_type,
                payload["state"].astext.label("state"),
                payload["collection_id"].astext.label("collection_id"),
            ).where(
                sync_records.c.kind == "upload",
                sync_records.c.robot_type.in_(robot_list),
            )
        ).mappings()
        for row in upload_rows:
            identifier = row["legacy_id"]
            rows_by_kind["upload"][identifier] = {
                "id": identifier,
                "robot_type": row["robot_type"],
                "state": row["state"] or "",
                "collection_id": row["collection_id"],
            }
            new_records[("upload", identifier)] = {
                "robot_type": row["robot_type"]
            }

        for kind, table in (
            ("annotation", rows_by_kind["annotation"]),
            ("check", rows_by_kind["check"]),
        ):
            child_rows = session.execute(
                select(
                    sync_records.c.legacy_id,
                    sync_records.c.robot_type,
                    payload["state"].astext.label("state"),
                    payload["created_at"].label("created_at"),
                ).where(
                    sync_records.c.kind == kind,
                    sync_records.c.robot_type.in_(robot_list),
                )
            ).mappings().all()
            child_rows.sort(
                key=lambda row: (
                    row["created_at"]
                    if type(row["created_at"]) in (int, float)
                    else 0,
                    row["legacy_id"],
                ),
                reverse=True,
            )
            for row in child_rows:
                identifier = row["legacy_id"]
                table[identifier] = {
                    "id": identifier,
                    "robot_type": row["robot_type"],
                    "state": row["state"] or "",
                }
                new_records[(kind, identifier)] = {
                    "robot_type": row["robot_type"]
                }

        available = {
            identifier: bool(value)
            for identifier, value in session.execute(
                select(jobs.c.id, jobs.c.dataset_available).where(
                    jobs.c.robot_type.in_(robot_list)
                )
            ).all()
        }
        return self._build_statuses(
            rows_by_kind,
            new_records,
            available,
            versions,
            {},
            now,
            target_robots=set(robot_list),
        )

    @staticmethod
    def _upsert_status_rows(session, rows, now):
        existing = {
            row.robot_type: row
            for row in session.execute(
                select(robot_status).where(
                    robot_status.c.robot_type.in_(sorted(rows))
                )
            ).all()
        }
        for robot, row in rows.items():
            old = existing.get(robot)
            if (
                old is not None
                and old.payload == row["payload"]
                and old.datasets_revision == row["datasets_revision"]
            ):
                continue
            session.execute(
                pg_insert(robot_status)
                .values(
                    robot_type=robot,
                    payload=row["payload"],
                    datasets_revision=row["datasets_revision"],
                    updated_at=now,
                )
                .on_conflict_do_update(
                    index_elements=["robot_type"],
                    set_={
                        "payload": row["payload"],
                        "datasets_revision": row["datasets_revision"],
                        "updated_at": now,
                    },
                )
            )

    def _sync_leaf_records(self, trigger, pending):
        """Apply non-structural record changes without loading robot slices."""

        run_id = self._start_run(trigger)
        try:
            now = datetime.now(UTC)
            with self.session_factory() as session:
                old_versions = {
                    (row.kind, row.scope): row.version
                    for row in session.execute(select(sync_revisions)).all()
                }
                old_rows = session.execute(
                    select(sync_records).where(
                        tuple_(
                            sync_records.c.kind,
                            sync_records.c.legacy_id,
                        ).in_(sorted(pending))
                    )
                ).all()
                description_ids = [
                    identifier
                    for kind, identifier in pending
                    if kind == "dataset_description"
                ]
                annotation_ids = [
                    identifier
                    for kind, identifier in pending
                    if kind == "annotation"
                ]
                deletion_ids = [
                    identifier
                    for kind, identifier in pending
                    if kind == "dataset_deletion"
                ]
                old_descriptions = (
                    {
                        row.job_id: dict(row._mapping)
                        for row in session.execute(
                            select(dataset_descriptions).where(
                                dataset_descriptions.c.job_id.in_(description_ids)
                            )
                        ).all()
                    }
                    if description_ids
                    else {}
                )
                old_annotations = (
                    {
                        row.id: dict(row._mapping)
                        for row in session.execute(
                            select(annotation_rows_table).where(
                                annotation_rows_table.c.id.in_(annotation_ids)
                            )
                        ).all()
                    }
                    if annotation_ids
                    else {}
                )
                old_deletions = (
                    {
                        row.id: dict(row._mapping)
                        for row in session.execute(
                            select(deletion_rows_table).where(
                                deletion_rows_table.c.id.in_(deletion_ids)
                            )
                        ).all()
                    }
                    if deletion_ids
                    else {}
                )
            versions = dict(old_versions)
            old_records = self._sync_key_rows(old_rows)
            parent_robots = {}

            def resolve(kind, identifier):
                row = self._store_record(kind, identifier)
                if row is None:
                    return None, None
                job_id = row.get("job_id")
                if not job_id and kind == "dataset_description":
                    job_id = identifier
                if job_id and job_id not in parent_robots:
                    parent = self._store_record("job", job_id)
                    parent_robots[job_id] = (
                        record_robot(parent) if parent is not None else UNKNOWN_ROBOT
                    )
                robot = self._resolve_robot(kind, row, parent_robots)
                return row, {
                    "robot_type": robot,
                    "content_hash": digest(row),
                    "payload": row,
                }

            changed_records = []
            removed_records = []
            current = {}
            for kind, identifier in sorted(pending):
                row, record = resolve(kind, identifier)
                key = (kind, identifier)
                old = old_records.get(key)
                if row is None:
                    if old is not None:
                        removed_records.append((key, old))
                        self._bump_versions(versions, kind, old, None)
                    continue
                current[key] = (row, record)
                if (
                    old is None
                    or old["content_hash"] != record["content_hash"]
                    or old["robot_type"] != record["robot_type"]
                ):
                    changed_records.append((key, record))
                    self._bump_versions(versions, kind, old, record)

            description_rows = {}
            annotation_rows = {}
            deletion_rows = {}
            affected_robots = set()
            for key, old in old_records.items():
                if old.get("robot_type"):
                    affected_robots.add(old["robot_type"])
            for key, (row, record) in current.items():
                kind, identifier = key
                if record.get("robot_type"):
                    affected_robots.add(record["robot_type"])
                if kind == "dataset_description":
                    revision = row.get("revision")
                    description_rows[identifier] = {
                        "job_id": identifier,
                        "description": row.get("description", "") or "",
                        "source_revision": (
                            None if revision is None else str(revision)
                        ),
                        "content_hash": record["content_hash"],
                        "updated_at": now,
                    }
                elif kind == "annotation":
                    raw = {**row, "id": identifier}
                    annotation_rows[identifier] = {
                        "id": identifier,
                        "robot_type": record["robot_type"],
                        "job_id": row.get("job_id"),
                        "state": row.get("state"),
                        "created_at": self._created_at(raw),
                        "search_text": self._listing_search(raw),
                        "payload": raw,
                        "updated_at": now,
                    }
                elif kind == "dataset_deletion":
                    fields = (
                        "id",
                        "state",
                        "created_at",
                        "finished_at",
                        "dataset_name",
                        "robot_type",
                        "kind",
                        "error",
                    )
                    payload = {field: row.get(field) for field in fields}
                    payload["id"] = identifier
                    deletion_rows[identifier] = {
                        "id": identifier,
                        "robot_type": record["robot_type"],
                        "created_at": self._created_at(row),
                        "payload": payload,
                        "updated_at": now,
                    }

            with self.session_factory.begin() as session:
                locked = session.execute(
                    text("SELECT pg_try_advisory_xact_lock(:key)"),
                    {"key": SYNC_LOCK_KEY},
                ).scalar_one()
                if not locked:
                    raise RuntimeError("另一个 PostgreSQL 同步任务正在运行")
                for key, record in changed_records:
                    session.execute(
                        pg_insert(sync_records)
                        .values(
                            kind=key[0],
                            legacy_id=key[1],
                            robot_type=record["robot_type"],
                            content_hash=record["content_hash"],
                            payload=record["payload"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["kind", "legacy_id"],
                            set_={
                                "robot_type": record["robot_type"],
                                "content_hash": record["content_hash"],
                                "payload": record["payload"],
                                "updated_at": now,
                            },
                        )
                    )
                for key, _old in removed_records:
                    session.execute(
                        delete(sync_records).where(
                            sync_records.c.kind == key[0],
                            sync_records.c.legacy_id == key[1],
                        )
                    )
                if description_ids:
                    self._replace_rows(
                        session,
                        dataset_descriptions,
                        description_rows,
                        set(old_descriptions) - set(description_rows),
                        old_descriptions,
                        key_column="job_id",
                    )
                if annotation_ids:
                    self._replace_rows(
                        session,
                        annotation_rows_table,
                        annotation_rows,
                        set(old_annotations) - set(annotation_rows),
                        old_annotations,
                    )
                if deletion_ids:
                    self._replace_rows(
                        session,
                        deletion_rows_table,
                        deletion_rows,
                        set(old_deletions) - set(deletion_rows),
                        old_deletions,
                    )
                for (kind, scope), version in versions.items():
                    if old_versions.get((kind, scope)) == version:
                        continue
                    session.execute(
                        pg_insert(sync_revisions)
                        .values(kind=kind, scope=scope, version=version, updated_at=now)
                        .on_conflict_do_update(
                            index_elements=["kind", "scope"],
                            set_={"version": version, "updated_at": now},
                        )
                    )
                statuses = self._statuses_for_robots(
                    session, affected_robots, versions, now
                )
                self._upsert_status_rows(session, statuses, now)
                recycle_version = versions.get(("recycle", ALL_SCOPE))
                if (
                    recycle_version is not None
                    and old_versions.get(("recycle", ALL_SCOPE)) != recycle_version
                ):
                    recycled = {}
                    for row in session.execute(select(robot_status)).all():
                        if row.robot_type in statuses:
                            continue
                        status_payload = copy.deepcopy(row.payload)
                        status_payload.setdefault("revisions", {})[
                            "recycle"
                        ] = recycle_version
                        recycled[row.robot_type] = {
                            "payload": status_payload,
                            "datasets_revision": row.datasets_revision,
                        }
                    self._upsert_status_rows(session, recycled, now)
            seen = sum(
                1 for kind, _identifier in pending if kind != "recycle"
            )
            self._finish_run(
                run_id,
                seen=seen,
                changed=len(changed_records),
                removed=len(removed_records),
            )
            with self._status_lock:
                self._last_success_at = datetime.now(UTC)
                self._last_error = None
            return {
                "seen": seen,
                "changed": len(changed_records),
                "removed": len(removed_records),
                "jobs_updated": 0,
            }
        except Exception as exc:
            with self._status_lock:
                self._last_error = f"{type(exc).__name__}: {exc}"[:2000]
            try:
                self._finish_run(run_id, error=f"{type(exc).__name__}: {exc}"[:2000])
            except Exception:
                logger.exception("failed to record PostgreSQL leaf sync failure")
            raise

    def _sync_job_records(self, trigger, pending_jobs):
        """Project changed jobs and their dependent children only."""

        run_id = self._start_run(trigger)
        try:
            now = datetime.now(UTC)
            job_ids = sorted(
                {
                    identifier
                    for kind, identifier in pending_jobs
                    if kind == "job"
                }
            )
            with self.session_factory() as session:
                old_versions = {
                    (row.kind, row.scope): row.version
                    for row in session.execute(select(sync_revisions)).all()
                }
                old_job_rows = session.execute(
                    select(sync_records).where(
                        sync_records.c.kind == "job",
                        sync_records.c.legacy_id.in_(job_ids),
                    )
                ).all()
                old_jobs = {
                    row.id: dict(row._mapping)
                    for row in session.execute(
                        select(jobs).where(jobs.c.id.in_(job_ids))
                    ).all()
                }
                dependent_ids = {"annotation": set(), "check": set()}
                for chunk in self._chunks(job_ids):
                    for kind in ("annotation", "check"):
                        if kind not in INDEX_KINDS:
                            continue
                        dependent_ids[kind].update(
                            session.execute(
                                select(task_records.c.id).where(
                                    task_records.c.kind == kind,
                                    task_records.c.robot_type == UNKNOWN_ROBOT,
                                    task_records.c.job_id.in_(chunk),
                                )
                            ).scalars()
                        )
                    parent = func.coalesce(
                        func.nullif(
                            state_records.c.payload["job_id"].astext, ""
                        ),
                        state_records.c.record_id,
                    )
                    dependent_ids["dataset_description"] = dependent_ids.get(
                        "dataset_description", set()
                    ) | set(
                        session.execute(
                            select(state_records.c.record_id).where(
                                state_records.c.kind == "dataset_description",
                                parent.in_(chunk),
                            )
                        ).scalars()
                    )
            old_records = self._sync_key_rows(old_job_rows)
            raw_jobs = self._load_jobs_by_ids(job_ids)
            job_robots = {
                identifier: record_robot(row)
                for identifier, row in raw_jobs.items()
            }
            new_records = {}
            for identifier, row in raw_jobs.items():
                new_records[("job", identifier)] = {
                    "robot_type": job_robots[identifier],
                    "content_hash": digest(row),
                    "payload": row,
                }

            dependent_keys = {
                (kind, identifier)
                for kind, identifiers in dependent_ids.items()
                for identifier in identifiers
            }
            dependent_old = {}
            if dependent_keys:
                with self.session_factory() as session:
                    rows = session.execute(
                        select(sync_records).where(
                            tuple_(
                                sync_records.c.kind,
                                sync_records.c.legacy_id,
                            ).in_(sorted(dependent_keys))
                        )
                    ).all()
                dependent_old = self._sync_key_rows(rows)
            old_records.update(dependent_old)

            raw_dependents = {}
            for key in sorted(dependent_keys):
                row = self._store_record(*key)
                if row is None:
                    continue
                raw_dependents[key] = row
                new_records[key] = {
                    "robot_type": self._resolve_robot(
                        key[0], row, job_robots
                    ),
                    "content_hash": digest(row),
                    "payload": row,
                }

            versions = dict(old_versions)
            changed_records = []
            removed_records = []
            for key, record in new_records.items():
                old = old_records.get(key)
                if (
                    old is not None
                    and old["content_hash"] == record["content_hash"]
                    and old["robot_type"] == record["robot_type"]
                ):
                    continue
                changed_records.append((key, record))
                self._bump_versions(versions, key[0], old, record)
            for key, old in old_records.items():
                if key not in new_records:
                    removed_records.append((key, old))
                    self._bump_versions(versions, key[0], old, None)

            job_records = {
                key: record
                for key, record in new_records.items()
                if key[0] == "job"
            }
            job_rows, changed_jobs, removed_jobs, available_jobs = self._project_jobs(
                raw_jobs, job_records, old_jobs, now
            )
            changed_keys = {key for key, _record in changed_records}
            for identifier, row in job_rows.items():
                old_job = old_jobs.get(identifier)
                key = ("job", identifier)
                if old_job is None:
                    if key not in changed_keys:
                        self._bump_versions(
                            versions, "job", None, {"robot_type": row["robot_type"]}
                        )
                    continue
                old_display = old_job.get("display_payload") or {}
                new_display = row.get("display_payload") or {}
                visibility_changed = (
                    bool(old_job.get("dataset_available"))
                    != bool(row.get("dataset_available"))
                    or bool(old_display.get("dataset_available"))
                    != bool(new_display.get("dataset_available"))
                    or old_display.get("dataset_unavailable_reason")
                    != new_display.get("dataset_unavailable_reason")
                    or old_display.get("dataset_path") != new_display.get("dataset_path")
                )
                if visibility_changed:
                    self._bump_versions(
                        versions,
                        "job",
                        {"robot_type": old_job.get("robot_type")},
                        {"robot_type": row["robot_type"]},
                    )

            affected_robots = {
                row.get("robot_type") for row in old_jobs.values()
            }
            affected_robots.update(
                record["robot_type"]
                for key, record in old_records.items()
                if key[0] in {"job", "annotation", "check", "dataset_description"}
                and record.get("robot_type")
            )
            affected_robots.update(
                record["robot_type"]
                for key, record in new_records.items()
                if key[0] in {"job", "annotation", "check", "dataset_description"}
                and record.get("robot_type")
            )

            job_changed_ids = {
                identifier
                for (kind, identifier), _record in changed_records
                if kind == "job"
            }
            job_changed_ids.update(removed_jobs)
            job_changed_ids.update(set(job_rows) - set(old_jobs))
            job_changed_ids.update(
                identifier
                for (kind, identifier) in removed_records
                if kind == "job"
            )
            job_changed_ids = {
                identifier
                for identifier in job_changed_ids
                if identifier in raw_jobs or identifier in old_jobs
            }

            annotation_ids = sorted(dependent_ids.get("annotation", ()))
            description_ids = sorted(dependent_ids.get("dataset_description", ()))
            old_annotations = {}
            old_descriptions = {}
            with self.session_factory() as session:
                if annotation_ids:
                    old_annotations = {
                        row.id: dict(row._mapping)
                        for row in session.execute(
                            select(annotation_rows_table).where(
                                annotation_rows_table.c.id.in_(annotation_ids)
                            )
                        ).all()
                    }
                if description_ids:
                    old_descriptions = {
                        row.job_id: dict(row._mapping)
                        for row in session.execute(
                            select(dataset_descriptions).where(
                                dataset_descriptions.c.job_id.in_(description_ids)
                            )
                        ).all()
                    }

            annotation_rows = {}
            description_rows = {}
            for (kind, identifier), row in raw_dependents.items():
                record = new_records[(kind, identifier)]
                if kind == "annotation":
                    raw = {**row, "id": identifier}
                    annotation_rows[identifier] = {
                        "id": identifier,
                        "robot_type": record["robot_type"],
                        "job_id": row.get("job_id"),
                        "state": row.get("state"),
                        "created_at": self._created_at(raw),
                        "search_text": self._listing_search(raw),
                        "payload": raw,
                        "updated_at": now,
                    }
                elif kind == "dataset_description":
                    revision = row.get("revision")
                    description_rows[identifier] = {
                        "job_id": identifier,
                        "description": row.get("description", "") or "",
                        "source_revision": (
                            None if revision is None else str(revision)
                        ),
                        "content_hash": record["content_hash"],
                        "updated_at": now,
                    }

            with self.session_factory.begin() as session:
                locked = session.execute(
                    text("SELECT pg_try_advisory_xact_lock(:key)"),
                    {"key": SYNC_LOCK_KEY},
                ).scalar_one()
                if not locked:
                    raise RuntimeError("另一个 PostgreSQL 同步任务正在运行")
                for key, record in changed_records:
                    session.execute(
                        pg_insert(sync_records)
                        .values(
                            kind=key[0],
                            legacy_id=key[1],
                            robot_type=record["robot_type"],
                            content_hash=record["content_hash"],
                            payload=record["payload"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["kind", "legacy_id"],
                            set_={
                                "robot_type": record["robot_type"],
                                "content_hash": record["content_hash"],
                                "payload": record["payload"],
                                "updated_at": now,
                            },
                        )
                    )
                for key, _old in removed_records:
                    session.execute(
                        delete(sync_records).where(
                            sync_records.c.kind == key[0],
                            sync_records.c.legacy_id == key[1],
                        )
                    )
                self._replace_rows(session, jobs, job_rows, removed_jobs, old_jobs)

                for identifier in job_changed_ids:
                    old_job = old_jobs.get(identifier)
                    old_robot = old_job.get("robot_type") if old_job else None
                    if not old_robot:
                        old_record = old_records.get(("job", identifier))
                        old_robot = old_record["robot_type"] if old_record else None
                    if old_robot:
                        session.execute(
                            delete(dataset_rows_table).where(
                                dataset_rows_table.c.robot_type == old_robot,
                                dataset_rows_table.c.kind == "result",
                                dataset_rows_table.c.id == identifier,
                            )
                        )
                for identifier in job_changed_ids:
                    raw = raw_jobs.get(identifier)
                    projected = job_rows.get(identifier)
                    if raw is None or projected is None:
                        continue
                    built = self._result_dataset_row(
                        identifier, raw, projected, now
                    )
                    if built is None:
                        continue
                    robot, row = built
                    self._replace_rows(
                        session,
                        dataset_rows_table,
                        {(robot, "result", identifier): row},
                        set(),
                        {},
                        key_columns=("robot_type", "kind", "id"),
                    )
                if annotation_ids:
                    self._replace_rows(
                        session,
                        annotation_rows_table,
                        annotation_rows,
                        set(old_annotations) - set(annotation_rows),
                        old_annotations,
                    )
                if description_ids:
                    self._replace_rows(
                        session,
                        dataset_descriptions,
                        description_rows,
                        set(old_descriptions) - set(description_rows),
                        old_descriptions,
                        key_column="job_id",
                    )
                for (kind, scope), version in versions.items():
                    if old_versions.get((kind, scope)) == version:
                        continue
                    session.execute(
                        pg_insert(sync_revisions)
                        .values(kind=kind, scope=scope, version=version, updated_at=now)
                        .on_conflict_do_update(
                            index_elements=["kind", "scope"],
                            set_={"version": version, "updated_at": now},
                        )
                    )
                statuses = self._statuses_for_robots(
                    session, affected_robots, versions, now
                )
                self._upsert_status_rows(session, statuses, now)

            seen = len(raw_jobs) + len(raw_dependents)
            self._finish_run(
                run_id,
                seen=seen,
                changed=len(changed_records),
                removed=len(removed_records),
            )
            with self._status_lock:
                self._last_success_at = datetime.now(UTC)
                self._last_error = None
            return {
                "seen": seen,
                "changed": len(changed_records),
                "removed": len(removed_records),
                "jobs_updated": changed_jobs,
            }
        except Exception as exc:
            with self._status_lock:
                self._last_error = f"{type(exc).__name__}: {exc}"[:2000]
            try:
                self._finish_run(run_id, error=f"{type(exc).__name__}: {exc}"[:2000])
            except Exception:
                logger.exception("failed to record PostgreSQL job sync failure")
            raise

    def _sync_upload_records(self, trigger, pending_uploads):
        """Project changed uploads and only their affected collection groups."""

        run_id = self._start_run(trigger)
        try:
            now = datetime.now(UTC)
            upload_ids = sorted(
                {
                    identifier
                    for kind, identifier in pending_uploads
                    if kind == "upload"
                }
            )
            with self.session_factory() as session:
                old_versions = {
                    (row.kind, row.scope): row.version
                    for row in session.execute(select(sync_revisions)).all()
                }
                old_sync_rows = session.execute(
                    select(sync_records).where(
                        sync_records.c.kind == "upload",
                        sync_records.c.legacy_id.in_(upload_ids),
                    )
                ).all()
                old_uploads = {
                    row.id: dict(row._mapping)
                    for row in session.execute(
                        select(uploads).where(uploads.c.id.in_(upload_ids))
                    ).all()
                }
            old_records = self._sync_key_rows(old_sync_rows)
            raw_uploads = self._load_upload_records_by_ids(upload_ids)
            versions = dict(old_versions)
            new_records = {}
            for identifier, row in raw_uploads.items():
                new_records[("upload", identifier)] = {
                    "robot_type": self._resolve_robot("upload", row, {}),
                    "content_hash": digest(row),
                    "payload": row,
                }

            changed_records = []
            removed_records = []
            for key, record in new_records.items():
                old = old_records.get(key)
                if (
                    old is not None
                    and old["content_hash"] == record["content_hash"]
                    and old["robot_type"] == record["robot_type"]
                ):
                    continue
                changed_records.append((key, record))
                self._bump_versions(versions, "upload", old, record)
            for key, old in old_records.items():
                if key not in new_records:
                    removed_records.append((key, old))
                    self._bump_versions(versions, "upload", old, None)

            pending_projections = self._project_uploads(
                raw_uploads, new_records, {}, now
            )
            affected_groups = set()
            for identifier in upload_ids:
                old_upload = old_uploads.get(identifier)
                if old_upload is not None:
                    collection_id = old_upload.get("collection_id")
                    affected_groups.add(
                        (
                            old_upload["robot_type"],
                            collection_id
                            if collection_id
                            else "unavailable-" + identifier,
                        )
                    )
                old_record = old_records.get(("upload", identifier))
                if old_upload is None and old_record is not None:
                    collection_id = old_record["payload"].get("collection_id")
                    affected_groups.add(
                        (
                            old_record["robot_type"],
                            collection_id
                            if collection_id
                            else "unavailable-" + identifier,
                        )
                    )
                projected = pending_projections.get(identifier)
                if projected is not None:
                    collection_id = projected.get("collection_id")
                    affected_groups.add(
                        (
                            projected["robot_type"],
                            collection_id
                            if collection_id
                            else "unavailable-" + identifier,
                        )
                    )

            members = self._load_upload_group_members(affected_groups)
            member_records = {}
            for identifier, row in members.items():
                record = new_records.get(("upload", identifier))
                if record is None:
                    record = {
                        "robot_type": self._resolve_robot("upload", row, {}),
                        "content_hash": digest(row),
                        "payload": row,
                    }
                member_records[("upload", identifier)] = record
            member_projections = self._project_uploads(
                members,
                member_records,
                {
                    identifier: projected
                    for identifier, projected in pending_projections.items()
                },
                now,
            )

            grouped_uploads = {}
            grouped_records = {}
            grouped_projections = {}
            for identifier, row in members.items():
                record = member_records[("upload", identifier)]
                projected = member_projections.get(identifier, {})
                collection_id = projected.get("collection_id")
                group_key = (
                    record["robot_type"],
                    collection_id
                    if collection_id
                    else "unavailable-" + identifier,
                )
                if group_key not in affected_groups:
                    continue
                grouped_uploads[identifier] = row
                grouped_records[("upload", identifier)] = record
                if identifier in member_projections:
                    grouped_projections[identifier] = member_projections[identifier]

            rows_by_kind = {kind: {} for kind in INDEX_KINDS}
            rows_by_kind["upload"] = grouped_uploads
            (
                collection_rows,
                dataset_rows,
                _deletions,
                _annotations,
            ) = self._build_listing_rows(
                rows_by_kind,
                grouped_records,
                {},
                grouped_projections,
                now,
            )

            old_collections = {}
            old_datasets = {}
            with self.session_factory() as session:
                for robot, collection_id in sorted(affected_groups):
                    row = session.execute(
                        select(collection_rows_table).where(
                            collection_rows_table.c.robot_type == robot,
                            collection_rows_table.c.id == collection_id,
                        )
                    ).first()
                    if row is not None:
                        old_collections[(robot, collection_id)] = dict(
                            row._mapping
                        )
                    row = session.execute(
                        select(dataset_rows_table).where(
                            dataset_rows_table.c.robot_type == robot,
                            dataset_rows_table.c.kind == "raw",
                            dataset_rows_table.c.id == collection_id,
                        )
                    ).first()
                    if row is not None:
                        old_datasets[(robot, "raw", collection_id)] = dict(
                            row._mapping
                        )

            affected_robots = {
                row.get("robot_type") for row in old_uploads.values()
            }
            affected_robots.update(
                record["robot_type"]
                for record in old_records.values()
                if record.get("robot_type")
            )
            affected_robots.update(
                record["robot_type"]
                for record in member_records.values()
                if record.get("robot_type")
            )
            affected_robots.update(
                projected.get("robot_type")
                for projected in pending_projections.values()
                if projected.get("robot_type")
            )

            pending_upload_rows = {
                identifier: projected
                for identifier, projected in pending_projections.items()
            }
            with self.session_factory.begin() as session:
                locked = session.execute(
                    text("SELECT pg_try_advisory_xact_lock(:key)"),
                    {"key": SYNC_LOCK_KEY},
                ).scalar_one()
                if not locked:
                    raise RuntimeError("另一个 PostgreSQL 同步任务正在运行")
                for key, record in changed_records:
                    session.execute(
                        pg_insert(sync_records)
                        .values(
                            kind=key[0],
                            legacy_id=key[1],
                            robot_type=record["robot_type"],
                            content_hash=record["content_hash"],
                            payload=record["payload"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["kind", "legacy_id"],
                            set_={
                                "robot_type": record["robot_type"],
                                "content_hash": record["content_hash"],
                                "payload": record["payload"],
                                "updated_at": now,
                            },
                        )
                    )
                for key, _old in removed_records:
                    session.execute(
                        delete(sync_records).where(
                            sync_records.c.kind == key[0],
                            sync_records.c.legacy_id == key[1],
                        )
                    )
                self._replace_rows(
                    session,
                    uploads,
                    pending_upload_rows,
                    set(old_uploads) - set(pending_upload_rows),
                    old_uploads,
                )
                self._replace_rows(
                    session,
                    collection_rows_table,
                    collection_rows,
                    set(old_collections) - set(collection_rows),
                    old_collections,
                    key_columns=("robot_type", "id"),
                )
                self._replace_rows(
                    session,
                    dataset_rows_table,
                    dataset_rows,
                    set(old_datasets) - set(dataset_rows),
                    old_datasets,
                    key_columns=("robot_type", "kind", "id"),
                )
                for (kind, scope), version in versions.items():
                    if old_versions.get((kind, scope)) == version:
                        continue
                    session.execute(
                        pg_insert(sync_revisions)
                        .values(kind=kind, scope=scope, version=version, updated_at=now)
                        .on_conflict_do_update(
                            index_elements=["kind", "scope"],
                            set_={"version": version, "updated_at": now},
                        )
                    )
                statuses = self._statuses_for_robots(
                    session, affected_robots, versions, now
                )
                self._upsert_status_rows(session, statuses, now)

            self._finish_run(
                run_id,
                seen=len(upload_ids),
                changed=len(changed_records),
                removed=len(removed_records),
            )
            with self._status_lock:
                self._last_success_at = datetime.now(UTC)
                self._last_error = None
            return {
                "seen": len(upload_ids),
                "changed": len(changed_records),
                "removed": len(removed_records),
                "jobs_updated": 0,
            }
        except Exception as exc:
            with self._status_lock:
                self._last_error = f"{type(exc).__name__}: {exc}"[:2000]
            try:
                self._finish_run(run_id, error=f"{type(exc).__name__}: {exc}"[:2000])
            except Exception:
                logger.exception("failed to record PostgreSQL upload sync failure")
            raise

    def _sync_incremental(self, trigger, pending):
        """Project only the affected robot slices; full sync remains periodic."""

        pending = {
            (kind, identifier)
            for kind, identifier in (pending or ())
            if kind in INDEX_KINDS
        }
        if pending and all(kind in LEAF_KINDS for kind, _identifier in pending):
            return self._sync_leaf_records(trigger, pending)
        direct_kinds = LEAF_KINDS | {"job", "upload"}
        if pending and all(kind in direct_kinds for kind, _identifier in pending):
            leaf_pending = {
                (kind, identifier)
                for kind, identifier in pending
                if kind in LEAF_KINDS
            }
            job_pending = {
                (kind, identifier)
                for kind, identifier in pending
                if kind == "job"
            }
            upload_pending = {
                (kind, identifier)
                for kind, identifier in pending
                if kind == "upload"
            }
            handlers = [
                (handler, items)
                for handler, items in (
                    (self._sync_leaf_records, leaf_pending),
                    (self._sync_upload_records, upload_pending),
                    (self._sync_job_records, job_pending),
                )
                if items
            ]
            if len(handlers) > 1:
                combined = {
                    "seen": 0,
                    "changed": 0,
                    "removed": 0,
                    "jobs_updated": 0,
                }
                for handler, items in handlers:
                    result = handler(trigger, items)
                    for key in combined:
                        combined[key] += result.get(key, 0)
                return combined
            if handlers:
                handler, items = handlers[0]
                return handler(trigger, items)
        run_id = self._start_run(trigger)
        try:
            now = datetime.now(UTC)
            with self.session_factory() as session:
                old_versions = {
                    (row.kind, row.scope): row.version
                    for row in session.execute(select(sync_revisions)).all()
                }
            versions = dict(old_versions)

            old_pending = {}
            if pending:
                with self.session_factory() as session:
                    rows = session.execute(
                        select(sync_records).where(
                            tuple_(
                                sync_records.c.kind,
                                sync_records.c.legacy_id,
                            ).in_(sorted(pending))
                        )
                    ).all()
                old_pending = self._sync_key_rows(rows)

            changed_records = []
            removed_records = []
            for kind, identifier in sorted(pending):
                if kind != "recycle":
                    continue
                key = (kind, identifier)
                old = old_pending.get(key)
                row = self._store_record(kind, identifier)
                if row is None:
                    if old is not None:
                        removed_records.append((key, old))
                        self._bump_versions(versions, kind, old, None)
                    continue
                record = {
                    "robot_type": self._resolve_robot(kind, row, {}),
                    "content_hash": digest(row),
                    "payload": row,
                }
                if (
                    old is None
                    or old["content_hash"] != record["content_hash"]
                    or old["robot_type"] != record["robot_type"]
                ):
                    changed_records.append((key, record))
                    self._bump_versions(versions, kind, old, record)

            current_pending = {}
            robots = set()
            for key, old in old_pending.items():
                if key[0] != "recycle":
                    robots.add(old["robot_type"])
            for kind, identifier in sorted(pending):
                if kind == "recycle":
                    continue
                row = self._store_record(kind, identifier)
                if row is not None:
                    current_pending[(kind, identifier)] = row
            parent_jobs = {}

            def remember_job(job_id):
                if not job_id or job_id in parent_jobs:
                    return
                row = self._store_record("job", job_id)
                parent_jobs[job_id] = record_robot(row) if row is not None else UNKNOWN_ROBOT

            def pending_robot(kind, row):
                job_id = row.get("job_id")
                if not job_id and kind == "dataset_description":
                    job_id = row.get("id")
                if job_id:
                    remember_job(job_id)
                return self._resolve_robot(kind, row, parent_jobs)

            for (kind, _identifier), row in current_pending.items():
                robots.add(pending_robot(kind, row))
            robots.discard(None)

            rows_by_kind = {kind: {} for kind in INDEX_KINDS}
            old_records = {}
            new_records = {}
            if robots:
                for _attempt in range(5):
                    loaded = self._scope_rows(robots)
                    for (kind, identifier), row in current_pending.items():
                        loaded[kind][identifier] = row
                    with self.session_factory() as session:
                        old_rows = session.execute(
                            select(sync_records).where(
                                sync_records.c.kind != "recycle",
                                sync_records.c.robot_type.in_(sorted(robots)),
                            )
                        ).all()
                    old_records = self._sync_key_rows(old_rows)
                    for (kind, identifier), old in old_records.items():
                        if identifier not in loaded.get(kind, {}):
                            row = self._store_record(kind, identifier)
                            if row is not None:
                                loaded[kind][identifier] = row
                    new_records = self._resolve_records(loaded)
                    resolved = {
                        record["robot_type"]
                        for record in new_records.values()
                        if record["robot_type"]
                    }
                    missing = resolved - robots
                    if missing:
                        robots |= missing
                        continue
                    rows_by_kind = loaded
                    break
                else:
                    raise RuntimeError("PostgreSQL 增量投影范围未收敛")

            for key, record in new_records.items():
                old = old_records.get(key)
                if (
                    old is not None
                    and old["content_hash"] == record["content_hash"]
                    and old["robot_type"] == record["robot_type"]
                ):
                    continue
                changed_records.append((key, record))
                self._bump_versions(versions, key[0], old, record)
            for key, old in old_records.items():
                if key not in new_records:
                    removed_records.append((key, old))
                    self._bump_versions(versions, key[0], old, None)

            description_ids = {
                identifier
                for kind, identifier in set(old_records) | set(new_records)
                if kind == "dataset_description"
            }
            old = self._load_scoped_projection(robots, description_ids)
            old_jobs = old["jobs"]
            old_uploads = old["uploads"]
            old_descriptions = old["descriptions"]
            old_status_maps = old["statuses"]
            old_statuses = {
                robot: row["payload"] for robot, row in old_status_maps.items()
            }

            job_rows, changed_jobs, removed_jobs, available_jobs = self._project_jobs(
                rows_by_kind["job"], new_records, old_jobs, now
            )
            changed_keys = {key for key, _record in changed_records}
            for identifier, row in job_rows.items():
                old_job = old_jobs.get(identifier)
                key = ("job", identifier)
                if old_job is None:
                    if key not in changed_keys:
                        self._bump_versions(
                            versions, "job", None, {"robot_type": row["robot_type"]}
                        )
                    continue
                old_display = old_job.get("display_payload") or {}
                new_display = row.get("display_payload") or {}
                visibility_changed = (
                    bool(old_job.get("dataset_available"))
                    != bool(row.get("dataset_available"))
                    or bool(old_display.get("dataset_available"))
                    != bool(new_display.get("dataset_available"))
                    or old_display.get("dataset_unavailable_reason")
                    != new_display.get("dataset_unavailable_reason")
                    or old_display.get("dataset_path") != new_display.get("dataset_path")
                )
                if visibility_changed:
                    self._bump_versions(
                        versions,
                        "job",
                        {"robot_type": old_job.get("robot_type")},
                        {"robot_type": row["robot_type"]},
                    )
            upload_rows = self._project_uploads(
                rows_by_kind["upload"], new_records, old_uploads, now
            )
            description_rows = self._project_descriptions(
                rows_by_kind["dataset_description"], new_records, old_descriptions, now
            )
            status_rows = self._build_statuses(
                rows_by_kind,
                new_records,
                available_jobs,
                versions,
                old_statuses,
                now,
                target_robots=robots,
            )
            recycle_changed = old_versions.get(("recycle", ALL_SCOPE)) != versions.get(
                ("recycle", ALL_SCOPE)
            )
            if recycle_changed:
                for robot, old_status in old_status_maps.items():
                    if robot in status_rows:
                        continue
                    payload = copy.deepcopy(old_status["payload"])
                    payload.setdefault("revisions", {})["recycle"] = versions.get(
                        ("recycle", ALL_SCOPE), 0
                    )
                    status_rows[robot] = {
                        "payload": payload,
                        "datasets_revision": old_status["datasets_revision"],
                    }
            (
                collection_rows,
                dataset_rows,
                deletion_rows,
                annotation_rows,
            ) = self._build_listing_rows(
                rows_by_kind,
                new_records,
                job_rows,
                upload_rows,
                now,
            )

            with self.session_factory.begin() as session:
                locked = session.execute(
                    text("SELECT pg_try_advisory_xact_lock(:key)"),
                    {"key": SYNC_LOCK_KEY},
                ).scalar_one()
                if not locked:
                    raise RuntimeError("另一个 PostgreSQL 同步任务正在运行")
                for key, record in changed_records:
                    session.execute(
                        pg_insert(sync_records)
                        .values(
                            kind=key[0],
                            legacy_id=key[1],
                            robot_type=record["robot_type"],
                            content_hash=record["content_hash"],
                            payload=record["payload"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["kind", "legacy_id"],
                            set_={
                                "robot_type": record["robot_type"],
                                "content_hash": record["content_hash"],
                                "payload": record["payload"],
                                "updated_at": now,
                            },
                        )
                    )
                for key, _old in removed_records:
                    session.execute(
                        delete(sync_records).where(
                            sync_records.c.kind == key[0],
                            sync_records.c.legacy_id == key[1],
                        )
                    )
                self._replace_rows(session, jobs, job_rows, removed_jobs, old_jobs)
                self._replace_rows(
                    session,
                    uploads,
                    upload_rows,
                    set(old_uploads) - set(upload_rows),
                    old_uploads,
                )
                self._replace_rows(
                    session,
                    dataset_descriptions,
                    description_rows,
                    set(old_descriptions) - set(description_rows),
                    old_descriptions,
                    key_column="job_id",
                )
                self._replace_rows(
                    session,
                    collection_rows_table,
                    collection_rows,
                    set(old["collections"]) - set(collection_rows),
                    old["collections"],
                    key_columns=("robot_type", "id"),
                )
                self._replace_rows(
                    session,
                    dataset_rows_table,
                    dataset_rows,
                    set(old["datasets"]) - set(dataset_rows),
                    old["datasets"],
                    key_columns=("robot_type", "kind", "id"),
                )
                self._replace_rows(
                    session,
                    deletion_rows_table,
                    deletion_rows,
                    set(old["deletions"]) - set(deletion_rows),
                    old["deletions"],
                )
                self._replace_rows(
                    session,
                    annotation_rows_table,
                    annotation_rows,
                    set(old["annotations"]) - set(annotation_rows),
                    old["annotations"],
                )
                for (kind, scope), version in versions.items():
                    if old_versions.get((kind, scope)) == version:
                        continue
                    session.execute(
                        pg_insert(sync_revisions)
                        .values(kind=kind, scope=scope, version=version, updated_at=now)
                        .on_conflict_do_update(
                            index_elements=["kind", "scope"],
                            set_={"version": version, "updated_at": now},
                        )
                    )
                for robot, row in status_rows.items():
                    payload = row["payload"]
                    if old_statuses.get(robot) == payload:
                        continue
                    session.execute(
                        pg_insert(robot_status)
                        .values(
                            robot_type=robot,
                            payload=payload,
                            datasets_revision=row["datasets_revision"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["robot_type"],
                            set_={
                                "payload": payload,
                                "datasets_revision": row["datasets_revision"],
                                "updated_at": now,
                            },
                        )
                    )
            seen = sum(len(rows) for rows in rows_by_kind.values())
            self._finish_run(
                run_id,
                seen=seen,
                changed=len(changed_records),
                removed=len(removed_records),
            )
            with self._status_lock:
                self._last_success_at = datetime.now(UTC)
                self._last_error = None
            return {
                "seen": seen,
                "changed": len(changed_records),
                "removed": len(removed_records),
                "jobs_updated": changed_jobs,
            }
        except Exception as exc:
            with self._status_lock:
                self._last_error = f"{type(exc).__name__}: {exc}"[:2000]
            try:
                self._finish_run(run_id, error=f"{type(exc).__name__}: {exc}"[:2000])
            except Exception:
                logger.exception("failed to record PostgreSQL sync failure")
            raise

    def _sync_due_availability(self, trigger, *, now=None):
        limit = max(
            1,
            int(getattr(self.settings, "database_availability_batch_size", 500)),
        )
        now = now or datetime.now(UTC)
        cutoff = now - timedelta(seconds=self.availability_ttl)
        with self.session_factory() as session:
            due_ids = session.execute(
                select(jobs.c.id)
                .where(jobs.c.availability_checked_at <= cutoff)
                .order_by(jobs.c.availability_checked_at, jobs.c.id)
                .limit(limit)
            ).scalars().all()
        if not due_ids:
            with self._status_lock:
                self._last_success_at = now
                self._last_error = None
            return {
                "seen": 0,
                "changed": 0,
                "removed": 0,
                "jobs_updated": 0,
                "batch_limited": False,
            }

        run_id = self._start_run(trigger)
        try:
            with self.session_factory() as session:
                old_versions = {
                    (row.kind, row.scope): row.version
                    for row in session.execute(select(sync_revisions)).all()
                }
                old_jobs = {
                    row.id: dict(row._mapping)
                    for row in session.execute(
                        select(jobs).where(jobs.c.id.in_(due_ids))
                    ).all()
                }
                old_rows = session.execute(
                    select(sync_records).where(
                        sync_records.c.kind == "job",
                        sync_records.c.legacy_id.in_(due_ids),
                    )
                ).all()
            versions = dict(old_versions)
            old_records = self._sync_key_rows(old_rows)
            raw_jobs = self._load_jobs_by_ids(due_ids)
            rows_by_kind = {kind: {} for kind in INDEX_KINDS}
            rows_by_kind["job"] = raw_jobs
            new_records = self._resolve_records(rows_by_kind)

            changed_records = []
            removed_records = []
            for key, record in new_records.items():
                old = old_records.get(key)
                if (
                    old is not None
                    and old["content_hash"] == record["content_hash"]
                    and old["robot_type"] == record["robot_type"]
                ):
                    continue
                changed_records.append((key, record))
                self._bump_versions(versions, key[0], old, record)
            for key, old in old_records.items():
                if key not in new_records:
                    removed_records.append((key, old))
                    self._bump_versions(versions, key[0], old, None)

            job_rows, changed_jobs, removed_jobs, available_jobs = self._project_jobs(
                raw_jobs, new_records, old_jobs, now
            )
            changed_keys = {key for key, _record in changed_records}
            for identifier, row in job_rows.items():
                old_job = old_jobs.get(identifier)
                key = ("job", identifier)
                if old_job is None:
                    if key not in changed_keys:
                        self._bump_versions(
                            versions, "job", None, {"robot_type": row["robot_type"]}
                        )
                    continue
                old_display = old_job.get("display_payload") or {}
                new_display = row.get("display_payload") or {}
                visibility_changed = (
                    bool(old_job.get("dataset_available"))
                    != bool(row.get("dataset_available"))
                    or bool(old_display.get("dataset_available"))
                    != bool(new_display.get("dataset_available"))
                    or old_display.get("dataset_unavailable_reason")
                    != new_display.get("dataset_unavailable_reason")
                    or old_display.get("dataset_path") != new_display.get("dataset_path")
                )
                if visibility_changed:
                    self._bump_versions(
                        versions,
                        "job",
                        {"robot_type": old_job.get("robot_type")},
                        {"robot_type": row["robot_type"]},
                    )

            affected_robots = {
                row.get("robot_type") for row in old_jobs.values()
            }
            affected_robots.update(
                record["robot_type"]
                for record in old_records.values()
                if record.get("robot_type")
            )
            affected_robots.update(
                row["robot_type"]
                for row in job_rows.values()
                if row.get("robot_type")
            )
            affected_robots.update(
                record["robot_type"]
                for record in new_records.values()
                if record.get("robot_type")
            )

            changed_dataset_jobs = {
                identifier
                for (kind, identifier), _record in changed_records
                if kind == "job" and identifier in raw_jobs
            }
            changed_dataset_jobs.update(set(job_rows) - set(old_jobs))

            with self.session_factory.begin() as session:
                locked = session.execute(
                    text("SELECT pg_try_advisory_xact_lock(:key)"),
                    {"key": SYNC_LOCK_KEY},
                ).scalar_one()
                if not locked:
                    raise RuntimeError("另一个 PostgreSQL 同步任务正在运行")
                for key, record in changed_records:
                    session.execute(
                        pg_insert(sync_records)
                        .values(
                            kind=key[0],
                            legacy_id=key[1],
                            robot_type=record["robot_type"],
                            content_hash=record["content_hash"],
                            payload=record["payload"],
                            updated_at=now,
                        )
                        .on_conflict_do_update(
                            index_elements=["kind", "legacy_id"],
                            set_={
                                "robot_type": record["robot_type"],
                                "content_hash": record["content_hash"],
                                "payload": record["payload"],
                                "updated_at": now,
                            },
                        )
                    )
                for key, _old in removed_records:
                    session.execute(
                        delete(sync_records).where(
                            sync_records.c.kind == key[0],
                            sync_records.c.legacy_id == key[1],
                        )
                    )
                self._replace_rows(session, jobs, job_rows, removed_jobs, old_jobs)

                stale_dataset_rows = set()
                for identifier in set(removed_jobs) | changed_dataset_jobs:
                    old_job = old_jobs.get(identifier)
                    robot = old_job.get("robot_type") if old_job else None
                    if not robot:
                        old_record = old_records.get(("job", identifier))
                        robot = old_record["robot_type"] if old_record else None
                    if robot:
                        stale_dataset_rows.add((robot, identifier))
                for robot, identifier in stale_dataset_rows:
                    session.execute(
                        delete(dataset_rows_table).where(
                            dataset_rows_table.c.robot_type == robot,
                            dataset_rows_table.c.kind == "result",
                            dataset_rows_table.c.id == identifier,
                        )
                    )
                for identifier in changed_dataset_jobs:
                    raw = raw_jobs.get(identifier)
                    projected = job_rows.get(identifier)
                    if raw is None or projected is None:
                        continue
                    built = self._result_dataset_row(
                        identifier, raw, projected, now
                    )
                    if built is None:
                        continue
                    robot, row = built
                    self._replace_rows(
                        session,
                        dataset_rows_table,
                        {(robot, "result", identifier): row},
                        set(),
                        {},
                        key_columns=("robot_type", "kind", "id"),
                    )
                for (kind, scope), version in versions.items():
                    if old_versions.get((kind, scope)) == version:
                        continue
                    session.execute(
                        pg_insert(sync_revisions)
                        .values(kind=kind, scope=scope, version=version, updated_at=now)
                        .on_conflict_do_update(
                            index_elements=["kind", "scope"],
                            set_={"version": version, "updated_at": now},
                        )
                    )
                statuses = self._statuses_for_robots(
                    session, affected_robots, versions, now
                )
                self._upsert_status_rows(session, statuses, now)

            self._finish_run(
                run_id,
                seen=len(due_ids),
                changed=len(changed_records),
                removed=len(removed_records),
            )
            with self._status_lock:
                self._last_success_at = datetime.now(UTC)
                self._last_error = None
            return {
                "seen": len(due_ids),
                "changed": len(changed_records),
                "removed": len(removed_records),
                "jobs_updated": changed_jobs,
                "batch_limited": len(due_ids) >= limit,
            }
        except Exception as exc:
            with self._status_lock:
                self._last_error = f"{type(exc).__name__}: {exc}"[:2000]
            try:
                self._finish_run(run_id, error=f"{type(exc).__name__}: {exc}"[:2000])
            except Exception:
                logger.exception("failed to record availability sync failure")
            raise

    def _read_all(self, old_records):
        legacy_storage = getattr(self.store, "backend", "json") == "json"
        if legacy_storage and not self.store.path.is_dir():
            raise RuntimeError("状态目录不可用，拒绝用空快照覆盖数据库")
        rows_by_kind = {}
        for kind in INDEX_KINDS:
            rows = self.store.all(kind, with_ids=True)
            if legacy_storage:
                directory = self.store.path / kind
                has_old = any(key[0] == kind for key in old_records)
                if not rows and has_old and not directory.is_dir():
                    raise RuntimeError(f"状态类型目录缺失：{kind}；拒绝删除数据库记录")
            rows_by_kind[kind] = {row["id"]: row for row in rows}
        return rows_by_kind

    def _read_dirty(self, old_records, pending):
        rows_by_kind = {kind: {} for kind in INDEX_KINDS}
        for (kind, identifier), old in old_records.items():
            rows_by_kind[kind][identifier] = old["payload"]
        for kind, identifier in pending:
            if kind not in rows_by_kind:
                continue
            try:
                row = self.store.get(kind, identifier)
            except DomainError as exc:
                if exc.code != 404:
                    raise
                rows_by_kind[kind].pop(identifier, None)
            else:
                if "id" not in row:
                    row = {**row, "id": identifier}
                rows_by_kind[kind][identifier] = row
        return rows_by_kind

    def _resolve_records(self, rows_by_kind):
        new_records = {}
        job_robots = {
            identifier: record_robot(row)
            for identifier, row in rows_by_kind["job"].items()
        }
        for kind in INDEX_KINDS:
            for identifier, payload in rows_by_kind[kind].items():
                robot = self._resolve_robot(kind, payload, job_robots)
                new_records[(kind, identifier)] = {
                    "robot_type": robot,
                    "content_hash": digest(payload),
                    "payload": payload,
                }
        return new_records

    def _resolve_robot(self, kind, row, job_robots):
        robot = record_robot(row)
        if kind == "job":
            return robot
        job_id = row.get("job_id")
        if not job_id and kind == "dataset_description":
            job_id = row.get("id")
        if robot == UNKNOWN_ROBOT and job_id:
            return job_robots.get(job_id, UNKNOWN_ROBOT)
        if robot != UNKNOWN_ROBOT or not row.get("manifest_hash"):
            return robot
        try:
            return self.legacy.ingest.manifest(row)["profile"]["robot_type"]
        except (DomainError, OSError, ValueError, KeyError):
            return UNKNOWN_ROBOT

    @staticmethod
    def _bump_versions(versions, kind, old, new):
        scopes = {ALL_SCOPE}
        if old is not None and old.get("robot_type"):
            scopes.add(old["robot_type"])
        if new is not None and new.get("robot_type"):
            scopes.add(new["robot_type"])
        for scope in scopes:
            versions[(kind, scope)] = versions.get((kind, scope), 0) + 1

    def _project_jobs(self, raw_jobs, new_records, old_jobs, now):
        ttl = timedelta(seconds=self.availability_ttl)
        rows = {}
        changed_count = 0
        available = {}
        for identifier, row in raw_jobs.items():
            record = new_records[("job", identifier)]
            old = old_jobs.get(identifier)
            checked = old["availability_checked_at"] if old else None
            if (
                old is not None
                and old["content_hash"] == record["content_hash"]
                and checked is not None
                and now - checked < ttl
            ):
                rows[identifier] = old
                available[identifier] = old["dataset_available"]
                continue
            dataset_failure = None
            try:
                path = dataset_for_job(self.settings, row)
                available[identifier] = True
                dataset_path = str(path)
            except (DomainError, OSError, ValueError) as exc:
                dataset_failure = exc
                available[identifier] = False
                dataset_path = None
            dataset_metadata = None
            metadata_failure = None
            if dataset_path is not None:
                try:
                    info = json.loads(
                        (path / "meta/info.json").read_text(encoding="utf-8")
                    )
                    if isinstance(info, dict):
                        dataset_metadata = info
                    else:
                        metadata_failure = DomainError(
                            "数据集元数据必须为 JSON 对象", 409
                        )
                except (OSError, ValueError) as exc:
                    metadata_failure = exc
                    dataset_metadata = None

            def metadata(job):
                if dataset_failure is not None:
                    raise dataset_failure
                if metadata_failure is not None:
                    raise metadata_failure
                if dataset_path is None or dataset_metadata is None:
                    raise DomainError("数据集元数据必须为 JSON 对象", 409)
                return path, dataset_metadata

            display = self.legacy.job_response(row, summary=True, metadata=metadata)
            robot = record["robot_type"]
            display["robot_type"] = display.get("robot_type") or robot
            summary = {
                key: value
                for key, value in row.items()
                if key not in JOB_SUMMARY_OMIT
                or (key == "profile" and row.get("state") == "BLOCKED")
            }
            summary["id"] = identifier
            summary["robot_type"] = robot
            search_text = (
                f"{row.get('dataset_name', '')} {row.get('instruction', '')} "
                f"{batch_name_for_job(row) or ''} {row.get('collection_date', '')} "
                f"{row['id']}"
            ).casefold()
            rows[identifier] = {
                "id": identifier,
                "robot_type": robot,
                "state": row.get("state", ""),
                "operation": row.get("operation"),
                "created_at": row.get("created_at", 0),
                "dataset_name": row.get("dataset_name"),
                "instruction": row.get("instruction"),
                "collection_date": row.get("collection_date"),
                "batch_name": batch_name_for_job(row),
                "search_text": search_text,
                "is_ready": ready(row),
                "dataset_available": available[identifier],
                "dataset_path": dataset_path,
                "dataset_metadata": dataset_metadata,
                "display_payload": display,
                "summary_payload": summary,
                "content_hash": record["content_hash"],
                "availability_checked_at": now,
                "updated_at": now,
            }
            changed_count += 1
        removed = set(old_jobs) - set(rows)
        return rows, changed_count, removed, available

    def _project_uploads(self, raw_uploads, new_records, old_uploads, now):
        rows = {}
        for identifier, raw_row in raw_uploads.items():
            row = {
                key: value
                for key, value in raw_row.items()
                if key not in PRIVATE_UPLOAD_FIELDS
            }
            record = new_records[("upload", identifier)]
            old = old_uploads.get(identifier)
            if (
                old is not None
                and old["content_hash"] == record["content_hash"]
                and (
                    old.get("display_payload") is not None
                    or row.get("state") in DELETION_STATES
                )
            ):
                rows[identifier] = old
                continue
            display_payload = None
            if row.get("state") not in DELETION_STATES and self.upload_rows is not None:
                prepared = {
                    **row,
                    "id": identifier,
                    "robot_type": record["robot_type"],
                }
                try:
                    built = self.upload_rows([prepared])
                except Exception:
                    logger.exception(
                        "failed to build upload display projection upload_id=%s",
                        identifier,
                    )
                    built = []
                if built:
                    display_payload = built[0]
            source = display_payload or {**row, "id": identifier}
            slim_payload = (
                {
                    key: value
                    for key, value in source.items()
                    if key in COLLECTION_UPLOAD_FIELDS
                }
                if display_payload is not None
                else None
            )
            listing_payload = (
                {
                    key: value
                    for key, value in (
                        {
                            **row,
                            "id": identifier,
                            "robot_type": record["robot_type"],
                            **(
                                {}
                                if row.get("collection_id")
                                else {
                                    key: source[key]
                                    for key in (
                                        "collection_id",
                                        "dataset_name",
                                        "collection_date",
                                        "batch_id",
                                    )
                                    if key in source
                                }
                            ),
                        }
                    ).items()
                    if key in UPLOAD_LIST_FIELDS
                }
                if display_payload is not None
                else None
            )
            total_bytes = source.get("total_bytes")
            rows[identifier] = {
                "id": identifier,
                "robot_type": record["robot_type"],
                "state": row.get("state", ""),
                "created_at": row.get("created_at", 0),
                "collection_id": source.get("collection_id"),
                "dataset_name": source.get("dataset_name")
                or source.get("instruction"),
                "collection_date": source.get("collection_date"),
                "batch_id": source.get("batch_id"),
                "project_id": source.get("project_id"),
                "capture_mode": source.get("capture_mode"),
                "target": source.get("target"),
                "prefix": source.get("prefix"),
                "total_bytes": int(total_bytes)
                if isinstance(total_bytes, (int, float))
                and not isinstance(total_bytes, bool)
                else None,
                "raw_path": source.get("raw_path"),
                "display_payload": display_payload,
                "slim_payload": slim_payload,
                "listing_payload": listing_payload,
                "content_hash": record["content_hash"],
                "updated_at": now,
            }
        return rows

    def _project_descriptions(self, raw_rows, new_records, old_rows, now):
        rows = {}
        for identifier, row in raw_rows.items():
            record = new_records[("dataset_description", identifier)]
            old = old_rows.get(identifier)
            if old is not None and old["content_hash"] == record["content_hash"]:
                rows[identifier] = old
                continue
            revision = row.get("revision")
            rows[identifier] = {
                "job_id": identifier,
                "description": row.get("description", "") or "",
                "source_revision": None if revision is None else str(revision),
                "content_hash": record["content_hash"],
                "updated_at": now,
            }
        return rows

    @staticmethod
    def _created_at(row):
        value = row.get("created_at", 0)
        return float(value) if isinstance(value, (int, float)) else 0.0

    @staticmethod
    def _listing_search(row):
        return (
            f"{row.get('dataset_name', '')} {row.get('instruction', '')} "
            f"{batch_name_for_job(row) or ''} {row.get('collection_date', '')} "
            f"{row['id']}"
        ).casefold()

    def _result_dataset_row(self, identifier, raw, projected, now):
        state = raw.get("state", "")
        if state == "DELETED":
            return None
        if not projected["is_ready"] and state not in DELETION_STATES:
            return None
        robot = projected["robot_type"]
        display_state = (
            "DELETE_FAILED"
            if state == "DELETE_FAILED"
            else "DELETING"
            if state == "DELETING"
            else "READY"
        )
        dataset_path = raw.get("dataset_path")
        payload = {
            "id": identifier,
            "kind": "result",
            "dataset_name": raw.get("dataset_name")
            or raw.get("instruction")
            or identifier,
            "robot_type": robot,
            "state": display_state,
            "episode_count": raw.get("episode_count")
            or raw.get("source_count"),
            "total_bytes": raw.get("total_bytes"),
            "target_format": raw.get("target_format"),
            "paths": [dataset_path] if dataset_path else [],
            "deletable": display_state == "READY"
            and not raw.get("immutable_delivery"),
            "validation_pending": True,
            "reason": "外部交付数据集为只读"
            if raw.get("immutable_delivery")
            else "",
        }
        batch_name = projected.get("batch_name")
        if batch_name:
            payload["batch_name"] = batch_name
        return robot, {
            "robot_type": robot,
            "kind": "result",
            "id": identifier,
            "created_at": projected["created_at"],
            "search_text": projected["search_text"],
            "payload": payload,
            "updated_at": now,
        }

    def _build_listing_rows(
        self, rows_by_kind, new_records, job_rows, upload_projections, now
    ):
        uploads_by_robot = {}
        for identifier, raw in rows_by_kind["upload"].items():
            robot = new_records[("upload", identifier)]["robot_type"]
            projected = upload_projections.get(identifier, {})
            source = projected.get("display_payload") or raw
            effective = {
                **source,
                "id": identifier,
                "state": raw.get("state", ""),
                "created_at": raw.get("created_at", 0),
                "robot_type": robot,
                "collection_id": projected.get("collection_id"),
                "dataset_name": projected.get("dataset_name")
                or source.get("dataset_name")
                or source.get("instruction"),
                "collection_date": projected.get("collection_date"),
                "batch_id": projected.get("batch_id"),
                "project_id": projected.get("project_id")
                or source.get("project_id"),
                "capture_mode": projected.get("capture_mode")
                or source.get("capture_mode"),
                "target": projected.get("target") or source.get("target"),
                "prefix": projected.get("prefix")
                if projected.get("prefix") is not None
                else source.get("prefix", ""),
                "raw_path": projected.get("raw_path") or source.get("raw_path"),
            }
            uploads_by_robot.setdefault(robot, []).append(effective)

        collection_additions = {}
        dataset_additions = {}
        for robot, robot_uploads in uploads_by_robot.items():
            visible = visible_collection_uploads(robot_uploads)
            for group in group_uploads(visible):
                keys = [row["id"] for row in group["uploads"]]
                listing_uploads = []
                detail_uploads = []
                full_uploads = []
                for upload_id in keys:
                    projected = upload_projections.get(upload_id, {})
                    listing_uploads.append(
                        projected.get("listing_payload")
                        or {
                            key: value
                            for key, value in projected.items()
                            if key in UPLOAD_LIST_FIELDS
                        }
                    )
                    detail_uploads.append(
                        projected.get("slim_payload")
                        or {
                            key: value
                            for key, value in projected.items()
                            if key in COLLECTION_UPLOAD_FIELDS
                        }
                    )
                    full_uploads.append(
                        projected.get("display_payload")
                        or next(
                            (
                                row
                                for row in group["uploads"]
                                if row["id"] == upload_id
                            ),
                            {},
                        )
                    )
                revision = digest(
                    [
                        (
                            upload_id,
                            upload_projections.get(upload_id, {}).get(
                                "content_hash", ""
                            ),
                        )
                        for upload_id in keys
                    ]
                )
                created_at = max(
                    (row.get("created_at", 0) for row in group["uploads"]),
                    default=0,
                )
                latest_upload_id = max(
                    group["uploads"],
                    key=lambda row: (row.get("created_at", 0), row["id"]),
                )["id"]
                base = {key: value for key, value in group.items() if key != "uploads"}
                collection_additions[(robot, group["id"])] = {
                    "robot_type": robot,
                    "id": group["id"],
                    "created_at": created_at,
                    "latest_upload_id": latest_upload_id,
                    "search_text": (
                        f"{group.get('dataset_name', '')} "
                        f"{group.get('collection_date', '')} {group['id']}"
                    ).casefold(),
                    "payload": {
                        **base,
                        "created_at": created_at,
                        "uploads": listing_uploads,
                        "revision": revision,
                        "conversion_checks_pending": True,
                    },
                    "variants": {
                        "detail": {
                            **base,
                            "uploads": detail_uploads,
                            "revision": revision,
                            "conversion_checks_pending": False,
                        },
                        "summary": {**base, "uploads": detail_uploads},
                        "full": {**base, "uploads": full_uploads},
                    },
                    "updated_at": now,
                }

            raw_uploads = [
                row for row in robot_uploads if row.get("state") != "DELETED"
            ]
            for group in group_uploads(raw_uploads):
                states = {row.get("state") for row in group["uploads"]}
                state = (
                    "DELETE_FAILED"
                    if "DELETE_FAILED" in states
                    else "DELETING"
                    if "DELETING" in states
                    else "READY"
                    if states == {"COMMITTED"}
                    else "UPLOADING"
                )
                first = group["uploads"][0]
                created_at = max(
                    (row.get("created_at", 0) for row in group["uploads"]),
                    default=0,
                )
                search_row = {**group, "created_at": created_at}
                payload = {
                    "id": group["id"],
                    "kind": "raw",
                    "dataset_name": group.get("dataset_name") or group["id"],
                    "robot_type": group.get("robot_type") or robot,
                    "state": state,
                    "episode_count": group.get("episode_count")
                    or group.get("source_count"),
                    "total_bytes": group.get("total_bytes"),
                    "target_format": group.get("target_format"),
                    "paths": [first["raw_path"]] if first.get("raw_path") else [],
                    "deletable": state == "READY",
                    "validation_pending": True,
                    "reason": "",
                }
                dataset_additions[(robot, "raw", group["id"])] = {
                    "robot_type": robot,
                    "kind": "raw",
                    "id": group["id"],
                    "created_at": created_at,
                    "search_text": self._listing_search(search_row),
                    "payload": payload,
                    "updated_at": now,
                }

        for identifier, projected in job_rows.items():
            raw = rows_by_kind["job"][identifier]
            built = self._result_dataset_row(identifier, raw, projected, now)
            if built is None:
                continue
            robot, row = built
            dataset_additions[(robot, "result", identifier)] = row

        annotation_additions = {}
        for identifier, raw in rows_by_kind["annotation"].items():
            robot = new_records[("annotation", identifier)]["robot_type"]
            payload = {**raw, "id": identifier}
            annotation_additions[identifier] = {
                "id": identifier,
                "robot_type": robot,
                "job_id": raw.get("job_id"),
                "state": raw.get("state"),
                "created_at": self._created_at(raw),
                "search_text": self._listing_search(payload),
                "payload": payload,
                "updated_at": now,
            }

        deletion_additions = {}
        fields = (
            "id",
            "state",
            "created_at",
            "finished_at",
            "dataset_name",
            "robot_type",
            "kind",
            "error",
        )
        for identifier, raw in rows_by_kind["dataset_deletion"].items():
            robot = new_records[("dataset_deletion", identifier)]["robot_type"]
            payload = {
                field: raw.get(field)
                for field in fields
            }
            payload["id"] = identifier
            deletion_additions[identifier] = {
                "id": identifier,
                "robot_type": robot,
                "created_at": self._created_at(raw),
                "payload": payload,
                "updated_at": now,
            }
        return (
            collection_additions,
            dataset_additions,
            deletion_additions,
            annotation_additions,
        )

    def _build_statuses(
        self,
        rows_by_kind,
        new_records,
        available,
        versions,
        old_statuses,
        now,
        *,
        target_robots=None,
    ):
        runtime_types = {
            runtime.robot_type for runtime in self.runtime_catalog.all()
        }
        record_robots = {
            record["robot_type"] for record in new_records.values()
        }
        robots = (
            set(target_robots)
            if target_robots is not None
            else runtime_types | record_robots | set(old_statuses)
        )
        robots.discard(None)
        statuses = {}
        fields = (
            "id",
            "state",
            "stage",
            "progress",
            "error",
            "started_at",
            "finished_at",
            "dataset_name",
            "robot_type",
        )
        for robot in sorted(robots):
            job_rows = [
                row
                for identifier, row in rows_by_kind["job"].items()
                if new_records[("job", identifier)]["robot_type"] == robot
            ]
            job_rows.sort(
                key=lambda row: (row.get("created_at", 0), row["id"]), reverse=True
            )
            result_jobs = [
                row
                for row in job_rows
                if ready(row) and available.get(row["id"], False)
            ]
            upload_rows = [
                row
                for identifier, row in rows_by_kind["upload"].items()
                if new_records[("upload", identifier)]["robot_type"] == robot
            ]
            visible_uploads = visible_collection_uploads(upload_rows)
            annotations = [
                row
                for identifier, row in rows_by_kind["annotation"].items()
                if new_records[("annotation", identifier)]["robot_type"] == robot
            ]
            checks = [
                row
                for identifier, row in rows_by_kind["check"].items()
                if new_records[("check", identifier)]["robot_type"] == robot
            ]
            datasets_revision = digest(
                [
                    (
                        row["id"],
                        row["state"],
                        row.get("dataset_path"),
                        row.get("dataset_ready"),
                        available.get(row["id"], False),
                    )
                    for row in job_rows
                ]
            )
            revisions = {
                kind: versions.get(
                    (kind, ALL_SCOPE if kind == "recycle" else robot), 0
                )
                for kind in INDEX_KINDS
            }
            payload = {
                "revisions": revisions,
                "datasets_revision": datasets_revision,
                "active_jobs": [
                    {key: row.get(key) for key in fields}
                    for row in job_rows
                    if row.get("state") in ACTIVE
                ],
                "active_annotations": [
                    row["id"] for row in annotations if row.get("state") in ACTIVE
                ],
                "active_checks": [
                    row["id"] for row in checks if row.get("state") in ACTIVE
                ],
                "uploading": sum(
                    row.get("state") in {"UPLOADING", "COMMITTING"}
                    for row in upload_rows
                ),
                "counts": {
                    "uploads": len(visible_uploads),
                    "committed": len(visible_uploads),
                    "collections": len(
                        {
                            row.get("collection_id")
                            or "unavailable-" + row["id"]
                            for row in visible_uploads
                        }
                    ),
                    "jobs": sum(
                        row.get("state") not in DELETION_STATES
                        and row.get("operation") != "merge"
                        for row in job_rows
                    ),
                    "results": len(result_jobs),
                    "datasets": len(
                        {
                            row.get("collection_id")
                            or "unavailable-" + row["id"]
                            for row in visible_uploads
                        }
                    )
                    + len(result_jobs),
                },
            }
            statuses[robot] = {
                "payload": payload,
                "datasets_revision": datasets_revision,
            }
        return statuses

    @staticmethod
    def _replace_rows(
        session,
        table,
        rows,
        removed_ids,
        old_rows,
        *,
        key_column=None,
        key_columns=None,
    ):
        columns = tuple(key_columns or (key_column or "id",))
        for identifier in removed_ids:
            condition = []
            for index, column in enumerate(columns):
                value = identifier[index] if len(columns) > 1 else identifier
                condition.append(table.c[column] == value)
            session.execute(delete(table).where(*condition))
        for identifier, row in rows.items():
            old = old_rows.get(identifier)
            if old is not None and all(
                old.get(key) == value
                for key, value in row.items()
                if key != "updated_at"
            ):
                continue
            values = {key: value for key, value in row.items() if key not in columns}
            if "updated_at" in table.c and "updated_at" not in values:
                values["updated_at"] = datetime.now(UTC)
            session.execute(
                pg_insert(table)
                .values(**row)
                .on_conflict_do_update(
                    index_elements=list(columns),
                    set_=values,
                )
            )
