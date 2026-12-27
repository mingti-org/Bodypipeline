"""Lossless JSON state import, reverse export and verification for P5."""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from pipeline.shared.core import DomainError, Store, atomic_json, canonical, digest

from .database import make_engine, make_session_factory
from .lifecycle_domain import (
    LIFECYCLE_KINDS,
    export_lifecycle_records,
    lifecycle_projection_status,
    lifecycle_compat_mismatches,
    lifecycle_domain_report,
    lifecycle_integrity_issues,
    sync_lifecycle_record,
)
from .models import audit_events, state_records, task_records, upload_records
from .quality_domain import (
    QUALITY_KINDS,
    export_quality_records,
    quality_projection_status,
    quality_compat_mismatches,
    quality_domain_report,
    sync_quality_record,
)
from .projection_check import CONFLICT, GAP
from .store import (
    SCHEDULER_LOCK_KEY,
    sync_work_item,
    work_item_projection_status,
)
from .task_domain import (
    TASK_KINDS,
    deserialize_task_row,
    task_projection_status,
    sync_task_record,
    task_domain_report,
)
from .upload_domain import (
    deserialize_upload_row,
    upload_projection_status,
    sync_upload_record,
    upload_domain_report,
)

UTC = timezone.utc

STATE_KIND = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}")


def _source_store(source: Path) -> Store:
    source = Path(source).expanduser().resolve()
    if not source.is_dir():
        raise DomainError(f"旧状态目录不存在：{source}", 404)
    return Store(source)


def _iter_source_records(source: Path):
    store = _source_store(source)
    kinds = store.kinds()
    for kind in kinds:
        directory = store.path / kind
        paths = sorted(
            path
            for path in directory.iterdir()
            if path.suffix == ".json" and path.is_file()
        )
        for path in paths:
            payload = store.get(kind, path.stem)
            try:
                canonical(payload)
            except (TypeError, ValueError) as exc:
                raise DomainError(f"源记录不是有效 JSON：{kind}/{path.stem}", 500) from exc
            if "id" in payload and payload["id"] != path.stem:
                raise DomainError(f"源记录 ID 与文件名不一致：{kind}/{path.stem}", 500)
            yield kind, path.stem, payload


def _source_records(source: Path):
    return list(_iter_source_records(source))


def _scan_source(source: Path):
    hasher = hashlib.sha256()
    hasher.update(b"[")
    counts = Counter()
    job_robots = {}
    total = 0
    first = True
    for kind, identifier, payload in _iter_source_records(source):
        if not first:
            hasher.update(b",")
        first = False
        hasher.update(canonical([kind, identifier, digest(payload)]))
        counts[kind] += 1
        total += 1
        if kind != "job":
            continue
        robot = payload.get("robot_type")
        if not isinstance(robot, str) or not robot:
            profile = payload.get("profile")
            robot = profile.get("robot_type") if isinstance(profile, dict) else None
        if isinstance(robot, str) and robot:
            job_robots[identifier] = robot
    hasher.update(b"]")
    return hasher.hexdigest(), counts, total, job_robots


def _read_manifest_file(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise DomainError(f"上传清单不可读：{path}", 409) from exc
    if not isinstance(value, dict):
        raise DomainError(f"上传清单不是 JSON 对象：{path}", 409)
    return value


def resolve_upload_manifest(settings, identifier: str, payload: dict):
    """Locate an upload manifest without writing to the source tree.

    Inline manifests are preferred.  Otherwise explicit manifest_path and
    well-known sibling/incoming locations are checked, and any found manifest
    must match the recorded manifest_hash.  Returns (manifest_or_None, source).
    """

    expected = payload.get("manifest_hash")
    inline = payload.get("manifest_inline")
    if isinstance(inline, dict):
        if expected and digest(inline) != expected:
            raise DomainError(f"内联上传清单摘要不一致：upload/{identifier}", 409)
        return inline, "inline"
    candidates = []
    manifest_path = payload.get("manifest_path")
    if isinstance(manifest_path, str) and manifest_path:
        candidates.append(("manifest_path", Path(manifest_path)))
    raw_path = payload.get("raw_path")
    if isinstance(raw_path, str) and raw_path:
        raw = Path(raw_path)
        candidates.append(("raw_parent", raw.parent / "manifest.json"))
        candidates.append(("raw_dir", raw / "manifest.json"))
    candidates.append(
        ("incoming", Path(settings.root) / "incoming" / identifier / "manifest.json")
    )
    data_root = getattr(settings, "data_root", None)
    profile = payload.get("profile")
    robot = payload.get("robot_type") or (
        profile.get("robot_type") if isinstance(profile, dict) else None
    )
    if data_root is not None and isinstance(robot, str) and robot:
        candidates.append(
            (
                "robot_incoming",
                Path(data_root)
                / robot
                / "incoming"
                / identifier
                / "manifest.json",
            )
        )
    seen = set()
    unreadable = None
    for source, path in candidates:
        try:
            resolved = path.resolve()
        except OSError:
            continue
        key = str(resolved)
        if key in seen or not resolved.is_file():
            continue
        seen.add(key)
        try:
            manifest = _read_manifest_file(resolved)
        except DomainError as exc:
            if isinstance(exc.__cause__, PermissionError):
                unreadable = source
                continue
            raise
        if expected and digest(manifest) != expected:
            raise DomainError(
                f"上传清单摘要不一致：upload/{identifier} ({source})", 409
            )
        return manifest, source
    if unreadable is not None:
        return None, f"unreadable:{unreadable}"
    return None, "missing"


def backfill_upload_domain(settings, *, batch_size: int = 500):
    """Populate/reconcile D1 upload tables from the compatibility projection."""

    engine = make_engine(settings)
    sessions = make_session_factory(engine)
    size = max(1, int(batch_size))
    seen = 0
    manifest_sources = Counter()
    try:
        with engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as lock_connection:
            lock_connection.execute(
                text("SELECT pg_advisory_lock(:key)"),
                {"key": SCHEDULER_LOCK_KEY},
            )
            try:
                last_id = None
                while True:
                    with sessions.begin() as session:
                        statement = select(
                            state_records.c.record_id,
                            state_records.c.payload,
                        ).where(state_records.c.kind == "upload")
                        if last_id is not None:
                            statement = statement.where(
                                state_records.c.record_id > last_id
                            )
                        rows = session.execute(
                            statement.order_by(state_records.c.record_id).limit(size)
                        ).all()
                        if not rows:
                            break
                        for identifier, payload in rows:
                            if not isinstance(payload, dict):
                                raise DomainError(
                                    f"上传记录不是 JSON 对象：upload/{identifier}",
                                    500,
                                )
                            manifest, source = resolve_upload_manifest(
                                settings, identifier, payload
                            )
                            sync_upload_record(
                                session,
                                identifier,
                                payload,
                                manifest=manifest,
                            )
                            manifest_sources[source] += 1
                        seen += len(rows)
                        last_id = rows[-1].record_id
                with sessions() as session:
                    report = upload_domain_report(session)
            finally:
                lock_connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": SCHEDULER_LOCK_KEY},
                )
        issues = {
            "collection_mismatches": report["collection_mismatches"],
            "file_mismatches": report["file_mismatches"],
            "progress_mismatches": report["progress_mismatches"],
            "missing_files": report["missing_files"],
        }
        return {
            "ok": not any(issues.values()),
            "records": seen,
            "manifests": dict(sorted(manifest_sources.items())),
            "collections": report["collections"],
            "members": report["members"],
            "files": report["files"],
            "progress_rows": report["progress_rows"],
            "dynamic_field_counts": report["dynamic_field_counts"],
            **issues,
        }
    finally:
        engine.dispose()


def backfill_task_domain(settings, *, batch_size: int = 500):
    """Populate/reconcile D2 execution-domain tables from state_records."""

    engine = make_engine(settings)
    sessions = make_session_factory(engine)
    size = max(1, int(batch_size))
    seen = 0
    try:
        with engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as lock_connection:
            lock_connection.execute(
                text("SELECT pg_advisory_lock(:key)"),
                {"key": SCHEDULER_LOCK_KEY},
            )
            try:
                for kind in sorted(TASK_KINDS):
                    last_id = None
                    while True:
                        with sessions.begin() as session:
                            statement = select(
                                state_records.c.record_id,
                                state_records.c.payload,
                                state_records.c.version,
                            ).where(state_records.c.kind == kind)
                            if last_id is not None:
                                statement = statement.where(
                                    state_records.c.record_id > last_id
                                )
                            rows = session.execute(
                                statement.order_by(state_records.c.record_id).limit(
                                    size
                                )
                            ).all()
                            if not rows:
                                break
                            for identifier, payload, version in rows:
                                if not isinstance(payload, dict):
                                    raise DomainError(
                                        f"任务记录不是 JSON 对象：{kind}/{identifier}",
                                        500,
                                    )
                                sync_task_record(
                                    session,
                                    kind,
                                    identifier,
                                    payload,
                                    version=int(version),
                                )
                            seen += len(rows)
                            last_id = rows[-1].record_id
                with sessions() as session:
                    report = task_domain_report(session)
            finally:
                lock_connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": SCHEDULER_LOCK_KEY},
                )
        issues = {
            "compat_projection_mismatches": report[
                "compat_projection_mismatches"
            ],
            "tasks_without_events": report["tasks_without_events"],
        }
        return {
            "ok": not any(issues.values()),
            "records": seen,
            **report,
        }
    finally:
        engine.dispose()


def backfill_quality_domain(settings, *, batch_size: int = 500):
    """Populate/reconcile D3 quality and delivery tables from state_records."""

    engine = make_engine(settings)
    sessions = make_session_factory(engine)
    size = max(1, int(batch_size))
    seen = 0
    try:
        with engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as lock_connection:
            lock_connection.execute(
                text("SELECT pg_advisory_lock(:key)"),
                {"key": SCHEDULER_LOCK_KEY},
            )
            try:
                for kind in sorted(QUALITY_KINDS):
                    last_id = None
                    while True:
                        with sessions.begin() as session:
                            statement = select(
                                state_records.c.record_id,
                                state_records.c.payload,
                                state_records.c.version,
                            ).where(state_records.c.kind == kind)
                            if last_id is not None:
                                statement = statement.where(
                                    state_records.c.record_id > last_id
                                )
                            rows = session.execute(
                                statement.order_by(
                                    state_records.c.record_id
                                ).limit(size)
                            ).all()
                            if not rows:
                                break
                            for identifier, payload, version in rows:
                                if not isinstance(payload, dict):
                                    raise DomainError(
                                        f"状态记录不是 JSON 对象：{kind}/{identifier}",
                                        500,
                                    )
                                created = payload.get("created_at", 0)
                                if type(created) not in (int, float):
                                    raise DomainError(
                                        f"状态文件 created_at 无效：{kind}/{identifier}",
                                        500,
                                    )
                                sync_quality_record(
                                    session,
                                    kind,
                                    identifier,
                                    payload,
                                    version=int(version),
                                )
                            seen += len(rows)
                            last_id = rows[-1].record_id
                with sessions() as session:
                    report = quality_domain_report(session)
            finally:
                lock_connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": SCHEDULER_LOCK_KEY},
                )
        return {
            "ok": not report["compat_projection_mismatches"],
            "records": seen,
            **report,
        }
    finally:
        engine.dispose()


def backfill_lifecycle_domain(settings, *, batch_size: int = 500):
    """Populate/reconcile D4 recycle and operation tables from state_records."""

    engine = make_engine(settings)
    sessions = make_session_factory(engine)
    size = max(1, int(batch_size))
    seen = 0
    try:
        with engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as lock_connection:
            lock_connection.execute(
                text("SELECT pg_advisory_lock(:key)"),
                {"key": SCHEDULER_LOCK_KEY},
            )
            try:
                for kind in sorted(LIFECYCLE_KINDS):
                    last_id = None
                    while True:
                        with sessions.begin() as session:
                            statement = select(
                                state_records.c.record_id,
                                state_records.c.payload,
                                state_records.c.version,
                            ).where(state_records.c.kind == kind)
                            if last_id is not None:
                                statement = statement.where(
                                    state_records.c.record_id > last_id
                                )
                            rows = session.execute(
                                statement.order_by(
                                    state_records.c.record_id
                                ).limit(size)
                            ).all()
                            if not rows:
                                break
                            for identifier, payload, version in rows:
                                if not isinstance(payload, dict):
                                    raise DomainError(
                                        f"状态记录不是 JSON 对象：{kind}/{identifier}",
                                        500,
                                    )
                                created = payload.get("created_at", 0)
                                if type(created) not in (int, float):
                                    raise DomainError(
                                        f"状态文件 created_at 无效：{kind}/{identifier}",
                                        500,
                                    )
                                sync_lifecycle_record(
                                    session,
                                    kind,
                                    identifier,
                                    payload,
                                    version=int(version),
                                )
                            seen += len(rows)
                            last_id = rows[-1].record_id
                with sessions() as session:
                    report = lifecycle_domain_report(session)
            finally:
                lock_connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": SCHEDULER_LOCK_KEY},
                )
        issues = report["issues"]
        okay = (
            not report["compat_projection_mismatches"]
            and not issues["missing_operation_intents"]
            and not issues["orphan_receipts"]
            and not issues["orphan_permission_references"]
        )
        return {
            "ok": okay,
            "records": seen,
            **report,
        }
    finally:
        engine.dispose()


def _batches(items, size: int):
    batch = []
    for item in items:
        batch.append(item)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def _integrity_issues(
    session,
    source_counts: Counter,
    conflicts: list[dict],
    *,
    source_changed: bool,
):
    database_counts = {
        str(kind): int(count)
        for kind, count in session.execute(
            select(state_records.c.kind, func.count())
            .group_by(state_records.c.kind)
            .order_by(state_records.c.kind)
        ).all()
    }
    count_mismatches = [
        {
            "kind": kind,
            "source": int(source_counts.get(kind, 0)),
            "database": int(database_counts.get(kind, 0)),
        }
        for kind in sorted(set(source_counts) | set(database_counts))
        if int(source_counts.get(kind, 0))
        != int(database_counts.get(kind, 0))
    ]
    upload_domain = upload_domain_report(session)
    task_domain = task_domain_report(session)
    quality_domain = quality_domain_report(session)
    lifecycle_domain = lifecycle_domain_report(session)
    domain_mismatches = _compat_domain_mismatches(session)

    upload_issues = {
        key: upload_domain[key]
        for key in (
            "collection_mismatches",
            "file_mismatches",
            "missing_files",
            "progress_mismatches",
        )
        if upload_domain[key]
    }
    task_issues = {}
    if task_domain["compat_projection_mismatches"]:
        task_issues["compat_projection_mismatches"] = task_domain[
            "compat_projection_mismatches"
        ]
    if task_domain["tasks_without_events"]:
        task_issues["tasks_without_events"] = task_domain[
            "tasks_without_events"
        ]
    quality_issues = {}
    if quality_domain["compat_projection_mismatches"]:
        quality_issues["compat_projection_mismatches"] = quality_domain[
            "compat_projection_mismatches"
        ]
    lifecycle_issues = {}
    if lifecycle_domain["compat_projection_mismatches"]:
        lifecycle_issues["compat_projection_mismatches"] = lifecycle_domain[
            "compat_projection_mismatches"
        ]
    integrity = {
        key: value
        for key, value in lifecycle_domain["issues"].items()
        if value
    }
    if integrity:
        lifecycle_issues["integrity_issues"] = integrity
    cross_domain = {
        key: value for key, value in domain_mismatches.items() if value
    }
    issues = {
        "domain_conflicts": conflicts,
        "record_count_mismatches": count_mismatches,
        "source_changed_during_import": source_changed,
        "upload": upload_issues,
        "task": task_issues,
        "quality": quality_issues,
        "lifecycle": lifecycle_issues,
        "domain_mismatches": cross_domain,
    }
    return issues, upload_domain, task_domain, quality_domain, lifecycle_domain


def import_json(
    settings,
    source: Path,
    *,
    replace: bool = False,
    dry_run: bool = False,
    batch_size: int = 500,
):
    """Import all legacy kinds without modifying the source directory."""

    if replace and os.environ.get("PIPELINE_MIGRATION_ALLOW_REPLACE") != "1":
        raise DomainError(
            "--replace 仅允许隔离演练并显式设置 "
            "PIPELINE_MIGRATION_ALLOW_REPLACE=1 后使用",
            403,
        )
    source_path = Path(source).expanduser().resolve()
    source_fingerprint, counts, total_records, source_job_robots = (
        _scan_source(source_path)
    )
    if dry_run:
        return {
            "ok": True,
            "dry_run": True,
            "records": total_records,
            "kinds": dict(sorted(counts.items())),
        }
    engine = make_engine(settings)
    sessions = make_session_factory(engine)
    imported = 0
    changed = 0
    resumed = False
    upload_domain_records = 0
    quality_domain_records = 0
    lifecycle_domain_records = 0
    upload_manifests = Counter()
    conflicts = []
    now = datetime.now(UTC)
    try:
        with engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as lock_connection:
            lock_connection.execute(
                text("SELECT pg_advisory_lock(:key)"),
                {"key": SCHEDULER_LOCK_KEY},
            )
            try:
                with sessions() as session:
                    existing = (
                        session.execute(
                            select(state_records.c.kind).limit(1)
                        ).first()
                        is not None
                    )
                    if existing and not replace:
                        checkpoint = session.execute(
                            select(audit_events.c.payload)
                            .where(
                                audit_events.c.event == "state.import",
                                audit_events.c.subject == str(source_path),
                                audit_events.c.payload.contains(
                                    {"source_fingerprint": source_fingerprint}
                                ),
                            )
                            .order_by(audit_events.c.id.desc())
                            .limit(1)
                        ).scalar_one_or_none()
                        status = (
                            checkpoint.get("status")
                            if isinstance(checkpoint, dict)
                            else None
                        )
                        if status not in {"RUNNING", "FAILED"}:
                            raise DomainError(
                                "目标 state_records 非空；仅允许在隔离演练使用 --replace",
                                409,
                            )
                        resumed = True

                size = max(1, batch_size)
                start = 0
                for batch in _batches(
                    _iter_source_records(source_path), size
                ):
                    with sessions.begin() as session:
                        if not replace:
                            mismatched = _batch_content_mismatches(session, batch)
                            if mismatched:
                                raise DomainError(
                                    "续跑目标中存在与源不一致的记录："
                                    + ", ".join(
                                        f"{kind}/{identifier}"
                                        for kind, identifier in mismatched[:5]
                                    ),
                                    409,
                                )
                        processed = []
                        for kind, identifier, payload in batch:
                            created = payload.get("created_at", 0)
                            if type(created) not in (int, float):
                                raise DomainError(
                                    f"源记录 created_at 无效：{kind}/{identifier}",
                                    500,
                                )
                            content_hash = digest(payload)
                            statement = pg_insert(state_records).values(
                                kind=kind,
                                record_id=identifier,
                                payload=payload,
                                created_at=float(created),
                                content_hash=content_hash,
                                version=1,
                                updated_at=now,
                            )
                            if replace:
                                statement = statement.on_conflict_do_update(
                                    index_elements=["kind", "record_id"],
                                    set_={
                                        "payload": payload,
                                        "created_at": float(created),
                                        "content_hash": content_hash,
                                        "version": state_records.c.version + 1,
                                        "updated_at": now,
                                    },
                                )
                            else:
                                statement = statement.on_conflict_do_nothing(
                                    index_elements=["kind", "record_id"]
                                )
                            result = session.execute(
                                statement.returning(state_records.c.record_id)
                            )
                            imported += 1
                            was_changed = (
                                result.scalar_one_or_none() is not None
                            )
                            changed += int(was_changed)
                            processed.append(
                                (kind, identifier, payload, was_changed)
                            )

                        for kind, identifier, payload, was_changed in processed:
                            if kind == "upload":
                                manifest, manifest_source = (
                                    resolve_upload_manifest(
                                        settings, identifier, payload
                                    )
                                )
                                status = upload_projection_status(
                                    session,
                                    identifier,
                                    payload,
                                    manifest=manifest,
                                )
                                if status == CONFLICT:
                                    conflicts.append(
                                        {
                                            "domain": "upload",
                                            "kind": kind,
                                            "id": identifier,
                                        }
                                    )
                                elif was_changed or status == GAP:
                                    sync_upload_record(
                                        session,
                                        identifier,
                                        payload,
                                        manifest=manifest,
                                    )
                                    upload_domain_records += 1
                                    upload_manifests[manifest_source] += 1
                                continue

                            if kind in TASK_KINDS:
                                record_conflicts = []
                                task_status = task_projection_status(
                                    session, kind, identifier, payload
                                )
                                if task_status == CONFLICT:
                                    record_conflicts.append(
                                        {
                                            "domain": "task",
                                            "kind": kind,
                                            "id": identifier,
                                        }
                                    )
                                work_status = work_item_projection_status(
                                    session, kind, identifier, payload
                                )
                                if work_status == CONFLICT:
                                    record_conflicts.append(
                                        {
                                            "domain": "work_item",
                                            "kind": kind,
                                            "id": identifier,
                                        }
                                    )
                                if record_conflicts:
                                    conflicts.extend(record_conflicts)
                                    continue
                                if was_changed or task_status == GAP:
                                    sync_task_record(
                                        session,
                                        kind,
                                        identifier,
                                        payload,
                                        robot_map=source_job_robots,
                                        now=now,
                                    )
                                if was_changed or work_status == GAP:
                                    sync_work_item(
                                        session, kind, identifier, payload
                                    )
                                continue

                            if kind in QUALITY_KINDS:
                                status = quality_projection_status(
                                    session, kind, identifier, payload
                                )
                                if status == CONFLICT:
                                    conflicts.append(
                                        {
                                            "domain": "quality",
                                            "kind": kind,
                                            "id": identifier,
                                        }
                                    )
                                elif was_changed or status == GAP:
                                    sync_quality_record(
                                        session,
                                        kind,
                                        identifier,
                                        payload,
                                    )
                                    quality_domain_records += 1
                                continue

                            if kind in LIFECYCLE_KINDS:
                                status = lifecycle_projection_status(
                                    session, kind, identifier, payload
                                )
                                if status == CONFLICT:
                                    conflicts.append(
                                        {
                                            "domain": "lifecycle",
                                            "kind": kind,
                                            "id": identifier,
                                        }
                                    )
                                elif was_changed or status == GAP:
                                    sync_lifecycle_record(
                                        session,
                                        kind,
                                        identifier,
                                        payload,
                                        now=now,
                                    )
                                    lifecycle_domain_records += 1

                        session.execute(
                            pg_insert(audit_events).values(
                                event="state.import",
                                subject=str(source_path),
                                payload={
                                    "batch_start": start,
                                    "batch_size": len(batch),
                                    "replace": replace,
                                    "source_fingerprint": source_fingerprint,
                                    "status": "RUNNING",
                                    "records_seen": total_records,
                                    "records_changed": changed,
                                },
                                created_at=now,
                            )
                        )
                    start += len(batch)

                with sessions.begin() as session:
                    final_fingerprint, final_counts, _, _ = _scan_source(
                        source_path
                    )
                    source_changed = (
                        final_fingerprint != source_fingerprint
                        or final_counts != counts
                    )
                    issues, _, task_domain, quality_domain, lifecycle_domain = (
                        _integrity_issues(
                            session,
                            counts,
                            conflicts,
                            source_changed=source_changed,
                        )
                    )
                    ok = not any(issues.values())
                    session.execute(
                        pg_insert(audit_events).values(
                            event="state.import",
                            subject=str(source_path),
                            payload={
                                "batch_start": total_records,
                                "batch_size": 0,
                                "replace": replace,
                                "source_fingerprint": source_fingerprint,
                                "status": "COMPLETE" if ok else "FAILED",
                                "records_seen": total_records,
                                "records_changed": changed,
                                "integrity_issues": issues,
                            },
                            created_at=datetime.now(UTC),
                        )
                    )
            finally:
                lock_connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": SCHEDULER_LOCK_KEY},
                )
        return {
            "ok": ok,
            "records": imported,
            "changed": changed,
            "replace": replace,
            "resumed": resumed,
            "kinds": dict(sorted(counts.items())),
            "upload_domain": {
                "records": upload_domain_records,
                "manifests": dict(sorted(upload_manifests.items())),
            },
            "task_domain": task_domain,
            "quality_domain": quality_domain,
            "quality_domain_records": quality_domain_records,
            "lifecycle_domain": lifecycle_domain,
            "lifecycle_domain_records": lifecycle_domain_records,
            "integrity_issues": issues,
        }
    finally:
        engine.dispose()


def _batch_content_mismatches(session, batch):
    by_kind = {}
    for kind, identifier, payload in batch:
        by_kind.setdefault(kind, {})[identifier] = digest(payload)
    mismatched = []
    for kind, expected in by_kind.items():
        rows = session.execute(
            select(
                state_records.c.record_id,
                state_records.c.content_hash,
            ).where(
                state_records.c.kind == kind,
                state_records.c.record_id.in_(list(expected)),
            )
        ).all()
        for identifier, content_hash in rows:
            if expected.get(identifier) != content_hash:
                mismatched.append((kind, identifier))
    return sorted(mismatched)


def _compat_domain_mismatches(session) -> dict[str, list]:
    normalized_uploads = dict(
        session.execute(
            select(upload_records.c.id, upload_records.c.content_hash)
        ).all()
    )
    compat_uploads = dict(
        session.execute(
            select(state_records.c.record_id, state_records.c.content_hash).where(
                state_records.c.kind == "upload"
            )
        ).all()
    )
    upload_keys = sorted(
        [key]
        for key in set(normalized_uploads) | set(compat_uploads)
        if normalized_uploads.get(key) != compat_uploads.get(key)
    )
    normalized_tasks = {
        (kind, identifier): content_hash
        for kind, identifier, content_hash in session.execute(
            select(
                task_records.c.kind,
                task_records.c.id,
                task_records.c.content_hash,
            )
        ).all()
    }
    compat_tasks = {
        (kind, identifier): content_hash
        for kind, identifier, content_hash in session.execute(
            select(
                state_records.c.kind,
                state_records.c.record_id,
                state_records.c.content_hash,
            ).where(state_records.c.kind.in_(sorted(TASK_KINDS)))
        ).all()
    }
    task_keys = sorted(
        [list(key) for key in set(normalized_tasks) | set(compat_tasks)
         if normalized_tasks.get(key) != compat_tasks.get(key)]
    )
    return {
        "upload": upload_keys,
        "task": task_keys,
        "quality": quality_compat_mismatches(session),
        "lifecycle": lifecycle_compat_mismatches(session),
    }


def export_json(settings, destination: Path):
    """Export an isolated copy of PostgreSQL state; never overwrites data."""

    destination = Path(destination).expanduser().resolve()
    if destination.exists() and any(destination.iterdir()):
        raise DomainError("反向导出目标必须为空目录", 409)
    destination.mkdir(parents=True, exist_ok=True)
    engine = make_engine(settings)
    sessions = make_session_factory(engine)
    try:
        with sessions() as session:
            mismatches = _compat_domain_mismatches(session)
            lifecycle_integrity = lifecycle_integrity_issues(session)
            if (
                mismatches["upload"]
                or mismatches["task"]
                or mismatches["quality"]
                or mismatches["lifecycle"]
                or any(lifecycle_integrity.values())
            ):
                raise DomainError(
                    "规范化领域表与兼容投影不一致，请先执行 backfill-uploads / "
                    "backfill-tasks / backfill-quality / backfill-lifecycle 再导出",
                    409,
                )
            legacy_rows = session.execute(
                select(
                    state_records.c.kind,
                    state_records.c.record_id,
                    state_records.c.payload,
                )
                .where(
                    state_records.c.kind != "upload",
                    ~state_records.c.kind.in_(sorted(TASK_KINDS)),
                    ~state_records.c.kind.in_(sorted(QUALITY_KINDS)),
                    ~state_records.c.kind.in_(sorted(LIFECYCLE_KINDS)),
                )
                .order_by(state_records.c.kind, state_records.c.record_id)
            ).all()
            upload_rows = session.execute(
                select(upload_records).order_by(upload_records.c.id)
            ).mappings().all()
            task_rows = session.execute(
                select(task_records).order_by(
                    task_records.c.kind, task_records.c.id
                )
            ).mappings().all()
            quality_rows = export_quality_records(session)
            lifecycle_rows = export_lifecycle_records(session)
        rows = [
            (kind, identifier, payload)
            for kind, identifier, payload in legacy_rows
        ]
        rows.extend(
            ("upload", row["id"], deserialize_upload_row(row))
            for row in upload_rows
        )
        rows.extend(
            (row["kind"], row["id"], deserialize_task_row(row))
            for row in task_rows
        )
        rows.extend(quality_rows)
        rows.extend(lifecycle_rows)
        rows.sort(key=lambda item: (item[0], item[1]))
        counts = Counter()
        manifest = []
        for kind, identifier, payload in rows:
            if not STATE_KIND.fullmatch(kind):
                raise DomainError(f"导出的状态类型不合法：{kind}", 500)
            path = destination / kind / f"{identifier}.json"
            atomic_json(path, payload)
            counts[kind] += 1
            manifest.append(
                {
                    "kind": kind,
                    "id": identifier,
                    "sha256": digest(payload),
                }
            )
        atomic_json(
            destination / ".postgres-export.json",
            {
                "version": 1,
                "exported_at": datetime.now(UTC).isoformat(),
                "records": len(rows),
                "kinds": dict(sorted(counts.items())),
                "manifest": manifest,
            },
        )
        return {
            "ok": True,
            "destination": str(destination),
            "records": len(rows),
            "kinds": dict(sorted(counts.items())),
        }
    finally:
        engine.dispose()


def verify_state(settings, source: Path):
    """Compare every kind, ID and normalized JSON payload in both directions."""

    source_rows = {
        (kind, identifier): payload
        for kind, identifier, payload in _source_records(source)
    }
    engine = make_engine(settings)
    sessions = make_session_factory(engine)
    try:
        with sessions() as session:
            database_rows = {
                (kind, identifier): payload
                for kind, identifier, payload in session.execute(
                    select(
                        state_records.c.kind,
                        state_records.c.record_id,
                        state_records.c.payload,
                    ).where(
                        state_records.c.kind != "upload",
                        ~state_records.c.kind.in_(sorted(TASK_KINDS)),
                        ~state_records.c.kind.in_(sorted(QUALITY_KINDS)),
                        ~state_records.c.kind.in_(sorted(LIFECYCLE_KINDS)),
                    )
                ).all()
            }
            normalized_uploads = {
                row["id"]: deserialize_upload_row(row)
                for row in session.execute(select(upload_records))
                .mappings()
                .all()
            }
            for identifier, payload in normalized_uploads.items():
                database_rows[("upload", identifier)] = payload
            normalized_tasks = {
                (row["kind"], row["id"]): deserialize_task_row(row)
                for row in session.execute(select(task_records)).mappings().all()
            }
            for key, payload in normalized_tasks.items():
                database_rows[key] = payload
            normalized_quality = {
                (kind, identifier): payload
                for kind, identifier, payload in export_quality_records(session)
            }
            for key, payload in normalized_quality.items():
                database_rows[key] = payload
            normalized_lifecycle = {
                (kind, identifier): payload
                for kind, identifier, payload in export_lifecycle_records(session)
            }
            for key, payload in normalized_lifecycle.items():
                database_rows[key] = payload
            compat_uploads = {
                identifier: payload
                for identifier, payload in session.execute(
                    select(
                        state_records.c.record_id,
                        state_records.c.payload,
                    ).where(state_records.c.kind == "upload")
                ).all()
            }
            compat_tasks = {
                (kind, identifier): payload
                for kind, identifier, payload in session.execute(
                    select(
                        state_records.c.kind,
                        state_records.c.record_id,
                        state_records.c.payload,
                    ).where(state_records.c.kind.in_(sorted(TASK_KINDS)))
                ).all()
            }
            compat_quality = {
                (kind, identifier): payload
                for kind, identifier, payload in session.execute(
                    select(
                        state_records.c.kind,
                        state_records.c.record_id,
                        state_records.c.payload,
                    ).where(state_records.c.kind.in_(sorted(QUALITY_KINDS)))
                ).all()
            }
            compat_lifecycle = {
                (kind, identifier): payload
                for kind, identifier, payload in session.execute(
                    select(
                        state_records.c.kind,
                        state_records.c.record_id,
                        state_records.c.payload,
                    ).where(state_records.c.kind.in_(sorted(LIFECYCLE_KINDS)))
                ).all()
            }
            domain = upload_domain_report(session)
            task_report = task_domain_report(session)
            quality_report = quality_domain_report(session)
            lifecycle_report = lifecycle_domain_report(session)
            domain_mismatches = _compat_domain_mismatches(session)
    finally:
        engine.dispose()
    missing = sorted(set(source_rows) - set(database_rows))
    extra = sorted(set(database_rows) - set(source_rows))
    changed = sorted(
        key
        for key in set(source_rows) & set(database_rows)
        if digest(source_rows[key]) != digest(database_rows[key])
    )
    issues = {
        "missing_in_database": [list(key) for key in missing],
        "extra_in_database": [list(key) for key in extra],
        "changed": [list(key) for key in changed],
    }
    compat_mismatches = sorted(
        identifier
        for identifier in set(normalized_uploads) | set(compat_uploads)
        if identifier not in compat_uploads
        or identifier not in normalized_uploads
        or digest(compat_uploads[identifier])
        != digest(normalized_uploads[identifier])
    )
    domain_issues = {
        "compat_projection_mismatches": compat_mismatches,
        "collection_mismatches": domain["collection_mismatches"],
        "file_mismatches": domain["file_mismatches"],
        "progress_mismatches": domain["progress_mismatches"],
        "missing_files": domain["missing_files"],
    }
    task_compat_mismatches = sorted(
        [list(key) for key in set(normalized_tasks) | set(compat_tasks)
         if normalized_tasks.get(key) is None
         or compat_tasks.get(key) is None
         or digest(compat_tasks[key]) != digest(normalized_tasks[key])]
    )
    task_issues = {
        "compat_projection_mismatches": task_compat_mismatches,
        "tasks_without_events": task_report["tasks_without_events"],
    }
    quality_compat = sorted(
        list(key)
        for key in set(normalized_quality) | set(compat_quality)
        if normalized_quality.get(key) is None
        or compat_quality.get(key) is None
        or digest(compat_quality[key]) != digest(normalized_quality[key])
    )
    quality_issues = {
        "compat_projection_mismatches": quality_compat,
    }
    lifecycle_compat = sorted(
        list(key)
        for key in set(normalized_lifecycle) | set(compat_lifecycle)
        if normalized_lifecycle.get(key) is None
        or compat_lifecycle.get(key) is None
        or digest(compat_lifecycle[key]) != digest(normalized_lifecycle[key])
    )
    lifecycle_issues = {
        "compat_projection_mismatches": lifecycle_compat,
    }
    lifecycle_integrity = {
        key: value
        for key, value in lifecycle_report["issues"].items()
        if value
    }
    if lifecycle_integrity:
        lifecycle_issues["integrity_issues"] = lifecycle_integrity
    ok = (
        not any(issues.values())
        and not any(domain_issues.values())
        and not any(task_issues.values())
        and not any(quality_issues.values())
        and not any(lifecycle_issues.values())
        and not domain_mismatches["upload"]
        and not domain_mismatches["task"]
        and not domain_mismatches["quality"]
        and not domain_mismatches["lifecycle"]
    )
    return {
        "ok": ok,
        "source_records": len(source_rows),
        "database_records": len(database_rows),
        **issues,
        "upload_domain": {
            **domain,
            **domain_issues,
        },
        "task_domain": {
            **task_report,
            **task_issues,
        },
        "quality_domain": {
            **quality_report,
            **quality_issues,
        },
        "lifecycle_domain": {
            **lifecycle_report,
            **lifecycle_issues,
        },
    }


def dump_json(value):
    return json.loads(canonical(value).decode("utf-8"))
