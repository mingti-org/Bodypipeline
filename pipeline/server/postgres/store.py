"""PostgreSQL-backed authoritative Store used after the P5 cutover."""

from __future__ import annotations

import os
import re
import threading
import time
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import (
    Float,
    case,
    cast,
    delete,
    func,
    or_,
    select,
    text,
    tuple_,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError

from pipeline.shared.core import (
    DomainError,
    canonical,
    digest,
    normalize_number_filters,
)

from .lifecycle_domain import (
    LIFECYCLE_KINDS,
    count_lifecycle_by,
    delete_lifecycle_record,
    lifecycle_counts,
    lifecycle_present_kinds,
    load_lifecycle_payload,
    persist_lifecycle_write,
    query_lifecycle_payloads,
    record_audit_event,
    record_operation,
)
from .models import (
    execution_attempts,
    execution_submissions,
    resource_claims,
    state_records,
    task_records,
    upload_records,
    work_items,
)
from .projection_check import CONFLICT, CONSISTENT, GAP
from .quality_domain import (
    QUALITY_KINDS,
    count_quality_by,
    delete_quality_record,
    load_quality_payload,
    persist_quality_write,
    quality_counts,
    quality_present_kinds,
    query_quality_payloads,
)
from .task_domain import (
    TASK_KINDS,
    count_task_by,
    delete_task_record,
    deserialize_task_row,
    load_task_payload,
    persist_task_write,
    query_task_payloads,
    sync_task_record,
)
from .upload_domain import (
    count_upload_by,
    delete_upload_record,
    load_upload_payload,
    load_upload_payloads,
    pending_conversion_upload_payloads,
    query_upload_payloads,
    reconcile_upload_progress,
    sync_upload_record,
    upload_progress_map,
)
from .upload_domain import (
    record_upload_progress as persist_upload_progress,
)
from .upload_domain import (
    reset_upload_progress as persist_upload_progress_reset,
)

UTC = timezone.utc

COMPONENT = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}")
SCHEDULER_LOCK_KEY = 318420430002
AUTHORITY_LOCK_KEY = 318420430003
AUTHORITY_CHECK_INTERVAL_SECONDS = 1.0
SUCCESS_STATES = frozenset(
    {"COMPLETED", "CONVERTED", "SYNTHETIC_READY", "COMMITTED"}
)
FAILED_STATES = frozenset({"FAILED", "DELETE_FAILED", "QUARANTINED", "BLOCKED"})
EXTERNAL_ACTIVE_STATES = frozenset(
    {"INTENDED", "SUBMITTED", "RUNNING", "UNKNOWN", "RECONCILING"}
)
PINNED_ATTEMPT_STATES = frozenset({"RUNNING", "RECONCILING"})


class _ResourceBusy(Exception):
    pass


def _component(value: str) -> str:
    if not isinstance(value, str) or not COMPONENT.fullmatch(value):
        raise DomainError("非法状态文件类型或 ID", 400)
    return value


def _created_at(payload: dict) -> float:
    value = payload.get("created_at", 0)
    if type(value) not in (int, float):
        raise DomainError("状态记录 created_at 无效", 500)
    return float(value)


def _work_state(record_state: str) -> str:
    if record_state in SUCCESS_STATES:
        return "COMPLETED"
    if record_state in FAILED_STATES:
        return "FAILED"
    if record_state in {"QUEUED", "RUNNING", "INTERRUPTED", "CANCELLED"}:
        return record_state
    return "CANCELLED"


def sync_work_item(session, kind: str, key: str, payload: dict):
    """Keep durable work items aligned with an authoritative state record.

    Callers must invoke this inside the same transaction that writes the
    ``state_records`` row.  Both ``PostgresStore.put`` and JSON import rely on
    this invariant so a visible queued record is always claimable.
    """

    now = datetime.now(UTC)
    record_state = str(payload.get("state", ""))
    existing = session.execute(
        select(work_items).where(
            work_items.c.kind == kind,
            work_items.c.record_id == key,
        )
    ).first()
    if record_state == "QUEUED":
        if existing is not None and existing.state == "RUNNING":
            _release_claims(session, existing, now, state="INTERRUPTED")
        resources = _resource_keys(session, kind, key, payload)
        session.execute(
            pg_insert(work_items)
            .values(
                kind=kind,
                record_id=key,
                state="QUEUED",
                priority=float(payload.get("created_at") or 0),
                available_at=now,
                resource_keys=resources,
                completed_at=None,
            )
            .on_conflict_do_update(
                index_elements=["kind", "record_id"],
                set_={
                    "state": "QUEUED",
                    "priority": float(payload.get("created_at") or 0),
                    "available_at": now,
                    "resource_keys": resources,
                    "claimed_by": None,
                    "attempt_id": None,
                    "updated_at": now,
                    "completed_at": None,
                    "last_error": None,
                },
            )
        )
        return
    if existing is None:
        if record_state == "RUNNING":
            session.execute(
                pg_insert(work_items).values(
                    kind=kind,
                    record_id=key,
                    state="RUNNING",
                    priority=float(payload.get("created_at") or 0),
                    resource_keys=_resource_keys(session, kind, key, payload),
                )
            )
        return
    if record_state == "RUNNING":
        session.execute(
            update(work_items)
            .where(work_items.c.id == existing.id)
            .values(updated_at=now)
        )
        return
    _release_claims(
        session,
        existing,
        now,
        state=_work_state(record_state),
        error=str(payload.get("error") or "") or None,
    )


def cancel_work_item(session, kind: str, key: str, error: str):
    item = session.execute(
        select(work_items).where(
            work_items.c.kind == kind,
            work_items.c.record_id == key,
        )
    ).first()
    if item is not None:
        _release_claims(
            session, item, datetime.now(UTC), state="CANCELLED", error=error
        )


def work_item_projection_status(
    session, kind: str, key: str, payload: dict
) -> str:
    """Classify the durable queue projection without taking active ownership."""

    record_state = str(payload.get("state") or "")
    item_state = session.execute(
        select(work_items.c.state).where(
            work_items.c.kind == kind,
            work_items.c.record_id == key,
        )
    ).scalar_one_or_none()
    if record_state == "QUEUED":
        if item_state is None:
            return GAP
        return CONSISTENT if item_state == "QUEUED" else CONFLICT
    if record_state == "RUNNING":
        if item_state is None:
            return GAP
        return CONSISTENT if item_state == "RUNNING" else CONFLICT
    expected = _work_state(record_state)
    if item_state is None or item_state == expected:
        return CONSISTENT
    return CONFLICT


def _release_claims(session, item, now, *, state, error=None):
    if item.attempt_id:
        session.execute(
            delete(resource_claims).where(
                resource_claims.c.attempt_id == item.attempt_id
            )
        )
        session.execute(
            update(execution_attempts)
            .where(
                execution_attempts.c.id == item.attempt_id,
                execution_attempts.c.state.in_(["RUNNING", "RECONCILING"]),
            )
            .values(state=state, finished_at=now, error=error)
        )
    session.execute(
        update(work_items)
        .where(work_items.c.id == item.id)
        .values(
            state=state,
            claimed_by=None,
            attempt_id=None,
            completed_at=now,
            updated_at=now,
            last_error=error,
        )
    )


def _resource_keys(session, kind: str, key: str, payload: dict):
    resources = set()
    if kind == "job":
        resources.add(f"job:{key}")
    job_ids = set()
    if payload.get("job_id"):
        job_ids.add(str(payload["job_id"]))
    if payload.get("source_job_id"):
        job_ids.add(str(payload["source_job_id"]))
    for identifier in payload.get("source_job_ids") or []:
        if identifier:
            job_ids.add(str(identifier))
    resources.update(f"job:{identifier}" for identifier in job_ids)
    paths = []
    if payload.get("dataset_path"):
        paths.append(str(payload["dataset_path"]))
    if kind == "dataset_deletion":
        for record in payload.get("records") or []:
            if (
                isinstance(record, dict)
                and record.get("kind") == "job"
                and record.get("id")
            ):
                resources.add(f"job:{record['id']}")
        for target in payload.get("targets") or []:
            if isinstance(target, dict) and target.get("path"):
                paths.append(str(target["path"]))
    if job_ids:
        rows = session.execute(
            select(task_records.c.id, task_records.c.dataset_path).where(
                task_records.c.kind == "job",
                task_records.c.id.in_(job_ids),
            )
        ).all()
        found = set()
        for _identifier, dataset_path in rows:
            found.add(str(_identifier))
            if dataset_path:
                paths.append(str(dataset_path))
        missing = sorted(set(job_ids) - found)
        if missing:
            legacy_rows = session.execute(
                select(
                    state_records.c.record_id,
                    state_records.c.payload,
                ).where(
                    state_records.c.kind == "job",
                    state_records.c.record_id.in_(missing),
                )
            ).all()
            for _identifier, legacy_payload in legacy_rows:
                if isinstance(legacy_payload, dict) and legacy_payload.get(
                    "dataset_path"
                ):
                    paths.append(str(legacy_payload["dataset_path"]))
    for value in paths:
        try:
            resources.add("path:" + str(Path(value).resolve()))
        except (OSError, ValueError):
            resources.add("path:" + value)
    return sorted(resources)


def _task_row_for_update(session, kind: str, task_id: str):
    return (
        session.execute(
            select(task_records)
            .where(
                task_records.c.kind == kind,
                task_records.c.id == task_id,
            )
            .with_for_update()
        )
        .mappings()
        .first()
    )


def _hydrate_task_row(session, kind: str, task_id: str, now):
    row = _task_row_for_update(session, kind, task_id)
    if row is not None:
        return row
    legacy = session.execute(
        select(state_records.c.payload, state_records.c.version)
        .where(
            state_records.c.kind == kind,
            state_records.c.record_id == task_id,
        )
        .with_for_update()
    ).first()
    if legacy is None or not isinstance(legacy.payload, dict):
        return None
    sync_task_record(
        session,
        kind,
        task_id,
        legacy.payload,
        version=int(legacy.version),
        now=now,
    )
    return _task_row_for_update(session, kind, task_id)


class PostgresStore:
    """A drop-in Store implementation with atomic per-record writes.

    Business state is committed in one PostgreSQL transaction.  Queued task
    records also update ``work_items`` and resource claims in that same
    transaction, so a task cannot become visible without a durable work item.
    """

    backend = "postgres"
    _component = staticmethod(_component)
    supports_upload_domain = True

    def __init__(self, settings, session_factory, *, read_only=None):
        self.settings = settings
        self.session_factory = session_factory
        self.path = (settings.root / "state").absolute()
        self.read_only = settings.read_only if read_only is None else bool(read_only)
        self._attempt_context: ContextVar[str | None] = ContextVar(
            f"imply-attempt-{id(self)}", default=None
        )
        # Lock journals and legacy import tooling still use this directory.  No
        # authoritative business record is written as JSON in PostgreSQL mode.
        if not self.read_only:
            self.path.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self._change_listeners = []
        self._authority_lock = threading.Lock()
        self._authority_connection = None
        self._authority_owner = None
        self._authority_role = None
        self._authority_backend_pid = None
        self._authority_required = False
        self._authority_checked_at = 0.0
        self._authority_lost = False

    def _ensure_writable(self):
        if self.read_only:
            raise DomainError("只读验证角色禁止写入状态", 403)

    def acquire_authority(self, role: str) -> str:
        """Take the database-wide single-writer lease for execution roles.

        The PostgreSQL session-level advisory lock is held for the lifetime of
        this store.  It is released automatically if the process or database
        connection dies, so a restarted server can recover without waiting for
        an application lease to expire.  Other active roles against the same
        database are refused before recovery or queue claiming starts.
        """

        self._ensure_writable()
        with self._authority_lock:
            if self._authority_connection is not None:
                return self._authority_owner
            self._authority_required = True
            engine = self.session_factory.kw.get("bind")
            if engine is None:
                raise RuntimeError("数据库会话工厂缺少 engine，无法获取执行权")
            connection = engine.connect().execution_options(
                isolation_level="AUTOCOMMIT"
            )
            try:
                acquired = connection.execute(
                    text("SELECT pg_try_advisory_lock(:key)"),
                    {"key": AUTHORITY_LOCK_KEY},
                ).scalar_one()
            except Exception:
                connection.close()
                raise
            if not acquired:
                connection.close()
                raise DomainError(
                    "同一数据库已有活动的执行服务；"
                    "本次交付仅允许单活执行实例，请先停止旧实例",
                    409,
                )
            try:
                backend_pid = int(
                    connection.execute(
                        text("SELECT pg_backend_pid()")
                    ).scalar_one()
                )
            except Exception:
                try:
                    connection.invalidate()
                finally:
                    connection.close()
                raise
            owner = f"{role}:{os.getpid()}:{uuid.uuid4().hex}"
            self._authority_connection = connection
            self._authority_owner = owner
            self._authority_role = role
            self._authority_backend_pid = backend_pid
            self._authority_checked_at = time.monotonic()
            self._authority_lost = False
            return owner

    def release_authority(self) -> None:
        with self._authority_lock:
            connection = self._authority_connection
            self._authority_connection = None
            self._authority_owner = None
            self._authority_role = None
            self._authority_backend_pid = None
            self._authority_lost = False
            if connection is not None:
                try:
                    # The session-level advisory lock belongs to the physical
                    # PostgreSQL backend.  Returning the pooled connection
                    # without invalidating it would keep the lock alive while
                    # this Store reports that authority was released.
                    connection.invalidate()
                except Exception:
                    pass
                try:
                    connection.close()
                except Exception:
                    pass

    def authority_status(self) -> dict:
        with self._authority_lock:
            return {
                "acquired": self._authority_connection is not None,
                "required": self._authority_required,
                "role": self._authority_role,
                "owner": self._authority_owner,
                "lost": self._authority_lost,
            }

    def _assert_authority(self, *, force: bool = False) -> None:
        """Fence writes from a process that has lost its database lease."""

        now = time.monotonic()
        with self._authority_lock:
            if self._authority_lost:
                raise DomainError("执行权已失效，拒绝继续写入或提交外部作业", 409)
            if self._authority_required and self._authority_connection is None:
                raise DomainError("执行权已释放，拒绝继续写入或提交外部作业", 409)
            if self._authority_connection is None:
                return
            if (
                not force
                and now - self._authority_checked_at
                < AUTHORITY_CHECK_INTERVAL_SECONDS
            ):
                return
            try:
                backend_pid, lock_present = self._authority_connection.execute(
                    text(
                        "SELECT pg_backend_pid(), EXISTS ("
                        "SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'advisory' "
                        "AND pid = pg_backend_pid() "
                        "AND granted "
                        "AND ((classid::bigint << 32) | objid::bigint) = :key)"
                    ),
                    {"key": AUTHORITY_LOCK_KEY},
                ).one()
            except Exception as exc:
                self._authority_lost = True
                raise DomainError(
                    "执行权已失效，拒绝继续写入或提交外部作业", 409
                ) from exc
            if (
                int(backend_pid) != self._authority_backend_pid
                or not bool(lock_present)
            ):
                self._authority_lost = True
                raise DomainError(
                    "执行权已失效，拒绝继续写入或提交外部作业", 409
                )
            self._authority_checked_at = now

    def _check_attempt_authority(self) -> None:
        if self.current_attempt():
            self._assert_authority(force=True)

    @contextmanager
    def bind_attempt(self, attempt_id):
        token = self._attempt_context.set(attempt_id)
        try:
            yield attempt_id
        finally:
            self._attempt_context.reset(token)

    def current_attempt(self):
        return self._attempt_context.get()

    def _assert_task_write_allowed(self, session, kind, key, value):
        """Validate task ownership and generation inside the caller transaction."""

        item = session.execute(
            select(work_items)
            .where(work_items.c.kind == kind, work_items.c.record_id == key)
            .with_for_update()
        ).first()
        attempt_id = self.current_attempt()
        if attempt_id:
            attempt = session.execute(
                select(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .with_for_update()
            ).first()
            if attempt is None or attempt.state != "RUNNING":
                raise DomainError("执行代次已过期或所有权已转移", 409)
            own_item = session.execute(
                select(work_items)
                .where(work_items.c.id == attempt.work_item_id)
                .with_for_update()
            ).first()
            if (
                own_item is None
                or own_item.state != "RUNNING"
                or own_item.attempt_id != attempt_id
                or own_item.generation != attempt.generation
            ):
                raise DomainError("执行代次已过期或所有权已转移", 409)
            if kind == attempt.kind and key == attempt.record_id:
                if item is None or item.id != own_item.id:
                    raise DomainError("执行代次已过期：待办不存在", 409)
                if str(value.get("state", "")) == "QUEUED":
                    raise DomainError("执行者不能将任务重新排队", 409)
                return item, attempt
            # Side effects on other task records are allowed only when those
            # records have no active owner.  Deletion workers mark targets this
            # way while still holding their own lease and resource claims.
            if item is not None and (
                item.state in {"RUNNING", "RECONCILING"}
                or item.attempt_id is not None
            ):
                raise DomainError("目标记录正在被其他执行者占用", 409)
            return item, attempt

        new_state = str(value.get("state", ""))
        if new_state == "RUNNING":
            raise DomainError("运行状态只能在领取事务中写入", 409)
        if item is not None:
            if item.state == "RECONCILING":
                raise DomainError("外部执行待对账，禁止绕过对账写入", 409)
            if item.state == "RUNNING" or item.attempt_id is not None:
                existing = load_task_payload(session, kind, key)
                existing_state = str(
                    (existing or {}).get("state", "")
                )
                control_fields = {"stage", "cancel_requested", "updated_at"}
                unchanged = isinstance(existing, dict) and all(
                    value.get(key) == existing.get(key)
                    for key in (set(value) | set(existing)) - control_fields
                )
                if (
                    item.state == "RUNNING"
                    and new_state == existing_state == "RUNNING"
                    and value.get("cancel_requested") is True
                    and unchanged
                ):
                    # Control-plane mutations such as cancellation flags and
                    # stage text are allowed, but execution state, claims and
                    # ownership remain untouched without an attempt context.
                    return item, None
                raise DomainError("运行中的任务必须通过执行上下文更新", 409)
        return item, None

    def subscribe(self, listener):
        self._change_listeners.append(listener)

    def _changed(self, kind, identifier):
        for listener in list(self._change_listeners):
            listener(kind, identifier)

    def get(self, kind: str, key: str) -> dict:
        kind, key = _component(kind), _component(key)
        if kind == "upload":
            with self.session_factory() as session:
                payload = load_upload_payload(session, key)
            if payload is None:
                raise DomainError("记录不存在", 404)
            return payload
        if kind in TASK_KINDS:
            with self.session_factory() as session:
                payload = load_task_payload(session, kind, key)
            if payload is None:
                raise DomainError("记录不存在", 404)
            return payload
        if kind in QUALITY_KINDS:
            with self.session_factory() as session:
                payload = load_quality_payload(session, kind, key)
            if payload is None:
                raise DomainError("记录不存在", 404)
            return payload
        if kind in LIFECYCLE_KINDS:
            with self.session_factory() as session:
                payload = load_lifecycle_payload(session, kind, key)
            if payload is None:
                raise DomainError("记录不存在", 404)
            return payload
        with self.session_factory() as session:
            payload = session.execute(
                select(state_records.c.payload).where(
                    state_records.c.kind == kind,
                    state_records.c.record_id == key,
                )
            ).scalar_one_or_none()
        if payload is None:
            raise DomainError("记录不存在", 404)
        return dict(payload)

    def get_many(self, kind: str, keys) -> list[dict]:
        """Load multiple records in input order, batching PostgreSQL reads."""

        kind = _component(kind)
        ordered = [str(key) for key in keys]
        if not ordered:
            return []
        if kind != "upload":
            return [self.get(kind, key) for key in ordered]
        with self.session_factory() as session:
            rows = load_upload_payloads(session, ordered)
        by_id = {row.get("id"): row for row in rows}
        if len(by_id) != len(set(ordered)) or any(
            identifier not in by_id for identifier in ordered
        ):
            raise DomainError("记录不存在", 404)
        return [by_id[identifier] for identifier in ordered]

    def put(
        self,
        kind: str,
        key: str,
        value: dict,
        *,
        manifest: dict | None = None,
        audit: dict | None = None,
    ):
        self._ensure_writable()
        self._check_attempt_authority()
        kind, key = _component(kind), _component(key)
        if not isinstance(value, dict) or ("id" in value and value["id"] != key):
            raise DomainError("状态必须是 JSON 对象且 ID 与文件名一致", 400)
        try:
            canonical(value)
        except (TypeError, ValueError) as exc:
            raise DomainError("状态包含无法序列化的值", 400) from exc
        created_at = _created_at(value)
        content_hash = digest(value)
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            item = attempt = None
            if kind in TASK_KINDS:
                item, attempt = self._assert_task_write_allowed(
                    session, kind, key, value
                )
                previous = session.execute(
                    select(task_records.c.version)
                    .where(
                        task_records.c.kind == kind,
                        task_records.c.id == key,
                    )
                    .with_for_update()
                ).scalar_one_or_none()
                if previous is None:
                    previous = session.execute(
                        select(state_records.c.version).where(
                            state_records.c.kind == kind,
                            state_records.c.record_id == key,
                        )
                    ).scalar_one_or_none()
                version = int(previous or 0) + 1
                persist_task_write(
                    session,
                    kind,
                    key,
                    value,
                    version=version,
                    attempt_id=self.current_attempt(),
                    now=now,
                )
            elif kind in QUALITY_KINDS:
                previous = session.execute(
                    select(state_records.c.version)
                    .where(
                        state_records.c.kind == kind,
                        state_records.c.record_id == key,
                    )
                    .with_for_update()
                ).scalar_one_or_none()
                version = int(previous or 0) + 1
                persist_quality_write(
                    session,
                    kind,
                    key,
                    value,
                    version=version,
                    now=now,
                )
            elif kind in LIFECYCLE_KINDS:
                previous = session.execute(
                    select(state_records.c.version)
                    .where(
                        state_records.c.kind == kind,
                        state_records.c.record_id == key,
                    )
                    .with_for_update()
                ).scalar_one_or_none()
                version = int(previous or 0) + 1
                persist_lifecycle_write(
                    session,
                    kind,
                    key,
                    value,
                    version=version,
                    now=now,
                )
                if audit:
                    audit_values = dict(audit)
                    event = audit_values.pop("event")
                    record_audit_event(
                        session,
                        event,
                        **audit_values,
                        now=now,
                    )
            else:
                previous = session.execute(
                    select(state_records.c.version).where(
                        state_records.c.kind == kind,
                        state_records.c.record_id == key,
                    ).with_for_update()
                ).scalar_one_or_none()
                version = int(previous or 0) + 1
                session.execute(
                    pg_insert(state_records)
                    .values(
                        kind=kind,
                        record_id=key,
                        payload=value,
                        created_at=created_at,
                        content_hash=content_hash,
                        version=version,
                    )
                    .on_conflict_do_update(
                        index_elements=["kind", "record_id"],
                        set_={
                            "payload": value,
                            "created_at": created_at,
                            "content_hash": content_hash,
                            "version": version,
                            "updated_at": now,
                        },
                    )
                )
            if kind in TASK_KINDS:
                if (
                    item is not None
                    and attempt is None
                    and item.state == "RUNNING"
                ):
                    session.execute(
                        update(work_items)
                        .where(work_items.c.id == item.id)
                        .values(updated_at=now)
                    )
                else:
                    self._sync_work_item(session, kind, key, value)
            if kind == "upload":
                sync_upload_record(
                    session,
                    key,
                    value,
                    manifest=manifest,
                    version=version,
                    now=now,
                )
        self._changed(kind, key)

    def delete(self, kind: str, key: str):
        self._ensure_writable()
        kind, key = _component(kind), _component(key)
        with self.session_factory.begin() as session:
            if kind in TASK_KINDS:
                item = session.execute(
                    select(work_items)
                    .where(
                        work_items.c.kind == kind,
                        work_items.c.record_id == key,
                    )
                    .with_for_update()
                ).first()
                if item is not None and (
                    item.state in {"RUNNING", "RECONCILING"}
                    or item.attempt_id is not None
                ):
                    raise DomainError("运行中的任务禁止直接删除", 409)
            if kind == "upload":
                delete_upload_record(session, key)
            if kind in TASK_KINDS:
                delete_task_record(session, kind, key)
            if kind in QUALITY_KINDS:
                delete_quality_record(session, kind, key)
            if kind in LIFECYCLE_KINDS:
                delete_lifecycle_record(session, kind, key)
            exists = session.execute(
                select(state_records.c.record_id).where(
                    state_records.c.kind == kind,
                    state_records.c.record_id == key,
                )
            ).scalar_one_or_none()
            if exists is not None:
                session.execute(
                    delete(state_records).where(
                        state_records.c.kind == kind,
                        state_records.c.record_id == key,
                    )
                )
            if kind in TASK_KINDS:
                self._cancel_work_item(session, kind, key, "state record deleted")
        self._changed(kind, key)

    def all(self, kind: str, *, with_ids: bool = False) -> list[dict]:
        kind = _component(kind)
        if kind == "upload":
            with self.session_factory() as session:
                return query_upload_payloads(session, with_ids=with_ids)
        if kind in TASK_KINDS:
            with self.session_factory() as session:
                return query_task_payloads(session, kind, with_ids=with_ids)
        if kind in QUALITY_KINDS:
            with self.session_factory() as session:
                return query_quality_payloads(
                    session, kind, with_ids=with_ids
                )
        if kind in LIFECYCLE_KINDS:
            with self.session_factory() as session:
                return query_lifecycle_payloads(
                    session, kind, with_ids=with_ids
                )
        with self.session_factory() as session:
            rows = session.execute(
                select(state_records.c.record_id, state_records.c.payload)
                .where(state_records.c.kind == kind)
                .order_by(
                    state_records.c.created_at.desc(),
                    state_records.c.record_id.desc(),
                )
            ).all()
        result = []
        for identifier, payload in rows:
            value = dict(payload)
            # Preserve FileStore's validation contract for manually imported data.
            created = value.get("created_at", 0)
            if type(created) not in (int, float):
                raise DomainError(
                    f"状态文件 created_at 无效：{kind}/{identifier}", 500
                )
            if with_ids and "id" not in value:
                value = {**value, "id": identifier}
            result.append(value)
        return result

    def query_records(
        self,
        kind: str,
        *,
        equals: dict | None = None,
        states: set[str] | tuple[str, ...] | None = None,
        exclude_states: set[str] | tuple[str, ...] | None = None,
        limit: int | None = None,
        with_ids: bool = False,
        since: float | None = None,
        number_gte: dict[str, float] | None = None,
        number_lt: dict[str, float] | None = None,
        non_numeric: set[str] | tuple[str, ...] | None = None,
    ) -> list[dict]:
        kind = _component(kind)
        if limit is not None and (type(limit) is not int or limit < 0):
            raise DomainError("查询条数上限必须是非负整数", 400)
        cutoff = None
        if since is not None:
            if type(since) not in (int, float) or since != since or since in (
                float("inf"),
                float("-inf"),
            ):
                raise DomainError("查询起始时间必须是有限数值", 400)
            cutoff = float(since)
        gte, lt, invalid = normalize_number_filters(
            number_gte, number_lt, non_numeric
        )

        if kind == "upload":
            with self.session_factory() as session:
                return query_upload_payloads(
                    session,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                    limit=limit,
                    with_ids=with_ids,
                    since=cutoff,
                    number_gte=gte,
                    number_lt=lt,
                    non_numeric=invalid,
                )
        if kind in TASK_KINDS:
            with self.session_factory() as session:
                return query_task_payloads(
                    session,
                    kind,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                    limit=limit,
                    with_ids=with_ids,
                    since=cutoff,
                    number_gte=gte,
                    number_lt=lt,
                    non_numeric=invalid,
                )
        if kind in QUALITY_KINDS:
            with self.session_factory() as session:
                return query_quality_payloads(
                    session,
                    kind,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                    limit=limit,
                    with_ids=with_ids,
                    since=cutoff,
                    number_gte=gte,
                    number_lt=lt,
                    non_numeric=invalid,
                )
        if kind in LIFECYCLE_KINDS:
            with self.session_factory() as session:
                return query_lifecycle_payloads(
                    session,
                    kind,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                    limit=limit,
                    with_ids=with_ids,
                    since=cutoff,
                    number_gte=gte,
                    number_lt=lt,
                    non_numeric=invalid,
                )
        statement = select(state_records.c.record_id, state_records.c.payload).where(
            state_records.c.kind == kind
        )
        wanted = dict(equals or {})
        if wanted:
            try:
                canonical(wanted)
            except (TypeError, ValueError) as exc:
                raise DomainError("查询条件包含无法序列化的值", 400) from exc
            statement = statement.where(state_records.c.payload.contains(wanted))
        if states is not None:
            options = [str(item) for item in states]
            if not options:
                return []
            statement = statement.where(
                state_records.c.payload["state"].astext.in_(options)
            )
        if exclude_states is not None:
            excluded = [str(item) for item in exclude_states]
            if excluded:
                statement = statement.where(
                    or_(
                        ~state_records.c.payload.has_key("state"),
                        state_records.c.payload["state"].astext.notin_(excluded),
                    )
                )
        if cutoff is not None:
            payload = state_records.c.payload
            finished = case(
                (
                    func.jsonb_typeof(payload["finished_at"]) == "number",
                    func.nullif(
                        cast(payload["finished_at"].astext, Float), 0.0
                    ),
                ),
                else_=None,
            )
            created = case(
                (
                    func.jsonb_typeof(payload["created_at"]) == "number",
                    func.nullif(cast(payload["created_at"].astext, Float), 0.0),
                ),
                else_=None,
            )
            statement = statement.where(
                func.coalesce(finished, created, 0.0) >= cutoff
            )
        if gte or lt or invalid:
            payload = state_records.c.payload

            def number_value(field):
                raw = payload[field]
                return case(
                    (
                        func.jsonb_typeof(raw) == "number",
                        cast(raw.astext, Float),
                    ),
                    else_=None,
                )

            for field, bound in gte.items():
                value = number_value(field)
                statement = statement.where(
                    value.is_not(None), value >= bound
                )
            for field, bound in lt.items():
                value = number_value(field)
                statement = statement.where(
                    value.is_not(None), value < bound
                )
            for field in invalid:
                statement = statement.where(
                    func.coalesce(
                        func.jsonb_typeof(payload[field]), "missing"
                    )
                    != "number"
                )
        statement = statement.order_by(
            state_records.c.created_at.desc(),
            state_records.c.record_id.desc(),
        )
        if limit is not None:
            statement = statement.limit(limit)
        with self.session_factory() as session:
            rows = session.execute(statement).all()
        result = []
        for identifier, payload in rows:
            value = dict(payload)
            created = value.get("created_at", 0)
            if type(created) not in (int, float):
                raise DomainError(
                    f"状态文件 created_at 无效：{kind}/{identifier}", 500
                )
            if with_ids and "id" not in value:
                value = {**value, "id": identifier}
            result.append(value)
        return result

    def count_by(
        self,
        kind: str,
        field: str,
        *,
        equals: dict | None = None,
        states: set[str] | tuple[str, ...] | None = None,
        exclude_states: set[str] | tuple[str, ...] | None = None,
    ) -> dict[str, int]:
        kind = _component(kind)
        if not isinstance(field, str) or not re.fullmatch(
            r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}", field
        ):
            raise DomainError("统计字段不合法", 400)
        if kind == "upload":
            with self.session_factory() as session:
                return count_upload_by(
                    session,
                    field,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                )
        if kind in TASK_KINDS:
            with self.session_factory() as session:
                return count_task_by(
                    session,
                    kind,
                    field,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                )
        if kind in QUALITY_KINDS:
            with self.session_factory() as session:
                return count_quality_by(
                    session,
                    kind,
                    field,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                )
        if kind in LIFECYCLE_KINDS:
            with self.session_factory() as session:
                return count_lifecycle_by(
                    session,
                    kind,
                    field,
                    equals=equals,
                    states=states,
                    exclude_states=exclude_states,
                )
        value = state_records.c.payload[field].astext
        statement = select(value, func.count()).where(state_records.c.kind == kind)
        wanted = dict(equals or {})
        if wanted:
            try:
                canonical(wanted)
            except (TypeError, ValueError) as exc:
                raise DomainError("查询条件包含无法序列化的值", 400) from exc
            statement = statement.where(state_records.c.payload.contains(wanted))
        if states is not None:
            options = [str(item) for item in states]
            if not options:
                return {}
            statement = statement.where(
                state_records.c.payload["state"].astext.in_(options)
            )
        if exclude_states is not None:
            excluded = [str(item) for item in exclude_states]
            if excluded:
                statement = statement.where(
                    or_(
                        ~state_records.c.payload.has_key("state"),
                        state_records.c.payload["state"].astext.notin_(excluded),
                    )
                )
        statement = statement.group_by(value)
        with self.session_factory() as session:
            rows = session.execute(statement).all()
        return {"" if key is None else str(key): int(count) for key, count in rows}

    def kinds(self) -> list[str]:
        with self.session_factory() as session:
            kinds = set(
                session.execute(
                    select(state_records.c.kind)
                    .where(
                        state_records.c.kind != "upload",
                        ~state_records.c.kind.in_(sorted(TASK_KINDS)),
                        ~state_records.c.kind.in_(sorted(QUALITY_KINDS)),
                        ~state_records.c.kind.in_(sorted(LIFECYCLE_KINDS)),
                    )
                    .distinct()
                    .order_by(state_records.c.kind)
                ).scalars()
            )
            kinds.update(
                session.execute(
                    select(task_records.c.kind).distinct().order_by(task_records.c.kind)
                ).scalars()
            )
            kinds.update(quality_present_kinds(session))
            kinds.update(lifecycle_present_kinds(session))
            if (
                session.execute(
                    select(upload_records.c.id).limit(1)
                ).first()
                is not None
            ):
                kinds.add("upload")
        return sorted(kinds)

    def counts(self) -> dict[str, int]:
        with self.session_factory() as session:
            rows = session.execute(
                select(state_records.c.kind, func.count())
                .where(
                    state_records.c.kind != "upload",
                    ~state_records.c.kind.in_(sorted(TASK_KINDS)),
                    ~state_records.c.kind.in_(sorted(QUALITY_KINDS)),
                    ~state_records.c.kind.in_(sorted(LIFECYCLE_KINDS)),
                )
                .group_by(state_records.c.kind)
                .order_by(state_records.c.kind)
            ).all()
            task_rows = session.execute(
                select(task_records.c.kind, func.count())
                .group_by(task_records.c.kind)
                .order_by(task_records.c.kind)
            ).all()
            uploads = int(
                session.execute(
                    select(func.count()).select_from(upload_records)
                ).scalar_one()
            )
            quality_rows = quality_counts(session)
            lifecycle_rows = lifecycle_counts(session)
        result = {kind: int(count) for kind, count in rows}
        result.update({kind: int(count) for kind, count in task_rows})
        if uploads:
            result["upload"] = uploads
        result.update(quality_rows)
        result.update(lifecycle_rows)
        return dict(sorted(result.items()))

    def record_storage_operation(
        self,
        operation_id: str,
        *,
        kind: str,
        record_id: str,
        action: str,
        state: str,
        expected_generation: int = 0,
        payload: dict | None = None,
        result: dict | None = None,
        error: str | None = None,
    ):
        self._ensure_writable()
        with self.session_factory.begin() as session:
            return record_operation(
                session,
                operation_id,
                kind=kind,
                record_id=record_id,
                action=action,
                state=state,
                expected_generation=expected_generation,
                payload=payload or {},
                result=result,
                error=error,
            )

    def record_audit_event(
        self,
        event: str,
        *,
        subject: str | None = None,
        operation_id: str | None = None,
        record_kind: str | None = None,
        record_id: str | None = None,
        actor_reference: str | None = None,
        permission_reference: str | None = None,
        principal_reference: str | None = None,
        allowed: bool | None = None,
        payload: dict | None = None,
    ):
        self._ensure_writable()
        with self.session_factory.begin() as session:
            return record_audit_event(
                session,
                event,
                subject=subject,
                operation_id=operation_id,
                record_kind=record_kind,
                record_id=record_id,
                actor_reference=actor_reference,
                permission_reference=permission_reference,
                principal_reference=principal_reference,
                allowed=allowed,
                payload=payload,
            )

    def claim_work(
        self,
        kind: str,
        *,
        worker_id: str | None = None,
        max_running: int | None = None,
        lease_seconds: int = 300,
        running_updates: dict | None = None,
    ):
        """Atomically claim the oldest runnable item and its resources."""

        self._ensure_writable()
        kind = _component(kind)
        worker_id = worker_id or f"server:{os.getpid()}"
        now = datetime.now(UTC)
        now_ts = now.timestamp()
        updates = dict(running_updates or {})
        self._assert_authority(force=True)
        with self.session_factory.begin() as session:
            # Serializes the short claim decision when more than one worker or
            # compatibility process exists.  Execution never runs while held.
            session.execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": SCHEDULER_LOCK_KEY},
            )
            if max_running is not None:
                running = session.execute(
                    select(execution_attempts.c.id).where(
                        execution_attempts.c.kind == kind,
                        execution_attempts.c.state.in_(
                            ["RUNNING", "RECONCILING"]
                        ),
                    )
                ).all()
                if len(running) >= max_running:
                    return None
            # Conflicting resource claims are excluded in SQL so a long run of
            # blocked items cannot hide an independent job behind a 50-row page.
            conflict_free = text(
                "NOT EXISTS (SELECT 1 FROM resource_claims rc "
                "WHERE rc.resource_key IN ("
                "SELECT jsonb_array_elements_text(work_items.resource_keys)))"
            )
            batch_size = 50
            cursor = None
            for _batch in range(100):
                query = (
                    select(work_items)
                    .where(
                        work_items.c.kind == kind,
                        work_items.c.state == "QUEUED",
                        work_items.c.available_at <= now,
                        conflict_free,
                    )
                    .order_by(
                        work_items.c.available_at,
                        work_items.c.priority,
                        work_items.c.id,
                    )
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
                if cursor is not None:
                    query = query.where(
                        tuple_(
                            work_items.c.available_at,
                            work_items.c.priority,
                            work_items.c.id,
                        )
                        > cursor
                    )
                candidates = session.execute(query).all()
                if not candidates:
                    break
                for candidate in candidates:
                    cursor = (
                        candidate.available_at,
                        candidate.priority,
                        candidate.id,
                    )
                    task_row = _hydrate_task_row(
                        session, candidate.kind, candidate.record_id, now
                    )
                    if task_row is None or task_row["state"] != "QUEUED":
                        session.execute(
                            update(work_items)
                            .where(work_items.c.id == candidate.id)
                            .values(
                                state="CANCELLED",
                                completed_at=now,
                                updated_at=now,
                                last_error="queued state record no longer exists",
                            )
                        )
                        continue
                    resources = sorted(
                        {
                            str(value)
                            for value in candidate.resource_keys
                            if isinstance(value, str) and value
                        }
                    )
                    try:
                        with session.begin_nested():
                            attempt_id = uuid.uuid4().hex
                            generation = int(candidate.generation) + 1
                            lease_until = now + timedelta(seconds=lease_seconds)
                            session.execute(
                                pg_insert(execution_attempts).values(
                                    id=attempt_id,
                                    work_item_id=candidate.id,
                                    kind=candidate.kind,
                                    record_id=candidate.record_id,
                                    generation=generation,
                                    worker_id=worker_id,
                                    state="RUNNING",
                                    started_at=now,
                                    heartbeat_at=now,
                                    lease_until=lease_until,
                                )
                            )
                            for resource_key in resources:
                                inserted = session.execute(
                                    pg_insert(resource_claims)
                                    .values(
                                        resource_key=resource_key,
                                        work_item_id=candidate.id,
                                        attempt_id=attempt_id,
                                        generation=generation,
                                        lease_until=lease_until,
                                    )
                                    .on_conflict_do_nothing(
                                        index_elements=["resource_key"]
                                    )
                                    .returning(resource_claims.c.resource_key)
                                ).scalar_one_or_none()
                                if inserted is None:
                                    raise _ResourceBusy
                            updated_payload = deserialize_task_row(task_row)
                            updated_payload.setdefault("id", candidate.record_id)
                            updated_payload["state"] = "RUNNING"
                            updated_payload["updated_at"] = now_ts
                            updated_payload.update(updates)
                            persist_task_write(
                                session,
                                candidate.kind,
                                candidate.record_id,
                                updated_payload,
                                version=int(task_row["version"]) + 1,
                                attempt_id=attempt_id,
                                now=now,
                                robot_type=task_row["robot_type"],
                            )
                            session.execute(
                                update(work_items)
                                .where(work_items.c.id == candidate.id)
                                .values(
                                    state="RUNNING",
                                    attempts=int(candidate.attempts) + 1,
                                    generation=generation,
                                    claimed_by=worker_id,
                                    attempt_id=attempt_id,
                                    updated_at=now,
                                    completed_at=None,
                                    last_error=None,
                                )
                            )
                    except (_ResourceBusy, IntegrityError):
                        continue
                    return updated_payload, attempt_id
                if len(candidates) < batch_size:
                    break
        return None

    def heartbeat_work(self, attempt_id: str, *, lease_seconds: int = 300) -> bool:
        self._ensure_writable()
        self._assert_authority(force=True)
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            result = session.execute(
                update(execution_attempts)
                .where(
                    execution_attempts.c.id == attempt_id,
                    execution_attempts.c.state == "RUNNING",
                )
                .values(
                    heartbeat_at=now,
                    lease_until=now + timedelta(seconds=lease_seconds),
                )
            )
            if not result.rowcount:
                return False
            session.execute(
                update(resource_claims)
                .where(resource_claims.c.attempt_id == attempt_id)
                .values(lease_until=now + timedelta(seconds=lease_seconds))
            )
            return True

    def heartbeat_worker(
        self,
        worker_id: str | None = None,
        *,
        lease_seconds: int = 300,
    ) -> int:
        """Extend leases for every running attempt owned by this Server."""

        self._ensure_writable()
        self._assert_authority(force=True)
        worker_id = worker_id or f"server:{os.getpid()}"
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            attempt_ids = list(
                session.execute(
                    select(execution_attempts.c.id).where(
                        execution_attempts.c.worker_id == worker_id,
                        execution_attempts.c.state == "RUNNING",
                    )
                ).scalars()
            )
            if not attempt_ids:
                return 0
            session.execute(
                update(execution_attempts)
                .where(execution_attempts.c.id.in_(attempt_ids))
                .values(
                    heartbeat_at=now,
                    lease_until=now + timedelta(seconds=lease_seconds),
                )
            )
            session.execute(
                update(resource_claims)
                .where(resource_claims.c.attempt_id.in_(attempt_ids))
                .values(lease_until=now + timedelta(seconds=lease_seconds))
            )
            return len(attempt_ids)

    def recover_abandoned_attempts(self, *, now=None) -> int:
        """Reconcile expired RUNNING attempts into a safe terminal state.

        Healthy leases are never touched.  Only attempts whose lease has
        expired are considered; ownership, generation, heartbeat timestamp and
        lease are re-checked under the row lock.  Attempts without any external
        submission are released and marked INTERRUPTED together with their
        business record.  Attempts with an external submission in flight stay
        pinned as RECONCILING so resources cannot be reused until an operator
        or adapter proves they are gone.
        """

        self._ensure_writable()
        self._assert_authority(force=True)
        now = now or datetime.now(UTC)
        now_ts = now.timestamp()
        handled = 0
        with self.session_factory.begin() as session:
            attempts = list(
                session.execute(
                    select(execution_attempts)
                    .where(
                        execution_attempts.c.state == "RUNNING",
                        or_(
                            execution_attempts.c.lease_until.is_(None),
                            execution_attempts.c.lease_until <= now,
                        ),
                    )
                    .with_for_update(skip_locked=True)
                ).all()
            )
            for attempt in attempts:
                attempt_id = attempt.id
                # Re-read after taking the row lock: a concurrent heartbeat
                # may have extended the lease while this transaction waited.
                locked = session.execute(
                    select(execution_attempts)
                    .where(execution_attempts.c.id == attempt_id)
                    .with_for_update()
                ).first()
                if locked is None or locked.state != "RUNNING":
                    continue
                if (
                    locked.lease_until is not None
                    and locked.lease_until > now
                ):
                    continue
                attempt = locked
                item = session.execute(
                    select(work_items)
                    .where(work_items.c.id == attempt.work_item_id)
                    .with_for_update()
                ).first()
                owns_item = (
                    item is not None
                    and item.attempt_id == attempt_id
                    and item.generation == attempt.generation
                )
                submission = session.execute(
                    select(execution_submissions.c.id).where(
                        execution_submissions.c.attempt_id == attempt_id,
                        execution_submissions.c.state.in_(
                            list(EXTERNAL_ACTIVE_STATES)
                        ),
                    )
                ).first()
                # A finished submission leaves its identifier on the attempt
                # for audit purposes.  Only an active submission means an
                # external job may still be running and must stay pinned.
                external = submission is not None
                task_row = _hydrate_task_row(
                    session, attempt.kind, attempt.record_id, now
                )
                if external:
                    reason = (
                        "Execution lease expired with an external submission in flight; "
                        "awaiting reconciliation"
                    )
                    if owns_item:
                        session.execute(
                            update(work_items)
                            .where(work_items.c.id == item.id)
                            .values(
                                state="RECONCILING",
                                updated_at=now,
                                last_error=reason,
                            )
                        )
                    session.execute(
                        update(execution_attempts)
                        .where(execution_attempts.c.id == attempt.id)
                        .values(
                            state="RECONCILING",
                            recovery_state="UNKNOWN",
                            recovery_reason=reason,
                        )
                    )
                    handled += 1
                    continue
                if item is not None and not owns_item:
                    session.execute(
                        delete(resource_claims).where(
                            resource_claims.c.attempt_id == attempt_id
                        )
                    )
                    session.execute(
                        update(execution_attempts)
                        .where(execution_attempts.c.id == attempt_id)
                        .values(
                            state="STALE",
                            recovery_state="RELEASED",
                            recovery_reason="execution lease superseded",
                            finished_at=now,
                            reconciled_at=now,
                            error="execution lease superseded",
                        )
                    )
                    handled += 1
                    continue
                if task_row is not None:
                    payload = deserialize_task_row(task_row)
                    payload_state = str(payload.get("state", ""))
                    if payload_state in {"QUEUED", "RUNNING"}:
                        payload.update(
                            state="INTERRUPTED",
                            error="Execution lease expired",
                            finished_at=now_ts,
                            updated_at=now_ts,
                        )
                        persist_task_write(
                            session,
                            attempt.kind,
                            attempt.record_id,
                            payload,
                            version=int(task_row["version"]) + 1,
                            attempt_id=attempt_id,
                            now=now,
                            robot_type=task_row["robot_type"],
                        )
                        final_state = "INTERRUPTED"
                    else:
                        final_state = _work_state(payload_state)
                    if item is not None:
                        session.execute(
                            update(work_items)
                            .where(work_items.c.id == item.id)
                            .values(
                                state=final_state,
                                attempt_id=None,
                                claimed_by=None,
                                completed_at=now,
                                updated_at=now,
                                last_error="Execution lease expired",
                            )
                        )
                elif item is not None:
                    session.execute(
                        update(work_items)
                        .where(work_items.c.id == item.id)
                        .values(
                            state="INTERRUPTED",
                            attempt_id=None,
                            claimed_by=None,
                            completed_at=now,
                            updated_at=now,
                            last_error="Execution lease expired",
                        )
                    )
                session.execute(
                    delete(resource_claims).where(
                        resource_claims.c.attempt_id == attempt.id
                    )
                )
                session.execute(
                    update(execution_attempts)
                    .where(execution_attempts.c.id == attempt.id)
                    .values(
                        state="INTERRUPTED",
                        recovery_state="RELEASED",
                        recovery_reason="Execution lease expired",
                        finished_at=now,
                        reconciled_at=now,
                        error="Execution lease expired",
                    )
                )
                handled += 1
            session.execute(
                delete(resource_claims).where(
                    resource_claims.c.attempt_id.in_(
                        select(execution_attempts.c.id).where(
                            execution_attempts.c.state.not_in(
                                list(PINNED_ATTEMPT_STATES)
                            )
                        )
                    )
                )
            )
            return handled

    def pending_conversion_uploads(self) -> list[dict]:
        """Find auto-process candidates in SQL instead of scanning all jobs."""

        with self.session_factory() as session:
            return pending_conversion_upload_payloads(session)

    def upload_progress(self, upload_id: str) -> dict[int, dict]:
        upload_id = _component(upload_id)
        with self.session_factory() as session:
            return upload_progress_map(session, upload_id)

    def record_upload_progress(
        self,
        upload_id: str,
        file_index: int,
        received_bytes: int,
        *,
        chunk_sha256: str | None = None,
        chunk_delta: int = 1,
        manifest_files: list[dict] | None = None,
    ):
        self._ensure_writable()
        upload_id = _component(upload_id)
        with self.session_factory.begin() as session:
            persist_upload_progress(
                session,
                upload_id,
                file_index,
                received_bytes,
                chunk_sha256=chunk_sha256,
                chunk_delta=chunk_delta,
                manifest_files=manifest_files,
            )

    def reset_upload_progress(
        self,
        upload_id: str,
        file_index: int,
        *,
        manifest_files: list[dict] | None = None,
    ):
        self._ensure_writable()
        upload_id = _component(upload_id)
        with self.session_factory.begin() as session:
            persist_upload_progress_reset(
                session,
                upload_id,
                file_index,
                manifest_files=manifest_files,
            )

    def reconcile_upload_progress(
        self,
        upload_id: str,
        offsets: list[int],
        *,
        manifest_files: list[dict] | None = None,
    ) -> list[int]:
        self._ensure_writable()
        upload_id = _component(upload_id)
        with self.session_factory.begin() as session:
            return reconcile_upload_progress(
                session,
                upload_id,
                offsets,
                manifest_files=manifest_files,
            )

    def upload_progress_map(self, upload_id: str) -> dict[int, dict]:
        upload_id = _component(upload_id)
        with self.session_factory() as session:
            return upload_progress_map(session, upload_id)

    def finish_attempt(self, attempt_id: str, *, error: str | None = None) -> bool:
        """Release claims only when the attempt is still the current generation."""

        self._ensure_writable()
        self._assert_authority(force=True)
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            attempt_row = session.execute(
                select(execution_attempts).where(
                    execution_attempts.c.id == attempt_id
                )
            ).first()
            if attempt_row is None:
                return False
            item = session.execute(
                select(work_items)
                .where(work_items.c.id == attempt_row.work_item_id)
                .with_for_update()
            ).first()
            attempt = session.execute(
                select(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .with_for_update()
            ).first()
            if attempt is None:
                return False
            if attempt.state in {"RECONCILING", "UNKNOWN", "STALE"}:
                return False
            if attempt.state != "RUNNING":
                return (
                    item is not None
                    and item.generation == attempt.generation
                    and item.attempt_id is None
                )
            active_submission = session.execute(
                select(execution_submissions.c.id).where(
                    execution_submissions.c.attempt_id == attempt_id,
                    execution_submissions.c.state.in_(
                        list(EXTERNAL_ACTIVE_STATES)
                    ),
                )
            ).first()
            if active_submission is not None:
                reason = (
                    "execution ended while an external submission was still "
                    "in flight; awaiting reconciliation"
                )
                session.execute(
                    update(execution_attempts)
                    .where(execution_attempts.c.id == attempt_id)
                    .values(
                        state="RECONCILING",
                        recovery_state="UNKNOWN",
                        recovery_reason=reason,
                        error=reason,
                    )
                )
                if item is not None:
                    session.execute(
                        update(work_items)
                        .where(work_items.c.id == item.id)
                        .values(
                            state="RECONCILING",
                            updated_at=now,
                            last_error=reason,
                        )
                    )
                return False
            stale = (
                item is None
                or item.generation != attempt.generation
                or item.attempt_id != attempt_id
            )
            if stale:
                session.execute(
                    update(execution_attempts)
                    .where(execution_attempts.c.id == attempt_id)
                    .values(
                        state="STALE",
                        finished_at=now,
                        error=error or "execution lease superseded",
                    )
                )
                return False
            if item.state == "RUNNING":
                task_row = _hydrate_task_row(
                    session, attempt.kind, attempt.record_id, now
                )
                payload = (
                    deserialize_task_row(task_row)
                    if task_row is not None
                    else None
                )
                final = _work_state(
                    payload.get("state", "") if isinstance(payload, dict) else ""
                )
                if final in {"QUEUED", "RUNNING"}:
                    final = "FAILED"
                session.execute(
                    delete(resource_claims).where(
                        resource_claims.c.attempt_id == attempt_id
                    )
                )
                session.execute(
                    update(work_items)
                    .where(work_items.c.id == item.id)
                    .values(
                        state=final,
                        attempt_id=None,
                        claimed_by=None,
                        completed_at=now,
                        updated_at=now,
                        last_error=error,
                    )
                )
            else:
                session.execute(
                    delete(resource_claims).where(
                        resource_claims.c.attempt_id == attempt_id
                    )
                )
            session.execute(
                update(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .values(
                    state="FINISHED",
                    finished_at=now,
                    error=error,
                )
            )
            return True

    def requeue_attempt(
        self,
        attempt_id: str,
        *,
        reason: str = "requeued",
    ) -> bool:
        """Explicitly supersede an active attempt and enqueue a new generation."""

        self._ensure_writable()
        self._assert_authority(force=True)
        now = datetime.now(UTC)
        now_ts = now.timestamp()
        with self.session_factory.begin() as session:
            attempt = session.execute(
                select(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .with_for_update()
            ).first()
            if attempt is None or attempt.state not in {"RUNNING", "RECONCILING"}:
                return False
            item = session.execute(
                select(work_items)
                .where(work_items.c.id == attempt.work_item_id)
                .with_for_update()
            ).first()
            if item is None or item.attempt_id != attempt_id:
                return False
            session.execute(
                delete(resource_claims).where(
                    resource_claims.c.attempt_id == attempt_id
                )
            )
            session.execute(
                update(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .values(
                    state="SUPERSEDED",
                    recovery_state="RELEASED",
                    recovery_reason=reason,
                    finished_at=now,
                    error=reason,
                )
            )
            task_row = _hydrate_task_row(
                session, attempt.kind, attempt.record_id, now
            )
            if task_row is not None:
                payload = deserialize_task_row(task_row)
                payload.setdefault("id", attempt.record_id)
                payload.update(
                    state="QUEUED",
                    stage="等待重新排队",
                    error=None,
                    finished_at=None,
                    updated_at=now_ts,
                )
                persist_task_write(
                    session,
                    attempt.kind,
                    attempt.record_id,
                    payload,
                    version=int(task_row["version"]) + 1,
                    attempt_id=None,
                    now=now,
                    robot_type=task_row["robot_type"],
                )
            session.execute(
                update(work_items)
                .where(work_items.c.id == item.id)
                .values(
                    state="QUEUED",
                    attempt_id=None,
                    claimed_by=None,
                    completed_at=None,
                    updated_at=now,
                    last_error=reason,
                )
            )
        self._changed(attempt.kind, attempt.record_id)
        return True

    def cancel_task(
        self,
        kind: str,
        key: str,
        *,
        state: str = "INTERRUPTED",
        error: str | None = None,
        updates: dict | None = None,
    ) -> dict:
        """Apply an operator cancellation without stealing a worker's lease."""

        self._ensure_writable()
        kind, key = _component(kind), _component(key)
        now = datetime.now(UTC)
        now_ts = now.timestamp()
        with self.session_factory.begin() as session:
            item = session.execute(
                select(work_items)
                .where(
                    work_items.c.kind == kind,
                    work_items.c.record_id == key,
                )
                .with_for_update()
            ).first()
            task_row = _hydrate_task_row(session, kind, key, now)
            if task_row is None:
                raise DomainError("记录不存在", 404)
            payload = deserialize_task_row(task_row)
            payload.setdefault("id", key)
            if updates:
                payload.update(updates)
            if item is not None and item.state == "RUNNING":
                payload["cancel_requested"] = True
            payload.update(state=state, updated_at=now_ts)
            if error is not None:
                payload["error"] = error
            persist_task_write(
                session,
                kind,
                key,
                payload,
                version=int(task_row["version"]) + 1,
                attempt_id=self.current_attempt(),
                now=now,
                robot_type=task_row["robot_type"],
            )
            if item is not None:
                if item.state == "RECONCILING":
                    raise DomainError("外部执行待对账，不能直接取消", 409)
                if item.state == "QUEUED":
                    session.execute(
                        update(work_items)
                        .where(work_items.c.id == item.id)
                        .values(
                            state=_work_state(state),
                            completed_at=now,
                            updated_at=now,
                            last_error=error,
                        )
                    )
        self._changed(kind, key)
        return payload

    def begin_submission(
        self,
        attempt_id: str,
        submission_kind: str,
        *,
        job_name: str | None = None,
        work_dir: str | None = None,
        execution_identity: dict | None = None,
        command_summary: dict | None = None,
    ) -> str:
        """Persist a unique external-submission intent before invoking Slurm."""

        self._ensure_writable()
        self._assert_authority(force=True)
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            attempt = session.execute(
                select(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .with_for_update()
            ).first()
            if attempt is None or attempt.state != "RUNNING":
                raise DomainError("执行尝试已过期，拒绝发起外部提交", 409)
            item = session.execute(
                select(work_items)
                .where(work_items.c.id == attempt.work_item_id)
                .with_for_update()
            ).first()
            if (
                item is None
                or item.state != "RUNNING"
                or item.attempt_id != attempt_id
            ):
                raise DomainError("执行代次已过期，拒绝发起外部提交", 409)
            submission_id = uuid.uuid4().hex
            session.execute(
                pg_insert(execution_submissions).values(
                    id=submission_id,
                    attempt_id=attempt_id,
                    work_item_id=attempt.work_item_id,
                    kind=attempt.kind,
                    record_id=attempt.record_id,
                    submission_kind=_component(submission_kind),
                    state="INTENDED",
                    job_name=job_name,
                    work_dir=work_dir,
                    execution_identity=execution_identity,
                    command_summary=command_summary or {},
                    created_at=now,
                    updated_at=now,
                )
            )
            session.execute(
                update(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .values(
                    submission_id=submission_id,
                    execution_identity=execution_identity,
                    recovery_state="SUBMITTING",
                )
            )
            return submission_id

    def mark_submission_submitted(
        self,
        submission_id: str,
        *,
        slurm_job_id: str | None = None,
        result: dict | None = None,
    ) -> dict:
        self._ensure_writable()
        self._assert_authority(force=True)
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            submission = session.execute(
                select(execution_submissions)
                .where(execution_submissions.c.id == submission_id)
                .with_for_update()
            ).first()
            if submission is None:
                raise DomainError("外部提交意图不存在", 404)
            if submission.state in {"COMPLETED", "FAILED", "CANCELLED"}:
                raise DomainError("外部提交已经结束，拒绝覆盖回执", 409)
            session.execute(
                update(execution_submissions)
                .where(execution_submissions.c.id == submission_id)
                .values(
                    state="SUBMITTED",
                    slurm_job_id=slurm_job_id,
                    result=result,
                    submitted_at=now,
                    updated_at=now,
                )
            )
            attempt = session.execute(
                select(execution_attempts)
                .where(execution_attempts.c.id == submission.attempt_id)
                .with_for_update()
            ).first()
            if attempt is not None:
                values = {
                    "submission_id": submission_id,
                    "slurm_job_id": slurm_job_id,
                }
                if attempt.state == "RUNNING":
                    values["recovery_state"] = "ACTIVE"
                    values["recovery_reason"] = None
                elif attempt.state == "RECONCILING":
                    values["recovery_reason"] = (
                        "Late external submission receipt received; "
                        "awaiting reconciliation"
                    )
                session.execute(
                    update(execution_attempts)
                    .where(execution_attempts.c.id == attempt.id)
                    .values(**values)
                )
            return {
                "id": submission_id,
                "state": "SUBMITTED",
                "slurm_job_id": slurm_job_id,
            }

    def mark_submission_unknown(
        self,
        submission_id: str,
        error: str,
        *,
        result: dict | None = None,
    ) -> None:
        """Isolate an attempt whose external submission outcome is unknown."""

        self._ensure_writable()
        self._assert_authority(force=True)
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            submission = session.execute(
                select(execution_submissions)
                .where(execution_submissions.c.id == submission_id)
                .with_for_update()
            ).first()
            if submission is None:
                raise DomainError("外部提交意图不存在", 404)
            if submission.state in {"COMPLETED", "FAILED", "CANCELLED"}:
                return
            session.execute(
                update(execution_submissions)
                .where(execution_submissions.c.id == submission_id)
                .values(
                    state="UNKNOWN",
                    error=error,
                    result=result,
                    updated_at=now,
                )
            )
            attempt = session.execute(
                select(execution_attempts)
                .where(execution_attempts.c.id == submission.attempt_id)
                .with_for_update()
            ).first()
            if attempt is None:
                return
            item = session.execute(
                select(work_items)
                .where(work_items.c.id == attempt.work_item_id)
                .with_for_update()
            ).first()
            session.execute(
                update(execution_attempts)
                .where(execution_attempts.c.id == attempt.id)
                .values(
                    state="RECONCILING",
                    submission_id=submission_id,
                    recovery_state="UNKNOWN",
                    recovery_reason=error,
                    error=error,
                )
            )
            if item is not None:
                session.execute(
                    update(work_items)
                    .where(work_items.c.id == item.id)
                    .values(
                        state="RECONCILING",
                        updated_at=now,
                        last_error=error,
                    )
                )

    def finish_submission(
        self,
        submission_id: str,
        *,
        state: str = "COMPLETED",
        result: dict | None = None,
        error: str | None = None,
    ) -> None:
        self._ensure_writable()
        self._assert_authority(force=True)
        if state not in {"COMPLETED", "FAILED", "CANCELLED"}:
            raise ValueError("invalid terminal submission state")
        now = datetime.now(UTC)
        with self.session_factory.begin() as session:
            submission = session.execute(
                select(execution_submissions)
                .where(execution_submissions.c.id == submission_id)
                .with_for_update()
            ).first()
            if submission is None:
                raise DomainError("外部提交意图不存在", 404)
            if submission.state in {"COMPLETED", "FAILED", "CANCELLED"}:
                return
            session.execute(
                update(execution_submissions)
                .where(execution_submissions.c.id == submission_id)
                .values(
                    state=state,
                    result=result,
                    error=error,
                    finished_at=now,
                    updated_at=now,
                )
            )

    def reconcile_attempt(
        self,
        attempt_id: str,
        *,
        outcome: str,
        error: str | None = None,
        business_state: str | None = None,
        slurm_job_id: str | None = None,
        actor: str | None = None,
        evidence: dict | None = None,
    ) -> bool:
        """Resolve an isolated external attempt after checking Slurm/files.

        Returns True only when state changed.  Repeating the same reconciliation
        for an already resolved attempt is an idempotent no-op; a conflicting
        outcome is rejected.  ``actor`` and ``evidence`` are recorded in the
        audit trail so an operator decision can be traced to its evidence.
        """

        self._ensure_writable()
        self._assert_authority(force=True)
        if outcome not in {"KEEP", "RELEASE", "COMPLETED", "FAILED"}:
            raise ValueError("invalid reconciliation outcome")
        now = datetime.now(UTC)
        now_ts = now.timestamp()
        with self.session_factory.begin() as session:
            attempt = session.execute(
                select(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .with_for_update()
            ).first()
            if attempt is None:
                raise DomainError("执行尝试不存在", 404)
            desired_attempt_state = {
                "KEEP": "RECONCILING",
                "RELEASE": "INTERRUPTED",
                "COMPLETED": "FINISHED",
                "FAILED": "FAILED",
            }[outcome]
            if attempt.state in {
                "FINISHED",
                "INTERRUPTED",
                "FAILED",
                "STALE",
                "SUPERSEDED",
                "CANCELLED",
            }:
                if attempt.state == desired_attempt_state:
                    return False
                raise DomainError("执行尝试已按其他结果结束", 409)
            if attempt.state not in {"RUNNING", "RECONCILING"}:
                raise DomainError("执行尝试不需要对账", 409)
            if outcome == "KEEP" and attempt.state == "RECONCILING":
                return False
            item = session.execute(
                select(work_items)
                .where(work_items.c.id == attempt.work_item_id)
                .with_for_update()
            ).first()
            active_submissions = session.execute(
                select(execution_submissions)
                .where(
                    execution_submissions.c.attempt_id == attempt_id,
                    execution_submissions.c.state.in_(
                        list(EXTERNAL_ACTIVE_STATES)
                    ),
                )
                .with_for_update()
            ).all()
            known_job_ids = {
                str(value)
                for value in [
                    attempt.slurm_job_id,
                    *[row.slurm_job_id for row in active_submissions],
                ]
                if value
            }
            if (
                slurm_job_id
                and known_job_ids
                and str(slurm_job_id) not in known_job_ids
            ):
                raise DomainError("外部作业号与执行尝试不一致", 409)
            before = {
                "attempt_state": attempt.state,
                "work_item_state": item.state if item is not None else None,
                "submissions": sorted(
                    {str(row.state) for row in active_submissions}
                ),
            }
            reason = error or f"reconciled outcome={outcome}"
            if slurm_job_id:
                session.execute(
                    update(execution_submissions)
                    .where(
                        execution_submissions.c.attempt_id == attempt_id,
                        execution_submissions.c.state.in_(
                            list(EXTERNAL_ACTIVE_STATES)
                        ),
                    )
                    .values(slurm_job_id=slurm_job_id, updated_at=now)
                )
            if outcome == "KEEP":
                session.execute(
                    update(execution_submissions)
                    .where(
                        execution_submissions.c.attempt_id == attempt_id,
                        execution_submissions.c.state.in_(
                            list(EXTERNAL_ACTIVE_STATES)
                        ),
                    )
                    .values(state="UNKNOWN", updated_at=now)
                )
                session.execute(
                    update(execution_attempts)
                    .where(execution_attempts.c.id == attempt_id)
                    .values(
                        state="RECONCILING",
                        recovery_state="UNKNOWN",
                        recovery_reason=reason,
                        **(
                            {"slurm_job_id": slurm_job_id}
                            if slurm_job_id
                            else {}
                        ),
                    )
                )
                if item is not None:
                    session.execute(
                        update(work_items)
                        .where(work_items.c.id == item.id)
                        .values(
                            state="RECONCILING",
                            updated_at=now,
                            last_error=reason,
                        )
                    )
                record_audit_event(
                    session,
                    "execution.reconciled",
                    subject=attempt_id,
                    record_kind=attempt.kind,
                    record_id=attempt.record_id,
                    actor_reference=actor or "system",
                    principal_reference=actor or "system",
                    allowed=True,
                    payload={
                        "attempt_id": attempt_id,
                        "outcome": outcome,
                        "reason": reason,
                        "external_job_id": slurm_job_id or attempt.slurm_job_id,
                        "evidence": evidence or {},
                        "before": before,
                        "after": {
                            "attempt_state": "RECONCILING",
                            "work_item_state": "RECONCILING"
                            if item is not None
                            else None,
                        },
                    },
                    now=now,
                )
                return True
            submission_state = {
                "RELEASE": "CANCELLED",
                "COMPLETED": "COMPLETED",
                "FAILED": "FAILED",
            }[outcome]
            session.execute(
                update(execution_submissions)
                .where(
                    execution_submissions.c.attempt_id == attempt_id,
                    execution_submissions.c.state.in_(
                        list(EXTERNAL_ACTIVE_STATES)
                    ),
                )
                .values(
                    state=submission_state,
                    error=error,
                    finished_at=now,
                    updated_at=now,
                    reconciled_at=now,
                )
            )
            session.execute(
                delete(resource_claims).where(
                    resource_claims.c.attempt_id == attempt_id
                )
            )
            target_state = {
                "RELEASE": "INTERRUPTED",
                "COMPLETED": business_state or "COMPLETED",
                "FAILED": business_state or "FAILED",
            }[outcome]
            task_row = _hydrate_task_row(
                session, attempt.kind, attempt.record_id, now
            )
            if task_row is not None:
                payload = deserialize_task_row(task_row)
                payload.update(
                    state=target_state,
                    updated_at=now_ts,
                )
                if error is not None:
                    payload["error"] = error
                if outcome != "RELEASE" or payload.get("finished_at") is None:
                    payload["finished_at"] = now_ts
                persist_task_write(
                    session,
                    attempt.kind,
                    attempt.record_id,
                    payload,
                    version=int(task_row["version"]) + 1,
                    attempt_id=attempt_id,
                    now=now,
                    robot_type=task_row["robot_type"],
                )
            if item is not None:
                session.execute(
                    update(work_items)
                    .where(work_items.c.id == item.id)
                    .values(
                        state=_work_state(target_state),
                        attempt_id=None,
                        claimed_by=None,
                        completed_at=now,
                        updated_at=now,
                        last_error=error,
                    )
                )
            attempt_state = {
                "RELEASE": "INTERRUPTED",
                "COMPLETED": "FINISHED",
                "FAILED": "FAILED",
            }[outcome]
            session.execute(
                update(execution_attempts)
                .where(execution_attempts.c.id == attempt_id)
                .values(
                    state=attempt_state,
                    recovery_state="RECONCILED",
                    recovery_reason=reason,
                    finished_at=now,
                    reconciled_at=now,
                    error=error,
                    **(
                        {"slurm_job_id": slurm_job_id}
                        if slurm_job_id
                        else {}
                    ),
                )
            )
            record_audit_event(
                session,
                "execution.reconciled",
                subject=attempt_id,
                record_kind=attempt.kind,
                record_id=attempt.record_id,
                actor_reference=actor or "system",
                principal_reference=actor or "system",
                allowed=True,
                payload={
                    "attempt_id": attempt_id,
                    "outcome": outcome,
                    "reason": reason,
                    "external_job_id": slurm_job_id or attempt.slurm_job_id,
                    "evidence": evidence or {},
                    "before": before,
                    "after": {
                        "attempt_state": attempt_state,
                        "work_item_state": (
                            _work_state(target_state)
                            if item is not None
                            else None
                        ),
                        "task_state": target_state,
                    },
                },
                now=now,
            )
        self._changed(attempt.kind, attempt.record_id)
        return True

    def get_execution(self, attempt_id: str) -> dict | None:
        with self.session_factory() as session:
            attempt = session.execute(
                select(execution_attempts).where(
                    execution_attempts.c.id == attempt_id
                )
            ).first()
            if attempt is None:
                return None
            item = session.execute(
                select(work_items).where(
                    work_items.c.id == attempt.work_item_id
                )
            ).first()
            submissions = session.execute(
                select(execution_submissions)
                .where(execution_submissions.c.attempt_id == attempt_id)
                .order_by(execution_submissions.c.created_at)
            ).all()
            claims = session.execute(
                select(resource_claims)
                .where(resource_claims.c.attempt_id == attempt_id)
                .order_by(resource_claims.c.resource_key)
            ).all()
        return {
            "attempt": dict(attempt._mapping),
            "work_item": dict(item._mapping) if item is not None else None,
            "submissions": [dict(row._mapping) for row in submissions],
            "resource_claims": [dict(row._mapping) for row in claims],
        }

    def monitoring_snapshot(self) -> dict:
        """Read-only queue and execution counters for health/metrics probes."""

        now = datetime.now(UTC)
        with self.session_factory() as session:

            def grouped(sql):
                return {
                    str(state): int(count)
                    for state, count in session.execute(text(sql)).all()
                }

            work = grouped("SELECT state, count(*) FROM work_items GROUP BY state")
            attempts = grouped(
                "SELECT state, count(*) FROM execution_attempts GROUP BY state"
            )
            submissions = grouped(
                "SELECT state, count(*) FROM execution_submissions GROUP BY state"
            )
            oldest = session.execute(
                text(
                    "SELECT min(available_at) FROM work_items "
                    "WHERE state = 'QUEUED'"
                )
            ).scalar_one_or_none()
            last_run = session.execute(
                text(
                    "SELECT started_at, completed_at, records_seen, error "
                    "FROM sync_runs "
                    "ORDER BY id DESC LIMIT 1"
                )
            ).first()
            availability_ttl = float(
                getattr(self.settings, "database_availability_seconds", 30.0)
            )
            availability = session.execute(
                text(
                    "SELECT min(availability_checked_at), "
                    "count(*) FILTER (WHERE availability_checked_at <= :cutoff) "
                    "FROM jobs"
                ),
                {
                    "cutoff": now
                    - timedelta(seconds=availability_ttl)
                },
            ).one()
        oldest_age = None
        if oldest is not None:
            oldest_age = max(0.0, (now - oldest).total_seconds())
        oldest_availability_age = None
        if availability[0] is not None:
            oldest_availability_age = max(
                0.0, (now - availability[0]).total_seconds()
            )
        projection_lag_seconds = None
        if last_run is not None and last_run.completed_at is not None:
            projection_lag_seconds = max(
                0.0, (now - last_run.completed_at).total_seconds()
            )
        return {
            "work_items": work,
            "attempts": attempts,
            "submissions": submissions,
            "oldest_queued_seconds": oldest_age,
            "queued_count": work.get("QUEUED", 0),
            "unknown_submissions": sum(
                submissions.get(state, 0)
                for state in ("UNKNOWN", "RECONCILING")
            ),
            "reconciling_attempts": attempts.get("RECONCILING", 0),
            "pending_reconcile": attempts.get("RECONCILING", 0),
            "oldest_due_availability_seconds": oldest_availability_age,
            "due_availability_count": int(availability[1] or 0),
            "projection_lag_seconds": projection_lag_seconds,
            "last_sync": {
                "started_at": (
                    last_run.started_at.isoformat()
                    if last_run is not None and last_run.started_at is not None
                    else None
                ),
                "completed_at": (
                    last_run.completed_at.isoformat()
                    if last_run is not None and last_run.completed_at is not None
                    else None
                ),
                "records_seen": (
                    int(last_run.records_seen)
                    if last_run is not None and last_run.records_seen is not None
                    else None
                ),
                "error": last_run.error if last_run is not None else None,
            },
            "authority": self.authority_status(),
        }

    def _sync_work_item(self, session, kind, key, payload):
        sync_work_item(session, kind, key, payload)

    def _cancel_work_item(self, session, kind, key, error):
        cancel_work_item(session, kind, key, error)

    @staticmethod
    def _release_claims(session, item, now, *, state, error=None):
        _release_claims(session, item, now, state=state, error=error)

    def _resource_keys(self, session, kind, key, payload):
        return _resource_keys(session, kind, key, payload)
