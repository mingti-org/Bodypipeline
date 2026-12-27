"""Normalized lifecycle domain (D4) for PostgreSQL.

``recycle_records`` is authoritative for dataset recycle bins.  Episode
entries, cleanup history, the current file operation and its snapshots live
in relational child tables.  ``storage_operations`` records unique operation
intents, ``storage_operation_receipts`` keeps an idempotent receipt journal,
and ``audit_events`` / ``permission_references`` retain operation audit and
principal references.  ``state_records`` remains a transactionally
consistent compatibility projection until G6 removes it.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import Text, cast, delete, exists, false, func, or_, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert

from pipeline.shared.core import DomainError, canonical, digest

from .filters import apply_numeric_filters
from .models import (
    audit_events,
    permission_references,
    recycle_cleanup_history,
    recycle_entries,
    recycle_operation_entries,
    recycle_operation_episodes,
    recycle_operations,
    recycle_records,
    state_records,
    storage_operation_receipts,
    storage_operations,
)
from .projection_check import (
    CONFLICT,
    CONSISTENT,
    GAP,
    combine_statuses,
    content_hash_status,
    rows_status,
)

UTC = timezone.utc
LIFECYCLE_KINDS = frozenset({"recycle"})

ACTIVE_OPERATION_STATES = frozenset(
    {"PENDING", "INTENDED", "SUBMITTED", "RUNNING", "RECONCILING"}
)
TERMINAL_OPERATION_STATES = frozenset({"COMPLETED", "FAILED", "CANCELLED"})
OPERATION_STATE_RANK = {
    "": 0,
    "PENDING": 1,
    "INTENDED": 1,
    "SUBMITTED": 2,
    "RUNNING": 2,
    "RECONCILING": 2,
    "COMPLETED": 3,
    "FAILED": 3,
    "CANCELLED": 3,
}

COMMON_TOP_KEYS = frozenset(
    {
        "id",
        "state",
        "dataset_path",
        "revision",
        "cleanup_generation",
        "created_at",
        "entries",
        "cleanup_history",
        "operation",
    }
)
RECYCLE_STRING_FIELDS = {"dataset_path": "dataset_path"}
RECYCLE_INT_FIELDS = {
    "revision": "revision",
    "cleanup_generation": "cleanup_generation",
}
RECYCLE_NUMBER_FIELDS = {"created_at": "created_at"}
RECYCLE_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    **RECYCLE_STRING_FIELDS,
    **RECYCLE_INT_FIELDS,
    **RECYCLE_NUMBER_FIELDS,
}

OPERATION_STRING_FIELDS = {
    "id": "id",
    "state": "state",
    "progress": "progress",
    "from_signature": "from_signature",
    "to_signature": "to_signature",
    "error": "error",
}
OPERATION_INT_FIELDS = {
    "pid": "pid",
    "remaining_episodes": "remaining_episodes",
    "deleted_frames": "deleted_frames",
}
OPERATION_NUMBER_FIELDS = {
    "started_at": "started_at",
    "finished_at": "finished_at",
}
OPERATION_JSON_FIELDS = {"mapping": "mapping"}
OPERATION_COLUMN_MAP = {
    **OPERATION_STRING_FIELDS,
    **OPERATION_INT_FIELDS,
    **OPERATION_NUMBER_FIELDS,
    **OPERATION_JSON_FIELDS,
}


def _is_number(value) -> bool:
    return type(value) in (int, float)


def _typed_value(value, hint):
    if (
        hint == "int"
        and isinstance(value, (int, float))
        and not isinstance(value, bool)
    ):
        return int(value)
    return value


def _restore_top(row, column_map, *, specials=None):
    row = dict(row)
    extra = row.get("extra_payload") or {}
    fields = list(row.get("payload_fields") or [])
    types = row.get("payload_types") or {}
    result = {}
    for key in fields:
        if key in extra:
            result[key] = extra[key]
        elif specials is not None and key in specials:
            result[key] = specials[key]()
        elif key in column_map:
            value = row.get(column_map[key])
            result[key] = _typed_value(value, types.get(key))
    for key, value in extra.items():
        if key not in result:
            result[key] = value
    return result


def _take_strings(payload, fields, values, extra, column_map):
    for field in fields:
        if field not in payload:
            continue
        value = payload[field]
        if isinstance(value, str):
            values[column_map.get(field, field)] = value
        else:
            extra[field] = value


def _take_ints(payload, fields, values, extra, column_map):
    for field in fields:
        if field not in payload:
            continue
        value = payload[field]
        if type(value) is int:
            values[column_map.get(field, field)] = value
        else:
            extra[field] = value


def _take_numbers(payload, fields, values, extra, types, column_map):
    for field in fields:
        if field not in payload:
            continue
        value = payload[field]
        if _is_number(value):
            values[column_map.get(field, field)] = float(value)
            if type(value) is int:
                types[field] = "int"
        else:
            extra[field] = value


def _generic_number_column(
    payload, field, extra, types, values, column, *, default=None
):
    if field not in payload:
        if default is not None:
            values[column] = default
        return
    value = payload[field]
    if _is_number(value):
        values[column] = float(value)
        if type(value) is int:
            types[field] = "int"
    else:
        if default is not None:
            values[column] = default
        extra[field] = value


def _apply_state(payload, values, extra):
    values["state"] = ""
    if "state" not in payload:
        return
    value = payload["state"]
    if isinstance(value, str):
        values["state"] = value
    else:
        values["state"] = ""
        extra["state"] = value


def _add_unknown(payload, known, extra):
    for key, value in payload.items():
        if key not in known and key not in extra:
            extra[key] = value


def _upsert_parent(session, table, key_values, values):
    statement = pg_insert(table).values(**values)
    updates = {
        column: getattr(statement.excluded, column)
        for column in values
        if column not in key_values
    }
    if updates:
        session.execute(
            statement.on_conflict_do_update(
                index_elements=list(key_values),
                set_=updates,
            )
        )
    else:
        session.execute(
            statement.on_conflict_do_nothing(index_elements=list(key_values))
        )


def _sync_parent_version(
    session,
    table,
    key_values: dict,
    normalized: dict,
    *,
    requested_version: int | None,
    now: datetime,
):
    conditions = [table.c[column] == value for column, value in key_values.items()]
    existing = session.execute(
        select(table.c.version, table.c.content_hash)
        .where(*conditions)
        .with_for_update()
    ).first()
    content_hash = normalized["content_hash"]
    requested = int(requested_version) if requested_version is not None else 0
    if existing is None:
        record_version = max(1, requested)
    elif existing.content_hash == content_hash:
        record_version = max(1, int(existing.version or 0), requested)
    else:
        record_version = max(
            1, int(existing.version or 0) + 1, requested
        )
    values = {
        **normalized["values"],
        **key_values,
        "extra_payload": normalized["extra"],
        "payload_fields": normalized["fields"],
        "payload_types": normalized["types"],
        "content_hash": content_hash,
        "version": record_version,
        "updated_at": now,
    }
    _upsert_parent(session, table, key_values, values)
    return record_version


def _operation_state(value):
    if not isinstance(value, str):
        return ""
    return value.strip().upper()


def _state_rank(state: str) -> int:
    return OPERATION_STATE_RANK.get(state, 2 if state else 0)


def _is_terminal(state: str) -> bool:
    return state in TERMINAL_OPERATION_STATES


def _insert_audit_event(
    session,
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
    now: datetime | None = None,
):
    now = now or datetime.now(UTC)
    payload = dict(payload or {})
    content_hash = digest(
        {
            "event": event,
            "subject": subject,
            "operation_id": operation_id,
            "record_kind": record_kind,
            "record_id": record_id,
            "actor_reference": actor_reference,
            "permission_reference": permission_reference,
            "payload": payload,
        }
    )
    statement = (
        pg_insert(audit_events)
        .values(
            event=event,
            subject=subject,
            operation_id=operation_id,
            record_kind=record_kind,
            record_id=record_id,
            actor_reference=actor_reference,
            permission_reference=permission_reference,
            content_hash=content_hash,
            payload=payload,
            created_at=now,
        )
        .on_conflict_do_nothing(
            index_elements=["event", "operation_id", "content_hash"]
        )
        .returning(audit_events.c.id)
    )
    audit_id = session.execute(statement).scalar_one_or_none()
    if audit_id is not None and (
        principal_reference
        or permission_reference
        or allowed is not None
    ):
        session.execute(
            pg_insert(permission_references).values(
                audit_event_id=int(audit_id),
                record_kind=record_kind,
                record_id=record_id,
                operation_id=operation_id,
                principal_reference=principal_reference,
                permission_reference=permission_reference,
                allowed=allowed,
                created_at=now,
            )
        )
    return int(audit_id) if audit_id is not None else None


def record_audit_event(
    session,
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
    now: datetime | None = None,
):
    return _insert_audit_event(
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
        now=now,
    )


def _same_operation_value(left, right) -> bool:
    try:
        return canonical(left) == canonical(right)
    except (TypeError, ValueError):
        return left == right


def record_operation(
    session,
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
    now: datetime | None = None,
) -> dict:
    """Upsert one file-operation intent/receipt with monotonic state rules."""

    if not isinstance(operation_id, str) or not operation_id:
        raise DomainError("操作 ID 无效", 400)
    if not isinstance(kind, str) or not kind or not isinstance(record_id, str):
        raise DomainError("操作目标无效", 400)
    if not isinstance(action, str) or not action:
        raise DomainError("操作动作无效", 400)
    now = now or datetime.now(UTC)
    state = _operation_state(state)
    if not state:
        state = "PENDING"
    expected_generation = int(expected_generation or 0)
    payload = payload if isinstance(payload, dict) else {}
    existing = (
        session.execute(
            select(storage_operations)
            .where(storage_operations.c.id == operation_id)
            .with_for_update()
        )
        .mappings()
        .first()
    )
    if existing is None:
        conflict = session.execute(
            select(storage_operations.c.id).where(
                storage_operations.c.kind == kind,
                storage_operations.c.record_id == record_id,
                func.upper(storage_operations.c.state).in_(
                    sorted(ACTIVE_OPERATION_STATES)
                ),
            )
        ).first()
        if conflict is not None:
            raise DomainError("该记录已有未完成存储操作", 409)
        session.execute(
            pg_insert(storage_operations).values(
                id=operation_id,
                kind=kind,
                record_id=record_id,
                action=action,
                state=state,
                expected_generation=expected_generation,
                payload=payload,
                result=result,
                error=error,
                version=1,
                created_at=now,
                updated_at=now,
                completed_at=now if _is_terminal(state) else None,
            )
        )
        _insert_audit_event(
            session,
            "storage.operation.intent",
            subject=record_id,
            operation_id=operation_id,
            record_kind=kind,
            record_id=record_id,
            payload={
                "action": action,
                "state": state,
                "expected_generation": expected_generation,
                "payload": payload,
            },
            now=now,
        )
        return {
            "id": operation_id,
            "state": state,
            "version": 1,
            "applied": True,
        }

    if (
        existing["kind"] != kind
        or existing["record_id"] != record_id
        or existing["action"] != action
    ):
        raise DomainError("操作 ID 已被其他意图占用", 409)
    current_state = _operation_state(existing["state"])
    current_generation = int(existing["expected_generation"] or 0)
    if expected_generation < current_generation:
        return {
            "id": operation_id,
            "state": current_state,
            "version": int(existing["version"] or 1),
            "applied": False,
            "stale": True,
        }
    if _is_terminal(current_state):
        duplicate = (
            state == current_state
            and expected_generation == current_generation
            and _same_operation_value(existing["payload"], payload)
            and _same_operation_value(existing["result"], result)
            and existing["error"] == error
        )
        return {
            "id": operation_id,
            "state": current_state,
            "version": int(existing["version"] or 1),
            "applied": False,
            "stale": not duplicate,
            "idempotent": duplicate,
        }
    if _state_rank(state) < _state_rank(current_state):
        return {
            "id": operation_id,
            "state": current_state,
            "version": int(existing["version"] or 1),
            "applied": False,
            "stale": True,
        }
    unchanged = (
        state == current_state
        and expected_generation == current_generation
        and _same_operation_value(existing["payload"], payload)
        and _same_operation_value(existing["result"], result)
        and existing["error"] == error
    )
    if unchanged:
        return {
            "id": operation_id,
            "state": current_state,
            "version": int(existing["version"] or 1),
            "applied": False,
        }

    receipt_hash = digest(
        {
            "state": state,
            "generation": expected_generation,
            "payload": payload,
            "result": result,
            "error": error,
        }
    )
    version = int(existing["version"] or 1) + 1
    session.execute(
        update(storage_operations)
        .where(storage_operations.c.id == operation_id)
        .values(
            state=state,
            expected_generation=expected_generation,
            payload=payload,
            result=result,
            error=error,
            version=version,
            updated_at=now,
            completed_at=now if _is_terminal(state) else None,
        )
    )
    session.execute(
        pg_insert(storage_operation_receipts)
        .values(
            operation_id=operation_id,
            generation=expected_generation,
            state=state,
            payload=payload,
            result=result,
            error=error,
            receipt_hash=receipt_hash,
            received_at=now,
        )
        .on_conflict_do_nothing(
            index_elements=["operation_id", "receipt_hash"]
        )
    )
    _insert_audit_event(
        session,
        "storage.operation.receipt",
        subject=record_id,
        operation_id=operation_id,
        record_kind=kind,
        record_id=record_id,
        payload={
            "action": action,
            "state": state,
            "expected_generation": expected_generation,
            "receipt_hash": receipt_hash,
        },
        now=now,
    )
    return {
        "id": operation_id,
        "state": state,
        "version": version,
        "applied": True,
    }


def sync_recycle_operation(session, recycle_id: str, payload: dict, *, now=None):
    now = now or datetime.now(UTC)
    operation = payload.get("operation") if isinstance(payload, dict) else None
    active = session.execute(
        select(storage_operations.c.id)
        .where(
            storage_operations.c.kind == "recycle",
            storage_operations.c.record_id == recycle_id,
            func.upper(storage_operations.c.state).in_(
                sorted(ACTIVE_OPERATION_STATES)
            ),
        )
        .with_for_update()
    ).scalars().all()
    if not isinstance(operation, dict) or not isinstance(
        operation.get("id"), str
    ):
        if active:
            raise DomainError("回收站存在未完成存储操作，记录不能移除操作意图", 409)
        return None
    operation_id = operation["id"]
    state = _operation_state(operation.get("state") or "PENDING")
    revision = payload.get("revision")
    expected_generation = revision if type(revision) is int else 0
    episodes = operation.get("episodes")
    if not isinstance(episodes, list):
        episodes = []
    result = None
    if _is_terminal(state):
        result = {
            "revision": revision,
            "remaining_episodes": operation.get("remaining_episodes"),
            "deleted_frames": operation.get("deleted_frames"),
        }
    error = operation.get("error") if isinstance(operation.get("error"), str) else None
    return record_operation(
        session,
        operation_id,
        kind="recycle",
        record_id=recycle_id,
        action="purge",
        state=state,
        expected_generation=expected_generation,
        payload={"episodes": episodes},
        result=result,
        error=error,
        now=now,
    )


def _normalize_recycle_entry(recycle_id, position, episode_key, value):
    episode = None
    deleted_at = None
    if isinstance(value, dict):
        raw_episode = value.get("episode")
        if type(raw_episode) is int:
            episode = raw_episode
        raw_deleted = value.get("deleted_at")
        if _is_number(raw_deleted):
            deleted_at = float(raw_deleted)
    return {
        "recycle_id": recycle_id,
        "episode_key": str(episode_key),
        "position": position,
        "episode": episode,
        "deleted_at": deleted_at,
        "value": value,
    }


def _normalize_cleanup_history(recycle_id, position, item):
    history_id = None
    from_generation = None
    to_generation = None
    mapping = None
    from_signature = None
    to_signature = None
    started_at = None
    finished_at = None
    if isinstance(item, dict):
        if isinstance(item.get("id"), str):
            history_id = item["id"]
        if type(item.get("from")) is int:
            from_generation = item["from"]
        if type(item.get("to")) is int:
            to_generation = item["to"]
        if "mapping" in item:
            mapping = item["mapping"]
        if isinstance(item.get("from_signature"), str):
            from_signature = item["from_signature"]
        if isinstance(item.get("to_signature"), str):
            to_signature = item["to_signature"]
        if _is_number(item.get("started_at")):
            started_at = float(item["started_at"])
        if _is_number(item.get("finished_at")):
            finished_at = float(item["finished_at"])
    return {
        "recycle_id": recycle_id,
        "position": position,
        "history_id": history_id,
        "from_generation": from_generation,
        "to_generation": to_generation,
        "mapping": mapping,
        "from_signature": from_signature,
        "to_signature": to_signature,
        "started_at": started_at,
        "finished_at": finished_at,
        "value": item,
    }


def _normalize_operation(recycle_id, operation):
    values = {
        "recycle_id": recycle_id,
        "id": None,
        "state": None,
        "progress": None,
        "started_at": None,
        "finished_at": None,
        "pid": None,
        "remaining_episodes": None,
        "deleted_frames": None,
        "from_signature": None,
        "to_signature": None,
        "error": None,
        "mapping": None,
    }
    extra, types = {}, {}
    fields = list(operation.keys())
    _take_strings(
        operation, OPERATION_STRING_FIELDS, values, extra, OPERATION_STRING_FIELDS
    )
    _take_ints(
        operation, OPERATION_INT_FIELDS, values, extra, OPERATION_INT_FIELDS
    )
    _take_numbers(
        operation,
        OPERATION_NUMBER_FIELDS,
        values,
        extra,
        types,
        OPERATION_NUMBER_FIELDS,
    )
    for field, column in OPERATION_JSON_FIELDS.items():
        if field in operation:
            values[column] = operation[field]

    episodes = []
    entries = []
    if "episodes" in operation:
        raw_episodes = operation["episodes"]
        if isinstance(raw_episodes, list):
            episodes = [
                {
                    "recycle_id": recycle_id,
                    "position": position,
                    "episode": value,
                }
                for position, value in enumerate(raw_episodes)
            ]
        else:
            extra["episodes"] = raw_episodes
    if "entries_before" in operation:
        raw_entries = operation["entries_before"]
        if isinstance(raw_entries, dict):
            entries = [
                {
                    "recycle_id": recycle_id,
                    "episode_key": str(episode_key),
                    "position": position,
                    "value": value,
                }
                for position, (episode_key, value) in enumerate(
                    raw_entries.items()
                )
            ]
        else:
            extra["entries_before"] = raw_entries
    known = (
        set(OPERATION_STRING_FIELDS)
        | set(OPERATION_INT_FIELDS)
        | set(OPERATION_NUMBER_FIELDS)
        | set(OPERATION_JSON_FIELDS)
        | {"episodes", "entries_before"}
    )
    _add_unknown(operation, known, extra)
    return (
        {
            **values,
            "extra_payload": extra,
            "payload_fields": fields,
            "payload_types": types,
        },
        episodes,
        entries,
    )


def _normalize_recycle(key, payload):
    values = {
        "id": key,
        "state": "",
        "dataset_path": None,
        "revision": None,
        "cleanup_generation": None,
        "created_at": 0.0,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(
        payload, RECYCLE_STRING_FIELDS, values, extra, RECYCLE_STRING_FIELDS
    )
    _take_ints(payload, RECYCLE_INT_FIELDS, values, extra, RECYCLE_INT_FIELDS)
    _generic_number_column(
        payload,
        "created_at",
        extra,
        types,
        values,
        "created_at",
        default=0.0,
    )
    entries = []
    if "entries" in payload:
        raw_entries = payload["entries"]
        if isinstance(raw_entries, dict):
            entries = [
                _normalize_recycle_entry(key, position, episode_key, value)
                for position, (episode_key, value) in enumerate(
                    raw_entries.items()
                )
            ]
        else:
            extra["entries"] = raw_entries
    history = []
    if "cleanup_history" in payload:
        raw_history = payload["cleanup_history"]
        if isinstance(raw_history, list):
            history = [
                _normalize_cleanup_history(key, position, item)
                for position, item in enumerate(raw_history)
            ]
        else:
            extra["cleanup_history"] = raw_history
    operation_row = None
    operation_episodes = []
    operation_entries = []
    if "operation" in payload:
        raw_operation = payload["operation"]
        if isinstance(raw_operation, dict):
            (
                operation_row,
                operation_episodes,
                operation_entries,
            ) = _normalize_operation(key, raw_operation)
        else:
            extra["operation"] = raw_operation
    _add_unknown(payload, COMMON_TOP_KEYS, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {
            "entries": entries,
            "cleanup_history": history,
            "operation": operation_row,
            "operation_episodes": operation_episodes,
            "operation_entries": operation_entries,
        },
    }


def normalize_lifecycle_payload(kind: str, key: str, payload: dict) -> dict:
    if kind not in LIFECYCLE_KINDS:
        raise DomainError(f"未知生命周期域类型：{kind}", 400)
    if not isinstance(payload, dict):
        raise DomainError("状态记录必须是 JSON 对象", 400)
    return _normalize_recycle(key, payload)


def _restore_operation(row, episodes, entries):
    row = dict(row)
    extra = row.get("extra_payload") or {}
    fields = list(row.get("payload_fields") or [])
    types = row.get("payload_types") or {}
    result = {}
    for key in fields:
        if key in extra:
            result[key] = extra[key]
        elif key == "episodes":
            result[key] = [
                item["episode"]
                for item in sorted(episodes, key=lambda item: item["position"])
            ]
        elif key == "entries_before":
            result[key] = {
                item["episode_key"]: item["value"]
                for item in sorted(entries, key=lambda item: item["position"])
            }
        elif key in OPERATION_COLUMN_MAP:
            value = row.get(OPERATION_COLUMN_MAP[key])
            result[key] = _typed_value(value, types.get(key))
    for key, value in extra.items():
        if key not in result:
            result[key] = value
    return result


def _deserialize_recycle(
    row,
    entries,
    history,
    operation_row,
    operation_episodes,
    operation_entries,
    *,
    with_id=False,
):
    def restored_entries():
        return {
            item["episode_key"]: item["value"]
            for item in sorted(entries, key=lambda item: item["position"])
        }

    def restored_history():
        return [
            item["value"]
            for item in sorted(history, key=lambda item: item["position"])
        ]

    def restored_operation():
        if operation_row is None:
            return None
        return _restore_operation(
            operation_row, operation_episodes, operation_entries
        )

    result = _restore_top(
        row,
        RECYCLE_COLUMN_MAP,
        specials={
            "entries": restored_entries,
            "cleanup_history": restored_history,
            "operation": restored_operation,
        },
    )
    if with_id and "id" not in result:
        result = {**result, "id": row["id"]}
    return result


def _restore_recycle_rows(session, rows):
    rows = [dict(row) for row in rows]
    if not rows:
        return []
    ids = [row["id"] for row in rows]
    entries = {}
    history = {}
    operations = {}
    operation_episodes = {}
    operation_entries = {}
    for item in session.execute(
        select(recycle_entries)
        .where(recycle_entries.c.recycle_id.in_(ids))
        .order_by(recycle_entries.c.recycle_id, recycle_entries.c.position)
    ).mappings():
        entries.setdefault(item["recycle_id"], []).append(dict(item))
    for item in session.execute(
        select(recycle_cleanup_history)
        .where(recycle_cleanup_history.c.recycle_id.in_(ids))
        .order_by(
            recycle_cleanup_history.c.recycle_id,
            recycle_cleanup_history.c.position,
        )
    ).mappings():
        history.setdefault(item["recycle_id"], []).append(dict(item))
    for item in session.execute(
        select(recycle_operations).where(recycle_operations.c.recycle_id.in_(ids))
    ).mappings():
        operations[item["recycle_id"]] = dict(item)
    for item in session.execute(
        select(recycle_operation_episodes)
        .where(recycle_operation_episodes.c.recycle_id.in_(ids))
        .order_by(
            recycle_operation_episodes.c.recycle_id,
            recycle_operation_episodes.c.position,
        )
    ).mappings():
        operation_episodes.setdefault(item["recycle_id"], []).append(dict(item))
    for item in session.execute(
        select(recycle_operation_entries)
        .where(recycle_operation_entries.c.recycle_id.in_(ids))
        .order_by(
            recycle_operation_entries.c.recycle_id,
            recycle_operation_entries.c.position,
        )
    ).mappings():
        operation_entries.setdefault(item["recycle_id"], []).append(dict(item))
    return [
        _deserialize_recycle(
            row,
            entries.get(row["id"], []),
            history.get(row["id"], []),
            operations.get(row["id"]),
            operation_episodes.get(row["id"], []),
            operation_entries.get(row["id"], []),
        )
        for row in rows
    ]


def sync_lifecycle_record(
    session,
    kind: str,
    key: str,
    payload: dict,
    *,
    version: int | None = None,
    now: datetime | None = None,
) -> dict:
    if kind not in LIFECYCLE_KINDS:
        raise DomainError(f"未知生命周期域类型：{kind}", 400)
    now = now or datetime.now(UTC)
    normalized = normalize_lifecycle_payload(kind, key, payload)
    table = recycle_records
    record_version = _sync_parent_version(
        session,
        table,
        {"id": key},
        normalized,
        requested_version=version,
        now=now,
    )
    children = normalized["children"]
    previous_operation = (
        session.execute(
            select(recycle_operations).where(
                recycle_operations.c.recycle_id == key
            )
        )
        .mappings()
        .first()
    )
    session.execute(
        delete(recycle_entries).where(recycle_entries.c.recycle_id == key)
    )
    session.execute(
        delete(recycle_cleanup_history).where(
            recycle_cleanup_history.c.recycle_id == key
        )
    )
    session.execute(
        delete(recycle_operations).where(
            recycle_operations.c.recycle_id == key
        )
    )
    session.execute(
        delete(recycle_operation_episodes).where(
            recycle_operation_episodes.c.recycle_id == key
        )
    )
    session.execute(
        delete(recycle_operation_entries).where(
            recycle_operation_entries.c.recycle_id == key
        )
    )
    if children["entries"]:
        session.execute(
            pg_insert(recycle_entries).values(children["entries"])
        )
    if children["cleanup_history"]:
        session.execute(
            pg_insert(recycle_cleanup_history).values(
                children["cleanup_history"]
            )
        )
    if children["operation"] is not None:
        session.execute(
            pg_insert(recycle_operations).values(children["operation"])
        )
    if children["operation_episodes"]:
        session.execute(
            pg_insert(recycle_operation_episodes).values(
                children["operation_episodes"]
            )
        )
    if children["operation_entries"]:
        session.execute(
            pg_insert(recycle_operation_entries).values(
                children["operation_entries"]
            )
        )
    operation_result = sync_recycle_operation(
        session, key, payload, now=now
    )
    operation_changed = (
        (previous_operation is None) != (children["operation"] is None)
        or (
            previous_operation is not None
            and children["operation"] is not None
            and canonical(dict(previous_operation))
            != canonical(children["operation"])
        )
    )
    if (
        operation_result
        and operation_result.get("stale")
        and operation_changed
    ):
        raise DomainError("存储操作回执已过期，不能回退当前操作状态", 409)
    return {
        "kind": kind,
        "id": key,
        "version": record_version,
        "operation": operation_result,
    }


def persist_lifecycle_write(
    session,
    kind: str,
    key: str,
    payload: dict,
    *,
    version: int,
    now: datetime | None = None,
) -> dict:
    now = now or datetime.now(UTC)
    result = sync_lifecycle_record(
        session,
        kind,
        key,
        payload,
        version=version,
        now=now,
    )
    created = payload.get("created_at", 0)
    if type(created) not in (int, float):
        raise DomainError(f"状态文件 created_at 无效：{kind}/{key}", 500)
    upstream = (
        pg_insert(state_records)
        .values(
            kind=kind,
            record_id=key,
            payload=payload,
            created_at=float(created),
            content_hash=digest(payload),
            version=version,
            updated_at=now,
        )
        .on_conflict_do_update(
            index_elements=["kind", "record_id"],
            set_={
                "payload": payload,
                "created_at": float(created),
                "content_hash": digest(payload),
                "version": version,
                "updated_at": now,
            },
        )
    )
    session.execute(upstream)
    return result


def delete_lifecycle_record(session, kind: str, key: str):
    if kind in LIFECYCLE_KINDS:
        active = session.execute(
            select(storage_operations.c.id).where(
                storage_operations.c.kind == kind,
                storage_operations.c.record_id == key,
                func.upper(storage_operations.c.state).in_(
                    sorted(ACTIVE_OPERATION_STATES)
                ),
            )
        ).first()
        if active is not None:
            raise DomainError("存在未完成存储操作，不能删除生命周期记录", 409)
        session.execute(delete(recycle_records).where(recycle_records.c.id == key))


def load_lifecycle_payload(
    session, kind: str, key: str, *, with_id: bool = False
) -> dict | None:
    if kind not in LIFECYCLE_KINDS:
        raise DomainError(f"未知生命周期域类型：{kind}", 400)
    row = (
        session.execute(select(recycle_records).where(recycle_records.c.id == key))
        .mappings()
        .first()
    )
    if row is None:
        return None
    payload = _restore_recycle_rows(session, [row])[0]
    if with_id and "id" not in payload:
        payload = {**payload, "id": key}
    return payload


def lifecycle_projection_status(
    session, kind: str, key: str, payload: dict
) -> str:
    """Classify one normalized D4 projection without rewriting active work."""

    normalized = normalize_lifecycle_payload(kind, key, payload)
    actual_hash = session.execute(
        select(recycle_records.c.content_hash).where(
            recycle_records.c.id == key
        )
    ).scalar_one_or_none()
    parent_status = content_hash_status(
        actual_hash, normalized["content_hash"]
    )
    if parent_status != CONSISTENT:
        return parent_status

    children = normalized["children"]
    statuses = [parent_status]
    child_specs = (
        (recycle_entries, children["entries"]),
        (recycle_cleanup_history, children["cleanup_history"]),
        (
            recycle_operations,
            [children["operation"]]
            if children["operation"] is not None
            else [],
        ),
        (recycle_operation_episodes, children["operation_episodes"]),
        (recycle_operation_entries, children["operation_entries"]),
    )
    for child_table, expected in child_specs:
        actual = session.execute(
            select(child_table).where(child_table.c.recycle_id == key)
        ).mappings().all()
        statuses.append(rows_status(actual, expected))

    raw_operation = payload.get("operation")
    operation_id = (
        raw_operation.get("id")
        if isinstance(raw_operation, dict)
        else None
    )
    active_rows = session.execute(
        select(storage_operations.c.id).where(
            storage_operations.c.kind == "recycle",
            storage_operations.c.record_id == key,
            func.upper(storage_operations.c.state).in_(
                sorted(ACTIVE_OPERATION_STATES)
            ),
        )
    ).scalars().all()
    if not isinstance(operation_id, str) or not operation_id:
        if active_rows:
            statuses.append(CONFLICT)
        return combine_statuses(*statuses)

    state = _operation_state(raw_operation.get("state") or "PENDING")
    revision = payload.get("revision")
    generation = revision if type(revision) is int else 0
    episodes = raw_operation.get("episodes")
    if not isinstance(episodes, list):
        episodes = []
    result = (
        {
            "revision": revision,
            "remaining_episodes": raw_operation.get("remaining_episodes"),
            "deleted_frames": raw_operation.get("deleted_frames"),
        }
        if _is_terminal(state)
        else None
    )
    error = (
        raw_operation.get("error")
        if isinstance(raw_operation.get("error"), str)
        else None
    )
    existing = session.execute(
        select(storage_operations).where(
            storage_operations.c.id == operation_id
        )
    ).mappings().first()
    if existing is None:
        other_active = [item for item in active_rows if item != operation_id]
        statuses.append(GAP if not other_active else CONFLICT)
        return combine_statuses(*statuses)

    expected_payload = {"episodes": episodes}
    same = (
        existing["kind"] == "recycle"
        and existing["record_id"] == key
        and existing["action"] == "purge"
        and _operation_state(existing["state"]) == state
        and int(existing["expected_generation"] or 0) == generation
        and canonical(existing["payload"]) == canonical(expected_payload)
        and canonical(existing["result"]) == canonical(result)
        and existing["error"] == error
    )
    statuses.append(CONSISTENT if same else CONFLICT)
    version = int(existing["version"] or 1)
    if version > 1:
        receipt_count = int(
            session.execute(
                select(func.count())
                .select_from(storage_operation_receipts)
                .where(
                    storage_operation_receipts.c.operation_id
                    == operation_id
                )
            ).scalar_one()
        )
        if receipt_count < version - 1:
            statuses.append(CONFLICT)
    return combine_statuses(*statuses)


def _apply_lifecycle_filters(
    statement,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
    number_gte: dict[str, float] | None = None,
    number_lt: dict[str, float] | None = None,
    non_numeric: set[str] | None = None,
):
    table = recycle_records
    wanted = dict(equals or {})
    if wanted:
        try:
            canonical(wanted)
        except (TypeError, ValueError) as exc:
            raise DomainError("查询条件包含无法序列化的值", 400) from exc
        for key, value in wanted.items():
            column_name = RECYCLE_COLUMN_MAP.get(key)
            if column_name and column_name in table.c:
                column = table.c[column_name]
                if isinstance(column.type, Text):
                    direct = (
                        column.is_(None)
                        if value is None
                        else column == value
                    )
                elif isinstance(column.type, JSONB):
                    direct = func.jsonb_build_object(key, column).contains(
                        {key: value}
                    )
                else:
                    direct = column == value
                statement = statement.where(
                    or_(
                        direct,
                        table.c.extra_payload.contains({key: value}),
                    )
                )
            else:
                statement = statement.where(
                    table.c.extra_payload.contains({key: value})
                )
    if states is not None:
        options = [str(item) for item in states]
        if not options:
            return statement.where(false())
        statement = statement.where(table.c.state.in_(options))
    if exclude_states is not None:
        excluded = [str(item) for item in exclude_states]
        if excluded:
            statement = statement.where(~table.c.state.in_(excluded))
    statement = apply_numeric_filters(
        statement,
        table=table,
        column_map=RECYCLE_COLUMN_MAP,
        number_gte=number_gte,
        number_lt=number_lt,
        non_numeric=non_numeric,
    )
    return statement


def query_lifecycle_payloads(
    session,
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
    non_numeric: set[str] | None = None,
) -> list[dict]:
    if kind not in LIFECYCLE_KINDS:
        raise DomainError(f"未知生命周期域类型：{kind}", 400)
    if limit is not None and (type(limit) is not int or limit < 0):
        raise DomainError("查询条数上限必须是非负整数", 400)
    statement = _apply_lifecycle_filters(
        select(recycle_records),
        equals=equals,
        states=states,
        exclude_states=exclude_states,
        number_gte=number_gte,
        number_lt=number_lt,
        non_numeric=non_numeric,
    )
    if since is not None:
        statement = statement.where(recycle_records.c.created_at >= since)
    statement = statement.order_by(
        recycle_records.c.created_at.desc(),
        recycle_records.c.id.desc(),
    )
    if limit is not None:
        statement = statement.limit(limit)
    rows = session.execute(statement).mappings().all()
    payloads = _restore_recycle_rows(session, rows)
    if with_ids:
        payloads = [
            payload if "id" in payload else {**payload, "id": row["id"]}
            for payload, row in zip(payloads, rows)
        ]
    return payloads


def count_lifecycle_by(
    session,
    kind: str,
    field: str,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
) -> dict[str, int]:
    if kind not in LIFECYCLE_KINDS:
        raise DomainError(f"未知生命周期域类型：{kind}", 400)
    column_name = RECYCLE_COLUMN_MAP.get(field)
    if column_name and column_name in recycle_records.c:
        column = recycle_records.c[column_name]
        column_text = (
            column.astext
            if isinstance(column.type, JSONB)
            else cast(column, Text)
        )
        value_column = func.coalesce(
            recycle_records.c.extra_payload[field].astext,
            column_text,
        )
    else:
        value_column = recycle_records.c.extra_payload[field].astext
    statement = (
        select(value_column, func.count())
        .select_from(recycle_records)
    )
    statement = _apply_lifecycle_filters(
        statement,
        equals=equals,
        states=states,
        exclude_states=exclude_states,
    ).group_by(value_column)
    return {
        "" if key is None else str(key): int(count)
        for key, count in session.execute(statement).all()
    }


def export_lifecycle_records(session) -> list[tuple[str, str, dict]]:
    rows = session.execute(
        select(recycle_records).order_by(recycle_records.c.id)
    ).mappings().all()
    return [
        ("recycle", row["id"], payload)
        for row, payload in zip(
            rows, _restore_recycle_rows(session, rows)
        )
    ]


def lifecycle_counts(session) -> dict[str, int]:
    count = int(
        session.execute(
            select(func.count()).select_from(recycle_records)
        ).scalar_one()
    )
    return {"recycle": count} if count else {}


def lifecycle_present_kinds(session) -> list[str]:
    return sorted(lifecycle_counts(session))


def lifecycle_compat_mismatches(session) -> list[list[str]]:
    normalized = {
        ("recycle", str(identifier)): str(content_hash)
        for identifier, content_hash in session.execute(
            select(recycle_records.c.id, recycle_records.c.content_hash)
        ).all()
    }
    restored = {
        (kind, identifier): digest(payload)
        for kind, identifier, payload in export_lifecycle_records(session)
    }
    compat = {
        (str(kind), str(identifier)): str(content_hash)
        for kind, identifier, content_hash in session.execute(
            select(
                state_records.c.kind,
                state_records.c.record_id,
                state_records.c.content_hash,
            ).where(state_records.c.kind.in_(sorted(LIFECYCLE_KINDS)))
        ).all()
    }
    mismatches = {
        key
        for key in set(normalized) | set(restored) | set(compat)
        if normalized.get(key) != restored.get(key)
        or normalized.get(key) != compat.get(key)
    }
    return sorted(list(key) for key in mismatches)


def lifecycle_integrity_issues(session) -> dict:
    missing_intents = [
        [str(recycle_id), str(operation_id)]
        for recycle_id, operation_id in session.execute(
            select(
                recycle_operations.c.recycle_id,
                recycle_operations.c.id,
            )
            .where(
                recycle_operations.c.id.is_not(None),
                ~exists().where(
                    storage_operations.c.id == recycle_operations.c.id,
                    storage_operations.c.kind == "recycle",
                    storage_operations.c.record_id
                    == recycle_operations.c.recycle_id,
                ),
            )
            .order_by(
                recycle_operations.c.recycle_id,
                recycle_operations.c.id,
            )
        ).all()
    ]
    orphan_receipts = int(
        session.execute(
            select(func.count())
            .select_from(storage_operation_receipts)
            .where(
                ~exists().where(
                    storage_operations.c.id
                    == storage_operation_receipts.c.operation_id
                )
            )
        ).scalar_one()
    )
    orphan_permissions = int(
        session.execute(
            select(func.count())
            .select_from(permission_references)
            .where(
                permission_references.c.audit_event_id.is_not(None),
                ~exists().where(
                    audit_events.c.id
                    == permission_references.c.audit_event_id
                )
            )
        ).scalar_one()
    )
    return {
        "missing_operation_intents": missing_intents,
        "orphan_receipts": orphan_receipts,
        "orphan_permission_references": orphan_permissions,
    }


def lifecycle_domain_report(session) -> dict:
    dynamic_counts = {}
    for extra in session.execute(
        select(recycle_records.c.extra_payload)
    ).scalars():
        if isinstance(extra, dict):
            for key in extra:
                dynamic_counts[key] = dynamic_counts.get(key, 0) + 1
    operation_rows = session.execute(select(storage_operations)).mappings().all()
    storage_by_state = {}
    for row in operation_rows:
        state = str(row["state"] or "")
        storage_by_state[state] = storage_by_state.get(state, 0) + 1
    receipts = int(
        session.execute(
            select(func.count()).select_from(storage_operation_receipts)
        ).scalar_one()
    )
    audits = int(
        session.execute(
            select(func.count()).select_from(audit_events)
        ).scalar_one()
    )
    permissions = int(
        session.execute(
            select(func.count()).select_from(permission_references)
        ).scalar_one()
    )
    records = int(
        session.execute(
            select(func.count()).select_from(recycle_records)
        ).scalar_one()
    )
    return {
        "records": records,
        "by_kind": {"recycle": records} if records else {},
        "children": {
            "recycle_entries": int(
                session.execute(
                    select(func.count()).select_from(recycle_entries)
                ).scalar_one()
            ),
            "cleanup_history": int(
                session.execute(
                    select(func.count()).select_from(recycle_cleanup_history)
                ).scalar_one()
            ),
            "operations": int(
                session.execute(
                    select(func.count()).select_from(recycle_operations)
                ).scalar_one()
            ),
            "operation_episodes": int(
                session.execute(
                    select(func.count())
                    .select_from(recycle_operation_episodes)
                ).scalar_one()
            ),
            "operation_entries": int(
                session.execute(
                    select(func.count()).select_from(
                        recycle_operation_entries
                    )
                ).scalar_one()
            ),
        },
        "dynamic_field_counts": dict(sorted(dynamic_counts.items())),
        "storage_operations": dict(sorted(storage_by_state.items())),
        "storage_operation_receipts": receipts,
        "audit_events": audits,
        "permission_references": permissions,
        "issues": lifecycle_integrity_issues(session),
        "compat_projection_mismatches": lifecycle_compat_mismatches(session),
    }
