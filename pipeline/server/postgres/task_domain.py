"""Normalized execution-domain tables for PostgreSQL (D2).

``task_records`` is authoritative for task-like records (jobs and the derived
task kinds).  Inputs, lifecycle events, assets/outputs, lineage and partial
per-item outcomes live in their own relational tables.  ``state_records``
keeps a transactionally consistent compatibility projection until G6 removes
the generic JSON table.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (
    Text,
    cast,
    delete,
    exists,
    false,
    func,
    or_,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert

from pipeline.shared.core import DomainError, canonical, digest

from .filters import apply_numeric_filters
from .models import (
    assets,
    state_records,
    task_events,
    task_inputs,
    task_lineage,
    task_outputs,
    task_partial_results,
    task_records,
)
from .projection_check import (
    CONFLICT,
    GAP,
    combine_statuses,
    content_hash_status,
    rows_status,
)

UTC = timezone.utc
UNKNOWN_ROBOT = "__unknown__"

TASK_KINDS = frozenset(
    {
        "job",
        "check",
        "analysis",
        "annotation",
        "trim_preview",
        "dataset_deletion",
        "instruction_apply",
    }
)

STRING_FIELD_COLUMNS = {
    "operation": "operation",
    "stage": "stage",
    "dataset_name": "dataset_name",
    "dataset_path": "dataset_path",
    "upload_id": "upload_id",
    "source_job_id": "source_job_id",
    "job_id": "job_id",
    "collection_id": "collection_id",
    "runtime_id": "runtime_id",
    "provider": "provider",
    "profile_hash": "profile_hash",
    "target_format": "target_format",
    "processing_mode": "processing_mode",
    "capture_mode": "capture_mode",
    "instruction": "instruction",
    "error": "error",
    "dataset_key": "dataset_key",
    "key": "dedup_key",
    "work_path": "work_path",
    "output_path": "output_path",
    "delivery_id": "delivery_id",
    "annotation_id": "annotation_id",
    "preview_id": "preview_id",
    "source_annotation_id": "source_annotation_id",
    "source_kind": "source_kind",
    "source_format": "source_format",
    "source_path": "source_path",
    "owner_user_id": "owner_user_id",
    "owner_uid": "owner_uid",
    "submitted_as": "submitted_as",
    "slurm_user": "slurm_user",
    "slurm_execution_id": "slurm_execution_id",
    "submission_auth": "submission_auth",
}
BOOL_FIELD_COLUMNS = {
    "dataset_ready": "dataset_ready",
    "dataset_available": "dataset_available",
    "immutable_delivery": "immutable_delivery",
    "cancel_requested": "cancel_requested",
    "run_doctor": "run_doctor",
    "trim_idle_frames": "trim_idle_frames",
    "trim_static_intervals": "trim_static_intervals",
}
INT_FIELD_COLUMNS = {
    "source_count": "source_count",
    "episode_count": "episode_count",
    "frame_count": "frame_count",
    "file_count": "file_count",
}
TIME_FIELD_COLUMNS = {
    "created_at": "created_at",
    "updated_at": "payload_updated_at",
    "finished_at": "finished_at",
    "started_at": "started_at",
}
PAYLOAD_TO_COLUMN = {
    "id": "id",
    "robot_type": "robot_type",
    "state": "state",
    **STRING_FIELD_COLUMNS,
    **BOOL_FIELD_COLUMNS,
    **INT_FIELD_COLUMNS,
    **TIME_FIELD_COLUMNS,
}
KNOWN_PAYLOAD_FIELDS = frozenset(PAYLOAD_TO_COLUMN)
TASK_COLUMNS = tuple(PAYLOAD_TO_COLUMN.values())

INPUT_FIELDS = (
    ("upload_id", "upload", "upload", False),
    ("upload_ids", "upload", "upload", True),
    ("source_job_id", "job", "source_job", False),
    ("source_job_ids", "job", "source_job", True),
    ("source_collection_ids", "collection", "source_collection", True),
    ("collection_id", "collection", "collection", False),
    ("job_id", "job", "parent_job", False),
    ("annotation_id", "annotation", "annotation", False),
    ("preview_id", "trim_preview", "preview", False),
    ("source_annotation_id", "annotation", "source_annotation", False),
    ("delivery_id", "delivery", "delivery", False),
)

OUTPUT_FIELDS = (
    ("dataset_path", "dataset"),
    ("work_path", "work_dir"),
    ("output_path", "output"),
    ("preview_path", "preview"),
    ("delivery_path", "delivery"),
)

SUCCESS_OUTPUT_STATES = frozenset(
    {
        "COMPLETED",
        "CONVERTED",
        "SYNTHETIC_READY",
        "COMMITTED",
        "DEMO_READY",
        "DELIVERED",
        "READY",
    }
)
FAILED_OUTPUT_STATES = frozenset(
    {
        "FAILED",
        "INTERRUPTED",
        "CANCELLED",
        "QUARANTINED",
        "BLOCKED",
        "DELETE_FAILED",
        "DELETED",
        "EXPIRED",
    }
)

LINEAGE_ROLES = {
    "upload": "source_upload",
    "source_job": "source_job",
    "merge_source": "merged_from",
    "parent_job": "parent_task",
    "source_collection": "source_collection",
    "collection": "collection",
    "annotation": "annotation",
    "source_annotation": "source_annotation",
    "preview": "preview",
    "delivery": "delivery",
    "target": "target",
    "target_path": "target_path",
}


def _robot_from_value(value, profile=None):
    if isinstance(value, str) and value:
        return value
    if isinstance(profile, dict):
        derived = profile.get("robot_type")
        if isinstance(derived, str) and derived:
            return derived
    return None


def normalize_task_payload(
    kind: str,
    task_id: str,
    payload: dict,
    *,
    robot_type: str | None = None,
    robot_map: dict | None = None,
) -> dict:
    """Split a legacy task payload into typed columns and extension JSON."""

    if not isinstance(payload, dict):
        raise DomainError("任务记录必须是 JSON 对象", 400)
    created = payload.get("created_at", 0)
    if type(created) not in (int, float):
        raise DomainError(f"状态文件 created_at 无效：{kind}/{task_id}", 500)

    values = {
        "id": task_id,
        "robot_type": UNKNOWN_ROBOT,
        "state": "",
        "created_at": float(created),
    }
    extra = {}
    types = {}
    fields = list(payload.keys())

    raw_robot = payload.get("robot_type")
    profile = payload.get("profile")
    if isinstance(raw_robot, str) and raw_robot:
        values["robot_type"] = raw_robot
    else:
        if "robot_type" in payload:
            extra["robot_type"] = raw_robot
        derived = _robot_from_value(None, profile)
        if derived:
            values["robot_type"] = derived
        elif isinstance(robot_type, str) and robot_type:
            values["robot_type"] = robot_type
        else:
            parent_id = payload.get("job_id") or payload.get("source_job_id")
            mapped = (robot_map or {}).get(str(parent_id)) if parent_id else None
            if isinstance(mapped, str) and mapped:
                values["robot_type"] = mapped

    if "state" in payload:
        state = payload["state"]
        if isinstance(state, str):
            values["state"] = state
        else:
            values["state"] = str(state)
            extra["state"] = state

    for field, column in STRING_FIELD_COLUMNS.items():
        if field not in payload:
            continue
        value = payload[field]
        if isinstance(value, str):
            values[column] = value
        else:
            extra[field] = value

    for field, column in BOOL_FIELD_COLUMNS.items():
        if field not in payload:
            continue
        value = payload[field]
        if isinstance(value, bool):
            values[column] = value
        else:
            extra[field] = value

    for field, column in INT_FIELD_COLUMNS.items():
        if field not in payload:
            continue
        value = payload[field]
        if type(value) is int:
            values[column] = value
        else:
            extra[field] = value

    for field, column in TIME_FIELD_COLUMNS.items():
        if field not in payload:
            continue
        value = payload[field]
        if type(value) in (int, float):
            values[column] = float(value)
            if type(value) is int:
                types[field] = "int"
        else:
            extra[field] = value

    for key, value in payload.items():
        if key not in KNOWN_PAYLOAD_FIELDS and key not in extra:
            extra[key] = value

    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
    }


def deserialize_task_row(row, *, with_id: bool = False) -> dict:
    """Reconstruct the legacy task JSON shape without losing dynamic fields."""

    row = dict(row)
    extra = row.get("extra_payload") or {}
    fields = row.get("payload_fields") or []
    types = row.get("payload_types") or {}
    result = {}
    for key in fields:
        if key in extra:
            result[key] = extra[key]
        elif key == "id":
            result[key] = row["id"]
        elif key in PAYLOAD_TO_COLUMN:
            value = row.get(PAYLOAD_TO_COLUMN[key])
            if (
                types.get(key) == "int"
                and isinstance(value, (int, float))
                and not isinstance(value, bool)
            ):
                value = int(value)
            result[key] = value
    for key, value in extra.items():
        if key not in result:
            result[key] = value
    if with_id and "id" not in result:
        result = {**result, "id": row["id"]}
    return result


def _lookup_parent_robot(session, payload: dict) -> str | None:
    parent_id = payload.get("job_id") or payload.get("source_job_id")
    if not isinstance(parent_id, str) or not parent_id:
        return None
    row = session.execute(
        select(task_records.c.robot_type).where(
            task_records.c.kind == "job",
            task_records.c.id == parent_id,
        )
    ).first()
    if row is not None and row.robot_type and row.robot_type != UNKNOWN_ROBOT:
        return row.robot_type
    legacy = session.execute(
        select(state_records.c.payload).where(
            state_records.c.kind == "job",
            state_records.c.record_id == parent_id,
        )
    ).scalar_one_or_none()
    if isinstance(legacy, dict):
        return _robot_from_value(legacy.get("robot_type"), legacy.get("profile"))
    return None


def _input_rows(kind: str, payload: dict) -> dict[tuple[str, str, str], dict]:
    rows = {}

    def add(input_kind, input_id, role):
        if not isinstance(input_kind, str) or not input_kind:
            return
        if isinstance(input_id, int) and type(input_id) is int:
            input_id = str(input_id)
        if not isinstance(input_id, str) or not input_id:
            return
        rows[(input_kind, input_id, str(role))] = {
            "input_kind": input_kind,
            "input_id": input_id,
            "role": str(role),
        }

    for field, input_kind, role, multiple in INPUT_FIELDS:
        if field not in payload:
            continue
        value = payload[field]
        if multiple:
            if not isinstance(value, (list, tuple)):
                continue
            for item in value:
                if isinstance(item, dict):
                    item = item.get("id")
                add(input_kind, item, role)
        else:
            add(input_kind, value, role)
    if kind == "dataset_deletion":
        records = payload.get("records")
        if isinstance(records, list):
            for item in records:
                if not isinstance(item, dict):
                    continue
                add(str(item.get("kind") or "dataset"), item.get("id"), "target")
        targets = payload.get("targets")
        if isinstance(targets, list):
            for target in targets:
                if isinstance(target, dict):
                    add("path", target.get("path"), "target_path")
    if kind == "job":
        sources = payload.get("merge_sources")
        if isinstance(sources, list):
            for source in sources:
                if isinstance(source, dict):
                    add("job", source.get("job_id"), "merge_source")
    return rows


def _partial_rows(payload: dict) -> dict[str, dict]:
    rows = {}
    diagnostics = payload.get("episode_diagnostics")
    if isinstance(diagnostics, list):
        for index, item in enumerate(diagnostics):
            if not isinstance(item, dict):
                continue
            key = item.get("item_key")
            if not isinstance(key, str) or not key:
                episode = item.get(
                    "episode_index", item.get("output_episode_index", index)
                )
                upload_id = item.get("upload_id")
                key = (
                    f"episode:{upload_id}:{episode}"
                    if isinstance(upload_id, str) and upload_id
                    else f"episode:{episode}"
                )
            passed = item.get("passed")
            if passed is True:
                status = "SUCCEEDED"
            elif passed is False or item.get("error"):
                status = "FAILED"
            else:
                status = str(item.get("status") or "UNKNOWN")
            error = item.get("error")
            rows[key] = {
                "status": status,
                "error": str(error) if error is not None else None,
                "payload": item,
            }
    explicit = payload.get("partial_results")
    if isinstance(explicit, list):
        for item in explicit:
            if not isinstance(item, dict):
                continue
            key = item.get("item_key") or item.get("key")
            if not isinstance(key, str) or not key:
                continue
            error = item.get("error")
            rows[key] = {
                "status": str(item.get("status") or "UNKNOWN"),
                "error": str(error) if error is not None else None,
                "payload": item,
            }
    return rows


def _output_status(state: str) -> str:
    if state in SUCCESS_OUTPUT_STATES:
        return "SUCCEEDED"
    if state in FAILED_OUTPUT_STATES:
        return "FAILED"
    return "PENDING"


def _event_name(previous, state: str, stage) -> str:
    if previous is None:
        return "created"
    if str(previous["state"] or "") != state:
        return "state_changed"
    if previous["stage"] != stage:
        return "stage_changed"
    return "updated"


def sync_task_record(
    session,
    kind: str,
    task_id: str,
    payload: dict,
    *,
    robot_type: str | None = None,
    robot_map: dict | None = None,
    version: int | None = None,
    attempt_id: str | None = None,
    now: datetime | None = None,
) -> dict:
    """Upsert one task and its relational execution-domain children."""

    now = now or datetime.now(UTC)
    normalized = normalize_task_payload(
        kind,
        task_id,
        payload,
        robot_type=robot_type,
        robot_map=robot_map,
    )
    values = normalized["values"]
    if values["robot_type"] == UNKNOWN_ROBOT:
        parent_robot = _lookup_parent_robot(session, payload)
        if parent_robot:
            values["robot_type"] = parent_robot

    existing = session.execute(
        select(
            task_records.c.version,
            task_records.c.content_hash,
            task_records.c.state,
            task_records.c.stage,
        )
        .where(task_records.c.kind == kind, task_records.c.id == task_id)
        .with_for_update()
    ).first()
    content_hash = normalized["content_hash"]
    if version is None:
        if existing is None:
            record_version = 1
        elif existing.content_hash == content_hash:
            record_version = max(int(existing.version or 0), 1)
        else:
            record_version = int(existing.version or 0) + 1
    elif existing is None:
        record_version = int(version)
    elif existing.content_hash == content_hash:
        record_version = max(int(existing.version or 0), int(version))
    else:
        record_version = max(int(existing.version or 0) + 1, int(version))

    row_values = {column: None for column in TASK_COLUMNS}
    row_values.update(values)
    row_values.update(
        {
            "kind": kind,
            "id": task_id,
            "extra_payload": normalized["extra"],
            "payload_fields": normalized["fields"],
            "payload_types": normalized["types"],
            "content_hash": content_hash,
            "version": record_version,
            "updated_at": now,
        }
    )
    statement = pg_insert(task_records).values(**row_values)
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["kind", "id"],
            set_={
                column: getattr(statement.excluded, column)
                for column in row_values
                if column not in {"kind", "id"}
            },
        )
    )

    effective_attempt = attempt_id or ""
    created_at = float(values.get("created_at") or 0.0)

    input_rows = _input_rows(kind, payload)
    session.execute(
        delete(task_inputs).where(
            task_inputs.c.task_kind == kind,
            task_inputs.c.task_id == task_id,
        )
    )
    if input_rows:
        session.execute(
            pg_insert(task_inputs).values(
                [
                    {
                        "task_kind": kind,
                        "task_id": task_id,
                        "input_kind": row["input_kind"],
                        "input_id": row["input_id"],
                        "role": row["role"],
                        "created_at": created_at,
                        "added_at": now,
                    }
                    for row in input_rows.values()
                ]
            )
        )

    session.execute(
        delete(task_lineage).where(
            task_lineage.c.task_kind == kind,
            task_lineage.c.task_id == task_id,
        )
    )
    lineage_rows = []
    for row in input_rows.values():
        relation = LINEAGE_ROLES.get(row["role"], row["role"])
        lineage_rows.append(
            {
                "task_kind": kind,
                "task_id": task_id,
                "parent_kind": row["input_kind"],
                "parent_id": row["input_id"],
                "relation": relation,
                "parent_version": None,
                "created_at": created_at,
                "recorded_at": now,
            }
        )
    if lineage_rows:
        session.execute(pg_insert(task_lineage).values(lineage_rows))

    state = str(values.get("state") or "")
    output_status = _output_status(state)
    output_rows = []
    for field, role in OUTPUT_FIELDS:
        value = payload.get(field)
        if isinstance(value, str) and value:
            asset_id = "asset_" + digest({"path": value})[:32]
            asset_statement = pg_insert(assets).values(
                id=asset_id,
                path=value,
                kind="filesystem_path",
                created_at=now,
                updated_at=now,
            )
            session.execute(
                asset_statement.on_conflict_do_update(
                    index_elements=["id"],
                    set_={"updated_at": now},
                )
            )
            output_rows.append(
                {
                    "task_kind": kind,
                    "task_id": task_id,
                    "role": role,
                    "asset_id": asset_id,
                    "attempt_id": effective_attempt,
                    "status": output_status,
                    "created_at": now,
                    "updated_at": now,
                }
            )
    session.execute(
        delete(task_outputs).where(
            task_outputs.c.task_kind == kind,
            task_outputs.c.task_id == task_id,
        )
    )
    if output_rows:
        session.execute(pg_insert(task_outputs).values(output_rows))

    partials = _partial_rows(payload)
    session.execute(
        delete(task_partial_results).where(
            task_partial_results.c.task_kind == kind,
            task_partial_results.c.task_id == task_id,
            task_partial_results.c.attempt_id == effective_attempt,
        )
    )
    if partials:
        session.execute(
            pg_insert(task_partial_results).values(
                [
                    {
                        "task_kind": kind,
                        "task_id": task_id,
                        "attempt_id": effective_attempt,
                        "item_key": item_key,
                        "status": item["status"],
                        "error": item["error"],
                        "payload": item["payload"],
                        "updated_at": now,
                    }
                    for item_key, item in partials.items()
                ]
            )
        )

    stage = values.get("stage")
    error = values.get("error")
    previous = (
        None
        if existing is None
        else {"state": existing.state, "stage": existing.stage}
    )
    session.execute(
        pg_insert(task_events)
        .values(
            task_kind=kind,
            task_id=task_id,
            version=record_version,
            attempt_id=effective_attempt,
            event=_event_name(previous, state, stage),
            state=state,
            stage=stage if isinstance(stage, str) else None,
            error=error if isinstance(error, str) else None,
            created_at=now,
        )
        .on_conflict_do_nothing(
            index_elements=["task_kind", "task_id", "version"]
        )
    )
    return {
        "kind": kind,
        "id": task_id,
        "version": record_version,
        "inputs": len(input_rows),
        "lineage": len(lineage_rows),
        "outputs": len(output_rows),
        "partials": len(partials),
    }


def persist_task_write(
    session,
    kind: str,
    task_id: str,
    payload: dict,
    *,
    version: int,
    attempt_id: str | None = None,
    now: datetime | None = None,
    robot_type: str | None = None,
    robot_map: dict | None = None,
) -> dict:
    """Write task_records and the state_records compatibility projection."""

    now = now or datetime.now(UTC)
    result = sync_task_record(
        session,
        kind,
        task_id,
        payload,
        robot_type=robot_type,
        robot_map=robot_map,
        version=version,
        attempt_id=attempt_id,
        now=now,
    )
    created = payload.get("created_at", 0)
    if type(created) not in (int, float):
        raise DomainError(f"状态文件 created_at 无效：{kind}/{task_id}", 500)
    content_hash = digest(payload)
    statement = pg_insert(state_records).values(
        kind=kind,
        record_id=task_id,
        payload=payload,
        created_at=float(created),
        content_hash=content_hash,
        version=version,
        updated_at=now,
    )
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["kind", "record_id"],
            set_={
                "payload": payload,
                "created_at": float(created),
                "content_hash": content_hash,
                "version": version,
                "updated_at": now,
            },
        )
    )
    return result


def load_task_payload(session, kind: str, task_id: str) -> dict | None:
    row = (
        session.execute(
            select(task_records).where(
                task_records.c.kind == kind,
                task_records.c.id == task_id,
            )
        )
        .mappings()
        .first()
    )
    return deserialize_task_row(row) if row is not None else None


def task_projection_status(
    session, kind: str, task_id: str, payload: dict
) -> str:
    """Classify one normalized task projection as consistent, gapped or conflicting."""

    normalized = normalize_task_payload(kind, task_id, payload)
    values = normalized["values"]
    parent = session.execute(
        select(task_records.c.content_hash, task_records.c.version).where(
            task_records.c.kind == kind,
            task_records.c.id == task_id,
        )
    ).first()
    if parent is None:
        return GAP
    parent_status = content_hash_status(
        parent.content_hash, normalized["content_hash"]
    )
    if parent_status == CONFLICT:
        return CONFLICT
    statuses = [parent_status]

    input_rows = _input_rows(kind, payload)
    actual_inputs = session.execute(
        select(
            task_inputs.c.input_kind,
            task_inputs.c.input_id,
            task_inputs.c.role,
        ).where(
            task_inputs.c.task_kind == kind,
            task_inputs.c.task_id == task_id,
        )
    ).mappings().all()
    statuses.append(
        rows_status(actual_inputs, input_rows.values())
    )

    expected_lineage = [
        {
            "parent_kind": row["input_kind"],
            "parent_id": row["input_id"],
            "relation": LINEAGE_ROLES.get(row["role"], row["role"]),
        }
        for row in input_rows.values()
    ]
    actual_lineage = session.execute(
        select(
            task_lineage.c.parent_kind,
            task_lineage.c.parent_id,
            task_lineage.c.relation,
        ).where(
            task_lineage.c.task_kind == kind,
            task_lineage.c.task_id == task_id,
        )
    ).mappings().all()
    statuses.append(rows_status(actual_lineage, expected_lineage))

    state = str(values.get("state") or "")
    expected_outputs = []
    for field, role in OUTPUT_FIELDS:
        value = payload.get(field)
        if isinstance(value, str) and value:
            expected_outputs.append(
                {
                    "role": role,
                    "asset_id": "asset_" + digest({"path": value})[:32],
                    "attempt_id": "",
                    "status": _output_status(state),
                }
            )
    actual_outputs = session.execute(
        select(
            task_outputs.c.role,
            task_outputs.c.asset_id,
            task_outputs.c.attempt_id,
            task_outputs.c.status,
        ).where(
            task_outputs.c.task_kind == kind,
            task_outputs.c.task_id == task_id,
        )
    ).mappings().all()
    statuses.append(rows_status(actual_outputs, expected_outputs))

    partials = _partial_rows(payload)
    expected_partials = [
        {
            "item_key": item_key,
            "status": item["status"],
            "error": item["error"],
            "payload": item["payload"],
        }
        for item_key, item in partials.items()
    ]
    actual_partials = session.execute(
        select(
            task_partial_results.c.item_key,
            task_partial_results.c.status,
            task_partial_results.c.error,
            task_partial_results.c.payload,
        ).where(
            task_partial_results.c.task_kind == kind,
            task_partial_results.c.task_id == task_id,
            task_partial_results.c.attempt_id == "",
        )
    ).mappings().all()
    statuses.append(rows_status(actual_partials, expected_partials))

    event = session.execute(
        select(task_events.c.state, task_events.c.stage).where(
            task_events.c.task_kind == kind,
            task_events.c.task_id == task_id,
            task_events.c.version == int(parent.version or 0),
        )
    ).first()
    if event is None:
        statuses.append(GAP)
    elif event.state != state or event.stage != values.get("stage"):
        statuses.append(CONFLICT)
    return combine_statuses(*statuses)


def delete_task_record(session, kind: str, task_id: str):
    session.execute(
        delete(task_records).where(
            task_records.c.kind == kind,
            task_records.c.id == task_id,
        )
    )
    session.execute(
        delete(assets).where(
            ~exists(
                select(task_outputs.c.asset_id).where(
                    task_outputs.c.asset_id == assets.c.id
                )
            )
        )
    )


def _apply_task_filters(
    statement,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
    since: float | None = None,
    number_gte: dict[str, float] | None = None,
    number_lt: dict[str, float] | None = None,
    non_numeric: set[str] | None = None,
):
    wanted = dict(equals or {})
    if wanted:
        try:
            canonical(wanted)
        except (TypeError, ValueError) as exc:
            raise DomainError("查询条件包含无法序列化的值", 400) from exc
        for key, value in wanted.items():
            column = PAYLOAD_TO_COLUMN.get(key)
            if column and value is not None and not isinstance(value, (dict, list)):
                statement = statement.where(
                    or_(
                        task_records.c[column] == value,
                        task_records.c.extra_payload.contains({key: value}),
                    )
                )
            else:
                statement = statement.where(
                    task_records.c.extra_payload.contains({key: value})
                )
    if states is not None:
        options = [str(item) for item in states]
        if not options:
            return statement.where(false())
        statement = statement.where(task_records.c.state.in_(options))
    if exclude_states is not None:
        excluded = [str(item) for item in exclude_states]
        if excluded:
            statement = statement.where(~task_records.c.state.in_(excluded))
    if since is not None:
        statement = statement.where(
            func.coalesce(
                func.nullif(task_records.c.finished_at, 0.0),
                task_records.c.created_at,
            )
            >= since
        )
    statement = apply_numeric_filters(
        statement,
        table=task_records,
        column_map=PAYLOAD_TO_COLUMN,
        number_gte=number_gte,
        number_lt=number_lt,
        non_numeric=non_numeric,
    )
    return statement


def query_task_payloads(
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
    statement = _apply_task_filters(
        select(task_records).where(task_records.c.kind == kind),
        equals=equals,
        states=states,
        exclude_states=exclude_states,
        since=since,
        number_gte=number_gte,
        number_lt=number_lt,
        non_numeric=non_numeric,
    )
    statement = statement.order_by(
        task_records.c.created_at.desc(),
        task_records.c.id.desc(),
    )
    if limit is not None:
        statement = statement.limit(limit)
    rows = session.execute(statement).mappings().all()
    return [deserialize_task_row(row, with_id=with_ids) for row in rows]


def count_task_by(
    session,
    kind: str,
    field: str,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
) -> dict[str, int]:
    column = PAYLOAD_TO_COLUMN.get(field)
    if column:
        value = cast(task_records.c[column], Text)
    else:
        value = task_records.c.extra_payload[field].astext
    statement = (
        select(value, func.count())
        .select_from(task_records)
        .where(task_records.c.kind == kind)
    )
    statement = _apply_task_filters(
        statement,
        equals=equals,
        states=states,
        exclude_states=exclude_states,
    )
    statement = statement.group_by(value)
    rows = session.execute(statement).all()
    return {"" if key is None else str(key): int(count) for key, count in rows}


def task_domain_report(session) -> dict:
    """Return D2 relational counts and compatibility consistency checks."""

    by_kind = {
        str(kind): int(count)
        for kind, count in session.execute(
            select(task_records.c.kind, func.count())
            .group_by(task_records.c.kind)
            .order_by(task_records.c.kind)
        ).all()
    }
    tasks = int(
        session.execute(select(func.count()).select_from(task_records)).scalar_one()
    )
    inputs = int(
        session.execute(select(func.count()).select_from(task_inputs)).scalar_one()
    )
    events = int(
        session.execute(select(func.count()).select_from(task_events)).scalar_one()
    )
    assets_count = int(
        session.execute(select(func.count()).select_from(assets)).scalar_one()
    )
    outputs = int(
        session.execute(select(func.count()).select_from(task_outputs)).scalar_one()
    )
    lineage = int(
        session.execute(select(func.count()).select_from(task_lineage)).scalar_one()
    )
    partial_status = {
        str(status): int(count)
        for status, count in session.execute(
            select(task_partial_results.c.status, func.count())
            .group_by(task_partial_results.c.status)
            .order_by(task_partial_results.c.status)
        ).all()
    }
    dynamic_field_counts = {
        str(key): int(count)
        for key, count in session.execute(
            text(
                "SELECT key, count(*) FROM task_records, "
                "jsonb_each(task_records.extra_payload) GROUP BY key ORDER BY key"
            )
        ).all()
    }
    normalized = {
        (str(kind), str(identifier)): str(content_hash)
        for kind, identifier, content_hash in session.execute(
            select(
                task_records.c.kind,
                task_records.c.id,
                task_records.c.content_hash,
            )
        ).all()
    }
    compat = {
        (str(kind), str(identifier)): str(content_hash)
        for kind, identifier, content_hash in session.execute(
            select(
                state_records.c.kind,
                state_records.c.record_id,
                state_records.c.content_hash,
            ).where(state_records.c.kind.in_(sorted(TASK_KINDS)))
        ).all()
    }
    mismatches = sorted(
        [list(key) for key in set(normalized) | set(compat) if normalized.get(key) != compat.get(key)]
    )
    missing_events = int(
        session.execute(
            select(func.count())
            .select_from(task_records)
            .where(
                ~exists(
                    select(task_events.c.id).where(
                        task_events.c.task_kind == task_records.c.kind,
                        task_events.c.task_id == task_records.c.id,
                    )
                )
            )
        ).scalar_one()
    )
    return {
        "tasks": tasks,
        "by_kind": by_kind,
        "inputs": inputs,
        "events": events,
        "assets": assets_count,
        "outputs": outputs,
        "lineage": lineage,
        "partials": {
            "total": sum(partial_status.values()),
            "by_status": partial_status,
        },
        "dynamic_field_counts": dynamic_field_counts,
        "compat_projection_mismatches": mismatches,
        "tasks_without_events": missing_events,
    }
