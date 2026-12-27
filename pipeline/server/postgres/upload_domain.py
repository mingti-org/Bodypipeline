"""Normalized upload-domain authority for PostgreSQL (D1).

``upload_records`` is the authoritative upload row.  Collections, membership,
manifest files and resumable chunk checkpoints live in their own tables.  The
legacy ``uploads`` table is still maintained as a rebuildable display read
model, and ``state_records`` keeps a transactionally consistent compatibility
projection until G6 removes the generic table.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import delete, exists, false, func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from pipeline.shared.core import DomainError, canonical, digest

from .filters import apply_numeric_filters
from .models import (
    upload_collection_members,
    upload_collections,
    upload_file_progress,
    upload_files,
    upload_records,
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

# Payload keys that have first-class columns.  Any other key (including
# documented extensions such as manifest_inline or collection_migration) is
# preserved in extra_payload and surfaced by the reconciliation report.
STRING_FIELDS = (
    "session_id",
    "robot_id",
    "project_id",
    "runtime_id",
    "provider",
    "profile_hash",
    "data_layout",
    "collection_id",
    "dataset_name",
    "collection_date",
    "batch_id",
    "target",
    "prefix",
    "raw_path",
    "manifest_hash",
    "manifest_path",
    "source_kind",
    "import_path",
    "instruction",
    "capture_mode",
)
BOOL_FIELDS = ("collection_layout", "imported")
INT_FIELDS = ("total_bytes", "file_count")
TIME_FIELDS = ("created_at", "committed_at")
KNOWN_FIELDS = frozenset(
    {"id", "robot_type", "state", *STRING_FIELDS, *BOOL_FIELDS, *INT_FIELDS, *TIME_FIELDS}
)
UPLOAD_COLUMN_KEYS = frozenset(
    {
        "id",
        "robot_type",
        "state",
        *STRING_FIELDS,
        *BOOL_FIELDS,
        *INT_FIELDS,
        *TIME_FIELDS,
    }
)


def normalize_upload_payload(upload_id: str, payload: dict) -> dict:
    """Split a legacy upload payload into normalized columns and extension JSON."""

    if not isinstance(payload, dict):
        raise DomainError("上传记录必须是 JSON 对象", 400)
    values = {
        "id": upload_id,
        "robot_type": UNKNOWN_ROBOT,
        "state": "",
        "created_at": 0.0,
        "collection_layout": False,
        "imported": False,
    }
    extra = {}
    types = {}
    fields = list(payload.keys())

    raw_robot = payload.get("robot_type")
    if isinstance(raw_robot, str) and raw_robot:
        values["robot_type"] = raw_robot
    else:
        if "robot_type" in payload:
            extra["robot_type"] = raw_robot
        profile = payload.get("profile")
        derived = profile.get("robot_type") if isinstance(profile, dict) else None
        if isinstance(derived, str) and derived:
            values["robot_type"] = derived

    if "state" in payload:
        state = payload["state"]
        if isinstance(state, str):
            values["state"] = state
        else:
            values["state"] = str(state)
            extra["state"] = state

    for field in STRING_FIELDS:
        if field not in payload:
            continue
        value = payload[field]
        if isinstance(value, str):
            values[field] = value
        else:
            extra[field] = value

    for field in BOOL_FIELDS:
        if field not in payload:
            continue
        value = payload[field]
        if isinstance(value, bool):
            values[field] = value
        else:
            extra[field] = value

    for field in INT_FIELDS:
        if field not in payload:
            continue
        value = payload[field]
        if type(value) is int:
            values[field] = value
        else:
            extra[field] = value

    for field in TIME_FIELDS:
        if field not in payload:
            continue
        value = payload[field]
        if type(value) in (int, float):
            values[field] = float(value)
            if type(value) is int:
                types[field] = "int"
        else:
            extra[field] = value

    for key, value in payload.items():
        if key not in UPLOAD_COLUMN_KEYS and key not in extra:
            extra[key] = value

    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
    }


def deserialize_upload_row(row, *, with_id: bool = False) -> dict:
    """Reconstruct the legacy upload JSON shape without losing dynamic fields."""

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
        elif key in UPLOAD_COLUMN_KEYS:
            value = row.get(key)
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


def _validate_created_at(kind: str, identifier: str, value: dict):
    created = value.get("created_at", 0)
    if type(created) not in (int, float):
        raise DomainError(
            f"状态文件 created_at 无效：{kind}/{identifier}", 500
        )


def _cleanup_empty_collection(session, collection_id: str | None):
    if not collection_id:
        return
    pending = exists(
        select(upload_collection_members.c.upload_id).where(
            upload_collection_members.c.collection_id == collection_id
        )
    )
    session.execute(
        delete(upload_collections).where(
            upload_collections.c.id == collection_id,
            ~pending,
        )
    )


def _refresh_collection(session, collection_id: str, now: datetime):
    stats = session.execute(
        select(func.min(upload_records.c.created_at))
        .select_from(
            upload_records.join(
                upload_collection_members,
                upload_collection_members.c.upload_id == upload_records.c.id,
            )
        )
        .where(upload_collection_members.c.collection_id == collection_id)
    ).scalar_one_or_none()
    latest = session.execute(
        select(upload_records.c.id)
        .select_from(
            upload_records.join(
                upload_collection_members,
                upload_collection_members.c.upload_id == upload_records.c.id,
            )
        )
        .where(upload_collection_members.c.collection_id == collection_id)
        .order_by(upload_records.c.created_at.desc(), upload_records.c.id.desc())
        .limit(1)
    ).scalar_one_or_none()
    session.execute(
        update(upload_collections)
        .where(upload_collections.c.id == collection_id)
        .values(
            created_at=float(stats or 0.0),
            latest_upload_id=latest,
            updated_at=now,
        )
    )


def _manifest_files(manifest) -> list[dict]:
    if not isinstance(manifest, dict):
        raise DomainError("上传清单必须是 JSON 对象", 400)
    files = manifest.get("files")
    if not isinstance(files, list):
        raise DomainError("上传清单缺少文件列表", 400)
    normalized = []
    for index, spec in enumerate(files):
        if (
            not isinstance(spec, dict)
            or not isinstance(spec.get("path"), str)
            or type(spec.get("size_bytes")) is not int
            or spec["size_bytes"] < 0
            or not isinstance(spec.get("sha256"), str)
        ):
            raise DomainError(f"上传清单文件项无效：file_index={index}", 400)
        normalized.append(
            {
                "file_index": index,
                "path": spec["path"],
                "size_bytes": int(spec["size_bytes"]),
                "sha256": spec["sha256"],
            }
        )
    return normalized


def _indexed_file_specs(files: list[dict]) -> list[dict]:
    normalized = []
    for position, spec in enumerate(files):
        if not isinstance(spec, dict):
            continue
        index = spec.get("file_index", position)
        normalized.append(
            {
                "file_index": int(index),
                "path": spec["path"],
                "size_bytes": int(spec["size_bytes"]),
                "sha256": spec["sha256"],
            }
        )
    return normalized


def _ensure_upload_files(session, upload_id: str, files: list[dict], now: datetime):
    for spec in _indexed_file_specs(files):
        statement = pg_insert(upload_files).values(
            upload_id=upload_id,
            file_index=spec["file_index"],
            path=spec["path"],
            size_bytes=spec["size_bytes"],
            sha256=spec["sha256"],
            created_at=now,
            updated_at=now,
        )
        session.execute(
            statement.on_conflict_do_update(
                index_elements=["upload_id", "file_index"],
                set_={
                    "path": spec["path"],
                    "size_bytes": spec["size_bytes"],
                    "sha256": spec["sha256"],
                    "updated_at": now,
                },
            )
        )


def _select_upload_file(session, upload_id: str, file_index: int):
    return session.execute(
        select(
            upload_files.c.path,
            upload_files.c.size_bytes,
            upload_files.c.sha256,
        ).where(
            upload_files.c.upload_id == upload_id,
            upload_files.c.file_index == file_index,
        )
    ).mappings().first()


def _file_identity(value) -> tuple[str, int, str]:
    return str(value["path"]), int(value["size_bytes"]), str(value["sha256"])


def _verify_upload_file_identity(file_row, spec: dict):
    if _file_identity(file_row) != _file_identity(spec):
        raise DomainError("上传文件与已登记清单不一致", 409)


def _insert_upload_file(session, upload_id: str, spec: dict, now: datetime):
    session.execute(
        pg_insert(upload_files)
        .values(
            upload_id=upload_id,
            file_index=spec["file_index"],
            path=spec["path"],
            size_bytes=spec["size_bytes"],
            sha256=spec["sha256"],
            created_at=now,
            updated_at=now,
        )
        .on_conflict_do_nothing(index_elements=["upload_id", "file_index"])
    )


def _indexed_manifest_files(files: list[dict] | None) -> dict[int, dict]:
    if files is None:
        return {}
    return {
        spec["file_index"]: spec for spec in _indexed_file_specs(files)
    }


def _resolve_upload_file(
    session,
    upload_id: str,
    file_index: int,
    manifest_files: list[dict] | None,
    now: datetime,
):
    spec = _indexed_manifest_files(manifest_files).get(file_index)
    row = _select_upload_file(session, upload_id, file_index)
    if row is None:
        if spec is None:
            raise DomainError("上传文件不存在", 404)
        _insert_upload_file(session, upload_id, spec, now)
        row = _select_upload_file(session, upload_id, file_index)
        if row is None:
            raise DomainError("上传文件不存在", 404)
    if spec is not None:
        _verify_upload_file_identity(row, spec)
    return row


def sync_upload_files(
    session,
    upload_id: str,
    payload: dict,
    manifest: dict,
    *,
    state: str,
    now: datetime,
) -> int:
    """Upsert the manifest file list and initialize/resync chunk checkpoints."""

    expected_hash = payload.get("manifest_hash")
    if expected_hash and digest(manifest) != expected_hash:
        raise DomainError("上传清单摘要与规范化记录不一致", 409)
    files = _manifest_files(manifest)
    _ensure_upload_files(session, upload_id, files, now)
    indexes = [spec["file_index"] for spec in files]
    session.execute(
        delete(upload_files).where(
            upload_files.c.upload_id == upload_id,
            ~upload_files.c.file_index.in_(indexes),
        )
    )
    for spec in files:
        if state == "COMMITTED":
            statement = pg_insert(upload_file_progress).values(
                upload_id=upload_id,
                file_index=spec["file_index"],
                received_bytes=spec["size_bytes"],
                chunk_count=0,
                updated_at=now,
            )
            session.execute(
                statement.on_conflict_do_update(
                    index_elements=["upload_id", "file_index"],
                    set_={
                        "received_bytes": spec["size_bytes"],
                        "updated_at": now,
                    },
                )
            )
        else:
            session.execute(
                pg_insert(upload_file_progress)
                .values(
                    upload_id=upload_id,
                    file_index=spec["file_index"],
                    received_bytes=0,
                    chunk_count=0,
                    updated_at=now,
                )
                .on_conflict_do_nothing(
                    index_elements=["upload_id", "file_index"]
                )
            )
    return len(files)


def sync_upload_record(
    session,
    upload_id: str,
    payload: dict,
    *,
    manifest: dict | None = None,
    version: int | None = None,
    now: datetime | None = None,
) -> dict:
    """Normalize one upload record and its collection/file relations in place."""

    now = now or datetime.now(UTC)
    normalized = normalize_upload_payload(upload_id, payload)
    values = normalized["values"]
    existing = session.execute(
        select(
            upload_records.c.version,
            upload_records.c.content_hash,
            upload_records.c.collection_id,
            upload_records.c.manifest_hash,
        )
        .where(upload_records.c.id == upload_id)
        .with_for_update()
    ).first()
    if existing is None:
        record_version = int(version or 1)
    elif existing.content_hash == normalized["content_hash"]:
        record_version = max(int(existing.version or 0), int(version or 0)) or 1
    else:
        record_version = max(
            int(existing.version or 0) + 1, int(version or 0) or 0
        )

    row_values = {
        **values,
        "extra_payload": normalized["extra"],
        "payload_fields": normalized["fields"],
        "payload_types": normalized["types"],
        "content_hash": normalized["content_hash"],
        "version": record_version,
        "updated_at": now,
    }
    statement = pg_insert(upload_records).values(**row_values)
    update_values = {
        key: getattr(statement.excluded, key)
        for key in row_values
        if key != "id"
    }
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["id"],
            set_=update_values,
        )
    )

    old_collection = existing.collection_id if existing is not None else None
    new_collection = values.get("collection_id")
    if isinstance(new_collection, str) and new_collection:
        collection_values = {
            "id": new_collection,
            "robot_type": values["robot_type"],
            "dataset_name": values.get("dataset_name"),
            "collection_date": values.get("collection_date"),
            "batch_id": values.get("batch_id"),
            "project_id": values.get("project_id"),
            "capture_mode": values.get("capture_mode"),
            "target": values.get("target"),
            "prefix": values.get("prefix"),
            "created_at": values["created_at"],
            "latest_upload_id": upload_id,
            "updated_at": now,
        }
        collection_statement = pg_insert(upload_collections).values(
            **collection_values
        )
        session.execute(
            collection_statement.on_conflict_do_update(
                index_elements=["id"],
                set_={
                    key: getattr(collection_statement.excluded, key)
                    for key in collection_values
                    if key != "id"
                },
            )
        )
        session.execute(
            delete(upload_collection_members).where(
                upload_collection_members.c.upload_id == upload_id
            )
        )
        session.execute(
            pg_insert(upload_collection_members).values(
                collection_id=new_collection,
                upload_id=upload_id,
                robot_type=values["robot_type"],
                created_at=values["created_at"],
                added_at=now,
            )
        )
        _refresh_collection(session, new_collection, now)
    else:
        session.execute(
            delete(upload_collection_members).where(
                upload_collection_members.c.upload_id == upload_id
            )
        )
    if old_collection and old_collection != new_collection:
        _cleanup_empty_collection(session, old_collection)

    manifest_used = manifest
    if manifest_used is None:
        inline = payload.get("manifest_inline")
        if isinstance(inline, dict):
            manifest_used = inline
    files_synced = 0
    if isinstance(manifest_used, dict):
        files_synced = sync_upload_files(
            session,
            upload_id,
            payload,
            manifest_used,
            state=str(values.get("state") or ""),
            now=now,
        )
    elif (
        existing is not None
        and existing.manifest_hash
        and existing.manifest_hash != values.get("manifest_hash")
    ):
        session.execute(
            delete(upload_files).where(upload_files.c.upload_id == upload_id)
        )
    return {
        "id": upload_id,
        "collection_id": new_collection,
        "manifest_synced": isinstance(manifest_used, dict),
        "files_synced": files_synced,
    }


def delete_upload_record(session, upload_id: str):
    """Delete the normalized upload row and prune an emptied collection."""

    row = session.execute(
        select(upload_records.c.collection_id)
        .where(upload_records.c.id == upload_id)
        .with_for_update()
    ).first()
    collection_id = row.collection_id if row is not None else None
    session.execute(delete(upload_records).where(upload_records.c.id == upload_id))
    if collection_id:
        _cleanup_empty_collection(session, collection_id)
    return collection_id


def load_upload_payload(session, upload_id: str) -> dict | None:
    row = session.execute(
        select(upload_records).where(upload_records.c.id == upload_id)
    ).mappings().first()
    return deserialize_upload_row(row) if row is not None else None


def load_upload_payloads(session, upload_ids) -> list[dict]:
    """Read an ordered batch of upload rows with bounded ``IN`` queries."""

    ordered = list(dict.fromkeys(str(identifier) for identifier in upload_ids))
    if not ordered:
        return []
    rows: dict[str, dict] = {}
    for offset in range(0, len(ordered), 500):
        batch = ordered[offset : offset + 500]
        found = session.execute(
            select(upload_records).where(upload_records.c.id.in_(batch))
        ).mappings().all()
        for row in found:
            rows[row["id"]] = deserialize_upload_row(row, with_id=True)
    return [rows[identifier] for identifier in ordered if identifier in rows]


def upload_projection_status(
    session,
    upload_id: str,
    payload: dict,
    *,
    manifest: dict | None = None,
) -> str:
    """Classify one normalized upload projection as consistent, gapped or conflicting."""

    normalized = normalize_upload_payload(upload_id, payload)
    values = normalized["values"]
    actual_hash = session.execute(
        select(upload_records.c.content_hash).where(
            upload_records.c.id == upload_id
        )
    ).scalar_one_or_none()
    parent_status = content_hash_status(
        actual_hash, normalized["content_hash"]
    )
    if parent_status == CONFLICT:
        return CONFLICT

    statuses = [parent_status]
    expected_collection = values.get("collection_id")
    if not isinstance(expected_collection, str) or not expected_collection:
        expected_collection = None
    actual_collection = session.execute(
        select(upload_collection_members.c.collection_id).where(
            upload_collection_members.c.upload_id == upload_id
        )
    ).scalar_one_or_none()
    if expected_collection is None:
        if actual_collection is not None:
            statuses.append(CONFLICT)
    elif actual_collection is None:
        statuses.append(GAP)
    elif actual_collection != expected_collection:
        statuses.append(CONFLICT)
    else:
        exists = session.execute(
            select(upload_collections.c.id).where(
                upload_collections.c.id == expected_collection
            )
        ).scalar_one_or_none()
        if exists is None:
            statuses.append(GAP)

    if isinstance(manifest, dict):
        files = _manifest_files(manifest)
        expected_files = [
            {
                "upload_id": upload_id,
                "file_index": spec["file_index"],
                "path": spec["path"],
                "size_bytes": spec["size_bytes"],
                "sha256": spec["sha256"],
            }
            for spec in files
        ]
        actual_files = session.execute(
            select(
                upload_files.c.upload_id,
                upload_files.c.file_index,
                upload_files.c.path,
                upload_files.c.size_bytes,
                upload_files.c.sha256,
            ).where(upload_files.c.upload_id == upload_id)
        ).mappings().all()
        statuses.append(rows_status(actual_files, expected_files))

        actual_progress = {
            int(row.file_index): int(row.received_bytes)
            for row in session.execute(
                select(
                    upload_file_progress.c.file_index,
                    upload_file_progress.c.received_bytes,
                ).where(upload_file_progress.c.upload_id == upload_id)
            ).all()
        }
        if str(values.get("state") or "") == "COMMITTED":
            expected_progress = [
                {
                    "upload_id": upload_id,
                    "file_index": spec["file_index"],
                    "received_bytes": spec["size_bytes"],
                }
                for spec in files
            ]
            actual_progress_rows = [
                {
                    "upload_id": upload_id,
                    "file_index": index,
                    "received_bytes": received,
                }
                for index, received in actual_progress.items()
            ]
            statuses.append(
                rows_status(actual_progress_rows, expected_progress)
            )
        else:
            sizes = {
                spec["file_index"]: spec["size_bytes"] for spec in files
            }
            if set(actual_progress) - set(sizes):
                statuses.append(CONFLICT)
            elif set(sizes) - set(actual_progress):
                statuses.append(GAP)
            elif any(
                received < 0 or received > sizes[index]
                for index, received in actual_progress.items()
            ):
                statuses.append(CONFLICT)
    return combine_statuses(*statuses)


def _apply_upload_filters(
    statement,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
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
            if key == "id":
                statement = statement.where(upload_records.c.id == value)
            elif key in UPLOAD_COLUMN_KEYS:
                statement = statement.where(upload_records.c[key] == value)
            else:
                statement = statement.where(
                    upload_records.c.extra_payload.contains({key: value})
                )
    if states is not None:
        options = [str(item) for item in states]
        if not options:
            return statement.where(false())
        statement = statement.where(upload_records.c.state.in_(options))
    if exclude_states is not None:
        excluded = [str(item) for item in exclude_states]
        if excluded:
            statement = statement.where(~upload_records.c.state.in_(excluded))
    statement = apply_numeric_filters(
        statement,
        table=upload_records,
        column_map={field: field for field in UPLOAD_COLUMN_KEYS},
        number_gte=number_gte,
        number_lt=number_lt,
        non_numeric=non_numeric,
    )
    return statement


def query_upload_payloads(
    session,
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
    statement = _apply_upload_filters(
        select(upload_records),
        equals=equals,
        states=states,
        exclude_states=exclude_states,
        number_gte=number_gte,
        number_lt=number_lt,
        non_numeric=non_numeric,
    )
    if since is not None:
        statement = statement.where(upload_records.c.created_at >= since)
    statement = statement.order_by(
        upload_records.c.created_at.desc(),
        upload_records.c.id.desc(),
    )
    if limit is not None:
        statement = statement.limit(limit)
    rows = session.execute(statement).mappings().all()
    result = []
    for row in rows:
        value = deserialize_upload_row(row, with_id=with_ids)
        _validate_created_at("upload", row["id"], value)
        result.append(value)
    return result


def count_upload_by(
    session,
    field: str,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
) -> dict[str, int]:
    if field in UPLOAD_COLUMN_KEYS:
        value_column = upload_records.c[field]
    else:
        value_column = upload_records.c.extra_payload[field].astext
    statement = select(value_column, func.count()).select_from(upload_records)
    statement = _apply_upload_filters(
        statement,
        equals=equals,
        states=states,
        exclude_states=exclude_states,
    )
    statement = statement.group_by(value_column)
    rows = session.execute(statement).all()
    return {"" if key is None else str(key): int(count) for key, count in rows}


def record_upload_progress(
    session,
    upload_id: str,
    file_index: int,
    received_bytes: int,
    *,
    chunk_sha256: str | None = None,
    chunk_delta: int = 1,
    manifest_files: list[dict] | None = None,
    now: datetime | None = None,
):
    now = now or datetime.now(UTC)
    file_row = _resolve_upload_file(
        session, upload_id, file_index, manifest_files, now
    )
    if received_bytes < 0 or received_bytes > int(file_row["size_bytes"]):
        raise DomainError("上传进度超出文件大小", 400)
    statement = pg_insert(upload_file_progress).values(
        upload_id=upload_id,
        file_index=file_index,
        received_bytes=received_bytes,
        chunk_count=max(0, int(chunk_delta)),
        last_chunk_sha256=chunk_sha256,
        updated_at=now,
    )
    updates = {
        "received_bytes": statement.excluded.received_bytes,
        "updated_at": now,
    }
    if chunk_delta:
        updates["chunk_count"] = (
            upload_file_progress.c.chunk_count + int(chunk_delta)
        )
    if chunk_sha256 is not None:
        updates["last_chunk_sha256"] = chunk_sha256
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["upload_id", "file_index"],
            set_=updates,
        )
    )


def reset_upload_progress(
    session,
    upload_id: str,
    file_index: int,
    *,
    manifest_files: list[dict] | None = None,
    now: datetime | None = None,
):
    now = now or datetime.now(UTC)
    _resolve_upload_file(session, upload_id, file_index, manifest_files, now)
    statement = pg_insert(upload_file_progress).values(
        upload_id=upload_id,
        file_index=file_index,
        received_bytes=0,
        chunk_count=0,
        last_chunk_sha256=None,
        updated_at=now,
    )
    session.execute(
        statement.on_conflict_do_update(
            index_elements=["upload_id", "file_index"],
            set_={
                "received_bytes": 0,
                "chunk_count": 0,
                "last_chunk_sha256": None,
                "updated_at": now,
            },
        )
    )


def upload_progress_map(session, upload_id: str) -> dict[int, dict]:
    rows = session.execute(
        select(
            upload_file_progress.c.file_index,
            upload_file_progress.c.received_bytes,
            upload_file_progress.c.chunk_count,
            upload_file_progress.c.last_chunk_sha256,
        ).where(upload_file_progress.c.upload_id == upload_id)
    ).all()
    return {
        int(row.file_index): {
            "received_bytes": int(row.received_bytes),
            "chunk_count": int(row.chunk_count),
            "last_chunk_sha256": row.last_chunk_sha256,
        }
        for row in rows
    }


def reconcile_upload_progress(
    session,
    upload_id: str,
    offsets: list[int],
    *,
    manifest_files: list[dict] | None = None,
    now: datetime | None = None,
) -> list[int]:
    """Repair DB checkpoints that lag behind fsync'ed bytes after a crash."""

    now = now or datetime.now(UTC)
    if manifest_files is None:
        return []
    files_by_index = _indexed_manifest_files(manifest_files)
    current = upload_progress_map(session, upload_id)
    candidates = []
    for index, offset in enumerate(offsets):
        spec = files_by_index.get(index)
        if spec is None or offset < 0 or offset > spec["size_bytes"]:
            continue
        candidates.append((index, offset, spec))
    if not candidates:
        return []
    indexes = [index for index, _, _ in candidates]
    rows = session.execute(
        select(
            upload_files.c.file_index,
            upload_files.c.path,
            upload_files.c.size_bytes,
            upload_files.c.sha256,
        ).where(
            upload_files.c.upload_id == upload_id,
            upload_files.c.file_index.in_(indexes),
        )
    ).mappings().all()
    rows_by_index = {int(row["file_index"]): row for row in rows}
    missing = [
        spec
        for index, _, spec in candidates
        if index not in rows_by_index
    ]
    if missing:
        for spec in missing:
            _insert_upload_file(session, upload_id, spec, now)
        refreshed = session.execute(
            select(
                upload_files.c.file_index,
                upload_files.c.path,
                upload_files.c.size_bytes,
                upload_files.c.sha256,
            ).where(
                upload_files.c.upload_id == upload_id,
                upload_files.c.file_index.in_(
                    [spec["file_index"] for spec in missing]
                ),
            )
        ).mappings().all()
        rows_by_index.update(
            {int(row["file_index"]): row for row in refreshed}
        )
    changed = []
    progress_rows = []
    for index, offset, spec in candidates:
        row = rows_by_index.get(index)
        if row is None:
            raise DomainError("上传文件不存在", 404)
        _verify_upload_file_identity(row, spec)
        state = current.get(index)
        if state is None or state["received_bytes"] != offset:
            changed.append(index)
            progress_rows.append(
                {
                    "upload_id": upload_id,
                    "file_index": index,
                    "received_bytes": offset,
                    "chunk_count": 0,
                    "last_chunk_sha256": None,
                    "updated_at": now,
                }
            )
    if progress_rows:
        statement = pg_insert(upload_file_progress).values(progress_rows)
        session.execute(
            statement.on_conflict_do_update(
                index_elements=["upload_id", "file_index"],
                set_={
                    "received_bytes": statement.excluded.received_bytes,
                    "updated_at": now,
                },
            )
        )
    return changed


def pending_conversion_upload_payloads(session) -> list[dict]:
    rows = session.execute(
        text(
            """
            SELECT u.*
            FROM upload_records AS u
            WHERE u.state = 'COMMITTED'
              AND u.imported = false
              AND btrim(COALESCE(u.instruction, '')) <> ''
              AND NOT EXISTS (
                  SELECT 1
                  FROM state_records AS j
                  WHERE j.kind = 'job'
                    AND (
                        j.payload->>'upload_id' = u.id
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements_text(
                                COALESCE(j.payload->'upload_ids', '[]'::jsonb)
                            ) AS referenced(uid)
                            WHERE referenced.uid = u.id
                        )
                    )
              )
            ORDER BY u.created_at, u.id
            """
        )
    ).mappings().all()
    return [deserialize_upload_row(row, with_id=True) for row in rows]


def upload_domain_report(session) -> dict:
    """Collect consistency and dynamic-field evidence for reconciliation."""

    # Dynamic fields report
    extra_rows = session.execute(
        select(upload_records.c.id, upload_records.c.extra_payload)
    ).all()
    dynamic_counts: dict[str, int] = {}
    dynamic_ids = []
    for identifier, extra in extra_rows:
        if isinstance(extra, dict) and extra:
            dynamic_ids.append(identifier)
            for key in extra:
                dynamic_counts[key] = dynamic_counts.get(key, 0) + 1

    collection_mismatches = []
    uploads = session.execute(
        select(
            upload_records.c.id,
            upload_records.c.state,
            upload_records.c.collection_id,
            upload_records.c.robot_type,
            upload_records.c.dataset_name,
            upload_records.c.collection_date,
            upload_records.c.batch_id,
            upload_records.c.project_id,
            upload_records.c.capture_mode,
            upload_records.c.target,
            upload_records.c.prefix,
            upload_records.c.manifest_hash,
            upload_records.c.file_count,
        )
    ).all()
    uploads_by_id = {row.id: row for row in uploads}
    members = {
        row.upload_id: row.collection_id
        for row in session.execute(select(upload_collection_members)).all()
    }
    collections = {
        row.id: row
        for row in session.execute(select(upload_collections)).all()
    }
    for row in uploads:
        expected = row.collection_id if isinstance(row.collection_id, str) and row.collection_id else None
        actual = members.get(row.id)
        if expected is None and actual is not None:
            collection_mismatches.append(
                {"upload_id": row.id, "expected": None, "actual": actual}
            )
        elif expected is not None and actual != expected:
            collection_mismatches.append(
                {"upload_id": row.id, "expected": expected, "actual": actual}
            )
        elif expected is not None and expected not in collections:
            collection_mismatches.append(
                {"upload_id": row.id, "expected": expected, "actual": "collection-missing"}
            )
    member_counts = {}
    for collection_id in members.values():
        member_counts[collection_id] = member_counts.get(collection_id, 0) + 1
    for collection_id in collections:
        if collection_id not in member_counts:
            collection_mismatches.append(
                {"collection_id": collection_id, "expected": "members", "actual": 0}
            )

    file_mismatches = []
    progress_mismatches = []
    missing_files = []
    file_stats = {}
    for row in session.execute(
        select(
            upload_files.c.upload_id,
            upload_files.c.file_index,
            upload_files.c.size_bytes,
            upload_files.c.path,
            upload_files.c.sha256,
        )
    ).all():
        stats = file_stats.setdefault(
            row.upload_id, {"count": 0, "total_bytes": 0, "files": {}}
        )
        stats["count"] += 1
        stats["total_bytes"] += int(row.size_bytes)
        stats["files"][int(row.file_index)] = row
    progress = {}
    for row in session.execute(select(upload_file_progress)).all():
        progress[(row.upload_id, int(row.file_index))] = row
    for upload_id, stats in file_stats.items():
        for index, spec in stats["files"].items():
            item = progress.get((upload_id, index))
            if item is None:
                progress_mismatches.append(
                    {"upload_id": upload_id, "file_index": index, "error": "missing-progress"}
                )
                continue
            if item.received_bytes < 0 or item.received_bytes > spec.size_bytes:
                progress_mismatches.append(
                    {
                        "upload_id": upload_id,
                        "file_index": index,
                        "received_bytes": int(item.received_bytes),
                        "size_bytes": int(spec.size_bytes),
                    }
                )
        upload = uploads_by_id.get(upload_id)
        if upload is not None and upload.state == "COMMITTED":
            for index, spec in stats["files"].items():
                item = progress.get((upload_id, index))
                if item is not None and int(item.received_bytes) != int(spec.size_bytes):
                    progress_mismatches.append(
                        {
                            "upload_id": upload_id,
                            "file_index": index,
                            "error": "committed-progress-incomplete",
                        }
                    )

    for row in uploads:
        if row.manifest_hash and row.file_count and row.id not in file_stats:
            missing_files.append(row.id)
    # Check payload file_count/total_bytes against normalized file rows when
    # files exist, by loading the compact columns needed for reconstruction.
    full_rows = {
        row["id"]: row
        for row in session.execute(select(upload_records)).mappings().all()
    }
    for upload_id, stats in file_stats.items():
        row = full_rows.get(upload_id)
        if row is None:
            continue
        payload = deserialize_upload_row(row)
        if "file_count" in payload and payload.get("file_count") != stats["count"]:
            file_mismatches.append(
                {
                    "upload_id": upload_id,
                    "field": "file_count",
                    "payload": payload.get("file_count"),
                    "normalized": stats["count"],
                }
            )
        if "total_bytes" in payload and payload.get("total_bytes") != stats["total_bytes"]:
            file_mismatches.append(
                {
                    "upload_id": upload_id,
                    "field": "total_bytes",
                    "payload": payload.get("total_bytes"),
                    "normalized": stats["total_bytes"],
                }
            )

    return {
        "records": len(uploads),
        "collections": len(collections),
        "members": len(members),
        "files": sum(stats["count"] for stats in file_stats.values()),
        "progress_rows": len(progress),
        "dynamic_field_counts": dict(sorted(dynamic_counts.items())),
        "dynamic_field_records": dynamic_ids[:100],
        "dynamic_field_records_truncated": len(dynamic_ids) > 100,
        "collection_mismatches": collection_mismatches,
        "file_mismatches": file_mismatches,
        "missing_files": missing_files,
        "progress_mismatches": progress_mismatches,
    }
