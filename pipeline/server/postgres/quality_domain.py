"""Normalized quality, annotation and delivery domain tables (D3).

The D3 tables are authoritative for episode scores, human ratings, annotation
workspaces, instruction/subtask drafts, preview registrations and immutable
deliveries.  Detailed report items, histories, episode selections and delivery
inventories live in relational child tables.  ``state_records`` remains a
transactionally consistent compatibility projection until G6 removes it.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (
    Text,
    cast,
    delete,
    false,
    func,
    or_,
    select,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert

from pipeline.shared.core import DomainError, canonical, digest

from .filters import numeric_field_value
from .models import (
    annotation_records,
    delivery_episode_ids,
    delivery_inventory,
    delivery_records,
    delivery_sources,
    delivery_validations,
    episode_rating_entries,
    episode_rating_history,
    episode_rating_records,
    episode_rating_retired,
    episode_score_records,
    episode_score_results,
    instruction_record_episodes,
    instruction_records,
    preview_registrations,
    state_records,
    subtask_record_episodes,
    subtask_records,
)
from .projection_check import (
    CONSISTENT,
    combine_statuses,
    content_hash_status,
    rows_status,
)

UTC = timezone.utc


def _insert_rows(session, table, rows, *, chunk_size: int = 2000) -> None:
    items = list(rows)
    for start in range(0, len(items), chunk_size):
        batch = items[start : start + chunk_size]
        if batch:
            session.execute(pg_insert(table).values(batch))


ANNOTATION_KINDS = frozenset(
    {
        "annotation_episode",
        "annotation_episode_history",
        "annotation_candidate",
    }
)
INSTRUCTION_KINDS = frozenset(
    {
        "instruction_source",
        "instruction_draft",
        "instruction_revision",
    }
)
SUBTASK_KINDS = frozenset(
    {
        "subtask_source",
        "subtask_draft",
        "subtask_draft_history",
    }
)
QUALITY_KINDS = frozenset(
    {
        "episode-score",
        "episode_rating",
        "preview",
        "delivery",
        "delivery_source",
        *ANNOTATION_KINDS,
        *INSTRUCTION_KINDS,
        *SUBTASK_KINDS,
    }
)

TABLE_BY_KIND = {
    "episode-score": episode_score_records,
    "episode_rating": episode_rating_records,
    "preview": preview_registrations,
    "delivery": delivery_records,
    "delivery_source": delivery_sources,
    **{kind: annotation_records for kind in ANNOTATION_KINDS},
    **{kind: instruction_records for kind in INSTRUCTION_KINDS},
    **{kind: subtask_records for kind in SUBTASK_KINDS},
}

PARENT_TABLES = (
    episode_score_records,
    episode_rating_records,
    annotation_records,
    instruction_records,
    subtask_records,
    preview_registrations,
    delivery_sources,
    delivery_records,
)

COMMON_TOP_KEYS = frozenset({"id", "state", "created_at"})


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
            result[key] = _typed_value(row.get(column_map[key]), types.get(key))
    for key, value in extra.items():
        if key not in result:
            result[key] = value
    return result


def _blank_extra():
    return {}, {}, {}


def _take_strings(payload, fields, values, extra, column_map):
    for field in fields:
        if field not in payload:
            continue
        value = payload[field]
        if isinstance(value, str):
            values[column_map.get(field, field)] = value
        else:
            extra[field] = value


def _take_bools(payload, fields, values, extra, column_map):
    for field in fields:
        if field not in payload:
            continue
        value = payload[field]
        if type(value) is bool:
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


def _generic_number_column(payload, field, extra, types, values, column, *, default=None):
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
        values["state"] = str(value)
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
    conditions = [
        table.c[column] == value for column, value in key_values.items()
    ]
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
        record_version = max(1, int(existing.version or 0) + 1, requested)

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


# ---------------------------------------------------------------------------
# episode-score

SCORE_STRING_FIELDS = (
    "signature",
    "owner_user_id",
    "owner_uid",
    "submitted_as",
    "slurm_user",
    "slurm_execution_id",
    "submission_auth",
)
SCORE_REPORT_STRING_FIELDS = {
    "adapter": "report_adapter",
    "algorithm": "report_algorithm",
    "doctor_commit": "report_doctor_commit",
}
SCORE_REPORT_INT_FIELDS = {
    "total_frames": "report_total_frames",
    "total_episodes": "report_total_episodes",
    "scored_episodes": "report_scored_episodes",
}
SCORE_REPORT_NUMBER_FIELDS = {
    "mean_score": "report_mean_score",
    "drop_threshold": "report_drop_threshold",
}
SCORE_RESULT_INT_FIELDS = {
    "episode_index": "episode_index",
    "frames": "frames",
}
SCORE_RESULT_NUMBER_FIELDS = {
    "overall_score": "overall_score",
    "coverage": "coverage",
    "smoothness": "smoothness",
    "consistency": "consistency",
    "length_score": "length_score",
}
SCORE_RESULT_STRING_FIELDS = {"status": "status"}
SCORE_RESULT_BOOL_FIELDS = {"is_outlier": "is_outlier"}
SCORE_RESULT_JSON_FIELDS = {"reasons": "reasons"}

SCORE_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    "signature": "signature",
    "created_at": "created_at",
    "finished_at": "finished_at",
    "owner_user_id": "owner_user_id",
    "owner_uid": "owner_uid",
    "submitted_as": "submitted_as",
    "slurm_user": "slurm_user",
    "slurm_execution_id": "slurm_execution_id",
    "submission_auth": "submission_auth",
}

SCORE_RESULT_COLUMN_MAP = {
    **SCORE_RESULT_INT_FIELDS,
    **SCORE_RESULT_NUMBER_FIELDS,
    **SCORE_RESULT_STRING_FIELDS,
    **SCORE_RESULT_BOOL_FIELDS,
    **SCORE_RESULT_JSON_FIELDS,
}


def _normalize_score_result(position, item):
    row = {
        "position": position,
        "episode_index": None,
        "frames": None,
        "status": None,
        "overall_score": None,
        "coverage": None,
        "smoothness": None,
        "consistency": None,
        "length_score": None,
        "is_outlier": None,
        "reasons": None,
        "object_payload": isinstance(item, dict),
        "raw_payload": None,
        "extra_payload": {},
        "payload_fields": [],
        "payload_types": {},
    }
    if not isinstance(item, dict):
        row["raw_payload"] = item
        return row
    extra, fields, types = {}, list(item.keys()), {}
    _take_ints(item, SCORE_RESULT_INT_FIELDS, row, extra, SCORE_RESULT_INT_FIELDS)
    _take_numbers(
        item,
        SCORE_RESULT_NUMBER_FIELDS,
        row,
        extra,
        types,
        SCORE_RESULT_NUMBER_FIELDS,
    )
    _take_strings(
        item, SCORE_RESULT_STRING_FIELDS, row, extra, SCORE_RESULT_STRING_FIELDS
    )
    _take_bools(
        item, SCORE_RESULT_BOOL_FIELDS, row, extra, SCORE_RESULT_BOOL_FIELDS
    )
    for field, column in SCORE_RESULT_JSON_FIELDS.items():
        if field in item:
            row[column] = item[field]
    known = (
        set(SCORE_RESULT_INT_FIELDS)
        | set(SCORE_RESULT_NUMBER_FIELDS)
        | set(SCORE_RESULT_STRING_FIELDS)
        | set(SCORE_RESULT_BOOL_FIELDS)
        | set(SCORE_RESULT_JSON_FIELDS)
    )
    _add_unknown(item, known, extra)
    row.update(
        extra_payload=extra,
        payload_fields=fields,
        payload_types=types,
    )
    return row


def _normalize_score(key, payload):
    values = {
        "id": key,
        "state": "",
        "signature": None,
        "created_at": 0.0,
        "finished_at": None,
        "owner_user_id": None,
        "owner_uid": None,
        "submitted_as": None,
        "slurm_user": None,
        "slurm_execution_id": None,
        "submission_auth": None,
        "report_adapter": None,
        "report_algorithm": None,
        "report_doctor_commit": None,
        "report_drop_threshold": None,
        "report_mean_score": None,
        "report_total_frames": None,
        "report_total_episodes": None,
        "report_scored_episodes": None,
        "report_extra": {},
        "report_fields": [],
        "report_types": {},
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(payload, SCORE_STRING_FIELDS, values, extra, {})
    _generic_number_column(
        payload, "created_at", extra, types, values, "created_at", default=0.0
    )
    _generic_number_column(
        payload, "finished_at", extra, types, values, "finished_at"
    )

    results = []
    if "report" in payload:
        report = payload["report"]
        if not isinstance(report, dict):
            extra["report"] = report
        else:
            report_extra, report_types = {}, {}
            report_fields = list(report.keys())
            _take_strings(
                report,
                SCORE_REPORT_STRING_FIELDS,
                values,
                report_extra,
                SCORE_REPORT_STRING_FIELDS,
            )
            _take_ints(
                report,
                SCORE_REPORT_INT_FIELDS,
                values,
                report_extra,
                SCORE_REPORT_INT_FIELDS,
            )
            _take_numbers(
                report,
                SCORE_REPORT_NUMBER_FIELDS,
                values,
                report_extra,
                report_types,
                SCORE_REPORT_NUMBER_FIELDS,
            )
            if "episodes" in report:
                episodes = report["episodes"]
                if isinstance(episodes, list):
                    results = [
                        _normalize_score_result(position, item)
                        for position, item in enumerate(episodes)
                    ]
                else:
                    report_extra["episodes"] = episodes
            known = (
                set(SCORE_REPORT_STRING_FIELDS)
                | set(SCORE_REPORT_INT_FIELDS)
                | set(SCORE_REPORT_NUMBER_FIELDS)
                | {"episodes"}
            )
            _add_unknown(report, known, report_extra)
            values.update(
                report_extra=report_extra,
                report_fields=report_fields,
                report_types=report_types,
            )

    known_top = (
        COMMON_TOP_KEYS
        | set(SCORE_STRING_FIELDS)
        | {"finished_at", "report"}
    )
    _add_unknown(payload, known_top, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {"results": results},
    }


def _restore_score_result(row):
    row = dict(row)
    if not row["object_payload"]:
        return row["raw_payload"]
    return _restore_top(row, SCORE_RESULT_COLUMN_MAP)


def _restore_score_report(row, results):
    extra = row.get("report_extra") or {}
    fields = list(row.get("report_fields") or [])
    types = row.get("report_types") or {}
    column_map = {
        **SCORE_REPORT_STRING_FIELDS,
        **SCORE_REPORT_INT_FIELDS,
        **SCORE_REPORT_NUMBER_FIELDS,
    }
    result = {}
    for key in fields:
        if key in extra:
            result[key] = extra[key]
        elif key == "episodes":
            result[key] = [
                _restore_score_result(item)
                for item in sorted(results, key=lambda item: item["position"])
            ]
        elif key in column_map:
            result[key] = _typed_value(row.get(column_map[key]), types.get(key))
    for key, value in extra.items():
        if key not in result:
            result[key] = value
    return result


def _deserialize_score(row, results, *, with_id=False):
    specials = {
        "report": lambda: _restore_score_report(row, results),
    }
    result = _restore_top(row, SCORE_COLUMN_MAP, specials=specials)
    if with_id and "id" not in result:
        result = {**result, "id": row["id"]}
    return result


# ---------------------------------------------------------------------------
# episode_rating

RATING_TOP_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    "dataset_id": "dataset_id",
    "generation": "generation",
    "created_at": "created_at",
    "updated_at": "payload_updated_at",
}
RATING_ENTRY_STRING_FIELDS = {"code": "code", "updated_by": "updated_by"}
RATING_ENTRY_INT_FIELDS = {
    "episode": "episode",
    "score": "score",
    "revision": "revision",
    "generation": "generation",
}
RATING_ENTRY_COLUMN_MAP = {
    **RATING_ENTRY_STRING_FIELDS,
    **RATING_ENTRY_INT_FIELDS,
    "updated_at": "updated_at",
}
RATING_HISTORY_STRING_FIELDS = {"code": "code", "updated_by": "updated_by"}
RATING_HISTORY_INT_FIELDS = {"score": "score", "generation": "generation"}
RATING_HISTORY_COLUMN_MAP = {
    **RATING_HISTORY_STRING_FIELDS,
    **RATING_HISTORY_INT_FIELDS,
    "updated_at": "updated_at",
}
RATING_RETIRED_STRING_FIELDS = {"code": "code", "updated_by": "updated_by"}
RATING_RETIRED_INT_FIELDS = {
    "episode": "episode",
    "score": "score",
    "revision": "revision",
    "generation": "generation",
    "retired_generation": "retired_generation",
}
RATING_RETIRED_COLUMN_MAP = {
    **RATING_RETIRED_STRING_FIELDS,
    **RATING_RETIRED_INT_FIELDS,
    "updated_at": "updated_at",
    "history": "history",
}


def _normalize_rating_history(position, item):
    row = {
        "position": position,
        "code": None,
        "score": None,
        "updated_at": None,
        "updated_by": None,
        "generation": None,
        "object_payload": isinstance(item, dict),
        "raw_payload": None,
        "extra_payload": {},
        "payload_fields": [],
        "payload_types": {},
    }
    if not isinstance(item, dict):
        row["raw_payload"] = item
        return row
    extra, types = {}, {}
    fields = list(item.keys())
    _take_strings(
        item, RATING_HISTORY_STRING_FIELDS, row, extra, RATING_HISTORY_STRING_FIELDS
    )
    _take_ints(
        item, RATING_HISTORY_INT_FIELDS, row, extra, RATING_HISTORY_INT_FIELDS
    )
    _generic_number_column(
        item, "updated_at", extra, types, row, "updated_at"
    )
    _add_unknown(
        item,
        set(RATING_HISTORY_STRING_FIELDS)
        | set(RATING_HISTORY_INT_FIELDS)
        | {"updated_at"},
        extra,
    )
    row.update(
        extra_payload=extra,
        payload_fields=fields,
        payload_types=types,
    )
    return row


def _normalize_rating_entry(rating_id, episode_key, item):
    row = {
        "rating_id": rating_id,
        "episode_key": episode_key,
        "episode": None,
        "code": None,
        "score": None,
        "revision": None,
        "generation": None,
        "updated_at": None,
        "updated_by": None,
        "object_payload": isinstance(item, dict),
        "raw_payload": None,
        "extra_payload": {},
        "payload_fields": [],
        "payload_types": {},
    }
    history = []
    if not isinstance(item, dict):
        row["raw_payload"] = item
        return row, history
    extra, types = {}, {}
    fields = list(item.keys())
    _take_strings(
        item, RATING_ENTRY_STRING_FIELDS, row, extra, RATING_ENTRY_STRING_FIELDS
    )
    _take_ints(item, RATING_ENTRY_INT_FIELDS, row, extra, RATING_ENTRY_INT_FIELDS)
    _generic_number_column(item, "updated_at", extra, types, row, "updated_at")
    if "history" in item:
        if isinstance(item["history"], list):
            history = [
                {
                    "rating_id": rating_id,
                    "episode_key": episode_key,
                    **_normalize_rating_history(position, event),
                }
                for position, event in enumerate(item["history"])
            ]
        else:
            extra["history"] = item["history"]
    _add_unknown(
        item,
        set(RATING_ENTRY_STRING_FIELDS)
        | set(RATING_ENTRY_INT_FIELDS)
        | {"updated_at", "history"},
        extra,
    )
    row.update(
        extra_payload=extra,
        payload_fields=fields,
        payload_types=types,
    )
    return row, history


def _normalize_rating_retired(rating_id, position, item):
    row = {
        "rating_id": rating_id,
        "position": position,
        "episode": None,
        "code": None,
        "score": None,
        "revision": None,
        "generation": None,
        "updated_at": None,
        "updated_by": None,
        "retired_generation": None,
        "history": None,
        "object_payload": isinstance(item, dict),
        "raw_payload": None,
        "extra_payload": {},
        "payload_fields": [],
        "payload_types": {},
    }
    if not isinstance(item, dict):
        row["raw_payload"] = item
        return row
    extra, types = {}, {}
    fields = list(item.keys())
    _take_strings(
        item, RATING_RETIRED_STRING_FIELDS, row, extra, RATING_RETIRED_STRING_FIELDS
    )
    _take_ints(
        item, RATING_RETIRED_INT_FIELDS, row, extra, RATING_RETIRED_INT_FIELDS
    )
    _generic_number_column(item, "updated_at", extra, types, row, "updated_at")
    if "history" in item:
        row["history"] = item["history"]
    _add_unknown(
        item,
        set(RATING_RETIRED_STRING_FIELDS)
        | set(RATING_RETIRED_INT_FIELDS)
        | {"updated_at", "history"},
        extra,
    )
    row.update(
        extra_payload=extra,
        payload_fields=fields,
        payload_types=types,
    )
    return row


def _normalize_rating(key, payload):
    values = {
        "id": key,
        "state": "",
        "dataset_id": None,
        "generation": 0,
        "created_at": 0.0,
        "payload_updated_at": None,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(payload, {"dataset_id"}, values, extra, {})
    if "generation" in payload:
        value = payload["generation"]
        if type(value) is int:
            values["generation"] = value
        else:
            extra["generation"] = value
    _generic_number_column(
        payload, "created_at", extra, types, values, "created_at", default=0.0
    )
    _generic_number_column(
        payload, "updated_at", extra, types, values, "payload_updated_at"
    )

    entries, histories, retired = [], [], []
    if "episodes" in payload:
        episodes = payload["episodes"]
        if isinstance(episodes, dict):
            for episode_key, item in episodes.items():
                entry, entry_history = _normalize_rating_entry(
                    key, str(episode_key), item
                )
                entries.append(entry)
                histories.extend(entry_history)
        else:
            extra["episodes"] = episodes
    if "retired" in payload:
        retired_value = payload["retired"]
        if isinstance(retired_value, list):
            retired = [
                _normalize_rating_retired(key, position, item)
                for position, item in enumerate(retired_value)
            ]
        else:
            extra["retired"] = retired_value

    _add_unknown(
        payload,
        COMMON_TOP_KEYS
        | {"updated_at", "dataset_id", "generation", "episodes", "retired"},
        extra,
    )
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {
            "entries": entries,
            "history": histories,
            "retired": retired,
        },
    }


def _restore_rating_entry(row, history_rows):
    row = dict(row)
    if not row["object_payload"]:
        return row["raw_payload"]
    specials = {
        "history": lambda: [
            _restore_rating_history(item)
            for item in sorted(history_rows, key=lambda item: item["position"])
        ]
    }
    return _restore_top(row, RATING_ENTRY_COLUMN_MAP, specials=specials)


def _restore_rating_history(row):
    row = dict(row)
    if not row["object_payload"]:
        return row["raw_payload"]
    return _restore_top(row, RATING_HISTORY_COLUMN_MAP)


def _restore_rating_retired(row):
    row = dict(row)
    if not row["object_payload"]:
        return row["raw_payload"]
    return _restore_top(row, RATING_RETIRED_COLUMN_MAP)


def _deserialize_rating(
    row,
    entries,
    histories,
    retired_rows,
    *,
    with_id=False,
):
    def episodes():
        history_by_key = {}
        for history in histories:
            history_by_key.setdefault(
                (history["episode_key"],), []
            ).append(dict(history))
        return {
            entry["episode_key"]: _restore_rating_entry(
                entry,
                history_by_key.get((entry["episode_key"],), []),
            )
            for entry in sorted(entries, key=lambda item: item["episode_key"])
        }

    def retired():
        return [
            _restore_rating_retired(item)
            for item in sorted(retired_rows, key=lambda item: item["position"])
        ]

    result = _restore_top(
        row,
        RATING_TOP_COLUMN_MAP,
        specials={"episodes": episodes, "retired": retired},
    )
    if with_id and "id" not in result:
        result = {**result, "id": row["id"]}
    return result


# ---------------------------------------------------------------------------
# annotation records

ANNOTATION_STRING_FIELDS = {
    "dataset": "dataset_id",
    "episode_id": "episode_id",
    "source_signature": "source_signature",
    "operation": "operation",
    "template_signature": "template_signature",
}
ANNOTATION_INT_FIELDS = {
    "episode": "episode",
    "revision": "revision",
    "base_revision": "base_revision",
}
ANNOTATION_NUMBER_FIELDS = {
    "created_at": "created_at",
    "updated_at": "payload_updated_at",
    "run_created_at": "run_created_at",
}
ANNOTATION_BOOL_FIELDS = {"complete": "complete"}
ANNOTATION_JSON_FIELDS = {
    "document": "document",
    "provenance": "provenance",
    "run": "run",
}
ANNOTATION_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    **ANNOTATION_STRING_FIELDS,
    **ANNOTATION_INT_FIELDS,
    **ANNOTATION_NUMBER_FIELDS,
    **ANNOTATION_BOOL_FIELDS,
    **ANNOTATION_JSON_FIELDS,
}


def _normalize_annotation(kind, key, payload):
    values = {
        "kind": kind,
        "id": key,
        "state": "",
        "dataset_id": None,
        "episode": None,
        "episode_id": None,
        "revision": None,
        "source_signature": None,
        "complete": None,
        "operation": None,
        "created_at": 0.0,
        "payload_updated_at": None,
        "base_revision": None,
        "template_signature": None,
        "run_created_at": None,
        "document": None,
        "provenance": None,
        "run": None,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(
        payload, ANNOTATION_STRING_FIELDS, values, extra, ANNOTATION_STRING_FIELDS
    )
    _take_ints(
        payload, ANNOTATION_INT_FIELDS, values, extra, ANNOTATION_INT_FIELDS
    )
    _take_bools(
        payload, ANNOTATION_BOOL_FIELDS, values, extra, ANNOTATION_BOOL_FIELDS
    )
    _take_numbers(
        payload,
        ANNOTATION_NUMBER_FIELDS,
        values,
        extra,
        types,
        ANNOTATION_NUMBER_FIELDS,
    )
    for field, column in ANNOTATION_JSON_FIELDS.items():
        if field in payload:
            values[column] = payload[field]
    if "created_at" not in payload:
        values["created_at"] = 0.0
    known = (
        COMMON_TOP_KEYS
        | set(ANNOTATION_STRING_FIELDS)
        | set(ANNOTATION_INT_FIELDS)
        | set(ANNOTATION_NUMBER_FIELDS)
        | set(ANNOTATION_BOOL_FIELDS)
        | set(ANNOTATION_JSON_FIELDS)
    )
    _add_unknown(payload, known, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {},
    }


def _deserialize_annotation(row, *, with_id=False):
    result = _restore_top(row, ANNOTATION_COLUMN_MAP)
    if with_id and "id" not in result:
        result = {**result, "id": row["id"]}
    return result


# ---------------------------------------------------------------------------
# instruction/subtask workspaces

INSTRUCTION_STRING_FIELDS = {
    "draft_id": "draft_id",
    "dataset_path": "dataset_path",
    "source_signature": "source_signature",
    "template_id": "template_id",
}
INSTRUCTION_JSON_FIELDS = {
    "template": "template",
    "template_snapshot": "template_snapshot",
    "atoms": "atoms",
    "task_documents": "task_documents",
    "last_apply_report": "last_apply_report",
    "last_recycle_rebase": "last_recycle_rebase",
    "last_manual_trim_rebase": "last_manual_trim_rebase",
    "data": "data",
}
INSTRUCTION_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    **INSTRUCTION_STRING_FIELDS,
    "revision": "revision",
    "created_at": "created_at",
    "updated_at": "payload_updated_at",
    "last_applied_at": "last_applied_at",
    **INSTRUCTION_JSON_FIELDS,
}

SUBTASK_STRING_FIELDS = {
    "draft_id": "draft_id",
    "dataset_path": "dataset_path",
    "source_signature": "source_signature",
    "template_id": "template_id",
}
SUBTASK_JSON_FIELDS = {
    "template_snapshot": "template_snapshot",
    "atoms": "atoms",
    "task_documents": "task_documents",
    "data": "data",
}
SUBTASK_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    **SUBTASK_STRING_FIELDS,
    "revision": "revision",
    "created_at": "created_at",
    "updated_at": "payload_updated_at",
    **SUBTASK_JSON_FIELDS,
}


def _normalize_instruction(kind, key, payload):
    values = {
        "kind": kind,
        "id": key,
        "state": "",
        "draft_id": None,
        "dataset_path": None,
        "source_signature": None,
        "revision": None,
        "template_id": None,
        "created_at": 0.0,
        "payload_updated_at": None,
        "last_applied_at": None,
        "template": None,
        "template_snapshot": None,
        "atoms": None,
        "task_documents": None,
        "last_apply_report": None,
        "last_recycle_rebase": None,
        "last_manual_trim_rebase": None,
        "data": None,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(
        payload,
        INSTRUCTION_STRING_FIELDS,
        values,
        extra,
        INSTRUCTION_STRING_FIELDS,
    )
    if "revision" in payload:
        value = payload["revision"]
        if type(value) is int:
            values["revision"] = value
        else:
            extra["revision"] = value
    _generic_number_column(
        payload, "created_at", extra, types, values, "created_at", default=0.0
    )
    _generic_number_column(
        payload, "updated_at", extra, types, values, "payload_updated_at"
    )
    _generic_number_column(
        payload, "last_applied_at", extra, types, values, "last_applied_at"
    )
    for field, column in INSTRUCTION_JSON_FIELDS.items():
        if field in payload:
            values[column] = payload[field]

    episodes = []
    if "episodes" in payload:
        mapping = payload["episodes"]
        if isinstance(mapping, dict):
            episodes = [
                {
                    "record_kind": kind,
                    "record_id": key,
                    "episode_key": str(episode_key),
                    "selections": item,
                }
                for episode_key, item in mapping.items()
            ]
        else:
            extra["episodes"] = mapping
    known = (
        COMMON_TOP_KEYS
        | set(INSTRUCTION_STRING_FIELDS)
        | set(INSTRUCTION_JSON_FIELDS)
        | {"updated_at", "revision", "last_applied_at", "episodes"}
    )
    _add_unknown(payload, known, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {"episodes": episodes},
    }


def _normalize_subtask(kind, key, payload):
    values = {
        "kind": kind,
        "id": key,
        "state": "",
        "draft_id": None,
        "dataset_path": None,
        "source_signature": None,
        "revision": None,
        "template_id": None,
        "created_at": 0.0,
        "payload_updated_at": None,
        "template_snapshot": None,
        "atoms": None,
        "task_documents": None,
        "data": None,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(
        payload, SUBTASK_STRING_FIELDS, values, extra, SUBTASK_STRING_FIELDS
    )
    if "revision" in payload:
        value = payload["revision"]
        if type(value) is int:
            values["revision"] = value
        else:
            extra["revision"] = value
    _generic_number_column(
        payload, "created_at", extra, types, values, "created_at", default=0.0
    )
    _generic_number_column(
        payload, "updated_at", extra, types, values, "payload_updated_at"
    )
    for field, column in SUBTASK_JSON_FIELDS.items():
        if field in payload:
            values[column] = payload[field]

    episodes = []
    if "episodes" in payload:
        mapping = payload["episodes"]
        if isinstance(mapping, dict):
            episodes = [
                {
                    "record_kind": kind,
                    "record_id": key,
                    "episode_key": str(episode_key),
                    "segments": item,
                }
                for episode_key, item in mapping.items()
            ]
        else:
            extra["episodes"] = mapping
    known = (
        COMMON_TOP_KEYS
        | set(SUBTASK_STRING_FIELDS)
        | set(SUBTASK_JSON_FIELDS)
        | {"updated_at", "revision", "episodes"}
    )
    _add_unknown(payload, known, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {"episodes": episodes},
    }


def _deserialize_workspace(row, kind, episode_rows, *, with_id=False):
    is_instruction = kind in INSTRUCTION_KINDS
    column_map = INSTRUCTION_COLUMN_MAP if is_instruction else SUBTASK_COLUMN_MAP
    episode_column = "selections" if is_instruction else "segments"

    def episodes():
        return {
            item["episode_key"]: item[episode_column]
            for item in sorted(episode_rows, key=lambda item: item["episode_key"])
        }

    result = _restore_top(
        row,
        column_map,
        specials={"episodes": episodes},
    )
    if with_id and "id" not in result:
        result = {**result, "id": row["id"]}
    return result


# ---------------------------------------------------------------------------
# preview and delivery

PREVIEW_STRING_FIELDS = {
    "job_id": "job_id",
    "repo_id": "repo_id",
    "dataset_path": "dataset_path",
    "page_path": "page_path",
    "asset_generation": "asset_generation",
}
PREVIEW_NUMBER_FIELDS = {"expires_at": "expires_at", "created_at": "created_at"}
PREVIEW_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    **PREVIEW_STRING_FIELDS,
    **PREVIEW_NUMBER_FIELDS,
}


def _normalize_preview(key, payload):
    values = {
        "id": key,
        "state": "",
        "job_id": None,
        "repo_id": None,
        "dataset_path": None,
        "page_path": None,
        "asset_generation": None,
        "expires_at": None,
        "created_at": 0.0,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(
        payload, PREVIEW_STRING_FIELDS, values, extra, PREVIEW_STRING_FIELDS
    )
    _take_numbers(
        payload,
        PREVIEW_NUMBER_FIELDS,
        values,
        extra,
        types,
        PREVIEW_NUMBER_FIELDS,
    )
    if "created_at" not in payload:
        values["created_at"] = 0.0
    known = (
        COMMON_TOP_KEYS
        | set(PREVIEW_STRING_FIELDS)
        | set(PREVIEW_NUMBER_FIELDS)
    )
    _add_unknown(payload, known, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {},
    }


DELIVERY_SOURCE_STRING_FIELDS = {
    "root": "root",
    "robot_type": "robot_type",
    "error": "error",
}
DELIVERY_SOURCE_NUMBER_FIELDS = {
    "checked_at": "checked_at",
    "created_at": "created_at",
}
DELIVERY_SOURCE_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    **DELIVERY_SOURCE_STRING_FIELDS,
    **DELIVERY_SOURCE_NUMBER_FIELDS,
}


def _normalize_delivery_source(key, payload):
    values = {
        "id": key,
        "state": "",
        "root": None,
        "robot_type": None,
        "checked_at": None,
        "error": None,
        "created_at": 0.0,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(
        payload,
        DELIVERY_SOURCE_STRING_FIELDS,
        values,
        extra,
        DELIVERY_SOURCE_STRING_FIELDS,
    )
    _take_numbers(
        payload,
        DELIVERY_SOURCE_NUMBER_FIELDS,
        values,
        extra,
        types,
        DELIVERY_SOURCE_NUMBER_FIELDS,
    )
    if "created_at" not in payload:
        values["created_at"] = 0.0
    known = (
        COMMON_TOP_KEYS
        | set(DELIVERY_SOURCE_STRING_FIELDS)
        | set(DELIVERY_SOURCE_NUMBER_FIELDS)
    )
    _add_unknown(payload, known, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {},
    }


DELIVERY_STRING_FIELDS = {
    "delivery_id": "delivery_id",
    "dataset_id": "dataset_id",
    "job_id": "job_id",
    "batch_path": "batch_path",
    "robot_type": "robot_type",
    "schema_key": "schema_key",
    "feature_digest": "feature_digest",
    "manifest_sha256": "manifest_sha256",
    "supersedes_delivery_id": "supersedes_delivery_id",
    "instruction_source_warm_error": "instruction_source_warm_error",
    "error": "error",
    "conflict": "conflict",
}
DELIVERY_BOOL_FIELDS = {"claimed": "claimed"}
DELIVERY_INT_FIELDS = {"attempts": "attempts"}
DELIVERY_NUMBER_FIELDS = {
    "created_at": "created_at",
    "updated_at": "payload_updated_at",
    "next_retry_at": "next_retry_at",
    "instruction_source_warmed_at": "instruction_source_warmed_at",
    "instruction_source_warm_next_retry_at": "instruction_source_warm_next_retry_at",
}
DELIVERY_VALIDATION_INT_FIELDS = {
    "frames": "frames",
    "episodes": "episodes",
    "video_files": "video_files",
}
DELIVERY_COLUMN_MAP = {
    "id": "id",
    "state": "state",
    **DELIVERY_STRING_FIELDS,
    **DELIVERY_BOOL_FIELDS,
    **DELIVERY_INT_FIELDS,
    **DELIVERY_NUMBER_FIELDS,
}


def _normalize_delivery_validation(delivery_id, payload):
    row = {
        "delivery_id": delivery_id,
        "frames": None,
        "episodes": None,
        "video_files": None,
        "extra_payload": {},
        "payload_fields": list(payload.keys()),
        "payload_types": {},
    }
    extra, types = {}, {}
    _take_ints(
        payload,
        DELIVERY_VALIDATION_INT_FIELDS,
        row,
        extra,
        DELIVERY_VALIDATION_INT_FIELDS,
    )
    _add_unknown(payload, set(DELIVERY_VALIDATION_INT_FIELDS), extra)
    row.update(extra_payload=extra, payload_types=types)
    return row


def _normalize_delivery(key, payload):
    values = {
        "id": key,
        "state": "",
        "delivery_id": None,
        "dataset_id": None,
        "job_id": None,
        "batch_path": None,
        "robot_type": None,
        "schema_key": None,
        "feature_digest": None,
        "manifest_sha256": None,
        "supersedes_delivery_id": None,
        "claimed": None,
        "attempts": None,
        "created_at": 0.0,
        "payload_updated_at": None,
        "next_retry_at": None,
        "instruction_source_warmed_at": None,
        "instruction_source_warm_next_retry_at": None,
        "instruction_source_warm_error": None,
        "error": None,
        "conflict": None,
    }
    extra, types = {}, {}
    fields = list(payload.keys())
    _apply_state(payload, values, extra)
    _take_strings(
        payload, DELIVERY_STRING_FIELDS, values, extra, DELIVERY_STRING_FIELDS
    )
    _take_bools(
        payload, DELIVERY_BOOL_FIELDS, values, extra, DELIVERY_BOOL_FIELDS
    )
    _take_ints(
        payload, DELIVERY_INT_FIELDS, values, extra, DELIVERY_INT_FIELDS
    )
    _take_numbers(
        payload,
        DELIVERY_NUMBER_FIELDS,
        values,
        extra,
        types,
        DELIVERY_NUMBER_FIELDS,
    )
    if "created_at" not in payload:
        values["created_at"] = 0.0

    validation = None
    if "validation" in payload:
        if isinstance(payload["validation"], dict):
            validation = _normalize_delivery_validation(
                key, payload["validation"]
            )
        else:
            extra["validation"] = payload["validation"]

    episode_ids = []
    if "episode_ids" in payload:
        episode_list = payload["episode_ids"]
        if isinstance(episode_list, list):
            episode_ids = [
                {
                    "delivery_id": key,
                    "position": position,
                    "episode_id": value if isinstance(value, str) else None,
                    "is_string": isinstance(value, str),
                    "raw_value": value,
                }
                for position, value in enumerate(episode_list)
            ]
        else:
            extra["episode_ids"] = episode_list

    inventory_rows = []
    if "inventory" in payload:
        inventory_list = payload["inventory"]
        if isinstance(inventory_list, list):
            for position, entry in enumerate(inventory_list):
                path = None
                if (
                    isinstance(entry, list)
                    and entry
                    and isinstance(entry[0], str)
                ):
                    path = entry[0]
                inventory_rows.append(
                    {
                        "delivery_id": key,
                        "position": position,
                        "path": path,
                        "entry": entry,
                    }
                )
        else:
            extra["inventory"] = inventory_list

    known = (
        COMMON_TOP_KEYS
        | set(DELIVERY_STRING_FIELDS)
        | set(DELIVERY_BOOL_FIELDS)
        | set(DELIVERY_INT_FIELDS)
        | set(DELIVERY_NUMBER_FIELDS)
        | {
            "updated_at",
            "episode_ids",
            "inventory",
            "validation",
        }
    )
    _add_unknown(payload, known, extra)
    return {
        "values": values,
        "extra": extra,
        "fields": fields,
        "types": types,
        "content_hash": digest(payload),
        "children": {
            "validation": validation,
            "episode_ids": episode_ids,
            "inventory": inventory_rows,
        },
    }


def _restore_delivery_validation(row):
    row = dict(row)
    return _restore_top(row, DELIVERY_VALIDATION_INT_FIELDS)


def _deserialize_delivery(
    row,
    validation_row,
    episode_rows,
    inventory_rows,
    *,
    with_id=False,
):
    def validation():
        if validation_row is None:
            return {}
        return _restore_delivery_validation(validation_row)

    def episodes():
        return [
            item["raw_value"]
            for item in sorted(episode_rows, key=lambda item: item["position"])
        ]

    def inventory():
        return [
            item["entry"]
            for item in sorted(inventory_rows, key=lambda item: item["position"])
        ]

    result = _restore_top(
        row,
        DELIVERY_COLUMN_MAP,
        specials={
            "validation": validation,
            "episode_ids": episodes,
            "inventory": inventory,
        },
    )
    if with_id and "id" not in result:
        result = {**result, "id": row["id"]}
    return result


def normalize_quality_payload(kind: str, key: str, payload: dict) -> dict:
    if kind not in QUALITY_KINDS:
        raise DomainError(f"未知质量域类型：{kind}", 400)
    if not isinstance(payload, dict):
        raise DomainError("状态记录必须是 JSON 对象", 400)
    if kind == "episode-score":
        return _normalize_score(key, payload)
    if kind == "episode_rating":
        return _normalize_rating(key, payload)
    if kind in ANNOTATION_KINDS:
        return _normalize_annotation(kind, key, payload)
    if kind in INSTRUCTION_KINDS:
        return _normalize_instruction(kind, key, payload)
    if kind in SUBTASK_KINDS:
        return _normalize_subtask(kind, key, payload)
    if kind == "preview":
        return _normalize_preview(key, payload)
    if kind == "delivery_source":
        return _normalize_delivery_source(key, payload)
    return _normalize_delivery(key, payload)


def sync_quality_record(
    session,
    kind: str,
    key: str,
    payload: dict,
    *,
    version: int | None = None,
    now: datetime | None = None,
) -> dict:
    """Upsert one D3 record and replace its relational children."""

    if kind not in QUALITY_KINDS:
        raise DomainError(f"未知质量域类型：{kind}", 400)
    now = now or datetime.now(UTC)
    normalized = normalize_quality_payload(kind, key, payload)
    table = TABLE_BY_KIND[kind]
    key_values = {"id": key}
    if "kind" in table.c:
        key_values["kind"] = kind
    record_version = _sync_parent_version(
        session,
        table,
        key_values,
        normalized,
        requested_version=version,
        now=now,
    )
    children = normalized["children"]

    if kind == "episode-score":
        session.execute(
            delete(episode_score_results).where(
                episode_score_results.c.score_id == key
            )
        )
        if children["results"]:
            rows = [
                {"score_id": key, **item} for item in children["results"]
            ]
            session.execute(pg_insert(episode_score_results).values(rows))
    elif kind == "episode_rating":
        session.execute(
            delete(episode_rating_history).where(
                episode_rating_history.c.rating_id == key
            )
        )
        session.execute(
            delete(episode_rating_retired).where(
                episode_rating_retired.c.rating_id == key
            )
        )
        session.execute(
            delete(episode_rating_entries).where(
                episode_rating_entries.c.rating_id == key
            )
        )
        if children["entries"]:
            session.execute(
                pg_insert(episode_rating_entries).values(children["entries"])
            )
        if children["history"]:
            session.execute(
                pg_insert(episode_rating_history).values(children["history"])
            )
        if children["retired"]:
            session.execute(
                pg_insert(episode_rating_retired).values(children["retired"])
            )
    elif kind in INSTRUCTION_KINDS:
        session.execute(
            delete(instruction_record_episodes).where(
                instruction_record_episodes.c.record_kind == kind,
                instruction_record_episodes.c.record_id == key,
            )
        )
        if children["episodes"]:
            session.execute(
                pg_insert(instruction_record_episodes).values(
                    children["episodes"]
                )
            )
    elif kind in SUBTASK_KINDS:
        session.execute(
            delete(subtask_record_episodes).where(
                subtask_record_episodes.c.record_kind == kind,
                subtask_record_episodes.c.record_id == key,
            )
        )
        if children["episodes"]:
            session.execute(
                pg_insert(subtask_record_episodes).values(children["episodes"])
            )
    elif kind == "delivery":
        session.execute(
            delete(delivery_validations).where(
                delivery_validations.c.delivery_id == key
            )
        )
        session.execute(
            delete(delivery_episode_ids).where(
                delivery_episode_ids.c.delivery_id == key
            )
        )
        session.execute(
            delete(delivery_inventory).where(
                delivery_inventory.c.delivery_id == key
            )
        )
        if children["validation"] is not None:
            session.execute(
                pg_insert(delivery_validations).values(children["validation"])
            )
        if children["episode_ids"]:
            session.execute(
                pg_insert(delivery_episode_ids).values(children["episode_ids"])
            )
        if children["inventory"]:
            _insert_rows(session, delivery_inventory, children["inventory"])

    return {
        "kind": kind,
        "id": key,
        "version": record_version,
    }


def persist_quality_write(
    session,
    kind: str,
    key: str,
    payload: dict,
    *,
    version: int,
    now: datetime | None = None,
) -> dict:
    """Write normalized D3 rows and the compatibility JSON projection."""

    now = now or datetime.now(UTC)
    result = sync_quality_record(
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
    content_hash = digest(payload)
    statement = pg_insert(state_records).values(
        kind=kind,
        record_id=key,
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


def delete_quality_record(session, kind: str, key: str) -> None:
    if kind not in QUALITY_KINDS:
        return
    table = TABLE_BY_KIND[kind]
    condition = [table.c.id == key]
    if "kind" in table.c:
        condition.append(table.c.kind == kind)
    session.execute(delete(table).where(*condition))


def _restore_many(session, kind, rows):
    rows = [dict(row) for row in rows]
    if not rows:
        return []
    ids = [row["id"] for row in rows]
    if kind == "episode-score":
        items = session.execute(
            select(episode_score_results)
            .where(episode_score_results.c.score_id.in_(ids))
            .order_by(episode_score_results.c.position)
        ).mappings().all()
        grouped = {}
        for item in items:
            grouped.setdefault(item["score_id"], []).append(dict(item))
        return [
            _deserialize_score(row, grouped.get(row["id"], []))
            for row in rows
        ]
    if kind == "episode_rating":
        entries = session.execute(
            select(episode_rating_entries)
            .where(episode_rating_entries.c.rating_id.in_(ids))
            .order_by(episode_rating_entries.c.episode_key)
        ).mappings().all()
        histories = session.execute(
            select(episode_rating_history)
            .where(episode_rating_history.c.rating_id.in_(ids))
            .order_by(
                episode_rating_history.c.episode_key,
                episode_rating_history.c.position,
            )
        ).mappings().all()
        retired = session.execute(
            select(episode_rating_retired)
            .where(episode_rating_retired.c.rating_id.in_(ids))
            .order_by(
                episode_rating_retired.c.rating_id,
                episode_rating_retired.c.position,
            )
        ).mappings().all()
        entries_by_id, history_by_id, retired_by_id = {}, {}, {}
        for item in entries:
            entries_by_id.setdefault(item["rating_id"], []).append(dict(item))
        for item in histories:
            history_by_id.setdefault(item["rating_id"], []).append(dict(item))
        for item in retired:
            retired_by_id.setdefault(item["rating_id"], []).append(dict(item))
        return [
            _deserialize_rating(
                row,
                entries_by_id.get(row["id"], []),
                history_by_id.get(row["id"], []),
                retired_by_id.get(row["id"], []),
            )
            for row in rows
        ]
    if kind in ANNOTATION_KINDS:
        return [_deserialize_annotation(row) for row in rows]
    if kind in INSTRUCTION_KINDS or kind in SUBTASK_KINDS:
        table = (
            instruction_record_episodes
            if kind in INSTRUCTION_KINDS
            else subtask_record_episodes
        )
        items = session.execute(
            select(table).where(
                table.c.record_kind == kind,
                table.c.record_id.in_(ids),
            )
        ).mappings().all()
        grouped = {}
        for item in items:
            grouped.setdefault(item["record_id"], []).append(dict(item))
        return [
            _deserialize_workspace(row, kind, grouped.get(row["id"], []))
            for row in rows
        ]
    if kind == "preview":
        return [_restore_top(row, PREVIEW_COLUMN_MAP) for row in rows]
    if kind == "delivery_source":
        return [
            _restore_top(row, DELIVERY_SOURCE_COLUMN_MAP) for row in rows
        ]
    validations = {
        item["delivery_id"]: dict(item)
        for item in session.execute(
            select(delivery_validations).where(
                delivery_validations.c.delivery_id.in_(ids)
            )
        ).mappings().all()
    }
    episodes = session.execute(
        select(delivery_episode_ids)
        .where(delivery_episode_ids.c.delivery_id.in_(ids))
        .order_by(delivery_episode_ids.c.delivery_id, delivery_episode_ids.c.position)
    ).mappings().all()
    inventory = session.execute(
        select(delivery_inventory)
        .where(delivery_inventory.c.delivery_id.in_(ids))
        .order_by(delivery_inventory.c.delivery_id, delivery_inventory.c.position)
    ).mappings().all()
    episodes_by_id, inventory_by_id = {}, {}
    for item in episodes:
        episodes_by_id.setdefault(item["delivery_id"], []).append(dict(item))
    for item in inventory:
        inventory_by_id.setdefault(item["delivery_id"], []).append(dict(item))
    return [
        _deserialize_delivery(
            row,
            validations.get(row["id"]),
            episodes_by_id.get(row["id"], []),
            inventory_by_id.get(row["id"], []),
        )
        for row in rows
    ]


def load_quality_payload(
    session, kind: str, key: str, *, with_id: bool = False
) -> dict | None:
    if kind not in QUALITY_KINDS:
        raise DomainError(f"未知质量域类型：{kind}", 400)
    table = TABLE_BY_KIND[kind]
    conditions = [table.c.id == key]
    if "kind" in table.c:
        conditions.append(table.c.kind == kind)
    row = session.execute(select(table).where(*conditions)).mappings().first()
    if row is None:
        return None
    payload = _restore_many(session, kind, [row])[0]
    if with_id and "id" not in payload:
        payload = {**payload, "id": key}
    return payload


def quality_projection_status(
    session, kind: str, key: str, payload: dict
) -> str:
    """Classify one normalized D3 projection without mutating child rows."""

    normalized = normalize_quality_payload(kind, key, payload)
    table = TABLE_BY_KIND[kind]
    conditions = [table.c.id == key]
    if "kind" in table.c:
        conditions.append(table.c.kind == kind)
    actual_hash = session.execute(
        select(table.c.content_hash).where(*conditions)
    ).scalar_one_or_none()
    parent_status = content_hash_status(
        actual_hash, normalized["content_hash"]
    )
    if parent_status != CONSISTENT:
        return parent_status

    children = normalized["children"]
    statuses = [parent_status]

    if kind == "episode-score":
        actual = session.execute(
            select(episode_score_results).where(
                episode_score_results.c.score_id == key
            )
        ).mappings().all()
        expected = [
            {"score_id": key, **item} for item in children["results"]
        ]
        statuses.append(rows_status(actual, expected))
    elif kind == "episode_rating":
        for child_table, expected_rows in (
            (episode_rating_entries, children["entries"]),
            (episode_rating_history, children["history"]),
            (episode_rating_retired, children["retired"]),
        ):
            actual = session.execute(
                select(child_table).where(
                    child_table.c.rating_id == key
                )
            ).mappings().all()
            statuses.append(rows_status(actual, expected_rows))
    elif kind in INSTRUCTION_KINDS:
        actual = session.execute(
            select(instruction_record_episodes).where(
                instruction_record_episodes.c.record_kind == kind,
                instruction_record_episodes.c.record_id == key,
            )
        ).mappings().all()
        statuses.append(rows_status(actual, children["episodes"]))
    elif kind in SUBTASK_KINDS:
        actual = session.execute(
            select(subtask_record_episodes).where(
                subtask_record_episodes.c.record_kind == kind,
                subtask_record_episodes.c.record_id == key,
            )
        ).mappings().all()
        statuses.append(rows_status(actual, children["episodes"]))
    elif kind == "delivery":
        validation = session.execute(
            select(delivery_validations).where(
                delivery_validations.c.delivery_id == key
            )
        ).mappings().all()
        statuses.append(
            rows_status(
                validation,
                [children["validation"]]
                if children["validation"] is not None
                else [],
            )
        )
        episode_ids = session.execute(
            select(delivery_episode_ids).where(
                delivery_episode_ids.c.delivery_id == key
            )
        ).mappings().all()
        statuses.append(rows_status(episode_ids, children["episode_ids"]))
        inventory = session.execute(
            select(delivery_inventory).where(
                delivery_inventory.c.delivery_id == key
            )
        ).mappings().all()
        statuses.append(rows_status(inventory, children["inventory"]))
    return combine_statuses(*statuses)


def _column_map_for(kind: str):
    if kind == "episode-score":
        return SCORE_COLUMN_MAP
    if kind == "episode_rating":
        return RATING_TOP_COLUMN_MAP
    if kind in ANNOTATION_KINDS:
        return ANNOTATION_COLUMN_MAP
    if kind in INSTRUCTION_KINDS:
        return INSTRUCTION_COLUMN_MAP
    if kind in SUBTASK_KINDS:
        return SUBTASK_COLUMN_MAP
    if kind == "preview":
        return PREVIEW_COLUMN_MAP
    if kind == "delivery_source":
        return DELIVERY_SOURCE_COLUMN_MAP
    return DELIVERY_COLUMN_MAP


def _apply_quality_filters(
    statement,
    table,
    kind: str,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
):
    column_map = _column_map_for(kind)
    wanted = dict(equals or {})
    if wanted:
        try:
            canonical(wanted)
        except (TypeError, ValueError) as exc:
            raise DomainError("查询条件包含无法序列化的值", 400) from exc
        for key, value in wanted.items():
            column_name = column_map.get(key)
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
    return statement

def _kind_condition(table, kind: str):
    conditions = []
    if "kind" in table.c:
        conditions.append(table.c.kind == kind)
    return conditions


def _quality_number_value(table, kind: str, field: str):
    """Return a numeric SQL expression or NULL for invalid/missing values."""

    return numeric_field_value(
        table, field, _column_map_for(kind).get(field)
    )


def query_quality_payloads(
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
    if kind not in QUALITY_KINDS:
        raise DomainError(f"未知质量域类型：{kind}", 400)
    table = TABLE_BY_KIND[kind]
    if limit is not None and (type(limit) is not int or limit < 0):
        raise DomainError("查询条数上限必须是非负整数", 400)
    statement = select(table).where(*_kind_condition(table, kind))
    statement = _apply_quality_filters(
        statement,
        table,
        kind,
        equals=equals,
        states=states,
        exclude_states=exclude_states,
    )
    if since is not None:
        if "finished_at" in table.c:
            statement = statement.where(
                func.coalesce(
                    func.nullif(table.c.finished_at, 0.0),
                    table.c.created_at,
                )
                >= since
            )
        else:
            statement = statement.where(table.c.created_at >= since)
    for field, bound in (number_gte or {}).items():
        value = _quality_number_value(table, kind, field)
        statement = statement.where(value.is_not(None), value >= bound)
    for field, bound in (number_lt or {}).items():
        value = _quality_number_value(table, kind, field)
        statement = statement.where(value.is_not(None), value < bound)
    for field in non_numeric or ():
        statement = statement.where(
            _quality_number_value(table, kind, field).is_(None)
        )
    statement = statement.order_by(
        table.c.created_at.desc(),
        table.c.id.desc(),
    )
    if limit is not None:
        statement = statement.limit(limit)
    rows = session.execute(statement).mappings().all()
    payloads = _restore_many(session, kind, rows)
    if with_ids:
        payloads = [
            payload if "id" in payload else {**payload, "id": row["id"]}
            for payload, row in zip(payloads, rows)
        ]
    return payloads


def count_quality_by(
    session,
    kind: str,
    field: str,
    *,
    equals: dict | None = None,
    states: set[str] | tuple[str, ...] | None = None,
    exclude_states: set[str] | tuple[str, ...] | None = None,
) -> dict[str, int]:
    if kind not in QUALITY_KINDS:
        raise DomainError(f"未知质量域类型：{kind}", 400)
    table = TABLE_BY_KIND[kind]
    column_name = _column_map_for(kind).get(field)
    if column_name and column_name in table.c:
        column = table.c[column_name]
        if isinstance(column.type, JSONB):
            value_column = column.astext
        else:
            value_column = cast(column, Text)
    else:
        value_column = table.c.extra_payload[field].astext
    statement = (
        select(value_column, func.count())
        .select_from(table)
        .where(*_kind_condition(table, kind))
    )
    statement = _apply_quality_filters(
        statement,
        table,
        kind,
        equals=equals,
        states=states,
        exclude_states=exclude_states,
    ).group_by(value_column)
    rows = session.execute(statement).all()
    return {"" if key is None else str(key): int(count) for key, count in rows}


def export_quality_records(session) -> list[tuple[str, str, dict]]:
    result = []
    for kind in sorted(QUALITY_KINDS):
        table = TABLE_BY_KIND[kind]
        rows = session.execute(
            select(table)
            .where(*_kind_condition(table, kind))
            .order_by(table.c.id)
        ).mappings().all()
        for payload, row in zip(_restore_many(session, kind, rows), rows):
            identifier = row["id"]
            result.append((kind, identifier, payload))
    return result


def quality_counts(session) -> dict[str, int]:
    """Return authoritative row counts grouped by public kind."""

    result = {}
    for kind, table in TABLE_BY_KIND.items():
        if "kind" in table.c:
            continue
        count = int(
            session.execute(
                select(func.count()).select_from(table)
            ).scalar_one()
        )
        if count:
            result[kind] = count
    seen_tables = set()
    for table in TABLE_BY_KIND.values():
        if "kind" not in table.c or id(table) in seen_tables:
            continue
        seen_tables.add(id(table))
        for kind, count in session.execute(
            select(table.c.kind, func.count())
            .group_by(table.c.kind)
            .order_by(table.c.kind)
        ).all():
            if kind in QUALITY_KINDS and int(count):
                result[str(kind)] = int(count)
    return dict(sorted(result.items()))


def quality_present_kinds(session) -> list[str]:
    return sorted(quality_counts(session))


def quality_compat_mismatches(session) -> list[list[str]]:
    normalized = {}
    for table in PARENT_TABLES:
        if "kind" in table.c:
            rows = session.execute(
                select(table.c.kind, table.c.id, table.c.content_hash)
            ).all()
            for kind, identifier, content_hash in rows:
                normalized[(str(kind), str(identifier))] = str(content_hash)
        else:
            kind = next(
                kind
                for kind, candidate in TABLE_BY_KIND.items()
                if candidate is table
            )
            rows = session.execute(
                select(table.c.id, table.c.content_hash)
            ).all()
            for identifier, content_hash in rows:
                normalized[(kind, str(identifier))] = str(content_hash)
    restored = {
        (kind, identifier): digest(payload)
        for kind, identifier, payload in export_quality_records(session)
    }
    integrity_mismatches = {
        key
        for key in set(normalized) | set(restored)
        if normalized.get(key) != restored.get(key)
    }
    compat = {
        (str(kind), str(identifier)): str(content_hash)
        for kind, identifier, content_hash in session.execute(
            select(
                state_records.c.kind,
                state_records.c.record_id,
                state_records.c.content_hash,
            ).where(state_records.c.kind.in_(sorted(QUALITY_KINDS)))
        ).all()
    }
    return sorted(
        [
            list(key)
            for key in set(normalized) | set(compat) | integrity_mismatches
            if normalized.get(key) != compat.get(key)
            or key in integrity_mismatches
        ]
    )


def quality_domain_report(session) -> dict:
    by_kind = {}
    dynamic_counts = {}
    child_counts = {
        "score_results": int(
            session.execute(
                select(func.count()).select_from(episode_score_results)
            ).scalar_one()
        ),
        "rating_entries": int(
            session.execute(
                select(func.count()).select_from(episode_rating_entries)
            ).scalar_one()
        ),
        "rating_history": int(
            session.execute(
                select(func.count()).select_from(episode_rating_history)
            ).scalar_one()
        ),
        "rating_retired": int(
            session.execute(
                select(func.count()).select_from(episode_rating_retired)
            ).scalar_one()
        ),
        "instruction_episodes": int(
            session.execute(
                select(func.count()).select_from(instruction_record_episodes)
            ).scalar_one()
        ),
        "subtask_episodes": int(
            session.execute(
                select(func.count()).select_from(subtask_record_episodes)
            ).scalar_one()
        ),
        "delivery_validations": int(
            session.execute(
                select(func.count()).select_from(delivery_validations)
            ).scalar_one()
        ),
        "delivery_episode_ids": int(
            session.execute(
                select(func.count()).select_from(delivery_episode_ids)
            ).scalar_one()
        ),
        "delivery_inventory": int(
            session.execute(
                select(func.count()).select_from(delivery_inventory)
            ).scalar_one()
        ),
    }
    for table in PARENT_TABLES:
        rows = session.execute(
            select(table.c.content_hash, table.c.extra_payload)
        ).all()
        for content_hash, extra in rows:
            if isinstance(extra, dict) and extra:
                for key in extra:
                    dynamic_counts[key] = dynamic_counts.get(key, 0) + 1
        if "kind" in table.c:
            grouped = session.execute(
                select(table.c.kind, func.count())
                .group_by(table.c.kind)
                .order_by(table.c.kind)
            ).all()
            for kind, count in grouped:
                by_kind[str(kind)] = by_kind.get(str(kind), 0) + int(count)
            continue
        kind = next(
            (
                kind
                for kind, candidate in TABLE_BY_KIND.items()
                if candidate is table
            ),
            None,
        )
        if kind:
            by_kind[kind] = int(
                session.execute(
                    select(func.count()).select_from(table)
                ).scalar_one()
            )

    return {
        "records": sum(by_kind.values()),
        "by_kind": dict(sorted(by_kind.items())),
        "children": child_counts,
        "dynamic_field_counts": dict(sorted(dynamic_counts.items())),
        "compat_projection_mismatches": quality_compat_mismatches(session),
    }
