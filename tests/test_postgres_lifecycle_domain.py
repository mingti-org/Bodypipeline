import json
import os
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, delete, func, inspect, select, update

from pipeline.server.postgres.database import make_engine, make_session_factory
from pipeline.server.postgres.lifecycle_domain import (
    lifecycle_domain_report,
    lifecycle_integrity_issues,
)
from pipeline.server.postgres.migration import (
    backfill_lifecycle_domain,
    export_json,
    import_json,
    verify_state,
)
from pipeline.server.postgres.models import (
    audit_events,
    metadata,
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
from pipeline.server.postgres.store import PostgresStore
from pipeline.server.postgres.testguard import (
    assert_isolated_test_database,
    truncate_isolated_test_database,
)
from pipeline.server.recycle import RecycleBin
from pipeline.shared.core import DomainError, Store, atomic_json, digest
from pipeline.shared.identity import Principal

TEST_DATABASE_URL = os.environ.get("PIPELINE_TEST_DATABASE_URL")


@pytest.fixture(scope="module", autouse=True)
def migrated_database():
    if not TEST_DATABASE_URL:
        pytest.skip("PIPELINE_TEST_DATABASE_URL is not configured")
    os.environ.setdefault("PIPELINE_DATABASE_URL", TEST_DATABASE_URL)
    assert_isolated_test_database(TEST_DATABASE_URL, operation="migrate")
    root = Path(__file__).resolve().parents[1]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option(
        "script_location", str(root / "pipeline/server/postgres/migrations")
    )
    command.upgrade(config, "head")


@pytest.fixture(autouse=True)
def clean_database(migrated_database):
    engine = create_engine(TEST_DATABASE_URL)
    try:
        truncate_isolated_test_database(engine, metadata.sorted_tables)
    finally:
        engine.dispose()


def _settings(settings_factory, **overrides):
    values = {
        "database_mode": "postgres",
        "state_backend": "postgres",
        "database_url": TEST_DATABASE_URL,
        "database_availability_seconds": 3600,
        **overrides,
    }
    return settings_factory("server", **values)


def _store(settings):
    engine = make_engine(settings)
    return PostgresStore(settings, make_session_factory(engine)), engine


def _recycle_payload(identifier="recycle-1", **overrides):
    payload = {
        "id": identifier,
        "state": "active",
        "dataset_path": "/data/example/datasets/sim/demo/batch-20260101-000001/lerobot",
        "revision": 7,
        "cleanup_generation": 2,
        "created_at": 1700000000,
        "entries": {
            "0": {"episode": 0, "deleted_at": 100.5},
            "1": None,
            "2": {
                "episode": 2,
                "deleted_at": 102,
                "note": {"nested": [1, 2.5]},
            },
            "legacy": ["not", "dict"],
        },
        "cleanup_history": [
            {
                "id": "clean-1",
                "from": 0,
                "to": 1,
                "mapping": {"1": 0, "2": 1, "float": 2.5},
                "from_signature": "a" * 64,
                "to_signature": "b" * 64,
                "started_at": 50,
                "finished_at": 50.5,
                "extra": {"k": [1, 2]},
            },
            None,
            "legacy-history",
        ],
        "operation": {
            "id": "op-1",
            "state": "running",
            "progress": "清理中",
            "started_at": 60,
            "finished_at": None,
            "pid": 12345,
            "remaining_episodes": 2,
            "deleted_frames": 6,
            "from_signature": "c" * 64,
            "to_signature": "d" * 64,
            "error": None,
            "mapping": {"1": 0, "2": 1, "float": 2.5},
            "episodes": [0, 1, {"any": [1, 2.5, None]}],
            "entries_before": {
                "0": {"episode": 0, "deleted_at": 100.5},
                "legacy": "x",
            },
            "dynamic_operation": {"flag": True},
        },
        "dynamic_top": {"values": [1, 2.0, None, True], "nested": {"x": "y"}},
        "boolean_flag": True,
        "null_field": None,
    }
    payload.update(overrides)
    return payload


def _simple_recycle(
    identifier,
    *,
    state="QUEUED",
    dataset_path="/data/a",
    created_at=1,
    custom_tag="alpha",
):
    payload = {
        "id": identifier,
        "state": state,
        "dataset_path": dataset_path,
        "created_at": created_at,
        "entries": {},
        "revision": 1,
        "custom_tag": custom_tag,
    }
    return payload


def test_lifecycle_roundtrips_all_fields_children_and_types(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    payload = _recycle_payload()
    try:
        store.put("recycle", "recycle-1", payload)

        restored = store.get("recycle", "recycle-1")
        assert digest(restored) == digest(payload)
        assert type(restored["created_at"]) is int
        assert type(restored["revision"]) is int
        assert type(restored["cleanup_generation"]) is int
        assert restored["entries"]["0"]["deleted_at"] == 100.5
        assert type(restored["entries"]["2"]["deleted_at"]) is int
        assert restored["entries"]["1"] is None
        assert restored["entries"]["legacy"] == ["not", "dict"]
        assert list(restored["entries"]) == ["0", "1", "2", "legacy"]
        assert restored["cleanup_history"][1:] == [None, "legacy-history"]
        operation = restored["operation"]
        assert type(operation["started_at"]) is int
        assert type(operation["pid"]) is int
        assert operation["mapping"] == {"1": 0, "2": 1, "float": 2.5}
        assert operation["episodes"] == [0, 1, {"any": [1, 2.5, None]}]
        assert operation["entries_before"] == {
            "0": {"episode": 0, "deleted_at": 100.5},
            "legacy": "x",
        }
        assert operation["dynamic_operation"] == {"flag": True}
        assert restored["dynamic_top"]["values"] == [1, 2.0, None, True]
        assert restored["boolean_flag"] is True
        assert restored["null_field"] is None

        assert store.all("recycle") == [payload]
        assert store.all("recycle", with_ids=True) == [payload]
        assert store.query_records(
            "recycle", equals={"dataset_path": payload["dataset_path"]}
        ) == [payload]

        with store.session_factory() as session:
            assert session.execute(
                select(func.count()).select_from(recycle_records)
            ).scalar_one() == 1
            assert session.execute(
                select(func.count()).select_from(recycle_entries)
            ).scalar_one() == 4
            assert session.execute(
                select(func.count()).select_from(recycle_cleanup_history)
            ).scalar_one() == 3
            assert session.execute(
                select(func.count()).select_from(recycle_operations)
            ).scalar_one() == 1
            assert session.execute(
                select(func.count()).select_from(recycle_operation_episodes)
            ).scalar_one() == 3
            assert session.execute(
                select(func.count()).select_from(recycle_operation_entries)
            ).scalar_one() == 2
            storage = session.execute(
                select(storage_operations).where(
                    storage_operations.c.id == "op-1"
                )
            ).mappings().one()
            assert storage["kind"] == "recycle"
            assert storage["record_id"] == "recycle-1"
            assert storage["action"] == "purge"
            assert storage["state"] == "RUNNING"
            assert storage["expected_generation"] == 7
            assert storage["payload"] == {"episodes": payload["operation"]["episodes"]}
            assert storage["version"] == 1
            compat = session.execute(
                select(state_records).where(
                    state_records.c.kind == "recycle",
                    state_records.c.record_id == "recycle-1",
                )
            ).mappings().one()
            assert compat["payload"] == payload
            assert compat["content_hash"] == digest(payload)
    finally:
        engine.dispose()


def test_lifecycle_preserves_legacy_minimal_records_and_missing_ids(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    legacy = {
        "created_at": 12,
        "state": 3,
        "revision": 2.5,
        "cleanup_generation": False,
        "dataset_path": ["not", "text"],
        "entries": ["legacy", 2],
        "cleanup_history": {"not": "list"},
        "operation": {"state": "pending"},
        "unknown": {"nested": [1, 2.0]},
    }
    try:
        store.put("recycle", "legacy-key", legacy)
        restored = store.get("recycle", "legacy-key")
        assert digest(restored) == digest(legacy)
        assert "id" not in restored
        assert store.all("recycle", with_ids=True) == [
            {**legacy, "id": "legacy-key"}
        ]
        assert store.count_by("recycle", "state") == {"3": 1}
        with store.session_factory() as session:
            operation = session.execute(
                select(recycle_operations)
            ).mappings().one()
            assert operation["id"] is None
            assert operation["state"] == "pending"
            assert session.execute(
                select(func.count()).select_from(storage_operations)
            ).scalar_one() == 0
    finally:
        engine.dispose()


def test_lifecycle_queries_filters_counts_kinds_and_delete(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "recycle",
            "r-old",
            _simple_recycle(
                "r-old",
                state="QUEUED",
                dataset_path="/data/a",
                created_at=1,
                custom_tag="alpha",
            ),
        )
        store.put(
            "recycle",
            "r-new",
            _simple_recycle(
                "r-new",
                state="RUNNING",
                dataset_path="/data/a",
                created_at=3,
                custom_tag="alpha",
            ),
        )
        store.put(
            "recycle",
            "r-other",
            _simple_recycle(
                "r-other",
                state="QUEUED",
                dataset_path="/data/b",
                created_at=2,
                custom_tag="beta",
            ),
        )
        store.put("capture", "capture-1", {"state": "STARTING", "created_at": 4})

        assert [row["id"] for row in store.all("recycle")] == [
            "r-new",
            "r-other",
            "r-old",
        ]
        assert [
            row["id"]
            for row in store.query_records(
                "recycle", equals={"dataset_path": "/data/a"}
            )
        ] == ["r-new", "r-old"]
        assert [
            row["id"]
            for row in store.query_records("recycle", states={"QUEUED"})
        ] == ["r-other", "r-old"]
        assert [
            row["id"]
            for row in store.query_records(
                "recycle", exclude_states={"RUNNING"}
            )
        ] == ["r-other", "r-old"]
        assert [
            row["id"]
            for row in store.query_records(
                "recycle", equals={"custom_tag": "alpha"}, limit=1
            )
        ] == ["r-new"]
        assert store.query_records("recycle", states=set()) == []
        assert store.count_by("recycle", "state") == {
            "QUEUED": 2,
            "RUNNING": 1,
        }
        assert store.count_by(
            "recycle", "state", exclude_states={"RUNNING"}
        ) == {"QUEUED": 2}
        assert store.count_by("recycle", "custom_tag") == {
            "alpha": 2,
            "beta": 1,
        }
        assert set(store.kinds()) == {"capture", "recycle"}
        assert store.counts() == {"capture": 1, "recycle": 3}
        with pytest.raises(DomainError):
            store.query_records("recycle", limit=-1)
        with pytest.raises(DomainError):
            store.get("recycle", "missing")

        store.delete("recycle", "r-old")
        assert [row["id"] for row in store.all("recycle")] == ["r-new", "r-other"]
        assert store.counts()["recycle"] == 2
    finally:
        engine.dispose()


def test_lifecycle_numeric_filters_are_applied_before_sql_limit(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        for identifier, created_at, revision, metric in (
            ("new-low", 500, 1, 5),
            ("old-high", 100, 10, 50),
            ("new-bool", 400, True, True),
            ("new-string", 300, "10", "50"),
        ):
            store.put(
                "recycle",
                identifier,
                {
                    **_simple_recycle(
                        identifier,
                        state="active",
                        dataset_path=f"/data/{identifier}",
                        created_at=created_at,
                    ),
                    "revision": revision,
                    "metric": metric,
                },
            )

        assert [
            row["id"]
            for row in store.query_records(
                "recycle",
                states={"active"},
                number_gte={"revision": 5},
                limit=1,
            )
        ] == ["old-high"]
        assert [
            row["id"]
            for row in store.query_records(
                "recycle",
                states={"active"},
                number_lt={"revision": 2},
            )
        ] == ["new-low"]
        assert [
            row["id"]
            for row in store.query_records(
                "recycle",
                states={"active"},
                non_numeric={"revision"},
            )
        ] == ["new-bool", "new-string"]

        assert [
            row["id"]
            for row in store.query_records(
                "recycle",
                states={"active"},
                number_gte={"metric": 10},
                limit=1,
            )
        ] == ["old-high"]
        assert [
            row["id"]
            for row in store.query_records(
                "recycle",
                states={"active"},
                non_numeric={"metric"},
            )
        ] == ["new-bool", "new-string"]
    finally:
        engine.dispose()


def test_lifecycle_normalized_tables_are_authoritative_for_reads(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    payload = _simple_recycle("authority-key", created_at=7)
    try:
        store.put("recycle", "authority-key", payload)
        with engine.begin() as connection:
            connection.execute(
                update(state_records)
                .where(
                    state_records.c.kind == "recycle",
                    state_records.c.record_id == "authority-key",
                )
                .values(
                    payload={"id": "tampered", "state": "FAILED"},
                    content_hash="0" * 64,
                )
            )
        assert digest(store.get("recycle", "authority-key")) == digest(payload)
        assert digest(store.query_records("recycle")[0]) == digest(payload)
        with engine.begin() as connection:
            connection.execute(
                delete(state_records).where(
                    state_records.c.kind == "recycle",
                    state_records.c.record_id == "authority-key",
                )
            )
        assert digest(store.get("recycle", "authority-key")) == digest(payload)

        store.put("recycle", "authority-key", payload)
        with store.session_factory() as session:
            assert lifecycle_domain_report(session)[
                "compat_projection_mismatches"
            ] == []
    finally:
        engine.dispose()


def test_lifecycle_verify_export_block_and_backfill_repair(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    payload = _recycle_payload()
    source.put("recycle", "recycle-1", payload)

    store, engine = _store(settings)
    try:
        store.put("recycle", "recycle-1", payload)
        with engine.begin() as connection:
            connection.execute(
                delete(recycle_operation_entries).where(
                    recycle_operation_entries.c.recycle_id == "recycle-1",
                    recycle_operation_entries.c.episode_key == "0",
                )
            )
        tampered = verify_state(settings, source_root)
        assert tampered["ok"] is False
        assert ["recycle", "recycle-1"] in tampered["changed"]
        assert ["recycle", "recycle-1"] in tampered["lifecycle_domain"][
            "compat_projection_mismatches"
        ]
        with pytest.raises(DomainError) as blocked:
            export_json(settings, tmp_path / "blocked-export")
        assert blocked.value.code == 409

        repaired = backfill_lifecycle_domain(settings, batch_size=1)
        assert repaired["ok"] is True
        assert repaired["records"] == 1
        assert repaired["by_kind"] == {"recycle": 1}
        assert repaired["children"] == {
            "recycle_entries": 4,
            "cleanup_history": 3,
            "operations": 1,
            "operation_episodes": 3,
            "operation_entries": 2,
        }
        assert repaired["compat_projection_mismatches"] == []
        assert repaired["issues"] == {
            "missing_operation_intents": [],
            "orphan_receipts": 0,
            "orphan_permission_references": 0,
        }
        verified = verify_state(settings, source_root)
        assert verified["ok"] is True
        assert verified["lifecycle_domain"]["compat_projection_mismatches"] == []

        exported = export_json(settings, tmp_path / "export")
        assert exported["ok"] is True
        assert exported["records"] == 1
        exported_payload = json.loads(
            (tmp_path / "export" / "recycle" / "recycle-1.json").read_text(
                encoding="utf-8"
            )
        )
        assert digest(exported_payload) == digest(payload)

        with engine.begin() as connection:
            connection.execute(
                delete(state_records).where(
                    state_records.c.kind == "recycle",
                    state_records.c.record_id == "recycle-1",
                )
            )
        missing_projection = verify_state(settings, source_root)
        assert missing_projection["ok"] is False
        assert ["recycle", "recycle-1"] in missing_projection[
            "lifecycle_domain"
        ]["compat_projection_mismatches"]
        with pytest.raises(DomainError) as blocked:
            export_json(settings, tmp_path / "blocked-projection")
        assert blocked.value.code == 409
    finally:
        engine.dispose()


def test_lifecycle_backfill_imports_compat_only_record(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    payload = _simple_recycle("compat-only", created_at=9)
    source.put("recycle", "compat-only", payload)

    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert().values(
                    kind="recycle",
                    record_id="compat-only",
                    payload=payload,
                    created_at=9,
                    content_hash=digest(payload),
                    version=3,
                )
            )
    finally:
        engine.dispose()

    assert verify_state(settings, source_root)["ok"] is False
    with pytest.raises(DomainError):
        export_json(settings, tmp_path / "blocked-compat")

    repaired = backfill_lifecycle_domain(settings)
    assert repaired["ok"] is True
    assert repaired["records"] == 1
    assert repaired["by_kind"] == {"recycle": 1}
    assert verify_state(settings, source_root)["ok"] is True


def test_lifecycle_missing_intent_is_detected_and_backfill_repairs(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    payload = {
        "id": "intent-key",
        "created_at": 10,
        "operation": {
            "id": "op-intent",
            "state": "pending",
            "episodes": [0],
        },
    }
    source.put("recycle", "intent-key", payload)
    store, engine = _store(settings)
    try:
        store.put("recycle", "intent-key", payload)
        with engine.begin() as connection:
            connection.execute(
                delete(storage_operations).where(
                    storage_operations.c.id == "op-intent"
                )
            )
        with store.session_factory() as session:
            assert lifecycle_integrity_issues(session)[
                "missing_operation_intents"
            ] == [["intent-key", "op-intent"]]
        verified = verify_state(settings, source_root)
        assert verified["ok"] is False
        assert verified["lifecycle_domain"]["integrity_issues"] == {
            "missing_operation_intents": [["intent-key", "op-intent"]]
        }
        with pytest.raises(DomainError) as blocked:
            export_json(settings, tmp_path / "blocked-intent")
        assert blocked.value.code == 409

        repaired = backfill_lifecycle_domain(settings)
        assert repaired["ok"] is True
        assert repaired["issues"]["missing_operation_intents"] == []
        assert verify_state(settings, source_root)["ok"] is True
    finally:
        engine.dispose()


def test_lifecycle_import_dry_run_resume_and_verify(settings_factory, tmp_path):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    first = _simple_recycle("recycle-a", created_at=1, custom_tag="a")
    second = _simple_recycle("recycle-b", created_at=2, custom_tag="b")
    source.put("recycle", "recycle-a", first)
    source.put("recycle", "recycle-b", second)

    dry = import_json(settings, source_root, dry_run=True)
    assert dry == {
        "ok": True,
        "dry_run": True,
        "records": 2,
        "kinds": {"recycle": 2},
    }
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            assert connection.execute(
                select(func.count()).select_from(recycle_records)
            ).scalar_one() == 0
    finally:
        engine.dispose()

    fingerprint = digest(
        [
            ["recycle", "recycle-a", digest(first)],
            ["recycle", "recycle-b", digest(second)],
        ]
    )
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert().values(
                    kind="recycle",
                    record_id="recycle-a",
                    payload=first,
                    created_at=1,
                    content_hash=digest(first),
                    version=1,
                )
            )
            connection.execute(
                audit_events.insert().values(
                    event="state.import",
                    subject=str(source_root.resolve()),
                    payload={
                        "source_fingerprint": fingerprint,
                        "status": "RUNNING",
                    },
                )
            )
    finally:
        engine.dispose()

    imported = import_json(settings, source_root, batch_size=1)
    assert imported["ok"] is True
    assert imported["records"] == 2
    assert imported["changed"] == 1
    assert imported["resumed"] is True
    assert imported["lifecycle_domain_records"] == 2
    assert imported["lifecycle_domain"]["by_kind"] == {"recycle": 2}
    assert imported["lifecycle_domain"]["compat_projection_mismatches"] == []
    verified = verify_state(settings, source_root)
    assert verified["ok"] is True
    assert verified["lifecycle_domain"]["by_kind"] == {"recycle": 2}

    store, store_engine = _store(settings)
    try:
        assert store.counts()["recycle"] == 2
        assert digest(store.get("recycle", "recycle-b")) == digest(second)
    finally:
        store_engine.dispose()
    with pytest.raises(DomainError) as conflict:
        import_json(settings, source_root)
    assert conflict.value.code == 409


def test_lifecycle_resume_repairs_children_without_duplicate_operations(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    payload = _recycle_payload("recycle-repair")
    source.put("recycle", "recycle-repair", payload)

    imported = import_json(settings, source_root, batch_size=1)
    assert imported["ok"] is True
    engine = make_engine(settings)
    try:
        with engine.begin() as connection:
            before_entries = connection.execute(
                select(func.count())
                .select_from(recycle_entries)
                .where(recycle_entries.c.recycle_id == "recycle-repair")
            ).scalar_one()
            before_version = connection.execute(
                select(storage_operations.c.version).where(
                    storage_operations.c.id == "op-1"
                )
            ).scalar_one()
            before_intents = connection.execute(
                select(func.count())
                .select_from(audit_events)
                .where(audit_events.c.event == "storage.operation.intent")
            ).scalar_one()
            connection.execute(
                delete(recycle_entries).where(
                    recycle_entries.c.recycle_id == "recycle-repair"
                )
            )
            connection.execute(
                audit_events.insert().values(
                    event="state.import",
                    subject=str(source_root.resolve()),
                    payload={
                        "source_fingerprint": digest(
                            [["recycle", "recycle-repair", digest(payload)]]
                        ),
                        "status": "RUNNING",
                    },
                )
            )
    finally:
        engine.dispose()

    resumed = import_json(settings, source_root, batch_size=1)
    assert resumed["ok"] is True
    assert resumed["resumed"] is True
    assert resumed["changed"] == 0
    assert resumed["lifecycle_domain_records"] == 1
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            assert connection.execute(
                select(func.count())
                .select_from(recycle_entries)
                .where(recycle_entries.c.recycle_id == "recycle-repair")
            ).scalar_one() == before_entries
            assert connection.execute(
                select(storage_operations.c.version).where(
                    storage_operations.c.id == "op-1"
                )
            ).scalar_one() == before_version
            assert connection.execute(
                select(func.count())
                .select_from(audit_events)
                .where(audit_events.c.event == "storage.operation.intent")
            ).scalar_one() == before_intents
    finally:
        engine.dispose()
    assert verify_state(settings, source_root)["ok"] is True


def test_lifecycle_import_conflict_is_reported_and_not_overwritten(
    settings_factory, tmp_path
):
    from pipeline.server.postgres.lifecycle_domain import sync_lifecycle_record

    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    payload = _simple_recycle("recycle-conflict", custom_tag="source")
    conflicting = _simple_recycle(
        "recycle-conflict", custom_tag="conflicting-domain"
    )
    source.put("recycle", "recycle-conflict", payload)
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert().values(
                    kind="recycle",
                    record_id="recycle-conflict",
                    payload=payload,
                    created_at=1,
                    content_hash=digest(payload),
                    version=1,
                )
            )
            connection.execute(
                audit_events.insert().values(
                    event="state.import",
                    subject=str(source_root.resolve()),
                    payload={
                        "source_fingerprint": digest(
                            [
                                [
                                    "recycle",
                                    "recycle-conflict",
                                    digest(payload),
                                ]
                            ]
                        ),
                        "status": "RUNNING",
                    },
                )
            )
    finally:
        engine.dispose()

    domain_engine = make_engine(settings)
    sessions = make_session_factory(domain_engine)
    try:
        with sessions.begin() as session:
            sync_lifecycle_record(
                session,
                "recycle",
                "recycle-conflict",
                conflicting,
            )
    finally:
        domain_engine.dispose()

    imported = import_json(settings, source_root)
    assert imported["ok"] is False
    assert imported["changed"] == 0
    assert imported["integrity_issues"]["domain_conflicts"] == [
        {
            "domain": "lifecycle",
            "kind": "recycle",
            "id": "recycle-conflict",
        }
    ]
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            assert connection.execute(
                select(recycle_records.c.content_hash).where(
                    recycle_records.c.id == "recycle-conflict"
                )
            ).scalar_one() == digest(conflicting)
            assert connection.execute(
                select(state_records.c.content_hash).where(
                    state_records.c.kind == "recycle",
                    state_records.c.record_id == "recycle-conflict",
                )
            ).scalar_one() == digest(payload)
            checkpoint = connection.execute(
                select(audit_events.c.payload)
                .where(audit_events.c.event == "state.import")
                .order_by(audit_events.c.id.desc())
                .limit(1)
            ).scalar_one()
            assert checkpoint["status"] == "FAILED"
    finally:
        engine.dispose()


def test_import_detects_source_change_before_writing_complete(
    settings_factory, tmp_path, monkeypatch
):
    from pipeline.server.postgres import migration

    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    first = _simple_recycle("recycle-before-change", created_at=1)
    source.put("recycle", "recycle-before-change", first)
    original = migration._iter_source_records
    calls = 0

    def wrapped(path):
        nonlocal calls
        calls += 1
        yield from original(path)
        if calls == 2:
            Store(path).put(
                "recycle",
                "recycle-after-scan",
                _simple_recycle("recycle-after-scan", created_at=2),
            )

    monkeypatch.setattr(migration, "_iter_source_records", wrapped)
    result = import_json(settings, source_root, batch_size=1)
    assert result["ok"] is False
    assert result["integrity_issues"]["source_changed_during_import"] is True
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            assert connection.execute(
                select(func.count()).select_from(state_records)
            ).scalar_one() == 1
            checkpoint = connection.execute(
                select(audit_events.c.payload)
                .where(audit_events.c.event == "state.import")
                .order_by(audit_events.c.id.desc())
                .limit(1)
            ).scalar_one()
            assert checkpoint["status"] == "FAILED"
    finally:
        engine.dispose()


def test_record_operation_monotonic_idempotent_and_conflict_rules(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        created = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="pending",
            expected_generation=5,
            payload={"episodes": [0]},
        )
        assert created == {
            "id": "op-create",
            "state": "PENDING",
            "version": 1,
            "applied": True,
        }
        duplicate = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="PENDING",
            expected_generation=5,
            payload={"episodes": [0]},
        )
        assert duplicate == {
            "id": "op-create",
            "state": "PENDING",
            "version": 1,
            "applied": False,
        }
        running = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="RUNNING",
            expected_generation=5,
            payload={"episodes": [0]},
        )
        assert running == {
            "id": "op-create",
            "state": "RUNNING",
            "version": 2,
            "applied": True,
        }
        again = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="running",
            expected_generation=5,
            payload={"episodes": [0]},
        )
        assert again == {
            "id": "op-create",
            "state": "RUNNING",
            "version": 2,
            "applied": False,
        }
        progress = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="RUNNING",
            expected_generation=5,
            payload={"episodes": [0], "progress": 50},
        )
        assert progress["version"] == 3 and progress["applied"] is True
        completed = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="COMPLETED",
            expected_generation=5,
            payload={"episodes": [0], "progress": 50},
            result={"revision": 7, "remaining_episodes": 0},
        )
        assert completed == {
            "id": "op-create",
            "state": "COMPLETED",
            "version": 4,
            "applied": True,
        }
        same_terminal = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="COMPLETED",
            expected_generation=5,
            payload={"episodes": [0], "progress": 50},
            result={"revision": 7, "remaining_episodes": 0},
        )
        assert same_terminal == {
            "id": "op-create",
            "state": "COMPLETED",
            "version": 4,
            "applied": False,
            "stale": False,
            "idempotent": True,
        }
        different_terminal = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="COMPLETED",
            expected_generation=5,
            payload={"episodes": [0], "progress": 50},
            result={"revision": 7, "remaining_episodes": 1},
        )
        assert different_terminal["stale"] is True
        assert different_terminal["applied"] is False
        late_running = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="RUNNING",
            expected_generation=5,
            payload={"episodes": [0], "progress": 100},
        )
        assert late_running["stale"] is True
        assert late_running["version"] == 4
        lower_generation = store.record_storage_operation(
            "op-create",
            kind="recycle",
            record_id="target",
            action="purge",
            state="PENDING",
            expected_generation=4,
            payload={"episodes": [0]},
        )
        assert lower_generation["stale"] is True

        with pytest.raises(DomainError) as second_conflict:
            store.record_storage_operation(
                "op-create",
                kind="recycle",
                record_id="other-target",
                action="purge",
                state="PENDING",
            )
        assert second_conflict.value.code == 409

        second = store.record_storage_operation(
            "op-second",
            kind="recycle",
            record_id="target",
            action="purge",
            state="PENDING",
            expected_generation=5,
        )
        assert second["applied"] is True
        with pytest.raises(DomainError) as active_conflict:
            store.record_storage_operation(
                "op-blocked",
                kind="recycle",
                record_id="target",
                action="purge",
                state="PENDING",
                expected_generation=5,
            )
        assert active_conflict.value.code == 409
        cancelled = store.record_storage_operation(
            "op-second",
            kind="recycle",
            record_id="target",
            action="purge",
            state="CANCELLED",
            expected_generation=5,
        )
        assert cancelled["state"] == "CANCELLED"

        with store.session_factory() as session:
            row = session.execute(
                select(storage_operations).where(
                    storage_operations.c.id == "op-create"
                )
            ).mappings().one()
            assert row["state"] == "COMPLETED"
            assert row["version"] == 4
            assert row["completed_at"] is not None
            assert session.execute(
                select(func.count())
                .select_from(storage_operation_receipts)
                .where(storage_operation_receipts.c.operation_id == "op-create")
            ).scalar_one() == 3
            assert session.execute(
                select(func.count())
                .select_from(storage_operation_receipts)
                .where(storage_operation_receipts.c.operation_id == "op-second")
            ).scalar_one() == 1
            report = lifecycle_domain_report(session)
            assert report["storage_operations"] == {
                "CANCELLED": 1,
                "COMPLETED": 1,
            }
            assert report["issues"] == {
                "missing_operation_intents": [],
                "orphan_receipts": 0,
                "orphan_permission_references": 0,
            }
    finally:
        engine.dispose()


def test_record_audit_event_deduplicates_and_records_permission_reference(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        audit_id = store.record_audit_event(
            "recycle.audit-test",
            subject="target",
            operation_id="op-audit",
            record_kind="recycle",
            record_id="target",
            actor_reference="alice",
            permission_reference="recycle.change",
            principal_reference="alice",
            allowed=True,
            payload={"b": 2, "a": [1, 2.5]},
        )
        assert isinstance(audit_id, int)
        duplicate = store.record_audit_event(
            "recycle.audit-test",
            subject="target",
            operation_id="op-audit",
            record_kind="recycle",
            record_id="target",
            actor_reference="alice",
            permission_reference="recycle.change",
            principal_reference="alice",
            allowed=True,
            payload={"a": [1, 2.5], "b": 2},
        )
        assert duplicate is None
        second_id = store.record_audit_event(
            "recycle.audit-test",
            subject="target",
            operation_id="op-audit",
            record_kind="recycle",
            record_id="target",
            actor_reference="bob",
            permission_reference="recycle.change",
            principal_reference="bob",
            allowed=False,
            payload={"denied": True},
        )
        assert isinstance(second_id, int) and second_id != audit_id
        with store.session_factory() as session:
            events = session.execute(
                select(audit_events).where(
                    audit_events.c.event == "recycle.audit-test"
                )
            ).mappings().all()
            assert len(events) == 2
            assert {row["actor_reference"] for row in events} == {"alice", "bob"}
            assert all(row["content_hash"] for row in events)
            references = session.execute(
                select(permission_references)
                .where(
                    permission_references.c.audit_event_id.in_(
                        [audit_id, second_id]
                    )
                )
                .order_by(permission_references.c.id)
            ).mappings().all()
            assert len(references) == 2
            assert references[0]["principal_reference"] == "alice"
            assert references[0]["permission_reference"] == "recycle.change"
            assert references[0]["allowed"] is True
            assert references[1]["allowed"] is False
    finally:
        engine.dispose()


def test_recycle_audit_write_is_transactional_and_records_principal(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    recycle = RecycleBin(settings, store, None)
    payload = _simple_recycle("audit-key", created_at=11)
    principal = Principal(
        username="alice",
        uid=1001,
        auth_method="h800-ssh",
        is_admin=True,
    )
    try:
        audit = recycle._audit_request(
            "recycle.trash",
            "audit-key",
            action="trash",
            episodes=[0],
            revision=2,
            principal=principal,
        )
        recycle._put_record("audit-key", payload, audit=audit)
        with store.session_factory() as session:
            event = session.execute(
                select(audit_events).where(
                    audit_events.c.event == "recycle.trash"
                )
            ).mappings().one()
            assert event["subject"] == "audit-key"
            assert event["record_kind"] == "recycle"
            assert event["record_id"] == "audit-key"
            assert event["actor_reference"] == "alice"
            assert event["permission_reference"] == "recycle.change"
            assert event["payload"]["auth_method"] == "h800-ssh"
            assert event["payload"]["uid"] == 1001
            assert event["payload"]["is_admin"] is True
            reference = session.execute(
                select(permission_references).where(
                    permission_references.c.audit_event_id == event["id"]
                )
            ).mappings().one()
            assert reference["principal_reference"] == "alice"
            assert reference["allowed"] is True

        with pytest.raises((TypeError, ValueError)):
            recycle._put_record(
                "rollback-key",
                _simple_recycle("rollback-key", created_at=12),
                audit={
                    "event": "recycle.bad-audit",
                    "subject": "rollback-key",
                    "payload": {"bad": float("nan")},
                },
            )
        with pytest.raises(DomainError) as missing:
            store.get("recycle", "rollback-key")
        assert missing.value.code == 404
        with store.session_factory() as session:
            assert session.execute(
                select(func.count())
                .select_from(audit_events)
                .where(audit_events.c.event == "recycle.bad-audit")
            ).scalar_one() == 0
    finally:
        engine.dispose()


def test_lifecycle_blocks_delete_while_operation_is_active(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    initial = {
        "id": "locked-key",
        "created_at": 1,
        "revision": 1,
        "entries": {},
        "operation": {
            "id": "op-locked",
            "state": "pending",
            "episodes": [0],
        },
    }
    try:
        store.put("recycle", "locked-key", initial)
        with pytest.raises(DomainError) as blocked:
            store.delete("recycle", "locked-key")
        assert blocked.value.code == 409
        assert digest(store.get("recycle", "locked-key")) == digest(initial)

        completed = {
            **initial,
            "revision": 2,
            "entries": {"0": {"episode": 0, "deleted_at": 1}},
            "operation": {
                **initial["operation"],
                "state": "completed",
                "remaining_episodes": 0,
                "deleted_frames": 4,
            },
        }
        store.put("recycle", "locked-key", completed)
        store.delete("recycle", "locked-key")
        with store.session_factory() as session:
            assert session.execute(
                select(func.count()).select_from(recycle_records)
            ).scalar_one() == 0
            assert session.execute(
                select(func.count()).select_from(recycle_entries)
            ).scalar_one() == 0
            assert session.execute(
                select(func.count()).select_from(recycle_operations)
            ).scalar_one() == 0
            assert session.execute(
                select(storage_operations.c.state).where(
                    storage_operations.c.id == "op-locked"
                )
            ).scalar_one() == "COMPLETED"
    finally:
        engine.dispose()


def test_lifecycle_rejects_stale_operation_writes_but_allows_row_updates(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    initial = {
        "id": "stale-key",
        "created_at": 1,
        "revision": 1,
        "entries": {},
        "operation": {
            "id": "op-stale",
            "state": "pending",
            "episodes": [0],
        },
    }
    running = {
        **initial,
        "operation": {**initial["operation"], "state": "running"},
    }
    completed = {
        **initial,
        "revision": 2,
        "entries": {"0": {"episode": 0, "deleted_at": 1}},
        "operation": {
            **initial["operation"],
            "state": "completed",
            "remaining_episodes": 0,
            "deleted_frames": 4,
        },
    }
    try:
        store.put("recycle", "stale-key", initial)
        store.put("recycle", "stale-key", running)
        store.put("recycle", "stale-key", completed)
        with pytest.raises(DomainError) as stale:
            store.put(
                "recycle",
                "stale-key",
                {
                    **running,
                    "revision": 2,
                },
            )
        assert stale.value.code == 409
        assert store.get("recycle", "stale-key")["operation"]["state"] == "completed"

        later_row_update = {
            **completed,
            "revision": 3,
            "entries": {
                **completed["entries"],
                "1": {"episode": 1, "deleted_at": 2},
            },
        }
        store.put("recycle", "stale-key", later_row_update)
        restored = store.get("recycle", "stale-key")
        assert digest(restored) == digest(later_row_update)
        with store.session_factory() as session:
            row = session.execute(
                select(storage_operations).where(
                    storage_operations.c.id == "op-stale"
                )
            ).mappings().one()
            assert row["state"] == "COMPLETED"
            assert row["version"] == 3
    finally:
        engine.dispose()


def test_recycle_poll_receipts_updates_intent_and_ignores_stale_receipts(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    recycle = RecycleBin(settings, store, None)
    initial = {
        "id": "receipt-key",
        "dataset_path": "/data/example/datasets/sim/receipt",
        "entries": {"0": {"episode": 0, "deleted_at": 1}},
        "revision": 1,
        "created_at": 1,
        "operation": {
            "id": "op-receipt",
            "state": "pending",
            "episodes": [0],
            "entries_before": {"0": {"episode": 0, "deleted_at": 1}},
        },
    }
    receipt_dir = recycle.receipt_dir
    receipt_dir.mkdir(parents=True, exist_ok=True)
    receipt_path = receipt_dir / "op-receipt.json"
    try:
        store.put("recycle", "receipt-key", initial)
        running = {
            **initial,
            "operation": {**initial["operation"], "state": "running"},
        }
        atomic_json(
            receipt_path,
            {"kind": "recycle", "key": "receipt-key", "record": running},
        )
        assert recycle.poll_receipts() == 1
        assert store.get("recycle", "receipt-key")["operation"]["state"] == "running"

        atomic_json(
            receipt_path,
            {"kind": "recycle", "key": "receipt-key", "record": initial},
        )
        assert recycle.poll_receipts() == 0
        assert not receipt_path.exists()
        assert store.get("recycle", "receipt-key")["operation"]["state"] == "running"

        completed = {
            **initial,
            "revision": 2,
            "entries": {},
            "operation": {
                **initial["operation"],
                "state": "completed",
                "remaining_episodes": 0,
                "deleted_frames": 4,
            },
        }
        atomic_json(
            receipt_path,
            {"kind": "recycle", "key": "receipt-key", "record": completed},
        )
        assert recycle.poll_receipts() == 1
        assert not receipt_path.exists()
        assert store.get("recycle", "receipt-key")["operation"]["state"] == "completed"

        atomic_json(
            receipt_path,
            {
                "kind": "recycle",
                "key": "receipt-key",
                "record": {
                    **completed,
                    "revision": 1,
                    "operation": {**completed["operation"], "state": "failed"},
                },
            },
        )
        assert recycle.poll_receipts() == 0
        assert not receipt_path.exists()
        with store.session_factory() as session:
            row = session.execute(
                select(storage_operations).where(
                    storage_operations.c.id == "op-receipt"
                )
            ).mappings().one()
            assert row["state"] == "COMPLETED"
            assert row["version"] == 3
            assert row["expected_generation"] == 2
            assert row["result"] == {
                "revision": 2,
                "remaining_episodes": 0,
                "deleted_frames": 4,
            }
            assert session.execute(
                select(func.count())
                .select_from(storage_operation_receipts)
                .where(
                    storage_operation_receipts.c.operation_id == "op-receipt"
                )
            ).scalar_one() == 2
            assert store.get("recycle", "receipt-key")["operation"]["state"] == "completed"
    finally:
        engine.dispose()


def test_lifecycle_migration_columns_indexes_and_downgrade_upgrade():
    root = Path(__file__).resolve().parents[1]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option(
        "script_location", str(root / "pipeline/server/postgres/migrations")
    )
    config.set_main_option("sqlalchemy.url", TEST_DATABASE_URL.replace("%", "%%"))
    engine = create_engine(TEST_DATABASE_URL)
    new_tables = [
        "recycle_records",
        "recycle_entries",
        "recycle_cleanup_history",
        "recycle_operations",
        "recycle_operation_episodes",
        "recycle_operation_entries",
        "storage_operation_receipts",
        "permission_references",
    ]
    audit_columns = {
        "operation_id",
        "record_kind",
        "record_id",
        "actor_reference",
        "permission_reference",
        "content_hash",
    }
    try:
        command.downgrade(config, "a7e4c9b2d6f1")
        inspector = inspect(engine)
        assert not any(inspector.has_table(name) for name in new_tables)
        assert "version" not in {
            column["name"]
            for column in inspector.get_columns("storage_operations")
        }
        assert not (
            audit_columns
            & {
                column["name"]
                for column in inspector.get_columns("audit_events")
            }
        )

        command.upgrade(config, "head")
        inspector = inspect(engine)
        for name in new_tables:
            assert inspector.has_table(name)
            assert {
                column["name"] for column in inspector.get_columns(name)
            } == {column.name for column in metadata.tables[name].columns}
            model_indexes = {
                index.name for index in metadata.tables[name].indexes
            }
            database_indexes = {
                index["name"]
                for index in inspector.get_indexes(name)
                if not index.get("duplicates_constraint")
            }
            assert database_indexes == model_indexes
            model_uniques = {
                constraint.name
                for constraint in metadata.tables[name].constraints
                if constraint.__class__.__name__ == "UniqueConstraint"
                and constraint.name
            }
            database_uniques = {
                constraint["name"]
                for constraint in inspector.get_unique_constraints(name)
            }
            assert database_uniques == model_uniques

        for name in ("storage_operations", "audit_events"):
            assert {
                column["name"] for column in inspector.get_columns(name)
            } == {column.name for column in metadata.tables[name].columns}
            model_indexes = {
                index.name for index in metadata.tables[name].indexes
            }
            database_indexes = {
                index["name"]
                for index in inspector.get_indexes(name)
                if not index.get("duplicates_constraint")
            }
            assert database_indexes == model_indexes
            model_uniques = {
                constraint.name
                for constraint in metadata.tables[name].constraints
                if constraint.__class__.__name__ == "UniqueConstraint"
                and constraint.name
            }
            database_uniques = {
                constraint["name"]
                for constraint in inspector.get_unique_constraints(name)
            }
            assert database_uniques == model_uniques
    finally:
        command.upgrade(config, "head")
        engine.dispose()
