import os
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, delete, func, select, update

from pipeline.server.app import create_app
from pipeline.server.postgres.database import make_engine, make_session_factory
from pipeline.server.postgres.migration import (
    backfill_task_domain,
    export_json,
    import_json,
    verify_state,
)
from pipeline.server.postgres.models import (
    assets,
    audit_events,
    metadata,
    state_records,
    task_events,
    task_inputs,
    task_lineage,
    task_outputs,
    task_partial_results,
    task_records,
    work_items,
)
from pipeline.server.postgres.task_domain import deserialize_task_row
from pipeline.server.postgres.testguard import (
    assert_isolated_test_database,
    truncate_isolated_test_database,
)
from pipeline.shared.core import DomainError, Store, digest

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
    from pipeline.server.postgres.store import PostgresStore

    return PostgresStore(settings, make_session_factory(engine)), engine


def _job_payload(identifier="job-1", **overrides):
    payload = {
        "id": identifier,
        "state": "QUEUED",
        "created_at": 10,
        "robot_type": "sim",
        "operation": "convert",
        "dataset_name": "drawer",
        "dataset_path": "/data/staging/drawer",
        "work_path": "/data/staging/work",
        "upload_ids": ["upload-a", "upload-b"],
        "source_job_ids": ["source-job"],
        "key": "dedup-key-1",
        "instruction": "fold the cloth",
        "profile": {"robot_type": "sim", "output_fps": 50},
        "episode_diagnostics": [
            {
                "episode_index": 0,
                "upload_id": "upload-a",
                "passed": True,
                "error": None,
            },
            {
                "episode_index": 1,
                "upload_id": "upload-a",
                "passed": False,
                "error": "alignment mismatch",
            },
        ],
        "dynamic_extension": {"nested": [1, 2, 3], "label": "keep-me"},
    }
    payload.update(overrides)
    return payload


def test_task_domain_is_authoritative_with_relations_and_lossless_payload(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    payload = _job_payload()
    try:
        store.put("job", "job-1", payload)
        restored = store.get("job", "job-1")
        assert digest(restored) == digest(payload)
        assert type(restored["created_at"]) is int

        with store.session_factory() as session:
            row = session.execute(
                select(task_records).where(task_records.c.id == "job-1")
            ).mappings().one()
            assert row["robot_type"] == "sim"
            assert row["operation"] == "convert"
            assert row["dedup_key"] == "dedup-key-1"
            assert row["dataset_path"] == "/data/staging/drawer"
            assert row["extra_payload"]["dynamic_extension"] == payload[
                "dynamic_extension"
            ]
            assert row["payload_fields"] == list(payload.keys())
            inputs = {
                (item.input_kind, item.input_id, item.role)
                for item in session.execute(select(task_inputs)).all()
            }
            assert inputs == {
                ("upload", "upload-a", "upload"),
                ("upload", "upload-b", "upload"),
                ("job", "source-job", "source_job"),
            }
            lineage = {
                (item.parent_kind, item.parent_id, item.relation)
                for item in session.execute(select(task_lineage)).all()
            }
            assert lineage == {
                ("upload", "upload-a", "source_upload"),
                ("upload", "upload-b", "source_upload"),
                ("job", "source-job", "source_job"),
            }
            outputs = {
                (item.role, item.status)
                for item in session.execute(select(task_outputs)).all()
            }
            assert outputs == {
                ("dataset", "PENDING"),
                ("work_dir", "PENDING"),
            }
            assert session.execute(select(func.count()).select_from(assets)).scalar_one() == 2
            partials = {
                item.item_key: item.status
                for item in session.execute(select(task_partial_results)).all()
            }
            assert partials == {
                "episode:upload-a:0": "SUCCEEDED",
                "episode:upload-a:1": "FAILED",
            }
            events = session.execute(
                select(task_events).where(task_events.c.task_id == "job-1")
            ).all()
            assert len(events) == 1
            assert events[0].event == "created"
            assert events[0].state == "QUEUED"

        claimed = store.claim_work("job")
        assert claimed is not None
        record, attempt_id = claimed
        assert record["state"] == "RUNNING"
        updated = dict(record)
        updated["stage"] = "converting"
        updated["episode_diagnostics"] = [
            {
                "episode_index": 0,
                "upload_id": "upload-a",
                "passed": True,
                "error": None,
            },
            {
                "episode_index": 1,
                "upload_id": "upload-a",
                "passed": True,
                "error": None,
            },
        ]
        with store.bind_attempt(attempt_id):
            store.put("job", "job-1", updated)
        store.finish_attempt(attempt_id)

        with store.session_factory() as session:
            rows = session.execute(
                select(task_partial_results).order_by(
                    task_partial_results.c.attempt_id,
                    task_partial_results.c.item_key,
                )
            ).all()
            assert [(row.attempt_id, row.item_key, row.status) for row in rows] == [
                ("", "episode:upload-a:0", "SUCCEEDED"),
                ("", "episode:upload-a:1", "FAILED"),
                (attempt_id, "episode:upload-a:0", "SUCCEEDED"),
                (attempt_id, "episode:upload-a:1", "SUCCEEDED"),
            ]
            attempt_events = session.execute(
                select(task_events)
                .where(task_events.c.attempt_id == attempt_id)
                .order_by(task_events.c.id)
            ).all()
            assert attempt_events
            assert {event.attempt_id for event in attempt_events} == {attempt_id}

        store.delete("job", "job-1")
        with store.session_factory() as session:
            for table in (
                task_records,
                task_inputs,
                task_lineage,
                task_outputs,
                task_partial_results,
                task_events,
            ):
                assert (
                    session.execute(select(func.count()).select_from(table)).scalar_one()
                    == 0
                )
            assert (
                session.execute(select(func.count()).select_from(assets)).scalar_one()
                == 0
            )
    finally:
        engine.dispose()


def test_trim_execution_snapshot_round_trips_through_task_domain(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    execution = {
        "version": 1,
        "mode": "trim_idle_frames",
        "provider": "arx_direct_teaching",
        "provider_version": 1,
        "target_format": "v3.0",
        "policy": {
            "feature": "observation.state",
            "thresholds": [0.02, 0.02],
            "fps": 30,
            "remove_fully_static": False,
        },
        "tool": {"letools": "fixed", "encoding": "libx264-yuv420p"},
    }
    payload = _job_payload("job-pretrim", trim_execution=execution)
    try:
        store.put("job", "job-pretrim", payload)
        restored = store.get("job", "job-pretrim")
        assert restored["trim_execution"] == execution
        claimed = store.claim_work("job")
        assert claimed is not None
        record, attempt_id = claimed
        updated = dict(record)
        updated["trim_execution"] = {
            **execution,
            "policy": {**execution["policy"], "thresholds": [0.03, 0.04]},
        }
        with store.bind_attempt(attempt_id):
            store.put("job", "job-pretrim", updated)
        store.finish_attempt(attempt_id)
        assert (
            store.get("job", "job-pretrim")["trim_execution"]
            == updated["trim_execution"]
        )
    finally:
        engine.dispose()


def test_task_queries_filters_counts_and_order_use_normalized_columns(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "queued-old",
            _job_payload(
                "queued-old",
                created_at=1,
                custom_tag="alpha",
                dynamic_extension={"kind": "old"},
                upload_ids=["upload-old"],
                source_job_ids=[],
            ),
        )
        store.put(
            "job",
            "queued-new",
            _job_payload(
                "queued-new",
                created_at=2,
                custom_tag="beta",
                dynamic_extension={"kind": "new"},
                upload_ids=["upload-new"],
                source_job_ids=[],
            ),
        )
        store.put(
            "job",
            "done",
            _job_payload(
                "done",
                state="COMPLETED",
                created_at=3,
                custom_tag="alpha",
                dynamic_extension={"kind": "done"},
                upload_ids=["upload-done"],
                source_job_ids=[],
            ),
        )
        assert [row["id"] for row in store.all("job")] == [
            "done",
            "queued-new",
            "queued-old",
        ]
        assert [
            row["id"]
            for row in store.query_records(
                "job", states={"QUEUED"}, limit=1, with_ids=True
            )
        ] == ["queued-new"]
        assert [
            row["id"]
            for row in store.query_records(
                "job", exclude_states={"COMPLETED"}
            )
        ] == ["queued-new", "queued-old"]
        assert [
            row["id"]
            for row in store.query_records(
                "job", equals={"custom_tag": "alpha"}
            )
        ] == ["done", "queued-old"]
        assert [
            row["id"]
            for row in store.query_records(
                "job", equals={"operation": "convert", "key": "dedup-key-1"}
            )
        ] == ["done", "queued-new", "queued-old"]
        assert store.count_by("job", "state") == {
            "COMPLETED": 1,
            "QUEUED": 2,
        }
        assert store.count_by("job", "custom_tag") == {
            "alpha": 2,
            "beta": 1,
        }
        assert store.kinds() == ["job"]
        assert store.counts() == {"job": 3}
        assert [
            row["id"]
            for row in store.query_records(
                "job", states={"QUEUED"}, equals={"key": "dedup-key-1"}
            )
        ] == ["queued-new", "queued-old"]
    finally:
        engine.dispose()


def test_query_records_since_filters_tasks_and_generic_records_in_sql(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "old-open",
            _job_payload("old-open", created_at=100, state="QUEUED"),
        )
        store.put(
            "job",
            "recent-open",
            _job_payload("recent-open", created_at=400, state="QUEUED"),
        )
        store.put(
            "job",
            "finished-recent",
            _job_payload(
                "finished-recent",
                created_at=1,
                finished_at=500,
                state="COMPLETED",
            ),
        )
        assert [
            row["id"] for row in store.query_records("job", since=300)
        ] == ["recent-open", "finished-recent"]
        assert [
            row["id"]
            for row in store.query_records(
                "job", states={"COMPLETED"}, since=600
            )
        ] == []

        store.put("note", "old-note", {"created_at": 100, "finished_at": 200})
        store.put("note", "recent-note", {"created_at": 400})
        store.put(
            "note",
            "recent-fallback",
            {"created_at": 450, "finished_at": "legacy-text"},
        )
        assert [
            row.get("id") for row in store.query_records("note", since=300)
        ] == [None, None]
        assert [
            row["created_at"] for row in store.query_records("note", since=300)
        ] == [450, 400]
        for invalid in (float("nan"), float("inf"), "300", True):
            with pytest.raises(DomainError):
                store.query_records("job", since=invalid)
    finally:
        engine.dispose()


def test_query_records_numeric_filters_on_tasks_and_generic_records(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "small",
            _job_payload("small", created_at=100, state="QUEUED"),
        )
        store.put(
            "job",
            "large",
            _job_payload("large", created_at=300, state="COMPLETED"),
        )
        assert [
            row["id"]
            for row in store.query_records(
                "job", number_gte={"created_at": 200}
            )
        ] == ["large"]
        assert [
            row["id"]
            for row in store.query_records(
                "job", number_lt={"created_at": 200}
            )
        ] == ["small"]

        store.put(
            "note",
            "numeric",
            {"created_at": 1, "metric": 12.5},
        )
        store.put(
            "note",
            "bool",
            {"created_at": 2, "metric": True},
        )
        store.put(
            "note",
            "missing",
            {"created_at": 3},
        )
        store.put(
            "note",
            "string",
            {"created_at": 4, "metric": "12.5"},
        )
        assert [
            row["created_at"]
            for row in store.query_records(
                "note", number_gte={"metric": 10}
            )
        ] == [1]
        assert [
            row["created_at"]
            for row in store.query_records(
                "note", number_lt={"metric": 20}
            )
        ] == [1]
        assert [
            row["created_at"]
            for row in store.query_records(
                "note", non_numeric={"metric"}
            )
        ] == [4, 3, 2]
    finally:
        engine.dispose()


def test_task_numeric_filters_are_applied_before_sql_limit(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "new-low",
            _job_payload(
                "new-low",
                created_at=500,
                state="CONVERTED",
                episode_count=1,
                metric=5,
            ),
        )
        store.put(
            "job",
            "old-high",
            _job_payload(
                "old-high",
                created_at=100,
                state="CONVERTED",
                episode_count=10,
                metric=50,
            ),
        )
        store.put(
            "job",
            "new-bool",
            _job_payload(
                "new-bool",
                created_at=400,
                state="CONVERTED",
                episode_count=True,
                metric=True,
            ),
        )
        store.put(
            "job",
            "new-string",
            _job_payload(
                "new-string",
                created_at=300,
                state="CONVERTED",
                episode_count="10",
                metric="50",
            ),
        )

        assert [
            row["id"]
            for row in store.query_records(
                "job",
                states={"CONVERTED"},
                number_gte={"episode_count": 5},
                limit=1,
            )
        ] == ["old-high"]
        assert [
            row["id"]
            for row in store.query_records(
                "job",
                states={"CONVERTED"},
                number_lt={"episode_count": 2},
            )
        ] == ["new-low"]
        assert [
            row["id"]
            for row in store.query_records(
                "job",
                states={"CONVERTED"},
                non_numeric={"episode_count"},
            )
        ] == ["new-bool", "new-string"]

        assert [
            row["id"]
            for row in store.query_records(
                "job",
                states={"CONVERTED"},
                number_gte={"metric": 10},
                limit=1,
            )
        ] == ["old-high"]
        assert [
            row["id"]
            for row in store.query_records(
                "job",
                states={"CONVERTED"},
                non_numeric={"metric"},
            )
        ] == ["new-bool", "new-string"]
    finally:
        engine.dispose()


def test_backfill_import_export_and_verify_are_lossless(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    job = _job_payload("legacy-job")
    child = {
        "id": "legacy-check",
        "job_id": "legacy-job",
        "state": "QUEUED",
        "created_at": 11,
        "checks": ["doctor"],
    }
    source.put("job", "legacy-job", job)
    source.put("check", "legacy-check", child)
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert(),
                [
                    {
                        "kind": "job",
                        "record_id": "legacy-job",
                        "payload": job,
                        "created_at": 10,
                        "content_hash": digest(job),
                        "version": 3,
                    },
                    {
                        "kind": "check",
                        "record_id": "legacy-check",
                        "payload": child,
                        "created_at": 11,
                        "content_hash": digest(child),
                        "version": 2,
                    },
                ],
            )
    finally:
        engine.dispose()

    first = backfill_task_domain(settings)
    assert first["ok"] is True
    assert first["records"] == 2
    assert first["tasks"] == 2
    assert first["by_kind"] == {"check": 1, "job": 1}
    assert first["inputs"] >= 3
    assert first["outputs"] == 2
    assert first["partials"]["by_status"] == {"FAILED": 1, "SUCCEEDED": 1}
    assert first["dynamic_field_counts"]["dynamic_extension"] == 1
    second = backfill_task_domain(settings)
    assert second["tasks"] == 2

    verified = verify_state(settings, source_root)
    assert verified["ok"] is True
    assert verified["task_domain"]["compat_projection_mismatches"] == []
    assert verified["task_domain"]["tasks"] == 2

    export_dir = tmp_path / "export"
    exported = export_json(settings, export_dir)
    assert exported["ok"] is True
    assert exported["kinds"] == {"check": 1, "job": 1}
    exported_store = Store(export_dir)
    assert digest(exported_store.get("job", "legacy-job")) == digest(job)
    assert digest(exported_store.get("check", "legacy-check")) == digest(child)

    store, store_engine = _store(settings)
    try:
        with store_engine.begin() as connection:
            connection.execute(
                update(task_records)
                .where(task_records.c.id == "legacy-job")
                .values(state="FAILED", content_hash="0" * 64)
            )
    finally:
        store_engine.dispose()
    tampered = verify_state(settings, source_root)
    assert tampered["ok"] is False
    assert ["job", "legacy-job"] in tampered["changed"]
    assert ["job", "legacy-job"] in tampered["task_domain"][
        "compat_projection_mismatches"
    ]

    with pytest.raises(DomainError) as error:
        export_json(settings, tmp_path / "blocked-export")
    assert error.value.code == 409

    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert().values(
                    kind="job",
                    record_id="compat-only",
                    payload=_job_payload("compat-only"),
                    created_at=12,
                    content_hash=digest(_job_payload("compat-only")),
                    version=1,
                )
            )
    finally:
        engine.dispose()
    repaired = backfill_task_domain(settings)
    assert repaired["tasks"] == 3
    assert repaired["compat_projection_mismatches"] == []


def test_import_json_syncs_task_domain_losslessly(settings_factory, tmp_path):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    job = _job_payload("imported-job")
    child = {
        "id": "imported-analysis",
        "job_id": "imported-job",
        "state": "QUEUED",
        "created_at": 12,
        "request": {"mode": "summary"},
    }
    source.put("job", "imported-job", job)
    source.put("analysis", "imported-analysis", child)

    imported = import_json(settings, source_root)
    assert imported["ok"] is True
    assert imported["task_domain"]["tasks"] == 2
    assert imported["task_domain"]["by_kind"] == {"analysis": 1, "job": 1}
    assert imported["task_domain"]["compat_projection_mismatches"] == []
    verified = verify_state(settings, source_root)
    assert verified["ok"] is True

    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            row = connection.execute(
                select(task_records).where(task_records.c.id == "imported-job")
            ).mappings().one()
        restored = deserialize_task_row(row)
        assert digest(restored) == digest(job)
        assert restored["dynamic_extension"] == job["dynamic_extension"]
        with engine.connect() as connection:
            child_row = connection.execute(
                select(task_records).where(
                    task_records.c.id == "imported-analysis"
                )
            ).mappings().one()
        assert child_row["robot_type"] == "sim"
    finally:
        engine.dispose()


def test_task_resume_repairs_children_and_work_item_idempotently(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    payload = _job_payload("queued-repair")
    source.put("job", "queued-repair", payload)

    imported = import_json(settings, source_root, batch_size=1)
    assert imported["ok"] is True
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            before = {
                table.name: connection.execute(
                    select(func.count()).select_from(table)
                ).scalar_one()
                for table in (
                    task_inputs,
                    task_lineage,
                    task_outputs,
                    task_partial_results,
                    task_events,
                    work_items,
                )
            }
        with engine.begin() as connection:
            connection.execute(
                delete(task_inputs).where(
                    task_inputs.c.task_kind == "job",
                    task_inputs.c.task_id == "queued-repair",
                )
            )
            connection.execute(
                delete(work_items).where(
                    work_items.c.kind == "job",
                    work_items.c.record_id == "queued-repair",
                )
            )
            connection.execute(
                audit_events.insert().values(
                    event="state.import",
                    subject=str(source_root.resolve()),
                    payload={
                        "source_fingerprint": digest(
                            [["job", "queued-repair", digest(payload)]]
                        ),
                        "status": "RUNNING",
                    },
                )
            )
    finally:
        engine.dispose()

    resumed = import_json(settings, source_root, batch_size=1)
    assert resumed["ok"] is True
    assert resumed["changed"] == 0
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            after = {
                table.name: connection.execute(
                    select(func.count()).select_from(table)
                ).scalar_one()
                for table in (
                    task_inputs,
                    task_lineage,
                    task_outputs,
                    task_partial_results,
                    task_events,
                    work_items,
                )
            }
            assert after == before
            assert connection.execute(
                select(work_items.c.state).where(
                    work_items.c.kind == "job",
                    work_items.c.record_id == "queued-repair",
                )
            ).scalar_one() == "QUEUED"
    finally:
        engine.dispose()
    assert verify_state(settings, source_root)["ok"] is True


def test_projector_scope_reads_tasks_from_normalized_table(settings_factory):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    store = app.state.ingest.store
    payload = {
        "id": "profile-job",
        "state": "CONVERTED",
        "created_at": 20,
        "dataset_name": "profile-job",
        "profile": {"robot_type": "sim"},
    }
    store.put("job", "profile-job", payload)
    store_engine = make_engine(settings)
    with store.session_factory() as session:
        assert (
            session.execute(
                select(task_records.c.robot_type).where(
                    task_records.c.id == "profile-job"
                )
            ).scalar_one()
            == "sim"
        )
        assert "robot_type" not in store.get("job", "profile-job")
    with store_engine.begin() as connection:
        connection.execute(
            delete(state_records).where(
                state_records.c.kind == "job",
                state_records.c.record_id == "profile-job",
            )
        )
    store_engine.dispose()
    scoped = app.state.projector._scope_rows({"sim"})
    assert "profile-job" in scoped["job"]
    assert scoped["job"]["profile-job"]["dataset_name"] == "profile-job"
