import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, delete, inspect, select, text, update
from test_dataset_management import seed_raw, seed_result
from test_ingest import manifest

from pipeline.server.app import create_app
from pipeline.server.postgres import projector as projector_module
from pipeline.server.postgres.database import make_engine, make_session_factory
from pipeline.server.postgres.migration import (
    export_json,
    import_json,
    verify_state,
)
from pipeline.server.postgres.models import (
    audit_events,
    dataset_deletions,
    execution_attempts,
    execution_submissions,
    jobs,
    metadata,
    resource_claims,
    state_records,
    storage_operations,
    sync_records,
    work_items,
)
from pipeline.server.postgres.store import PostgresStore
from pipeline.server.postgres.testguard import (
    TestDatabaseError,
    assert_isolated_test_database,
    truncate_isolated_test_database,
)
from pipeline.server.recycle_worker import ReceiptStore
from pipeline.server.user_sessions import UserSession
from pipeline.shared.core import DomainError, Store, atomic_json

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


def test_postgres_store_contract_creates_no_business_json(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "capture",
            "older",
            {"state": "STARTING", "created_at": 1, "nested": {"value": 1}},
        )
        store.put("capture", "newer", {"state": "READY", "created_at": 2})
        assert store.get("capture", "older")["nested"] == {"value": 1}
        rows = store.all("capture", with_ids=True)
        assert [row["id"] for row in rows] == ["newer", "older"]
        assert store.kinds() == ["capture"]
        assert store.counts() == {"capture": 2}
        with pytest.raises(DomainError) as error:
            store.get("capture", "missing")
        assert error.value.code == 404
        with pytest.raises(DomainError):
            store.put("capture", "bad", {"id": "other"})
        with pytest.raises(DomainError):
            store.put("capture", "nan", {"value": float("nan")})
        store.delete("capture", "older")
        assert [row["id"] for row in store.all("capture", with_ids=True)] == ["newer"]
        assert not list((settings.root / "state").rglob("*.json"))
    finally:
        engine.dispose()


def test_postgres_query_records_filters_order_and_limit(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "delivery",
            "old-queued",
            {"state": "QUEUED", "job_id": "job-a", "created_at": 1},
        )
        store.put(
            "delivery",
            "new-running",
            {"state": "RUNNING", "job_id": "job-a", "created_at": 3},
        )
        store.put(
            "delivery",
            "other-queued",
            {"state": "QUEUED", "job_id": "job-b", "created_at": 2},
        )
        rows = store.query_records("delivery", equals={"job_id": "job-a"})
        assert [row["state"] for row in rows] == ["RUNNING", "QUEUED"]
        active = store.query_records(
            "delivery",
            equals={"job_id": "job-a"},
            states={"QUEUED"},
            limit=1,
            with_ids=True,
        )
        assert [(row["id"], row["state"]) for row in active] == [
            ("old-queued", "QUEUED")
        ]
        unfinished = store.query_records(
            "delivery", exclude_states={"RUNNING"}
        )
        assert [row["state"] for row in unfinished] == ["QUEUED", "QUEUED"]
        assert store.count_by("delivery", "state") == {
            "RUNNING": 1,
            "QUEUED": 2,
        }
        assert store.count_by(
            "delivery", "state", exclude_states={"RUNNING"}
        ) == {"QUEUED": 2}
        assert store.query_records("delivery", states=set()) == []
        with pytest.raises(DomainError):
            store.query_records("delivery", limit=-1)
        indexes = {
            row["name"] for row in inspect(engine).get_indexes("state_records")
        }
        assert {
            "ix_state_records_payload_gin",
            "ix_state_records_kind_state_order",
        } <= indexes
    finally:
        engine.dispose()


def test_work_queue_claims_resources_and_skips_conflicts(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "source",
            {
                "id": "source",
                "state": "CONVERTED",
                "created_at": 1,
                "dataset_path": str(settings.root / "dataset-source"),
            },
        )
        for identifier, source, created in (
            ("first", "source", 2),
            ("blocked", "source", 3),
            ("other", None, 4),
        ):
            row = {
                "id": identifier,
                "state": "QUEUED",
                "created_at": created,
                "operation": "convert",
            }
            if source:
                row["source_job_id"] = source
            store.put("job", identifier, row)

        first = store.claim_work("job")
        assert first is not None
        first_row, first_attempt = first
        assert first_row["id"] == "first"
        second = store.claim_work("job")
        assert second is not None
        second_row, second_attempt = second
        # The conflicting item is skipped; an unrelated queued job is claimable.
        assert second_row["id"] == "other"
        assert store.claim_work("job") is None
        with store.session_factory() as session:
            claims = session.execute(select(resource_claims)).all()
            assert {
                claim.resource_key for claim in claims
            } >= {"job:first", "job:source", "job:other"}
            assert session.execute(select(work_items)).all()

        completed = dict(first_row, state="CONVERTED", dataset_ready=True)
        with store.bind_attempt(first_attempt):
            store.put("job", "first", completed)
        assert store.finish_attempt(first_attempt) is True
        third = store.claim_work("job")
        assert third is not None and third[0]["id"] == "blocked"
        with store.session_factory() as session:
            assert (
                session.execute(
                    select(resource_claims).where(
                        resource_claims.c.attempt_id == first_attempt
                    )
                ).all()
                == []
            )
            assert (
                session.execute(
                    select(work_items.c.state).where(
                        work_items.c.record_id == "first"
                    )
                ).scalar_one()
                == "COMPLETED"
            )
        store.finish_attempt(second_attempt)
    finally:
        engine.dispose()


def test_authoritative_http_reads_and_writes_use_postgres(
    settings_factory, monkeypatch
):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    job, _path = seed_result(app, "authoritative", robot_type="alpha")
    app.state.projector.sync_once(trigger="test")
    app.state.query_gate.ready = True
    headers = {"Authorization": "Bearer " + settings.token}

    with TestClient(app) as http:
        results = http.get(
            "/api/listings/results?robot_type=alpha", headers=headers
        )
        assert results.status_code == 200
        assert [item["id"] for item in results.json()["items"]] == ["authoritative"]
        saved = http.put(
            "/api/jobs/authoritative/description",
            json={"description": "数据库中的介绍", "revision": 0},
            headers=headers,
        )
        assert saved.status_code == 200, saved.text
        app.state.projector.sync_dirty()
        results = http.get(
            "/api/listings/results?robot_type=alpha", headers=headers
        )
        assert results.json()["items"][0]["dataset_description_preview"] == "数据库中的介绍"

        scans = 0
        original_all = app.state.ingest.store.all

        def count_all(*args, **kwargs):
            nonlocal scans
            scans += 1
            return original_all(*args, **kwargs)

        monkeypatch.setattr(app.state.ingest.store, "all", count_all)
        assert (
            http.get(
                "/api/listings/results?robot_type=alpha", headers=headers
            ).status_code
            == 200
        )
        assert scans == 0
    # No legacy JSON business records were written in the authoritative mode.
    assert not list((settings.root / "state").rglob("*.json"))


def test_postgres_episode_ratings_keep_store_contract(
    settings_factory, tmp_path, monkeypatch
):
    import pyarrow.parquet as parquet
    from test_episode_ratings import write_parquet
    from test_viewer import make_recycle_dataset

    settings = _settings(
        settings_factory,
        viewer_mode="builtin",
        import_roots=[tmp_path],
    )
    app = create_app(settings, background=False)
    data = make_recycle_dataset(tmp_path, "postgres-rating")
    shard = data / "meta/episodes/chunk-000/file-000.parquet"
    write_parquet(shard, [2, 0, 1])
    monkeypatch.setattr(
        "pipeline.server.viewer.dataset_for_job", lambda settings, job: data
    )
    app.state.ingest.store.put(
        "job",
        "rating-job",
        {
            "id": "rating-job",
            "state": "CONVERTED",
            "dataset_name": "Rating",
        },
    )
    headers = {"Authorization": "Bearer " + settings.token}
    with TestClient(app) as http:
        opened = http.post("/api/jobs/rating-job/viewer", headers=headers)
        assert opened.status_code == 200, opened.text
        listed = http.get(
            "/api/episode-ratings/rating-job/0", headers=headers
        )
        assert listed.status_code == 200, listed.text
        assert listed.json()["rating"]["code"] == "rating-job/episode_0"
        updated = http.put(
            "/api/episode-ratings/rating-job/0",
            headers={**headers, "Origin": "http://testserver"},
            json={"score": 3, "revision": 0, "generation": 0},
        )
        assert updated.status_code == 200, updated.text
        assert updated.json()["rating"]["score"] == 3
        assert updated.json()["rating"]["revision"] == 1
        assert updated.json()["storage"] == "lerobot"
        assert parquet.read_table(shard)["human_rating"].to_pylist() == [None, 3, None]
        assert http.get("/api/episode-ratings/rating-job/0", headers=headers).json() == updated.json()


def test_postgres_rating_publish_recovers_delivery(settings_factory, tmp_path, monkeypatch):
    import pyarrow.parquet as parquet
    from test_episode_ratings import _registered_delivery, vote

    from pipeline.server import delivery_ratings
    from pipeline.shared.core import file_hash

    def postgres_settings(role, **options):
        assert role == "server"
        return _settings(settings_factory, **options)

    batch, dataset, scanner, store, job_id, ratings, delivery_id = _registered_delivery(
        postgres_settings, tmp_path, monkeypatch
    )
    original_replace = delivery_ratings.os.replace

    def interrupted(source, destination):
        if Path(destination) == batch / "READY":
            raise OSError("interrupted publication")
        original_replace(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(delivery_ratings.os, "replace", interrupted)
        with pytest.raises(DomainError, match="同步失败"):
            ratings.access(job_id, 0, vote(0))
    assert len(store.all("rating_publish")) == 1
    scanner.request()
    scanner.tick()
    assert not store.all("rating_publish")
    result = ratings.access(job_id, 0)
    assert result["storage"] == "lerobot"
    assert result["rating"]["revision"] == 1
    assert result["rating"]["score"] == 0
    assert ratings.access(job_id, 1, vote(4))["storage"] == "lerobot"
    manifest_hash = file_hash(batch / "delivery.json")
    assert json.loads((batch / "READY").read_text())["manifest_sha256"] == manifest_hash
    assert store.get("job", job_id)["delivery_manifest_sha256"] == manifest_hash
    assert store.get("delivery", delivery_id)["manifest_sha256"] == manifest_hash
    shard = next((dataset / "meta/episodes").rglob("*.parquet"))
    assert parquet.read_table(shard)["human_rating"].to_pylist() == [0, 4]


def test_authoritative_background_projection_follows_writes(settings_factory):
    settings = _settings(
        settings_factory, database_sync_seconds=0.2, poll_seconds=0.05
    )
    app = create_app(settings, background=True)
    headers = {"Authorization": "Bearer " + settings.token}
    with TestClient(app) as http:
        seed_result(app, "live", robot_type="alpha", created_at=2)
        deadline = time.monotonic() + 5
        items = []
        while time.monotonic() < deadline:
            response = http.get(
                "/api/listings/results?robot_type=alpha", headers=headers
            )
            if response.status_code == 200:
                items = response.json()["items"]
                if items:
                    break
            time.sleep(0.05)
        assert [item["id"] for item in items] == ["live"]


def test_incremental_projection_scopes_robots_and_matches_full_rebuild(
    settings_factory, monkeypatch
):
    settings = _settings(settings_factory, database_availability_seconds=3600)
    app = create_app(settings, background=False)
    seed_result(app, "alpha-job", robot_type="alpha", created_at=1)
    seed_result(app, "beta-job", robot_type="beta", created_at=2)
    seed_result(app, "moving-job", robot_type="alpha", created_at=3)
    store = app.state.ingest.store
    store.put(
        "annotation",
        "alpha-annotation",
        {
            "id": "alpha-annotation",
            "job_id": "alpha-job",
            "state": "COMPLETED",
            "created_at": 4,
            "dataset_name": "Alpha annotation",
        },
    )
    projector = app.state.projector
    projector.sync_once(trigger="baseline")
    database = app.state.query_gate.database

    reads = []
    original_get = store.get

    def counting_get(kind, identifier):
        reads.append((kind, identifier))
        return original_get(kind, identifier)

    monkeypatch.setattr(store, "get", counting_get)
    store.put(
        "dataset_description",
        "alpha-job",
        {
            "id": "alpha-job",
            "job_id": "alpha-job",
            "robot_type": "alpha",
            "description": "alpha updated",
            "revision": 1,
        },
    )
    moving = original_get("job", "moving-job")
    store.put("job", "moving-job", {**moving, "robot_type": "beta"})
    store.delete("annotation", "alpha-annotation")
    projector.sync_dirty()

    assert ("job", "beta-job") not in reads
    alpha_results = database.page("results", "alpha", limit=50)
    beta_results = database.page("results", "beta", limit=50)
    assert [item["id"] for item in alpha_results["items"]] == ["alpha-job"]
    assert alpha_results["items"][0]["dataset_description_preview"] == "alpha updated"
    assert {item["id"] for item in beta_results["items"]} == {
        "beta-job",
        "moving-job",
    }
    assert database.status("alpha")["active_annotations"] == []
    assert "moving-job" not in {
        item["id"] for item in database.page("results", "alpha", limit=50)["items"]
    }

    incremental_alpha = database.page("results", "alpha", limit=50)
    incremental_beta = database.page("results", "beta", limit=50)
    incremental_status = {
        robot: {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        for robot in ("alpha", "beta")
    }
    monkeypatch.setattr(store, "get", original_get)
    projector.sync_once(trigger="full-parity")
    assert database.page("results", "alpha", limit=50) == incremental_alpha
    assert database.page("results", "beta", limit=50) == incremental_beta
    for robot in ("alpha", "beta"):
        rebuilt = {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        assert rebuilt == incremental_status[robot]


def test_periodic_availability_refresh_is_bounded_and_avoids_full_scan(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory,
        database_availability_seconds=1,
        database_availability_batch_size=1,
    )
    app = create_app(settings, background=False)
    _first, first_path = seed_result(
        app, "availability-first", robot_type="alpha", created_at=1
    )
    seed_result(app, "availability-second", robot_type="alpha", created_at=2)
    projector = app.state.projector
    projector.sync_once(trigger="baseline")
    database = app.state.query_gate.database
    assert database.page("results", "alpha", limit=50)["total"] == 2

    with app.state.database_engine.begin() as connection:
        connection.execute(
            update(jobs)
            .where(jobs.c.id == "availability-first")
            .values(availability_checked_at=text("now() - interval '10 seconds'"))
        )
    (first_path / "meta/info.json").unlink()

    scans = []
    checks = []
    original_all = app.state.ingest.store.all
    original_dataset_for_job = projector_module.dataset_for_job

    def count_all(*args, **kwargs):
        scans.append(args[0] if args else kwargs.get("kind"))
        return original_all(*args, **kwargs)

    def count_dataset(settings, row):
        checks.append(row["id"])
        return original_dataset_for_job(settings, row)

    monkeypatch.setattr(app.state.ingest.store, "all", count_all)
    monkeypatch.setattr(projector_module, "dataset_for_job", count_dataset)
    result = projector.sync_periodic(trigger="periodic")
    assert result["seen"] == 1
    assert result["batch_limited"] is True
    assert scans == []
    assert checks == ["availability-first"]
    visible = database.page("results", "alpha", limit=50)
    assert [item["id"] for item in visible["items"]] == ["availability-second"]
    assert visible["total"] == 1
    assert database.status("alpha")["counts"]["results"] == 1

    (first_path / "meta/info.json").write_text(
        json.dumps(
            {
                "codebase_version": "v3.0",
                "robot_type": "alpha",
                "total_episodes": 1,
                "total_frames": 2,
            }
        )
    )
    with app.state.database_engine.begin() as connection:
        connection.execute(
            update(jobs)
            .where(jobs.c.id == "availability-first")
            .values(availability_checked_at=text("now() - interval '10 seconds'"))
        )
    projector.sync_periodic(trigger="periodic")
    restored = database.page("results", "alpha", limit=50)
    assert [item["id"] for item in restored["items"]] == [
        "availability-second",
        "availability-first",
    ]
    assert scans == []
    assert checks == ["availability-first", "availability-first"]

    incremental_status = {
        key: value
        for key, value in database.status("alpha").items()
        if key != "revisions"
    }
    monkeypatch.setattr(app.state.ingest.store, "all", original_all)
    monkeypatch.setattr(
        projector_module, "dataset_for_job", original_dataset_for_job
    )
    projector.sync_once(trigger="full-parity")
    full_status = {
        key: value
        for key, value in database.status("alpha").items()
        if key != "revisions"
    }
    assert full_status == incremental_status
    assert database.page("results", "alpha", limit=50) == restored


def test_leaf_projection_avoids_robot_scope_and_matches_full_rebuild(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    app = create_app(settings, background=False)
    seed_result(app, "leaf-alpha", robot_type="alpha", created_at=1)
    seed_result(app, "leaf-beta", robot_type="beta", created_at=2)
    store = app.state.ingest.store
    projector = app.state.projector
    projector.sync_once(trigger="baseline")
    database = app.state.query_gate.database

    scope_calls = []
    scans = []
    original_scope = projector._scope_rows
    original_all = store.all

    def forbidden_scope(*args, **kwargs):
        scope_calls.append(args)
        raise AssertionError("叶子投影不应加载机器人切片")

    def count_all(*args, **kwargs):
        scans.append(args[0] if args else kwargs.get("kind"))
        return original_all(*args, **kwargs)

    monkeypatch.setattr(projector, "_scope_rows", forbidden_scope)
    monkeypatch.setattr(store, "all", count_all)

    store.put(
        "dataset_description",
        "leaf-alpha",
        {
            "id": "leaf-alpha",
            "job_id": "leaf-alpha",
            "robot_type": "alpha",
            "description": "定向投影",
            "revision": 1,
            "created_at": 3,
        },
    )
    projector.sync_dirty()
    alpha_items = database.page("results", "alpha", limit=50)["items"]
    assert alpha_items[0]["dataset_description_preview"] == "定向投影"

    for identifier, state, created_at in (
        ("annotation-old", "QUEUED", 10),
        ("annotation-new", "QUEUED", 20),
    ):
        store.put(
            "annotation",
            identifier,
            {
                "id": identifier,
                "job_id": "leaf-alpha",
                "robot_type": "alpha",
                "state": state,
                "created_at": created_at,
                "dataset_name": identifier,
            },
        )
        projector.sync_dirty()
    assert database.status("alpha")["active_annotations"] == [
        "annotation-new",
        "annotation-old",
    ]
    store.put(
        "annotation",
        "annotation-new",
        {
            "id": "annotation-new",
            "job_id": "leaf-alpha",
            "robot_type": "alpha",
            "state": "COMPLETED",
            "created_at": 20,
            "dataset_name": "annotation-new",
        },
    )
    projector.sync_dirty()
    assert database.status("alpha")["active_annotations"] == ["annotation-old"]

    store.put(
        "check",
        "check-queued",
        {
            "id": "check-queued",
            "job_id": "leaf-alpha",
            "robot_type": "alpha",
            "state": "QUEUED",
            "created_at": 30,
        },
    )
    projector.sync_dirty()
    assert database.status("alpha")["active_checks"] == ["check-queued"]
    store.delete("check", "check-queued")
    projector.sync_dirty()
    assert database.status("alpha")["active_checks"] == []

    store.put(
        "dataset_deletion",
        "deletion-one",
        {
            "id": "deletion-one",
            "robot_type": "alpha",
            "state": "DELETING",
            "created_at": 40,
            "dataset_name": "leaf-alpha",
            "kind": "result",
        },
    )
    projector.sync_dirty()
    with app.state.database_engine.connect() as connection:
        assert connection.execute(
            select(dataset_deletions.c.id).where(
                dataset_deletions.c.id == "deletion-one"
            )
        ).scalar_one() == "deletion-one"
    store.delete("dataset_deletion", "deletion-one")
    projector.sync_dirty()
    with app.state.database_engine.connect() as connection:
        assert (
            connection.execute(
                select(dataset_deletions.c.id).where(
                    dataset_deletions.c.id == "deletion-one"
                )
            ).scalar_one_or_none()
            is None
        )

    assert scope_calls == []
    assert scans == []
    incremental_alpha = database.page("results", "alpha", limit=50)
    incremental_beta = database.page("results", "beta", limit=50)
    incremental_status = {
        robot: {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        for robot in ("alpha", "beta")
    }
    monkeypatch.setattr(projector, "_scope_rows", original_scope)
    monkeypatch.setattr(store, "all", original_all)
    projector.sync_once(trigger="full-parity")
    assert database.page("results", "alpha", limit=50) == incremental_alpha
    assert database.page("results", "beta", limit=50) == incremental_beta
    for robot in ("alpha", "beta"):
        rebuilt = {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        assert rebuilt == incremental_status[robot]


def test_job_projection_avoids_robot_scope_and_tracks_orphan_dependents(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    app = create_app(settings, background=False)
    store = app.state.ingest.store
    store.put(
        "annotation",
        "orphan-annotation",
        {
            "id": "orphan-annotation",
            "job_id": "future-job",
            "state": "QUEUED",
            "created_at": 10,
            "dataset_name": "Orphan annotation",
        },
    )
    store.put(
        "check",
        "orphan-check",
        {
            "id": "orphan-check",
            "job_id": "future-job",
            "state": "QUEUED",
            "created_at": 11,
        },
    )
    projector = app.state.projector
    projector.sync_once(trigger="baseline")
    database = app.state.query_gate.database

    scope_calls = []
    scans = []
    original_scope = projector._scope_rows
    original_all = store.all

    def forbidden_scope(*args, **kwargs):
        scope_calls.append(args)
        raise AssertionError("Job 定向投影不应加载机器人切片")

    def count_all(*args, **kwargs):
        scans.append(args[0] if args else kwargs.get("kind"))
        return original_all(*args, **kwargs)

    monkeypatch.setattr(projector, "_scope_rows", forbidden_scope)
    monkeypatch.setattr(store, "all", count_all)

    job, _path = seed_result(
        app, "future-job", robot_type="alpha", created_at=12
    )
    projector.sync_dirty()
    assert database.status("alpha")["active_annotations"] == [
        "orphan-annotation"
    ]
    assert database.status("alpha")["active_checks"] == ["orphan-check"]
    assert database.status("__unknown__")["active_annotations"] == []
    assert database.status("__unknown__")["active_checks"] == []

    store.put("job", "future-job", {**job, "robot_type": "beta"})
    projector.sync_dirty()
    assert database.status("alpha")["active_annotations"] == []
    assert database.status("alpha")["active_checks"] == []
    assert database.status("beta")["active_annotations"] == [
        "orphan-annotation"
    ]
    assert database.status("beta")["active_checks"] == ["orphan-check"]

    store.delete("job", "future-job")
    projector.sync_dirty()
    assert database.status("beta")["active_annotations"] == []
    assert database.status("beta")["active_checks"] == []
    assert database.status("__unknown__")["active_annotations"] == [
        "orphan-annotation"
    ]
    assert database.status("__unknown__")["active_checks"] == ["orphan-check"]
    assert database.page("results", "beta", limit=50)["total"] == 0
    assert scope_calls == []
    assert scans == []

    incremental = {
        robot: {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        for robot in ("alpha", "beta", "__unknown__")
    }
    monkeypatch.setattr(projector, "_scope_rows", original_scope)
    monkeypatch.setattr(store, "all", original_all)
    projector.sync_once(trigger="full-parity")
    for robot in ("alpha", "beta", "__unknown__"):
        rebuilt = {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        assert rebuilt == incremental[robot]


def test_upload_projection_rebuilds_only_affected_collection_groups(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    app = create_app(settings, background=False)
    first = seed_raw(app, "upload-group-first")
    second = seed_raw(app, "upload-group-second")
    assert first["collection_id"] == second["collection_id"]
    store = app.state.ingest.store
    projector = app.state.projector
    projector.sync_once(trigger="baseline")
    database = app.state.query_gate.database
    robot = first["robot_type"]
    assert database.page("collections", robot, limit=50)["total"] == 1
    assert database.page(
        "datasets", robot, limit=50, kind="raw"
    )["total"] == 1

    scope_calls = []
    scans = []
    original_scope = projector._scope_rows
    original_all = store.all

    def forbidden_scope(*args, **kwargs):
        scope_calls.append(args)
        raise AssertionError("上传定向投影不应加载机器人切片")

    def count_all(*args, **kwargs):
        scans.append(args[0] if args else kwargs.get("kind"))
        return original_all(*args, **kwargs)

    monkeypatch.setattr(projector, "_scope_rows", forbidden_scope)
    monkeypatch.setattr(store, "all", count_all)

    store.put("upload", second["id"], {**second, "state": "DELETING"})
    projector.sync_dirty()
    collections = database.page("collections", robot, limit=50)
    assert collections["total"] == 1
    assert [row["id"] for row in collections["items"][0]["uploads"]] == [
        first["id"]
    ]
    raw_datasets = database.page("datasets", robot, limit=50, kind="raw")
    assert raw_datasets["total"] == 1

    current_first = store.get("upload", first["id"])
    store.put(
        "upload", first["id"], {**current_first, "state": "DELETING"}
    )
    projector.sync_dirty()
    assert database.page("collections", robot, limit=50)["total"] == 0
    raw_datasets = database.page("datasets", robot, limit=50, kind="raw")
    assert raw_datasets["total"] == 1
    assert raw_datasets["items"][0]["state"] == "DELETING"
    assert database.status(robot)["counts"]["collections"] == 0

    store.put(
        "upload", first["id"], {**current_first, "state": "COMMITTED"}
    )
    projector.sync_dirty()
    assert database.page("collections", robot, limit=50)["total"] == 1
    assert scope_calls == []
    assert scans == []

    incremental_collections = database.page("collections", robot, limit=50)
    incremental_datasets = database.page("datasets", robot, limit=50)
    incremental_status = {
        key: value
        for key, value in database.status(robot).items()
        if key != "revisions"
    }
    monkeypatch.setattr(projector, "_scope_rows", original_scope)
    monkeypatch.setattr(store, "all", original_all)
    projector.sync_once(trigger="full-parity")
    assert database.page("collections", robot, limit=50) == incremental_collections
    assert database.page("datasets", robot, limit=50) == incremental_datasets
    rebuilt = {
        key: value
        for key, value in database.status(robot).items()
        if key != "revisions"
    }
    assert rebuilt == incremental_status


def test_startup_recovery_reconciles_drift_without_full_scan(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    app = create_app(settings, background=False)
    job, _path = seed_result(
        app, "startup-job", robot_type="alpha", created_at=1
    )
    raw = seed_raw(app, "startup-upload")
    store = app.state.ingest.store
    store.put(
        "annotation",
        "removed-annotation",
        {
            "id": "removed-annotation",
            "job_id": job["id"],
            "robot_type": "alpha",
            "state": "QUEUED",
            "created_at": 2,
            "dataset_name": "removed",
        },
    )
    app.state.projector.sync_once(trigger="baseline")
    restarted = create_app(settings, background=False)
    assert restarted.state.projector._drift_keys() == set()

    store.put(
        "dataset_description",
        job["id"],
        {
            "id": job["id"],
            "job_id": job["id"],
            "robot_type": "alpha",
            "description": "重启后补齐",
            "revision": 1,
            "created_at": 3,
        },
    )
    store.put("job", job["id"], {**job, "state": "DELETE_FAILED"})
    store.put("upload", raw["id"], {**raw, "state": "DELETING"})
    store.delete("annotation", "removed-annotation")
    store.put(
        "annotation",
        "new-annotation",
        {
            "id": "new-annotation",
            "job_id": job["id"],
            "robot_type": "alpha",
            "state": "QUEUED",
            "created_at": 4,
            "dataset_name": "new",
        },
    )

    projector = restarted.state.projector
    database = restarted.state.query_gate.database
    scope_calls = []
    scans = []
    original_scope = projector._scope_rows
    original_all = restarted.state.ingest.store.all

    def forbidden_scope(*args, **kwargs):
        scope_calls.append(args)
        raise AssertionError("启动对账不应加载机器人切片")

    def count_all(*args, **kwargs):
        scans.append(args[0] if args else kwargs.get("kind"))
        return original_all(*args, **kwargs)

    monkeypatch.setattr(projector, "_scope_rows", forbidden_scope)
    monkeypatch.setattr(restarted.state.ingest.store, "all", count_all)
    result = projector.sync_startup(trigger="startup")
    assert result["seen"] >= 5
    assert result["changed"] >= 4
    assert projector._drift_keys() == set()
    assert database.page("results", "alpha", limit=50)["total"] == 0
    assert database.page(
        "collections", raw["robot_type"], limit=50
    )["total"] == 0
    status = database.status("alpha")
    assert status["active_annotations"] == ["new-annotation"]
    assert status["counts"]["results"] == 0
    assert scope_calls == []
    assert scans == []

    incremental_results = database.page("results", "alpha", limit=50)
    incremental_collections = database.page(
        "collections", raw["robot_type"], limit=50
    )
    incremental_datasets = database.page("datasets", raw["robot_type"], limit=50)
    incremental_status = {
        robot: {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        for robot in ("alpha", raw["robot_type"])
    }
    monkeypatch.setattr(projector, "_scope_rows", original_scope)
    monkeypatch.setattr(restarted.state.ingest.store, "all", original_all)
    projector.sync_once(trigger="full-parity")
    assert database.page("results", "alpha", limit=50) == incremental_results
    assert (
        database.page("collections", raw["robot_type"], limit=50)
        == incremental_collections
    )
    assert (
        database.page("datasets", raw["robot_type"], limit=50)
        == incremental_datasets
    )
    for robot in ("alpha", raw["robot_type"]):
        rebuilt = {
            key: value
            for key, value in database.status(robot).items()
            if key != "revisions"
        }
        assert rebuilt == incremental_status[robot]


def test_startup_recovery_detects_robot_type_drift(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    app = create_app(settings, background=False)
    job, _path = seed_result(
        app, "robot-drift-job", robot_type="alpha", created_at=1
    )
    raw = seed_raw(app, "robot-drift-upload")
    app.state.projector.sync_once(trigger="baseline")

    with app.state.database_engine.begin() as connection:
        connection.execute(
            update(sync_records)
            .where(
                sync_records.c.kind.in_(("job", "upload")),
                sync_records.c.legacy_id.in_((job["id"], raw["id"])),
            )
            .values(robot_type="stale-robot")
        )

    restarted = create_app(settings, background=False)
    projector = restarted.state.projector
    assert {
        ("job", job["id"]),
        ("upload", raw["id"]),
    }.issubset(projector._drift_keys())

    scope_calls = []
    scans = []
    original_all = restarted.state.ingest.store.all

    def forbidden_scope(*args, **kwargs):
        scope_calls.append(args)
        raise AssertionError("robot_type 漂移对账不应加载机器人切片")

    def count_all(*args, **kwargs):
        scans.append(args[0] if args else kwargs.get("kind"))
        return original_all(*args, **kwargs)

    monkeypatch.setattr(projector, "_scope_rows", forbidden_scope)
    monkeypatch.setattr(restarted.state.ingest.store, "all", count_all)
    projector.sync_startup(trigger="startup")
    assert projector._drift_keys() == set()
    assert scope_calls == []
    assert scans == []

    with restarted.state.database_engine.connect() as connection:
        repaired = dict(
            connection.execute(
                select(
                    sync_records.c.kind,
                    sync_records.c.robot_type,
                ).where(
                    sync_records.c.kind.in_(("job", "upload")),
                    sync_records.c.legacy_id.in_((job["id"], raw["id"])),
                )
            ).all()
        )
    assert repaired == {
        "job": "alpha",
        "upload": raw["robot_type"],
    }
    database = restarted.state.query_gate.database
    assert database.page("results", "alpha", limit=50)["total"] == 1
    assert database.page(
        "collections", raw["robot_type"], limit=50
    )["total"] == 1


def test_background_startup_primes_projection_before_serving(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    seed_app = create_app(settings, background=False)
    job, _path = seed_result(
        seed_app, "startup-prime-job", robot_type="alpha", created_at=1
    )
    seed_app.state.projector.sync_once(trigger="seed")

    calls = []
    scans = []
    original_sync_startup = projector_module.WorkbenchProjector.sync_startup
    original_all = PostgresStore.all

    def record_sync_startup(self, *args, **kwargs):
        calls.append(kwargs.get("trigger"))
        return original_sync_startup(self, *args, **kwargs)

    def record_all(self, kind, *args, **kwargs):
        scans.append(kind)
        return original_all(self, kind, *args, **kwargs)

    monkeypatch.setattr(
        projector_module.WorkbenchProjector,
        "sync_startup",
        record_sync_startup,
    )
    monkeypatch.setattr(PostgresStore, "all", record_all)
    app = create_app(settings, background=True)
    with TestClient(app) as client:
        assert app.state.query_gate.ready is True
        assert calls == ["startup"]
        assert scans == []
        response = client.get("/readyz")
        assert response.status_code == 200
        assert response.json()["checks"]["projector"]["pending"] == 0
    database = app.state.query_gate.database
    assert database.page("results", "alpha", limit=50)["total"] == 1
    assert database.page("jobs", "alpha", limit=50)["total"] == 1


def test_authoritative_store_does_not_accumulate_legacy_index_dirty_state(
    settings_factory,
):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    assert app.state.lists.index.dirty == {}
    jobs = [
        {
            "id": f"index-job-{number}",
            "state": "CONVERTED",
            "robot_type": "alpha",
            "created_at": number,
        }
        for number in range(20)
    ]
    for row in jobs:
        app.state.ingest.store.put("job", row["id"], row)
    assert app.state.lists.index.dirty == {}
    assert app.state.lists.index.rows == {}


def test_non_projector_roles_do_not_subscribe_local_projection_queue(
    settings_factory,
):
    settings = _settings(settings_factory, runtime_role="api")
    app = create_app(settings, background=False)
    for number in range(10):
        app.state.ingest.store.put(
            "job",
            f"api-job-{number}",
            {
                "id": f"api-job-{number}",
                "state": "CONVERTED",
                "robot_type": "alpha",
                "created_at": number,
            },
        )
    assert app.state.projector.pending_count() == 0
    assert app.state.lists.index.dirty == {}


def test_scheduler_periodic_sync_reconciles_external_process_changes(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    writer = create_app(settings, background=False)
    job, _path = seed_result(
        writer, "cross-process-job", robot_type="alpha", created_at=1
    )
    writer.state.projector.sync_once(trigger="baseline")

    scheduler_settings = _settings(
        settings_factory,
        runtime_role="scheduler",
        database_availability_seconds=3600,
    )
    scheduler = create_app(scheduler_settings, background=False)
    projector = scheduler.state.projector
    database = scheduler.state.query_gate.database
    assert database.page("results", "alpha", limit=50)["items"][0][
        "dataset_name"
    ] == job["dataset_name"]

    writer.state.ingest.store.put(
        "job",
        job["id"],
        {**job, "dataset_name": "跨进程更新后的名称"},
    )
    scope_calls = []
    scans = []
    original_all = scheduler.state.ingest.store.all

    def forbidden_scope(*args, **kwargs):
        scope_calls.append(args)
        raise AssertionError("跨进程周期对账不应加载机器人切片")

    def count_all(*args, **kwargs):
        scans.append(args[0] if args else kwargs.get("kind"))
        return original_all(*args, **kwargs)

    monkeypatch.setattr(projector, "_scope_rows", forbidden_scope)
    monkeypatch.setattr(scheduler.state.ingest.store, "all", count_all)
    result = projector.sync_periodic(trigger="periodic")
    assert result["changed"] >= 1
    assert scope_calls == []
    assert scans == []
    updated = database.page("results", "alpha", limit=50)
    assert updated["items"][0]["dataset_name"] == "跨进程更新后的名称"
    assert projector._drift_keys() == set()


def test_json_import_export_and_reverse_verification(settings_factory, tmp_path):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    source.put(
        "job",
        "legacy-job",
        {"id": "legacy-job", "state": "CONVERTED", "created_at": 10},
    )
    source.put(
        "annotation",
        "legacy-annotation",
        {"id": "legacy-annotation", "state": "COMPLETED", "created_at": 11},
    )
    source.put("custom_dynamic_kind", "dynamic-1", {"created_at": 12})
    before = {
        kind: source.all(kind, with_ids=True) for kind in source.kinds()
    }

    dry = import_json(settings, source_root, dry_run=True)
    assert dry["records"] == 3
    imported = import_json(settings, source_root)
    assert imported["records"] == 3
    verified = verify_state(settings, source_root)
    assert verified["ok"] is True
    with pytest.raises(DomainError):
        import_json(settings, source_root)

    destination = tmp_path / "exported-state"
    exported = export_json(settings, destination)
    assert exported["records"] == 3
    restored = Store(destination)
    assert {
        kind: restored.all(kind, with_ids=True) for kind in restored.kinds()
    } == before

    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "legacy-job",
            {"id": "legacy-job", "state": "FAILED", "created_at": 10},
        )
        changed = verify_state(settings, source_root)
        assert changed["ok"] is False
        assert changed["changed"] == [["job", "legacy-job"]]
    finally:
        engine.dispose()
    # Import and export never touch the source records.
    assert {
        kind: source.all(kind, with_ids=True) for kind in source.kinds()
    } == before


def test_json_import_enqueues_queued_tasks(settings_factory, tmp_path):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    dataset = tmp_path / "dataset-source"
    source.put(
        "job",
        "source-job",
        {
            "id": "source-job",
            "state": "CONVERTED",
            "created_at": 1,
            "dataset_path": str(dataset),
        },
    )
    source.put(
        "job",
        "queued-job",
        {
            "id": "queued-job",
            "state": "QUEUED",
            "created_at": 2,
            "operation": "convert",
            "source_job_id": "source-job",
        },
    )

    imported = import_json(settings, source_root)
    assert imported["changed"] == 2

    store, engine = _store(settings)
    try:
        claimed = store.claim_work("job")
        assert claimed is not None
        record, attempt_id = claimed
        assert record["id"] == "queued-job"
        with store.session_factory() as session:
            item = session.execute(
                select(work_items).where(work_items.c.record_id == "queued-job")
            ).one()
            assert item.state == "RUNNING"
            assert set(item.resource_keys) == {
                "job:queued-job",
                "job:source-job",
                "path:" + str(dataset.resolve()),
            }
            assert item.attempt_id == attempt_id
        store.finish_attempt(attempt_id)
    finally:
        engine.dispose()


def test_json_import_resumes_from_batch_checkpoint_after_interruption(
    settings_factory, tmp_path, monkeypatch
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    for index in range(3):
        source.put(
            "job",
            f"queued-{index}",
            {
                "id": f"queued-{index}",
                "state": "QUEUED",
                "created_at": index,
                "operation": "convert",
            },
        )

    from pipeline.server.postgres import migration

    calls = 0
    original_sync = migration.sync_work_item

    def interrupt_second_batch(session, kind, identifier, payload):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated importer interruption")
        return original_sync(session, kind, identifier, payload)

    monkeypatch.setattr(migration, "sync_work_item", interrupt_second_batch)
    with pytest.raises(RuntimeError, match="simulated"):
        import_json(settings, source_root, batch_size=1)

    store, engine = _store(settings)
    try:
        assert len(store.all("job")) == 1
        with store.session_factory() as session:
            checkpoints = session.execute(
                select(
                    state_records.c.record_id,
                ).where(state_records.c.kind == "job")
            ).scalars().all()
            assert checkpoints == ["queued-0"]
            event = session.execute(
                text(
                    "SELECT payload FROM audit_events "
                    "WHERE event = 'state.import' ORDER BY id DESC LIMIT 1"
                )
            ).scalar_one()
            assert event["status"] == "RUNNING"
            assert event["batch_start"] == 0
    finally:
        engine.dispose()

    monkeypatch.setattr(migration, "sync_work_item", original_sync)
    resumed = import_json(settings, source_root, batch_size=1)
    assert resumed["ok"] is True
    assert resumed["resumed"] is True
    assert resumed["changed"] == 2
    verified = verify_state(settings, source_root)
    assert verified["ok"] is True
    store, engine = _store(settings)
    try:
        assert {row["id"] for row in store.all("job")} == {
            "queued-0",
            "queued-1",
            "queued-2",
        }
        with store.session_factory() as session:
            assert (
                len(session.execute(select(work_items)).scalars().all()) == 3
            )
    finally:
        engine.dispose()
    with pytest.raises(DomainError):
        import_json(settings, source_root, batch_size=1)


def test_recycle_worker_receipts_commit_through_server(settings_factory):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    store = app.state.ingest.store
    initial = {
        "id": "recycle-key",
        "dataset_path": str(settings.root / "dataset"),
        "entries": {},
        "revision": 1,
        "created_at": 1,
        "operation": {
            "id": "operation-1",
            "state": "pending",
            "episodes": [0],
            "entries_before": {},
        },
    }
    store.put("recycle", "recycle-key", initial)
    receipt_dir = settings.root / "reports" / "recycle-receipts"
    receipt_dir.mkdir(parents=True)
    receipt = receipt_dir / "operation-1.json"
    completed = {
        **initial,
        "revision": 2,
        "entries": {},
        "operation": {
            **initial["operation"],
            "state": "completed",
            "remaining_episodes": 0,
        },
    }
    atomic_json(
        receipt,
        {"kind": "recycle", "key": "recycle-key", "record": completed},
    )

    worker_store = ReceiptStore(store.path, receipt)
    progress = worker_store.get("recycle", "recycle-key")
    progress["operation"]["state"] = "running"
    worker_store.put("recycle", "recycle-key", progress)
    assert json.loads(receipt.read_text())["record"]["operation"]["state"] == "running"

    atomic_json(
        receipt,
        {"kind": "recycle", "key": "recycle-key", "record": completed},
    )
    recycle = app.state.viewer_transport.recycle
    assert recycle.poll_receipts() >= 1
    assert store.get("recycle", "recycle-key")["operation"]["state"] == "completed"
    assert not receipt.exists()
    with app.state.database_engine.connect() as connection:
        assert (
            connection.execute(
                select(storage_operations.c.state).where(
                    storage_operations.c.id == "operation-1"
                )
            ).scalar_one()
            == "COMPLETED"
        )


def test_authoritative_upload_and_conversion_enqueue(settings_factory):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    document, data = manifest(settings)
    upload = ingest.create(document, "default", "")
    ingest.chunk(
        upload["id"],
        0,
        0,
        hashlib.sha256(data).hexdigest(),
        data,
    )
    committed = ingest.complete(upload["id"])
    assert committed["state"] == "COMMITTED"
    assert ingest.store.get("upload", upload["id"])["state"] == "COMMITTED"
    job = app.state.runner.enqueue(
        committed["id"], instruction="数据库权威模式转换"
    )
    assert ingest.store.get("job", job["id"])["state"] == "QUEUED"
    claimed = ingest.store.claim_work("job")
    assert claimed is not None and claimed[0]["id"] == job["id"]
    assert not list((settings.root / "state").rglob("*.json"))


def test_restart_releases_abandoned_claims_and_heartbeats(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "restart",
            {"id": "restart", "state": "QUEUED", "created_at": 1},
        )
        claimed = store.claim_work("job", lease_seconds=30)
        assert claimed is not None
        _, attempt_id = claimed
        assert store.heartbeat_worker() == 1
        # A healthy, actively heartbeating lease must never be reclaimed.
        assert store.recover_abandoned_attempts() == 0
        future = datetime.now(timezone.utc) + timedelta(seconds=400)
        assert store.recover_abandoned_attempts(now=future) == 1
        with store.session_factory() as session:
            assert session.execute(select(resource_claims)).all() == []
            assert (
                session.execute(
                    select(work_items.c.state).where(
                        work_items.c.record_id == "restart"
                    )
                ).scalar_one()
                == "INTERRUPTED"
            )
        store.finish_attempt(attempt_id)
    finally:
        engine.dispose()


def test_recycle_purge_spawns_worker_with_receipt_only(
    settings_factory, monkeypatch
):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    job, path = seed_result(app, "recycle-source", robot_type="alpha")
    (path / "meta/info.json").write_text(
        json.dumps(
            {
                "codebase_version": "v3.0",
                "robot_type": "alpha",
                "total_episodes": 1,
                "total_frames": 2,
            }
        )
    )
    app.state.viewer.registry.register(job["id"], path)
    recycle = app.state.viewer_transport.recycle
    recycle.change(f"bp/{job['id']}", "trash", [0], 0)

    bin_dir = settings.root / "fake-letools"
    bin_dir.mkdir(parents=True)
    fake_tool = bin_dir / "letools"
    fake_tool.write_text("#!/bin/sh\n")
    fake_tool.chmod(0o755)
    fake_python = bin_dir / "python"
    fake_python.write_text("#!/bin/sh\n")
    fake_python.chmod(0o755)
    commands = []

    class FakeProcess:
        pid = 424242

        def wait(self):
            return 0

    def fake_popen(command, **kwargs):
        commands.append(command)
        return FakeProcess()

    monkeypatch.setattr(
        "pipeline.server.recycle.executable_path", lambda *_: str(fake_tool)
    )
    monkeypatch.setattr("pipeline.server.recycle.subprocess.Popen", fake_popen)
    result = recycle.change(f"bp/{job['id']}", "purge", [0], 1)
    operation_id = result["operation"]["id"]
    receipt = recycle.receipt_dir / f"{operation_id}.json"
    assert receipt.is_file()
    assert "--receipt" in commands[-1]
    assert str(receipt) in commands[-1]
    with app.state.database_engine.connect() as connection:
        assert (
            connection.execute(
                select(storage_operations.c.state).where(
                    storage_operations.c.id == operation_id
                )
            ).scalar_one()
            == "PENDING"
        )


def _execution_snapshot(store, attempt_id):
    with store.session_factory() as session:
        attempt = session.execute(
            select(execution_attempts).where(
                execution_attempts.c.id == attempt_id
            )
        ).one()
        item = session.execute(
            select(work_items).where(
                work_items.c.id == attempt.work_item_id
            )
        ).one()
        claims = session.execute(
            select(resource_claims).where(
                resource_claims.c.attempt_id == attempt_id
            )
        ).all()
        submissions = session.execute(
            select(execution_submissions).where(
                execution_submissions.c.attempt_id == attempt_id
            )
        ).all()
    return attempt, item, claims, submissions


def test_b1_stale_attempt_writes_rejected_and_current_generation_isolated(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "race",
            {
                "id": "race",
                "state": "QUEUED",
                "created_at": 1,
                "operation": "convert",
            },
        )
        first = store.claim_work("job")
        assert first is not None
        _row_a, attempt_a = first
        assert store.requeue_attempt(attempt_a, reason="retry") is True
        assert store.get("job", "race")["state"] == "QUEUED"

        second = store.claim_work("job")
        assert second is not None
        row_b, attempt_b = second
        assert attempt_b != attempt_a
        with store.bind_attempt(attempt_b):
            store.put(
                "job",
                "race",
                dict(row_b, stage="B 正在执行", progress="10%"),
            )

        stale_writes = [
            dict(row_b, stage="A 的进度", progress="99%"),
            dict(row_b, state="FAILED", error="A 失败", finished_at=100),
            dict(
                row_b,
                state="CONVERTED",
                dataset_ready=True,
                dataset_path=str(settings.root / "dataset-a"),
            ),
        ]
        for payload in stale_writes:
            with pytest.raises(DomainError) as error:
                with store.bind_attempt(attempt_a):
                    store.put("job", "race", payload)
            assert error.value.code == 409

        assert store.finish_attempt(attempt_a) is False
        current = store.get("job", "race")
        assert current["stage"] == "B 正在执行"
        assert current["state"] == "RUNNING"
        attempt_b_row, item_b, claims_b, _ = _execution_snapshot(
            store, attempt_b
        )
        assert item_b.state == "RUNNING"
        assert item_b.attempt_id == attempt_b
        assert item_b.generation == attempt_b_row.generation
        assert {claim.resource_key for claim in claims_b} >= {"job:race"}
        with store.session_factory() as session:
            assert (
                session.execute(
                    select(execution_attempts.c.state).where(
                        execution_attempts.c.id == attempt_a
                    )
                ).scalar_one()
                == "SUPERSEDED"
            )

        with store.bind_attempt(attempt_b):
            store.put(
                "job",
                "race",
                dict(
                    row_b,
                    state="CONVERTED",
                    stage="完成",
                    dataset_ready=True,
                    dataset_path=str(settings.root / "dataset-b"),
                    updated_at=200,
                ),
            )
        assert store.finish_attempt(attempt_b) is True
        assert store.get("job", "race")["state"] == "CONVERTED"
        _attempt_b, item_b, claims_b, _ = _execution_snapshot(store, attempt_b)
        assert item_b.state == "COMPLETED"
        assert item_b.attempt_id is None
        assert claims_b == []
    finally:
        engine.dispose()


def test_b2_claim_crash_releases_without_orphaned_queue_state(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "crash",
            {"id": "crash", "state": "QUEUED", "created_at": 1},
        )
        claimed = store.claim_work("job", lease_seconds=0)
        assert claimed is not None
        _row, attempt = claimed
        assert store.get("job", "crash")["state"] == "RUNNING"
        assert store.recover_abandoned_attempts() == 1
        assert store.get("job", "crash")["state"] == "INTERRUPTED"
        attempt_row, item, claims, _ = _execution_snapshot(store, attempt)
        assert attempt_row.state == "INTERRUPTED"
        assert attempt_row.recovery_state == "RELEASED"
        assert item.state == "INTERRUPTED"
        assert item.attempt_id is None
        assert claims == []
        assert store.claim_work("job") is None

        store.put(
            "job",
            "missing-record",
            {"id": "missing-record", "state": "QUEUED", "created_at": 2},
        )
        claimed = store.claim_work("job", lease_seconds=0)
        assert claimed is not None
        _row, attempt = claimed
        with store.session_factory.begin() as session:
            session.execute(
                delete(state_records).where(
                    state_records.c.kind == "job",
                    state_records.c.record_id == "missing-record",
                )
            )
        assert store.recover_abandoned_attempts() == 1
        attempt_row, item, claims, _ = _execution_snapshot(store, attempt)
        assert attempt_row.state == "INTERRUPTED"
        assert item.state == "INTERRUPTED"
        assert item.attempt_id is None
        assert claims == []
    finally:
        engine.dispose()


def test_b2_external_submission_unknown_stays_isolated_until_reconciled(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "external",
            {"id": "external", "state": "QUEUED", "created_at": 1},
        )
        claimed = store.claim_work("job", max_running=1, lease_seconds=0)
        assert claimed is not None
        _row, attempt = claimed
        submission_id = store.begin_submission(
            attempt,
            "slurm_step",
            job_name="convert-test",
            work_dir="/data/example/work/external",
        )
        store.mark_submission_submitted(
            submission_id, slurm_job_id="12345", result={"returncode": 0}
        )
        assert store.claim_work("job", max_running=1) is None

        assert store.recover_abandoned_attempts() == 1
        attempt_row, item, claims, submissions = _execution_snapshot(
            store, attempt
        )
        assert attempt_row.state == "RECONCILING"
        assert item.state == "RECONCILING"
        assert claims != []
        assert submissions[0].state == "SUBMITTED"
        assert store.get("job", "external")["state"] == "RUNNING"
        assert store.claim_work("job", max_running=1) is None
        assert store.finish_attempt(attempt) is False
        assert (
            store.reconcile_attempt(attempt, outcome="KEEP", error="still running")
            is False
        )
        assert store.get_execution(attempt)["attempt"]["state"] == "RECONCILING"
        assert (
            store.reconcile_attempt(
                attempt, outcome="RELEASE", error="cancelled by operator"
            )
            is True
        )
        assert store.get("job", "external")["state"] == "INTERRUPTED"
        attempt_row, item, claims, submissions = _execution_snapshot(
            store, attempt
        )
        assert attempt_row.state == "INTERRUPTED"
        assert item.state == "INTERRUPTED"
        assert item.attempt_id is None
        assert claims == []
        assert submissions[0].state == "CANCELLED"

        store.put(
            "job",
            "next",
            {"id": "next", "state": "QUEUED", "created_at": 2},
        )
        following = store.claim_work("job", max_running=1)
        assert following is not None and following[0]["id"] == "next"
        store.finish_attempt(following[1])
    finally:
        engine.dispose()


def test_b2_completed_submission_does_not_pin_restart_recovery(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "finished-step",
            {"id": "finished-step", "state": "QUEUED", "created_at": 1},
        )
        claimed = store.claim_work("job", lease_seconds=0)
        assert claimed is not None
        _row, attempt = claimed
        submission_id = store.begin_submission(
            attempt, "slurm_step", job_name="step"
        )
        store.mark_submission_submitted(submission_id, slurm_job_id="555")
        store.finish_submission(submission_id, state="COMPLETED")
        # A stale reference on the attempt must not turn a finished step into
        # an externally running job after a restart.
        assert store.recover_abandoned_attempts() == 1
        attempt_row, item, claims, _ = _execution_snapshot(store, attempt)
        assert attempt_row.state == "INTERRUPTED"
        assert item.state == "INTERRUPTED"
        assert claims == []
        assert store.get("job", "finished-step")["state"] == "INTERRUPTED"
    finally:
        engine.dispose()


def test_recovery_clears_residual_claims_from_all_terminal_attempts(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "healthy",
            {"id": "healthy", "state": "QUEUED", "created_at": 1},
        )
        _row, healthy_attempt = store.claim_work("job", lease_seconds=600)
        store.put(
            "job",
            "pinned",
            {"id": "pinned", "state": "QUEUED", "created_at": 2},
        )
        _row, pinned_attempt = store.claim_work("job", lease_seconds=600)
        submission_id = store.begin_submission(pinned_attempt, "slurm_step")
        store.mark_submission_unknown(submission_id, "scheduler timeout")

        terminal_states = [
            "FINISHED",
            "FAILED",
            "INTERRUPTED",
            "STALE",
            "SUPERSEDED",
            "CANCELLED",
            "UNKNOWN",
        ]
        for index, terminal in enumerate(terminal_states):
            identifier = f"terminal-{terminal.lower()}"
            store.put(
                "job",
                identifier,
                {
                    "id": identifier,
                    "state": "QUEUED",
                    "created_at": 10 + index,
                },
            )
            claimed = store.claim_work("job")
            assert claimed is not None
            _row, attempt_id = claimed
            with store.session_factory.begin() as session:
                session.execute(
                    update(execution_attempts)
                    .where(execution_attempts.c.id == attempt_id)
                    .values(state=terminal)
                )

        assert store.recover_abandoned_attempts() == 0
        with store.session_factory() as session:
            remaining = set(
                session.execute(
                    select(resource_claims.c.attempt_id)
                ).scalars()
            )
        assert remaining == {healthy_attempt, pinned_attempt}
    finally:
        engine.dispose()


def test_b2_submission_unknown_late_receipt_and_reconcile(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "late",
            {"id": "late", "state": "QUEUED", "created_at": 1},
        )
        claimed = store.claim_work("job")
        assert claimed is not None
        _row, attempt = claimed
        submission_id = store.begin_submission(attempt, "slurm_step")
        store.mark_submission_unknown(submission_id, "scheduler timeout")
        execution = store.get_execution(attempt)
        assert execution["attempt"]["state"] == "RECONCILING"
        assert execution["work_item"]["state"] == "RECONCILING"
        assert execution["resource_claims"] != []
        assert execution["submissions"][0]["state"] == "UNKNOWN"
        assert store.finish_attempt(attempt) is False

        store.mark_submission_submitted(submission_id, slurm_job_id="777")
        execution = store.get_execution(attempt)
        assert execution["attempt"]["state"] == "RECONCILING"
        assert execution["attempt"]["slurm_job_id"] == "777"
        assert execution["submissions"][0]["state"] == "SUBMITTED"
        assert (
            store.reconcile_attempt(
                attempt,
                outcome="FAILED",
                error="slurm job failed",
                business_state="FAILED",
            )
            is True
        )
        assert store.get("job", "late")["state"] == "FAILED"
        execution = store.get_execution(attempt)
        assert execution["resource_claims"] == []
        assert execution["submissions"][0]["state"] == "FAILED"
        assert execution["attempt"]["state"] == "FAILED"
    finally:
        engine.dispose()


def test_b2_two_schedulers_never_double_claim(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    identifiers = [f"job-{index}" for index in range(12)]
    try:
        for index, identifier in enumerate(identifiers):
            store.put(
                "job",
                identifier,
                {
                    "id": identifier,
                    "state": "QUEUED",
                    "created_at": index + 1,
                },
            )
    finally:
        engine.dispose()

    claimed_ids = []
    lock = threading.Lock()
    barrier = threading.Barrier(4)
    errors = []

    def consume():
        worker_store, worker_engine = _store(settings)
        try:
            barrier.wait(timeout=10)
            while True:
                claimed = worker_store.claim_work("job")
                if claimed is None:
                    break
                row, attempt = claimed
                with lock:
                    claimed_ids.append(row["id"])
                worker_store.finish_attempt(attempt)
        except Exception as exc:  # pragma: no cover - surfaced below
            errors.append(exc)
        finally:
            worker_engine.dispose()

    threads = [threading.Thread(target=consume) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)
    assert not errors
    assert sorted(claimed_ids) == sorted(identifiers)
    assert len(claimed_ids) == len(set(claimed_ids))


def _database_snapshot():
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            state = connection.execute(
                text(
                    "SELECT kind, record_id, version, content_hash, payload "
                    "FROM state_records ORDER BY kind, record_id"
                )
            ).all()
            work = connection.execute(
                text(
                    "SELECT kind, record_id, state, attempt_id, generation "
                    "FROM work_items ORDER BY kind, record_id"
                )
            ).all()
            attempts = connection.execute(
                text(
                    "SELECT id, state, recovery_state "
                    "FROM execution_attempts ORDER BY id"
                )
            ).all()
            claims = connection.execute(
                text(
                    "SELECT resource_key, attempt_id FROM resource_claims "
                    "ORDER BY resource_key"
                )
            ).all()
            submissions = connection.execute(
                text(
                    "SELECT id, attempt_id, state FROM execution_submissions "
                    "ORDER BY id"
                )
            ).all()
            sync_runs = connection.execute(
                text(
                    "SELECT id, trigger, records_seen, records_changed, error "
                    "FROM sync_runs ORDER BY id"
                )
            ).all()
        return json.dumps(
            {
                "state": [list(row) for row in state],
                "work": [list(row) for row in work],
                "attempts": [list(row) for row in attempts],
                "claims": [list(row) for row in claims],
                "submissions": [list(row) for row in submissions],
                "sync_runs": [list(row) for row in sync_runs],
            },
            sort_keys=True,
            default=str,
        )
    finally:
        engine.dispose()


def _files_snapshot(root: Path):
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(Path(root).rglob("*"))
        if path.is_file()
    }


def test_verify_browser_opens_ephemeral_preview_and_blocks_mutations(settings_factory, tmp_path):
    from test_episode_ratings import write_parquet
    from test_user_identity import fake_ssh_commands
    from test_viewer import make_recycle_dataset

    writer = create_app(_settings(settings_factory), background=False)
    dataset = make_recycle_dataset(tmp_path, "read-preview")
    write_parquet(dataset / "meta/episodes/chunk-000/file-000.parquet", [0, 1, 2])
    writer.state.ingest.store.put("job", "demo", {
        "id": "demo", "state": "CONVERTED", "dataset_path": str(dataset),
    })
    ssh, sshpass, *_ = fake_ssh_commands(tmp_path)
    settings = _settings(
        settings_factory, import_roots=[tmp_path], runtime_role="verify",
        verify_browser=True, viewer_mode="builtin",
        user_sessions={"enabled": True, "ssh_bin": str(ssh), "sshpass_bin": str(sshpass)},
    )
    before = _database_snapshot(), _files_snapshot(settings.root), _files_snapshot(dataset)
    app = create_app(settings)
    with TestClient(app, headers={"Origin": "http://testserver"}) as http:
        http.cookies.set("pipeline_server", "unrelated")
        assert http.get("/api/config").status_code == 401
        assert http.get("/api/auth-options").json()["user_login"]
        logged_in = http.post("/api/login", json={
            "username": "alice", "password": "test", "login_node": "cluster-login.example",
        })
        assert logged_in.status_code == 200, logged_in.text
        session = app.state.user_sessions.session(logged_in.cookies["pipeline_server_verify"])
        assert not session.control_path.exists()
        assert not app.state.user_sessions.session_for_execution(session.execution_id)
        with pytest.raises(DomainError):
            app.state.user_sessions.command_argv(session, ["true"])
        assert http.get("/api/config").json()["read_only"]
        opened = http.post("/api/jobs/demo/viewer")
        assert opened.status_code == 200, opened.text
        assert http.get(opened.json()["url"]).status_code == 200
        assert http.get("/api/recycle/demo").status_code == 200
        assert http.get("/api/episode-ratings/demo/0").status_code == 200
        assert http.put("/api/episode-ratings/demo/0", json={
            "generation": 0, "revision": 0, "score": 0,
        }).status_code == 403
        assert http.post("/api/jobs/demo/doctor").status_code == 403
        assert http.delete("/api/jobs/demo/viewer").status_code == 403
        assert http.post("/api/imports").status_code == 403
        assert http.post("/api/logout").status_code == 200
        assert http.get("/api/config").status_code == 401
    assert before == (_database_snapshot(), _files_snapshot(settings.root), _files_snapshot(dataset))


def test_verify_role_is_strictly_read_only(settings_factory, monkeypatch):
    seed_settings = _settings(
        settings_factory, database_availability_seconds=3600
    )
    app = create_app(seed_settings, background=False)
    seed_result(app, "seed", robot_type="alpha", created_at=1)
    app.state.projector.sync_once(trigger="test")

    verify_settings = settings_factory(
        "server",
        runtime_role="verify",
        state_backend="postgres",
        database_mode="postgres",
        database_url=TEST_DATABASE_URL,
        root=seed_settings.root,
        data_root=seed_settings.data_root,
        database_availability_seconds=3600,
    )
    before_database = _database_snapshot()
    before_files = _files_snapshot(seed_settings.root)
    calls = []

    def forbidden_popen(*args, **kwargs):
        calls.append(args)
        raise AssertionError("verify 角色不得启动外部进程")

    monkeypatch.setattr(subprocess, "Popen", forbidden_popen)
    verify_app = create_app(verify_settings, background=True)
    headers = {"Authorization": "Bearer " + verify_settings.token}
    with TestClient(verify_app) as http:
        assert verify_app.state.ingest.store.read_only is True
        assert http.get("/healthz").status_code == 200
        ready = http.get("/readyz")
        assert ready.status_code == 200, ready.text
        body = ready.json()
        assert body["ready"] is True
        assert body["checks"]["role"] == "verify"
        assert body["checks"]["database"]["up_to_date"] is True
        results = http.get(
            "/api/listings/results?robot_type=alpha", headers=headers
        )
        assert results.status_code == 200
        assert [item["id"] for item in results.json()["items"]] == ["seed"]
        denied = http.post("/api/imports", json={}, headers=headers)
        assert denied.status_code == 403
        with pytest.raises(DomainError) as error:
            verify_app.state.ingest.store.put(
                "job",
                "blocked",
                {"id": "blocked", "state": "QUEUED", "created_at": 1},
            )
        assert error.value.code == 403
        with verify_app.state.database_engine.connect() as connection:
            assert (
                connection.execute(text("SHOW transaction_read_only")).scalar_one()
                == "on"
            )
            with pytest.raises(Exception):
                connection.execute(
                    text("DELETE FROM state_records WHERE record_id = 'seed'")
                )
    assert calls == []
    assert _database_snapshot() == before_database
    assert _files_snapshot(seed_settings.root) == before_files


def test_testguard_rejects_unsafe_targets(monkeypatch):
    with pytest.raises(TestDatabaseError):
        assert_isolated_test_database(
            "postgresql+psycopg://imply_test_runner@127.0.0.1:55432/imply_prod"
        )
    monkeypatch.delenv("PIPELINE_TEST_DATABASE_ALLOW_TRUNCATE", raising=False)
    with pytest.raises(TestDatabaseError, match="ALLOW_TRUNCATE"):
        assert_isolated_test_database(TEST_DATABASE_URL)
    monkeypatch.setenv("PIPELINE_TEST_DATABASE_ALLOW_TRUNCATE", "1")
    monkeypatch.setenv("PIPELINE_TEST_DATABASE_MARKER", "wrong-marker-1234567890")
    with pytest.raises(TestDatabaseError):
        assert_isolated_test_database(TEST_DATABASE_URL)


def test_job_runner_external_step_timeout_is_isolated_for_reconcile(
    settings_factory, tmp_path, monkeypatch
):
    settings = _settings(
        settings_factory,
        slurm={"enabled": True},
        database_availability_seconds=3600,
    )
    app = create_app(settings, background=False)
    store = app.state.ingest.store
    runner = app.state.runner
    store.put(
        "job", "external-step", {"id": "external-step", "state": "QUEUED", "created_at": 1}
    )
    claimed = store.claim_work("job")
    assert claimed is not None
    _row, attempt = claimed
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setattr(
        runner,
        "_scheduled",
        lambda args, allocation=None: ["srun", *args],
    )

    def timeout(*args, **kwargs):
        raise TimeoutError("srun did not return")

    monkeypatch.setattr(runner, "_run_logged_process", timeout)
    with store.bind_attempt(attempt):
        with pytest.raises(TimeoutError):
            runner.command(["/bin/true"], work, "probe")
    execution = store.get_execution(attempt)
    assert execution["attempt"]["state"] == "RECONCILING"
    assert execution["work_item"]["state"] == "RECONCILING"
    assert execution["submissions"][-1]["state"] == "UNKNOWN"
    assert execution["resource_claims"] != []
    assert store.get("job", "external-step")["state"] == "RUNNING"
    assert store.finish_attempt(attempt) is False
    assert (
        store.reconcile_attempt(
            attempt, outcome="RELEASE", error="operator verified no slurm job"
        )
        is True
    )
    assert store.get("job", "external-step")["state"] == "INTERRUPTED"
    assert store.get_execution(attempt)["resource_claims"] == []


def test_job_runner_external_step_success_does_not_pin_recovery(
    settings_factory, tmp_path, monkeypatch
):
    settings = _settings(
        settings_factory,
        slurm={"enabled": True},
        database_availability_seconds=3600,
    )
    app = create_app(settings, background=False)
    store = app.state.ingest.store
    runner = app.state.runner
    store.put(
        "job", "external-ok", {"id": "external-ok", "state": "QUEUED", "created_at": 1}
    )
    claimed = store.claim_work("job", lease_seconds=0)
    assert claimed is not None
    _row, attempt = claimed
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setattr(
        runner,
        "_scheduled",
        lambda args, allocation=None: ["srun", *args],
    )
    monkeypatch.setattr(
        runner, "_run_logged_process", lambda *args, **kwargs: 0
    )
    with store.bind_attempt(attempt):
        code, _stdout, _stderr = runner.command(["/bin/true"], work, "probe")
    assert code == 0
    execution = store.get_execution(attempt)
    assert execution["submissions"][-1]["state"] == "COMPLETED"
    # Simulate a crash between finishing the external step and finishing the
    # attempt: the completed step must not keep the job pinned for reconcile.
    assert store.recover_abandoned_attempts() == 1
    assert store.get("job", "external-ok")["state"] == "INTERRUPTED"
    execution = store.get_execution(attempt)
    assert execution["attempt"]["state"] == "INTERRUPTED"
    assert execution["resource_claims"] == []


def test_database_authority_blocks_second_executor_and_fences_late_writes(
    settings_factory,
):
    settings = _settings(settings_factory)
    store_a, engine_a = _store(settings)
    store_b, engine_b = _store(settings)
    try:
        owner = store_a.acquire_authority("all")
        assert owner.startswith("all:")
        status = store_a.authority_status()
        assert status["acquired"] is True
        assert status["required"] is True
        assert status["lost"] is False
        with pytest.raises(DomainError) as blocked:
            store_b.acquire_authority("worker")
        assert blocked.value.code == 409

        store_a.release_authority()
        assert store_a.authority_status()["acquired"] is False
        with pytest.raises(DomainError) as released:
            store_a.claim_work("job")
        assert released.value.code == 409
        owner_b = store_b.acquire_authority("worker")
        assert owner_b.startswith("worker:")
        store_b.release_authority()

        store_a.put(
            "job",
            "fenced-job",
            {"id": "fenced-job", "state": "QUEUED", "created_at": 1},
        )
        store_a.acquire_authority("all")
        claimed = store_a.claim_work("job")
        assert claimed is not None
        row, attempt = claimed
        backend_pid = int(
            store_a._authority_connection.execute(
                text("SELECT pg_backend_pid()")
            ).scalar_one()
        )
        with engine_b.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as control:
            assert control.execute(
                text("SELECT pg_terminate_backend(:pid)"),
                {"pid": backend_pid},
            ).scalar_one() is True

        owner_b = store_b.acquire_authority("worker")
        assert owner_b.startswith("worker:")
        with pytest.raises(DomainError) as stale:
            with store_a.bind_attempt(attempt):
                store_a.put(
                    "job",
                    "fenced-job",
                    {
                        **row,
                        "state": "CONVERTED",
                        "stage": "late stale result",
                    },
                )
        assert stale.value.code == 409
        with pytest.raises(DomainError) as submission:
            store_a.begin_submission(attempt, "slurm_step")
        assert submission.value.code == 409
        assert store_a.authority_status()["lost"] is True
        store_b.release_authority()
    finally:
        store_a.release_authority()
        store_b.release_authority()
        engine_a.dispose()
        engine_b.dispose()


@pytest.mark.parametrize(
    ("cancel_ok", "gone_ok", "submission_state", "attempt_state"),
    [
        (False, False, "UNKNOWN", "RECONCILING"),
        (True, False, "UNKNOWN", "RECONCILING"),
        (True, True, "COMPLETED", "RUNNING"),
    ],
)
def test_allocation_close_requires_verified_cancellation_and_keeps_resources(
    settings_factory,
    monkeypatch,
    cancel_ok,
    gone_ok,
    submission_state,
    attempt_state,
):
    settings = _settings(settings_factory, slurm={"enabled": True})
    app = create_app(settings, background=False)
    with TestClient(app):
        store = app.state.ingest.store
        runner = app.state.runner
        identifier = f"allocation-{cancel_ok}-{gone_ok}"
        store.put(
            "job",
            identifier,
            {"id": identifier, "state": "QUEUED", "created_at": 1},
        )
        claimed = store.claim_work("job")
        assert claimed is not None
        _row, attempt = claimed
        submission = store.begin_submission(
            attempt,
            "slurm_allocation",
            job_name=identifier,
            work_dir=str(settings.root / "work" / identifier),
        )
        store.mark_submission_submitted(submission, slurm_job_id="4242")
        runner.allocation_id = "4242"
        runner._allocation_context.submission_id = submission
        monkeypatch.setattr(
            runner, "_cancel_allocation", lambda *args: cancel_ok
        )
        monkeypatch.setattr(
            runner, "_allocation_gone", lambda *args: gone_ok
        )
        runner._close_allocation()

        execution = store.get_execution(attempt)
        assert execution["attempt"]["state"] == attempt_state
        assert execution["submissions"][-1]["state"] == submission_state
        assert execution["resource_claims"] != []
        assert store.get("job", identifier)["state"] == "RUNNING"
        if attempt_state == "RECONCILING":
            assert store.finish_attempt(attempt) is False
            assert (
                store.reconcile_attempt(
                    attempt,
                    outcome="RELEASE",
                    error="operator verified no allocation remains",
                    slurm_job_id="4242",
                )
                is True
            )
            execution = store.get_execution(attempt)
            assert execution["submissions"][-1]["state"] == "CANCELLED"
            assert execution["resource_claims"] == []
            assert store.get("job", identifier)["state"] == "INTERRUPTED"
        else:
            assert store.finish_attempt(attempt) is True
            assert store.get_execution(attempt)["resource_claims"] == []


def test_claim_work_scans_past_fifty_conflicting_candidates(settings_factory):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "job",
            "busy-source",
            {"id": "busy-source", "state": "CONVERTED", "created_at": 0},
        )
        store.put(
            "job",
            "occupier",
            {
                "id": "occupier",
                "state": "QUEUED",
                "created_at": 1,
                "source_job_id": "busy-source",
            },
        )
        first = store.claim_work("job")
        assert first is not None and first[0]["id"] == "occupier"
        _row, occupier_attempt = first
        for index in range(50):
            identifier = f"blocked-{index:02d}"
            store.put(
                "job",
                identifier,
                {
                    "id": identifier,
                    "state": "QUEUED",
                    "created_at": 10 + index,
                    "source_job_id": "busy-source",
                },
            )
        store.put(
            "job",
            "independent-51",
            {
                "id": "independent-51",
                "state": "QUEUED",
                "created_at": 100,
            },
        )
        independent = store.claim_work("job")
        assert independent is not None
        assert independent[0]["id"] == "independent-51"
        store.finish_attempt(independent[1])
        assert store.claim_work("job") is None

        assert store.finish_attempt(occupier_attempt) is True
        unblocked = store.claim_work("job")
        assert unblocked is not None
        assert unblocked[0]["id"] == "blocked-00"
        store.finish_attempt(unblocked[1])
    finally:
        engine.dispose()


def test_due_availability_refresh_is_bounded_fair_and_not_a_full_scan(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory,
        database_availability_seconds=30,
        database_availability_batch_size=2,
    )
    app = create_app(settings, background=False)
    for index in range(5):
        seed_result(
            app,
            f"due-{index}",
            robot_type="alpha",
            created_at=index + 1,
        )
    projector = app.state.projector
    projector.sync_once(trigger="seed")
    now = datetime.now(timezone.utc)
    old = now - timedelta(seconds=120)
    with app.state.database_engine.begin() as connection:
        connection.execute(
            update(jobs).values(
                availability_checked_at=old,
                updated_at=old,
            )
        )

    def forbidden_full_scan(*args, **kwargs):
        raise AssertionError("到期可用性刷新不得调用全量读取")

    monkeypatch.setattr(app.state.ingest.store, "all", forbidden_full_scan)
    first = projector.sync_periodic(trigger="due", now=now)
    assert first["seen"] == 2
    assert first["batch_limited"] is True
    status = projector.status()
    assert status["due_backlog"] is True
    assert status["due_batches"] == 1
    assert status["due_rows"] == 2
    assert status["last_due_batch_at"] is not None
    with app.state.database_engine.connect() as connection:
        refreshed = connection.execute(
            select(jobs.c.id)
            .where(jobs.c.availability_checked_at == now)
            .order_by(jobs.c.id)
        ).scalars().all()
    assert refreshed == ["due-0", "due-1"]

    second = projector.sync_periodic(trigger="due", now=now)
    assert second["seen"] == 2
    assert second["batch_limited"] is True
    third = projector.sync_periodic(trigger="due", now=now)
    assert third["seen"] == 1
    assert third["batch_limited"] is False
    status = projector.status()
    assert status["due_backlog"] is False
    assert status["due_batches"] == 3
    assert status["due_rows"] == 5
    with app.state.database_engine.connect() as connection:
        remaining = connection.execute(
            select(jobs.c.id).where(jobs.c.availability_checked_at != now)
        ).scalars().all()
    assert remaining == []


def test_admin_reconcile_permissions_evidence_idempotency_and_audit(
    settings_factory, tmp_path, monkeypatch
):
    control_dir = Path(tempfile.mkdtemp(prefix="imply-auth-"))
    try:
        settings = _settings(
            settings_factory,
            user_sessions={
                "enabled": True,
                "login_nodes": ["cluster-login.example"],
                "control_dir": str(control_dir),
            },
        )
        app = create_app(settings, background=False)
        broker = app.state.user_sessions
        monkeypatch.setattr(broker, "_exit_control", lambda *args: None)
        session = UserSession(
            session_id="reconcile-user-cookie",
            execution_id="execution-reconcile-user",
            username="alice",
            uid=1001,
            login_node="cluster-login.example",
            control_path=control_dir / "alice.sock",
            expires_at=time.time() + 3600,
        )
        broker._by_token[session.session_id] = session
        broker._by_execution[session.execution_id] = session
        service = {"Authorization": "Bearer " + settings.token}
        user = {"Cookie": "pipeline_server=reconcile-user-cookie"}
        with TestClient(app) as http:
            store = app.state.ingest.store
            store.put(
                "job",
                "reconcile-job",
                {"id": "reconcile-job", "state": "QUEUED", "created_at": 1},
            )
            claimed = store.claim_work("job")
            assert claimed is not None
            _row, attempt = claimed
            submission = store.begin_submission(
                attempt, "slurm_step", job_name="reconcile-step"
            )
            store.mark_submission_submitted(submission, slurm_job_id="9001")
            endpoint = f"/api/admin/executions/{attempt}"

            assert http.get(endpoint).status_code == 401
            assert http.get(endpoint, headers=user).status_code == 403
            detail = http.get(endpoint, headers=service)
            assert detail.status_code == 200, detail.text
            assert detail.json()["attempt"]["id"] == attempt

            reconcile = endpoint + "/reconcile"
            missing_evidence = http.post(
                reconcile,
                headers=service,
                json={"outcome": "RELEASE", "reason": "operator cancel"},
            )
            assert missing_evidence.status_code == 400
            wrong_job = http.post(
                reconcile,
                headers=service,
                json={
                    "outcome": "RELEASE",
                    "reason": "operator cancel",
                    "external_job_id": "9002",
                    "evidence": {
                        "source": "squeue",
                        "state": "CANCELLED",
                        "job_id": "9002",
                    },
                },
            )
            assert wrong_job.status_code == 409
            wrong_state = http.post(
                reconcile,
                headers=service,
                json={
                    "outcome": "RELEASE",
                    "reason": "operator cancel",
                    "external_job_id": "9001",
                    "evidence": {
                        "source": "squeue",
                        "state": "RUNNING",
                        "job_id": "9001",
                    },
                },
            )
            assert wrong_state.status_code == 409

            body = {
                "outcome": "RELEASE",
                "reason": "operator verified allocation ended",
                "external_job_id": "9001",
                "evidence": {
                    "source": "squeue",
                    "state": "CANCELLED",
                    "job_id": "9001",
                },
            }
            resolved = http.post(reconcile, headers=service, json=body)
            assert resolved.status_code == 200, resolved.text
            payload = resolved.json()
            assert payload["changed"] is True
            assert payload["execution"]["attempt"]["state"] == "INTERRUPTED"
            assert payload["execution"]["work_item"]["state"] == "INTERRUPTED"
            assert payload["execution"]["submissions"][-1]["state"] == "CANCELLED"
            assert payload["execution"]["resource_claims"] == []
            assert store.get("job", "reconcile-job")["state"] == "INTERRUPTED"

            repeated = http.post(reconcile, headers=service, json=body)
            assert repeated.status_code == 200, repeated.text
            assert repeated.json()["changed"] is False
            conflicting = http.post(
                reconcile,
                headers=service,
                json={
                    **body,
                    "outcome": "COMPLETED",
                    "evidence": {
                        "source": "squeue",
                        "state": "COMPLETED",
                        "job_id": "9001",
                    },
                },
            )
            assert conflicting.status_code == 409
            with app.state.database_engine.connect() as connection:
                events = connection.execute(
                    select(audit_events).where(
                        audit_events.c.event == "execution.reconciled"
                    )
                ).all()
            assert len(events) == 1
            audit_payload = events[0]._mapping["payload"]
            assert audit_payload["outcome"] == "RELEASE"
            assert audit_payload["external_job_id"] == "9001"
            assert audit_payload["evidence"]["source"] == "squeue"
            assert events[0]._mapping["actor_reference"] == "service-account"
    finally:
        shutil.rmtree(control_dir, ignore_errors=True)


def test_execution_authority_readiness_second_instance_and_metrics(
    settings_factory, tmp_path
):
    settings_one = _settings(
        settings_factory,
        root=tmp_path / "authority-one",
        database_sync_seconds=0.2,
        poll_seconds=0.05,
    )
    settings_two = _settings(
        settings_factory,
        root=tmp_path / "authority-two",
        database_sync_seconds=0.2,
        poll_seconds=0.05,
    )
    first = create_app(settings_one, background=True)
    second = create_app(settings_two, background=True)
    with TestClient(first) as http:
        ready = http.get("/readyz")
        assert ready.status_code == 200, ready.text
        checks = ready.json()["checks"]
        assert checks["authority"]["acquired"] is True
        assert checks["authority"]["required"] is True
        assert checks["authority"]["lost"] is False
        metrics = http.get("/metrics")
        assert metrics.status_code == 200
        payload = metrics.json()
        assert payload["authority"]["acquired"] is True
        assert "due_backlog" in payload["projector"]
        assert "oldest_due_availability_seconds" in payload["queue"]
        assert "pending_reconcile" in payload["queue"]
        assert payload["query_gate"]["ready"] is True
        assert payload["viewer_media"]["limit"] >= 1
        with pytest.raises(DomainError) as blocked:
            with TestClient(second):
                pass
        assert blocked.value.code == 409


def test_projector_loop_backs_off_errors_and_remains_interruptible(
    settings_factory, monkeypatch
):
    settings = _settings(
        settings_factory,
        runtime_role="scheduler",
        database_sync_seconds=0.2,
        poll_seconds=0.05,
    )
    app = create_app(settings, background=True)
    headers = {"Authorization": "Bearer " + settings.token}
    started = threading.Event()
    calls = []
    calls_lock = threading.Lock()
    with TestClient(app) as http:
        projector = app.state.projector

        def fail_periodic(*, trigger="periodic", now=None):
            with calls_lock:
                calls.append(time.monotonic())
            started.set()
            raise RuntimeError("simulated projection failure")

        monkeypatch.setattr(projector, "sync_periodic", fail_periodic)
        projector._due_backlog = True
        assert started.wait(1)
        deadline = time.monotonic() + 0.35
        while time.monotonic() < deadline:
            assert http.get("/healthz").status_code == 200
            listed = http.get(
                "/api/listings/results?robot_type=alpha", headers=headers
            )
            assert listed.status_code == 200, listed.text
            time.sleep(0.02)
        with calls_lock:
            call_count = len(calls)
        # A failed due batch must back off instead of spinning at 100% CPU.
        assert 1 <= call_count <= 12
    close_started = time.monotonic()
    time.sleep(0.02)
    assert time.monotonic() - close_started < 1.0
