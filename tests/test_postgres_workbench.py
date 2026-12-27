import copy
import hashlib
import json
import os
import time
from collections import Counter
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, delete
from test_dataset_management import seed_result
from test_ingest import manifest
from test_merges import seed as seed_merge_job

from pipeline.server.app import create_app
from pipeline.server.postgres import cli
from pipeline.server.postgres.models import jobs as jobs_table
from pipeline.server.postgres.models import metadata
from pipeline.server.postgres.testguard import (
    assert_isolated_test_database,
    truncate_isolated_test_database,
)
from pipeline.shared.core import digest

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


@pytest.fixture
def postgres(settings_factory, migrated_database):
    engine = create_engine(TEST_DATABASE_URL)
    try:
        truncate_isolated_test_database(engine, metadata.sorted_tables)
    finally:
        engine.dispose()

    def make(**overrides):
        values = {
            "database_mode": "postgres",
            "database_url": TEST_DATABASE_URL,
            **overrides,
        }
        return create_app(settings_factory("server", **values), background=False)

    return make


def _normalized_status(value):
    return {key: item for key, item in value.items() if key != "revisions"}


def test_results_and_status_match_legacy_without_request_scans(postgres, monkeypatch):
    app = postgres(database_availability_seconds=3600)
    for number in range(130):
        seed_result(
            app,
            f"result-{number:03}",
            dataset_name=f"Pick object {number:03}",
            instruction=f"Move task {number:03}",
            created_at=number,
            robot_type="alpha",
        )
    seed_result(app, "other-result", robot_type="beta", created_at=500)
    seed_result(
        app,
        "merged-result",
        dataset_name="Merged dataset",
        created_at=400,
        robot_type="alpha",
        operation="merge",
    )
    for number in range(12):
        app.state.ingest.store.put(
            "job",
            f"failed-{number:03}",
            {
                "id": f"failed-{number:03}",
                "state": "FAILED",
                "robot_type": "alpha",
                "created_at": 1000 + number,
                "dataset_name": f"Failed {number}",
            },
        )
    projector = app.state.projector
    projector.sync_once(trigger="test")
    gate = app.state.query_gate
    gate.ready = True
    legacy = app.state.lists
    database = gate.database

    for query in ("", "pick object 12", "TASK 099", "move task", "missing"):
        for offset in (0, 50, 100, 200):
            assert database.page(
                "results", "alpha", offset=offset, limit=50, q=query
            ) == legacy.page(
                "results", "alpha", offset=offset, limit=50, q=query
            )
            assert database.page(
                "jobs", "alpha", offset=offset, limit=50, q=query
            ) == legacy.page(
                "jobs", "alpha", offset=offset, limit=50, q=query
            )
            assert database.page(
                "merge-jobs", "alpha", offset=offset, limit=50, q=query
            ) == legacy.page(
                "merge-jobs", "alpha", offset=offset, limit=50, q=query
            )
    assert _normalized_status(database.status("alpha")) == _normalized_status(
        legacy.status("alpha")
    )
    assert database.robots() == legacy.robots()

    headers = {"Authorization": "Bearer " + app.state.runner.settings.token}
    scans, reads = Counter(), Counter()
    original_all, original_read = app.state.ingest.store.all, Path.read_text

    def count_all(kind, **kwargs):
        scans[kind] += 1
        return original_all(kind, **kwargs)

    def count_read(path, *args, **kwargs):
        if path.name == "info.json":
            reads[str(path)] += 1
        return original_read(path, *args, **kwargs)

    with TestClient(app) as http:
        monkeypatch.setattr(app.state.ingest.store, "all", count_all)
        monkeypatch.setattr(Path, "read_text", count_read)
        results = http.get(
            "/api/listings/results?robot_type=alpha&offset=50&limit=25",
            headers=headers,
        )
        status = http.get(
            "/api/listings/status?robot_type=alpha", headers=headers
        )
        robots = http.get("/api/listings/robots", headers=headers)
    assert results.status_code == status.status_code == robots.status_code == 200
    assert results.json()["total"] == 131
    assert len(results.json()["items"]) == 25
    assert status.json()["counts"]["results"] == 131
    assert "alpha" in robots.json()["robot_types"]
    assert not scans
    assert not reads


def test_incremental_sync_tracks_descriptions_deletion_and_availability(postgres):
    app = postgres(database_availability_seconds=1)
    first, first_path = seed_result(
        app, "first", robot_type="alpha", created_at=1
    )
    second, second_path = seed_result(
        app, "second", robot_type="alpha", created_at=2
    )
    projector = app.state.projector
    projector.sync_once(trigger="test")
    database = app.state.query_gate.database
    before = database.status("alpha")
    assert before["counts"]["results"] == 2

    app.state.ingest.store.put(
        "dataset_description",
        "first",
        {"id": "first", "description": "new description", "revision": 1},
    )
    projector.sync_dirty()
    after = database.status("alpha")
    assert (
        after["revisions"]["dataset_description"]
        > before["revisions"]["dataset_description"]
    )
    results = database.page("results", "alpha", limit=50)
    assert results["items"][1]["dataset_description_preview"] == "new description"

    info_path = second_path / "meta/info.json"
    original_info = info_path.read_text()
    info_path.unlink()
    time.sleep(1.05)
    projector.sync_once(trigger="external")
    missing = database.page("results", "alpha", limit=50)
    assert [item["id"] for item in missing["items"]] == ["first"]
    assert missing["total"] == 1
    assert database.status("alpha")["datasets_revision"] != after["datasets_revision"]

    info_path.write_text(original_info)
    time.sleep(1.05)
    projector.sync_once(trigger="external")
    restored = database.page("results", "alpha", limit=50)
    assert [item["id"] for item in restored["items"]] == ["second", "first"]

    changed = {**second, "state": "DELETING"}
    app.state.ingest.store.put("job", "second", changed)
    projector.sync_dirty()
    assert [item["id"] for item in database.page("results", "alpha")["items"]] == [
        "first"
    ]
    app.state.ingest.store.delete("dataset_description", "first")
    projector.sync_dirty()
    previews = database.page("results", "alpha")["items"][0]
    assert previews["dataset_description_preview"] == ""
    assert first_path.is_dir()


def test_b4_availability_visibility_revisions_missing_corrupt_restore(postgres):
    app = postgres(database_availability_seconds=1)
    _job, path = seed_result(app, "first", robot_type="alpha", created_at=1)
    projector = app.state.projector
    projector.sync_once(trigger="test")
    database = app.state.query_gate.database
    before = database.status("alpha")
    assert database.page("results", "alpha", limit=50)["total"] == 1

    info_path = path / "meta/info.json"
    original = info_path.read_text()
    info_path.unlink()
    time.sleep(1.05)
    projector.sync_once(trigger="external")
    missing = database.page("results", "alpha", limit=50)
    assert missing["total"] == 0
    after_missing = database.status("alpha")
    assert after_missing["revisions"]["job"] > before["revisions"]["job"]
    assert after_missing["datasets_revision"] != before["datasets_revision"]

    info_path.write_text(original)
    time.sleep(1.05)
    projector.sync_once(trigger="external")
    restored = database.page("results", "alpha", limit=50)
    assert [item["id"] for item in restored["items"]] == ["first"]
    after_restore = database.status("alpha")
    assert after_restore["revisions"]["job"] > after_missing["revisions"]["job"]

    info_path.write_text("{not valid json")
    time.sleep(1.05)
    projector.sync_once(trigger="external")
    corrupt = database.page("results", "alpha", limit=50)
    assert [item["id"] for item in corrupt["items"]] == ["first"]
    assert corrupt["items"][0]["dataset_available"] is False
    assert corrupt["items"][0]["dataset_unavailable_reason"]
    after_corrupt = database.status("alpha")
    assert after_corrupt["revisions"]["job"] > after_restore["revisions"]["job"]

    info_path.write_text(original)
    time.sleep(1.05)
    projector.sync_once(trigger="external")
    fixed = database.page("results", "alpha", limit=50)
    assert fixed["items"][0]["dataset_available"] is True
    after_fix = database.status("alpha")
    assert after_fix["revisions"]["job"] > after_corrupt["revisions"]["job"]


def test_b3_json_authority_reads_and_verify_fails_on_missing_row(
    postgres, monkeypatch, capsys
):
    app = postgres(state_backend="json", database_availability_seconds=3600)
    seed_result(app, "only", robot_type="alpha", created_at=1)
    app.state.projector.sync_once(trigger="test")
    app.state.query_gate.ready = True
    settings = app.state.runner.settings
    headers = {"Authorization": "Bearer " + settings.token}

    with TestClient(app) as http:
        full = http.get("/api/jobs", headers=headers)
        summary = http.get("/api/jobs?summary=true", headers=headers)
        page = http.get(
            "/api/listings/results?robot_type=alpha", headers=headers
        )
        detail = http.get("/api/jobs/only", headers=headers)
    assert full.status_code == summary.status_code == 200
    assert [row["id"] for row in full.json()] == ["only"]
    assert [row["id"] for row in summary.json()] == ["only"]
    assert page.status_code == 200 and page.json()["total"] == 1
    assert [row["id"] for row in page.json()["items"]] == ["only"]
    assert detail.status_code == 200 and detail.json()["id"] == "only"

    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(delete(jobs_table).where(jobs_table.c.id == "only"))
    finally:
        engine.dispose()

    monkeypatch.setattr(cli, "_settings", lambda args: settings)
    assert cli.main(["verify"]) == 1
    output = json.loads(capsys.readouterr().out)
    assert output["ok"] is False
    assert {
        issue["resource"] for issue in output["issues"]
    } >= {"jobs-full", "jobs-summary"}


def test_read_gate_falls_back_when_database_query_fails(postgres, monkeypatch):
    app = postgres(database_availability_seconds=3600)
    seed_result(app, "only", robot_type="alpha")
    app.state.projector.sync_once(trigger="test")
    gate = app.state.query_gate
    gate.ready = True
    expected = app.state.lists.page("results", "alpha", limit=50)

    def unavailable(*args, **kwargs):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(gate.database, "page", unavailable)
    assert gate.page("results", "alpha", limit=50) == expected
    assert gate.fallbacks == 1


def test_database_config_rejects_missing_or_invalid_settings(settings_factory):
    with pytest.raises(ValueError, match="database_url"):
        settings_factory("server", database_mode="postgres")
    with pytest.raises(ValueError, match="database_mode"):
        settings_factory("server", database_mode="unknown")
    with pytest.raises(
        ValueError, match="database_availability_batch_size"
    ):
        settings_factory(
            "server",
            database_mode="postgres",
            database_url="postgresql://user:secret@localhost/imply",
            database_availability_batch_size=0,
        )
    settings = settings_factory(
        "server",
        database_url="postgresql://user:secret@localhost/imply",
    )
    assert settings.database_dsn().startswith("postgresql+psycopg://")
    assert "secret" not in repr(settings)


def _seed_upload(app, name, session, created_at, *, complete=True, state=None):
    settings = app.state.runner.settings
    ingest = app.state.ingest
    payload, data = manifest(settings)
    payload["profile"] = {**payload["profile"], "robot_type": "test_arm"}
    payload["profile_hash"] = digest(payload["profile"])
    payload.update(
        session_id=session,
        dataset_name=name,
        instruction="",
        capture_mode="mock",
    )
    row = ingest.create(payload, "default", "")
    if complete:
        file_digest = hashlib.sha256(data).hexdigest()
        ingest.chunk(row["id"], 0, 0, file_digest, data)
        row = ingest.complete(row["id"])
    row = {**row, "created_at": created_at}
    if state is not None:
        row["state"] = state
    ingest.store.put("upload", row["id"], row)
    return row


def _seed_candidate_job(app, identifier, created_at, **updates):
    job, path = seed_merge_job(app, identifier)
    job = {
        **job,
        "created_at": created_at,
        "dataset_name": updates.pop("dataset_name", identifier),
        "instruction": updates.pop("instruction", ""),
        **updates,
    }
    app.state.ingest.store.put("job", identifier, job)
    return job, path


def _strip_collection_revisions(value):
    result = copy.deepcopy(value)
    items = result["items"] if isinstance(result, dict) and "items" in result else [result]
    for item in items:
        if isinstance(item, dict):
            item.pop("revision", None)
    return result


def test_all_listing_resources_match_legacy_sql_contract(postgres):
    app = postgres(database_availability_seconds=3600)
    first = _seed_upload(app, "Pick cloth A", "session-a1", 10)
    second = _seed_upload(app, "Pick cloth A", "session-a2", 11)
    deleted = _seed_upload(
        app, "Place box B", "session-b1", 12, state="DELETE_FAILED"
    )
    _seed_upload(
        app, "Uploading C", "session-c1", 13, complete=False
    )
    _seed_candidate_job(
        app,
        "job-a",
        20,
        dataset_name="Pick dataset Alpha",
        instruction="move left",
    )
    _seed_candidate_job(
        app,
        "job-b",
        21,
        dataset_name="Place dataset Beta",
        instruction="move right",
        immutable_delivery=True,
    )
    seed_result(
        app,
        "job-c",
        robot_type="test_arm",
        created_at=22,
        state="FAILED",
        dataset_name="Failed dataset",
    )
    seed_result(
        app,
        "job-d",
        robot_type="test_arm",
        created_at=23,
        state="DELETE_FAILED",
        dataset_name="Deleting dataset",
    )
    _seed_candidate_job(app, "job-other", 24, robot_type="other_arm")
    app.state.ingest.store.put(
        "dataset_description",
        "job-a",
        {"id": "job-a", "description": "A useful description", "revision": 1},
    )
    app.state.ingest.store.put(
        "annotation",
        "ann-a",
        {
            "id": "ann-a",
            "job_id": "job-a",
            "state": "COMPLETED",
            "created_at": 30,
            "dataset_name": "Pick dataset Alpha",
            "robot_type": "test_arm",
        },
    )
    app.state.ingest.store.put(
        "annotation",
        "ann-b",
        {
            "id": "ann-b",
            "job_id": "job-b",
            "state": "RUNNING",
            "created_at": 31,
            "dataset_name": "Place dataset Beta",
        },
    )
    app.state.ingest.store.put(
        "dataset_deletion",
        "deletion-1",
        {
            "id": "deletion-1",
            "state": "QUEUED",
            "created_at": 40,
            "dataset_name": "Deleting dataset",
            "robot_type": "test_arm",
            "kind": "result",
            "finished_at": None,
            "error": None,
        },
    )
    app.state.projector.sync_once(trigger="test")
    database = app.state.query_gate.database
    legacy = app.state.lists

    resources = (
        "collections",
        "datasets",
        "jobs",
        "merge-jobs",
        "results",
        "merge-candidates",
        "version-conversion-candidates",
        "trim-candidates",
        "annotation-candidates",
        "annotations",
    )
    for resource in resources:
        for query in ("", "pick", "TASK", "move", "missing"):
            for offset in (0, 1, 20):
                actual = database.page(
                    resource,
                    "test_arm",
                    offset=offset,
                    limit=2,
                    q=query,
                )
                expected = legacy.page(
                    resource,
                    "test_arm",
                    offset=offset,
                    limit=2,
                    q=query,
                )
                if resource == "collections":
                    actual = _strip_collection_revisions(actual)
                    expected = _strip_collection_revisions(expected)
                assert actual == expected, (resource, query, offset)

    for kind in (None, "raw", "result"):
        actual = database.page("datasets", "test_arm", limit=50, kind=kind)
        expected = legacy.page("datasets", "test_arm", limit=50, kind=kind)
        assert actual == expected
    dataset_page = database.page("datasets", "test_arm", limit=1)
    assert dataset_page["deletions"][0]["id"] == "deletion-1"
    assert any(item["state"] == "DELETE_FAILED" for item in dataset_page["items"])
    result_item = next(
        item
        for item in database.page("results", "test_arm", limit=50)["items"]
        if item["id"] == "job-b"
    )
    assert result_item["dataset_description_preview"] == ""
    raw_page = database.page("datasets", "test_arm", limit=50, kind="raw")
    assert {item["state"] for item in raw_page["items"]} >= {
        "READY",
        "DELETE_FAILED",
        "UPLOADING",
    }
    assert _strip_collection_revisions(
        database.collection_detail("test_arm", first["collection_id"])
    ) == _strip_collection_revisions(
        legacy.collection_detail("test_arm", first["collection_id"])
    )
    assert first["collection_id"] == second["collection_id"]
    assert deleted["collection_id"] != first["collection_id"]


def test_listing_and_compat_http_paths_are_sql_backed(postgres, monkeypatch):
    app = postgres(database_availability_seconds=3600)
    first = _seed_upload(app, "Pick cloth A", "session-a1", 10)
    _seed_upload(app, "Uploading B", "session-b1", 11, complete=False)
    _seed_candidate_job(
        app,
        "job-a",
        20,
        dataset_name="Pick dataset Alpha",
        instruction="move left",
    )
    seed_result(app, "job-b", robot_type="test_arm", created_at=21)
    app.state.ingest.store.put(
        "annotation",
        "ann-a",
        {
            "id": "ann-a",
            "job_id": "job-a",
            "state": "COMPLETED",
            "created_at": 30,
            "dataset_name": "Pick dataset Alpha",
            "robot_type": "test_arm",
        },
    )
    app.state.projector.sync_once(trigger="test")
    gate = app.state.query_gate
    gate.ready = True
    headers = {"Authorization": "Bearer " + app.state.runner.settings.token}

    scans = Counter()
    reads = Counter()
    original_read = Path.read_text

    def fail_all(kind, **kwargs):
        scans[kind] += 1
        raise AssertionError(f"unexpected full state scan: {kind}")

    def count_read(path, *args, **kwargs):
        if path.name == "info.json":
            reads[str(path)] += 1
        return original_read(path, *args, **kwargs)

    with TestClient(app) as http:
        monkeypatch.setattr(app.state.ingest.store, "all", fail_all)
        monkeypatch.setattr(Path, "read_text", count_read)
        listing_urls = [
            "/api/listings/collections?robot_type=test_arm",
            "/api/listings/datasets?robot_type=test_arm",
            "/api/listings/annotations?robot_type=test_arm",
            "/api/listings/merge-candidates?robot_type=test_arm",
            "/api/listings/version-conversion-candidates?robot_type=test_arm",
            "/api/listings/trim-candidates?robot_type=test_arm",
            "/api/listings/annotation-candidates?robot_type=test_arm",
            "/api/listings/jobs?robot_type=test_arm",
            "/api/listings/results?robot_type=test_arm",
            (
                "/api/listings/collection-detail?robot_type=test_arm&id="
                + first["collection_id"]
            ),
        ]
        compat_urls = [
            "/api/uploads",
            "/api/collections",
            "/api/collections?summary=true",
            "/api/jobs",
            "/api/jobs?summary=true",
            "/api/merge-candidates",
            "/api/version-conversion-candidates",
            "/api/trim-candidates",
            "/api/annotations",
            "/api/annotations/candidates",
        ]
        for url in listing_urls + compat_urls:
            response = http.get(url, headers=headers)
            assert response.status_code == 200, (url, response.text)
    assert not scans
    assert not reads
