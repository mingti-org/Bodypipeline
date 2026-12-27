import hashlib
import json
import os
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, delete, event, select, update
from test_ingest import manifest

from pipeline.server.app import create_app
from pipeline.server.ingest import IngestService
from pipeline.server.postgres.database import make_engine, make_session_factory
from pipeline.server.postgres.migration import (
    backfill_upload_domain,
    export_json,
    import_json,
    verify_state,
)
from pipeline.server.postgres.models import (
    metadata,
    state_records,
    upload_collection_members,
    upload_collections,
    upload_file_progress,
    upload_files,
    upload_records,
)
from pipeline.server.postgres.store import PostgresStore
from pipeline.server.postgres.testguard import (
    assert_isolated_test_database,
    truncate_isolated_test_database,
)
from pipeline.server.postgres.upload_domain import deserialize_upload_row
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


def _session(settings):
    engine = make_engine(settings)
    return engine, make_session_factory(engine)


def test_upload_domain_tables_are_authoritative_for_reads_and_writes(
    settings_factory,
):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    document, data = manifest(settings)
    row = ingest.create(document, "default", "project/test")
    uid = row["id"]
    assert uid == digest(
        {
            "robot": document["robot_id"],
            "project": document["project_id"],
            "session": document["session_id"],
        }
    )[:32]

    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            record = session.execute(
                select(upload_records).where(upload_records.c.id == uid)
            ).mappings().one()
            assert record["state"] == "UPLOADING"
            assert record["collection_id"] == row["collection_id"]
            assert record["file_count"] == 1
            assert record["manifest_hash"] == row["manifest_hash"]
            files = session.execute(
                select(upload_files).where(upload_files.c.upload_id == uid)
            ).all()
            assert [
                (item.file_index, item.path, item.size_bytes, item.sha256)
                for item in files
            ] == [(0, document["files"][0]["path"], len(data), hashlib.sha256(data).hexdigest())]
            progress = session.execute(
                select(upload_file_progress).where(
                    upload_file_progress.c.upload_id == uid
                )
            ).one()
            assert (progress.received_bytes, progress.chunk_count) == (0, 0)
            member = session.execute(
                select(upload_collection_members).where(
                    upload_collection_members.c.upload_id == uid
                )
            ).one()
            assert member.collection_id == row["collection_id"]
            assert session.execute(
                select(upload_collections).where(
                    upload_collections.c.id == row["collection_id"]
                )
            ).one().latest_upload_id == uid
            compat = session.execute(
                select(state_records.c.payload).where(
                    state_records.c.kind == "upload",
                    state_records.c.record_id == uid,
                )
            ).scalar_one()
            assert compat == row
    finally:
        engine.dispose()

    assert ingest.store.get("upload", uid) == row
    assert ingest.store.all("upload") == [row]
    assert ingest.store.query_records(
        "upload",
        equals={"collection_id": row["collection_id"]},
        states={"UPLOADING"},
    ) == [row]
    assert ingest.store.count_by("upload", "state") == {"UPLOADING": 1}
    assert ingest.store.counts() == {"upload": 1}
    assert ingest.store.kinds() == ["upload"]

    chunk_size = 5
    first = data[:chunk_size]
    ingest.chunk(uid, 0, 0, hashlib.sha256(first).hexdigest(), first)
    assert ingest.offsets(uid)["offsets"] == [chunk_size]
    assert ingest.chunk(
        uid, 0, 0, hashlib.sha256(first).hexdigest(), first
    ) == {"offset": chunk_size}
    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            progress = session.execute(
                select(upload_file_progress).where(
                    upload_file_progress.c.upload_id == uid
                )
            ).one()
            assert progress.received_bytes == chunk_size
            assert progress.chunk_count == 1
            assert progress.last_chunk_sha256 == hashlib.sha256(first).hexdigest()
    finally:
        engine.dispose()
    with pytest.raises(DomainError):
        ingest.chunk(uid, 0, 0, "0" * 64, b"xxxxx")
    assert ingest.reset_file(uid, 0) == {"offset": 0}
    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            progress = session.execute(
                select(upload_file_progress).where(
                    upload_file_progress.c.upload_id == uid
                )
            ).one()
            assert (progress.received_bytes, progress.chunk_count) == (0, 0)
    finally:
        engine.dispose()

    ingest.chunk(uid, 0, 0, hashlib.sha256(data).hexdigest(), data)
    committed = ingest.complete(uid)
    assert committed["state"] == "COMMITTED"
    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            progress = session.execute(
                select(upload_file_progress).where(
                    upload_file_progress.c.upload_id == uid
                )
            ).one()
            assert progress.received_bytes == len(data)
            compat = session.execute(
                select(state_records.c.payload).where(
                    state_records.c.kind == "upload",
                    state_records.c.record_id == uid,
                )
            ).scalar_one()
            assert compat["state"] == "COMMITTED"
    finally:
        engine.dispose()

    projector = app.state.projector
    projector.sync_dirty()
    app.state.query_gate.ready = True
    with TestClient(app) as http:
        response = http.get(
            "/api/uploads",
            headers={"Authorization": "Bearer " + settings.token},
        )
    assert response.status_code == 200
    assert [item["id"] for item in response.json()] == [uid]

    # A second episode joins the same collection; moving and deleting it keeps
    # membership and collection ownership consistent.
    second_document = json.loads(json.dumps(document))
    second_document["session_id"] = "session-test-002"
    second_row = ingest.create(second_document, "default", "project/test")
    second_data = data
    ingest.chunk(
        second_row["id"],
        0,
        0,
        hashlib.sha256(second_data).hexdigest(),
        second_data,
    )
    ingest.complete(second_row["id"])
    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            members = session.execute(
                select(upload_collection_members).where(
                    upload_collection_members.c.collection_id
                    == row["collection_id"]
                )
            ).all()
            assert {item.upload_id for item in members} == {uid, second_row["id"]}
    finally:
        engine.dispose()
    moved = dict(
        ingest.store.get("upload", second_row["id"]),
        collection_id="another-collection",
        dataset_name="another dataset",
    )
    ingest.store.put("upload", second_row["id"], moved)
    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            assert session.execute(
                select(upload_collection_members.c.collection_id).where(
                    upload_collection_members.c.upload_id == second_row["id"]
                )
            ).scalar_one() == "another-collection"
            assert session.execute(
                select(upload_collections).where(
                    upload_collections.c.id == "another-collection"
                )
            ).one().dataset_name == "another dataset"
    finally:
        engine.dispose()
    ingest.store.put("upload", second_row["id"], second_row)
    ingest.store.delete("upload", second_row["id"])
    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            assert session.execute(
                select(upload_records).where(
                    upload_records.c.id == second_row["id"]
                )
            ).first() is None
            assert session.execute(
                select(upload_files).where(
                    upload_files.c.upload_id == second_row["id"]
                )
            ).all() == []
            assert session.execute(
                select(upload_collections).where(
                    upload_collections.c.id == "another-collection"
                )
            ).first() is None
            assert session.execute(
                select(state_records).where(
                    state_records.c.kind == "upload",
                    state_records.c.record_id == second_row["id"],
                )
            ).first() is None
    finally:
        engine.dispose()


def test_upload_domain_idempotency_chunk_recovery_and_commit_reconcile(
    settings_factory,
):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    document, data = manifest(settings)
    row = ingest.create(document, "default", "")
    uid = row["id"]
    assert ingest.create(document, "default", "")["id"] == uid
    with pytest.raises(DomainError):
        ingest.create(document, "default", "other-prefix")
    changed = {**document, "instruction": "different task"}
    changed["profile_hash"] = digest(changed["profile"])
    with pytest.raises(DomainError):
        ingest.create(changed, "default", "")

    first = data[:5]
    rest = data[5:]
    ingest.chunk(uid, 0, 0, hashlib.sha256(first).hexdigest(), first)
    restarted = IngestService(settings, store=app.state.ingest.store)
    assert restarted.offsets(uid)["offsets"] == [5]
    with pytest.raises(DomainError):
        restarted.complete(uid)
    with pytest.raises(DomainError):
        restarted.chunk(uid, 0, 0, hashlib.sha256(rest).hexdigest(), rest)
    restarted.chunk(uid, 0, 5, hashlib.sha256(rest).hexdigest(), rest)
    assert restarted.complete(uid)["state"] == "COMMITTED"
    assert restarted.complete(uid)["manifest_hash"] == digest(document)

    # Simulate a crash after the directory rename and before the COMMITTED
    # write; reconcile must complete the normalized row and progress.
    second_document = json.loads(json.dumps(document))
    second_document["session_id"] = "session-test-reconcile"
    second = restarted.create(second_document, "default", "")
    restarted.chunk(
        second["id"], 0, 0, hashlib.sha256(data).hexdigest(), data
    )
    source = restarted.root(second)
    target = restarted.final_dir(second)
    target.parent.mkdir(parents=True, exist_ok=True)
    committing = {**second, "state": "COMMITTING"}
    restarted.store.put("upload", second["id"], committing)
    source.rename(target)
    IngestService(settings, store=app.state.ingest.store).reconcile()
    assert restarted.store.get("upload", second["id"])["state"] == "COMMITTED"
    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            progress = session.execute(
                select(upload_file_progress).where(
                    upload_file_progress.c.upload_id == second["id"]
                )
            ).one()
            assert progress.received_bytes == len(data)
    finally:
        engine.dispose()


def test_upload_progress_chunk_writes_are_local_and_recovery_preserves_counts(
    settings_factory,
):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    first_data = b"first-file"
    second_data = b"second-file"
    files = [
        {
            "path": "episode0/first.bin",
            "size_bytes": len(first_data),
            "sha256": hashlib.sha256(first_data).hexdigest(),
        },
        {
            "path": "episode0/nested/second.bin",
            "size_bytes": len(second_data),
            "sha256": hashlib.sha256(second_data).hexdigest(),
        },
    ]
    document = manifest(settings)[0]
    document["files"] = files
    row = ingest.create(document, "default", "")
    uid = row["id"]

    engine = ingest.store.session_factory.kw["bind"]
    statements = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement.lower())

    event.listen(engine, "before_cursor_execute", capture)
    try:
        head = first_data[:4]
        tail = first_data[4:]
        ingest.chunk(uid, 0, 0, hashlib.sha256(head).hexdigest(), head)
        ingest.chunk(
            uid, 0, len(head), hashlib.sha256(tail).hexdigest(), tail
        )
        # A duplicate chunk confirms progress without changing the counter.
        ingest.chunk(
            uid, 0, 0, hashlib.sha256(head).hexdigest(), head
        )
        ingest.chunk(
            uid,
            1,
            0,
            hashlib.sha256(second_data).hexdigest(),
            second_data,
        )
        assert not any(
            "upload_files" in sql
            and ("insert into" in sql or "update " in sql)
            for sql in statements
        ), statements
        progress = ingest.store.upload_progress_map(uid)
        assert progress[0]["received_bytes"] == len(first_data)
        assert progress[0]["chunk_count"] == 2
        assert progress[1]["chunk_count"] == 1

        # Reset clears one file only, then a new append counts from zero.
        ingest.reset_file(uid, 1)
        assert ingest.store.upload_progress_map(uid)[1]["chunk_count"] == 0
        ingest.chunk(
            uid,
            1,
            0,
            hashlib.sha256(second_data).hexdigest(),
            second_data,
        )
        progress = ingest.store.upload_progress_map(uid)
        assert progress[1]["chunk_count"] == 1

        # Simulate a crash after fsync but before the progress checkpoint.
        with ingest.store.session_factory.begin() as session:
            session.execute(
                update(upload_file_progress)
                .where(
                    upload_file_progress.c.upload_id == uid,
                    upload_file_progress.c.file_index == 0,
                )
                .values(received_bytes=0)
            )
        changed = ingest.store.reconcile_upload_progress(
            uid,
            [len(first_data), len(second_data)],
            manifest_files=files,
        )
        assert changed == [0]
        recovered = ingest.store.upload_progress_map(uid)
        assert recovered[0]["received_bytes"] == len(first_data)
        assert recovered[0]["chunk_count"] == 2
        assert recovered[1]["received_bytes"] == len(second_data)
        assert recovered[1]["chunk_count"] == 1

        # A conflicting manifest identity for an existing file is rejected.
        conflicting = [dict(files[0], sha256="0" * 64), files[1]]
        with pytest.raises(DomainError) as caught:
            ingest.store.record_upload_progress(
                uid,
                0,
                len(first_data),
                manifest_files=conflicting,
            )
        assert caught.value.code == 409

        # Batch reads preserve the requested input order.
        second_document = json.loads(json.dumps(document))
        second_document["session_id"] = "session-test-bulk-order"
        second_document["files"] = [files[1]]
        second = ingest.create(second_document, "default", "")
        loaded = ingest.store.get_many("upload", [second["id"], uid])
        assert [item["id"] for item in loaded] == [second["id"], uid]
        with pytest.raises(DomainError) as missing:
            ingest.store.get_many("upload", [uid, "missing-upload"])
        assert missing.value.code == 404
    finally:
        event.remove(engine, "before_cursor_execute", capture)


def test_upload_domain_json_import_export_and_bidirectional_verify(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    document, data = manifest(settings)
    document["session_id"] = "legacy-session"
    manifest_hash = digest(document)
    upload_id = "legacy-upload-0001"
    upload = {
        "id": upload_id,
        "state": "COMMITTED",
        "created_at": 100,
        "committed_at": 101,
        "session_id": "legacy-session",
        "robot_id": settings.robot_id,
        "project_id": settings.project_id,
        "robot_type": document["profile"]["robot_type"],
        "runtime_id": "legacy-runtime",
        "provider": "legacy",
        "profile_hash": document["profile_hash"],
        "collection_id": "legacy-collection",
        "dataset_name": "legacy dataset",
        "collection_date": "20261113",
        "batch_id": "date-20261113",
        "collection_layout": True,
        "target": "default",
        "prefix": "project/test",
        "raw_path": "/tmp/legacy-upload/data",
        "manifest_hash": manifest_hash,
        "manifest_inline": document,
        "file_count": 1,
        "total_bytes": len(data),
        "instruction": "fold cloth",
        "capture_mode": "mock",
        "imported": False,
        "custom_dynamic_field": {"nested": [1, 2, 3]},
    }
    source.put("upload", upload_id, upload)
    source.put(
        "job",
        "legacy-job",
        {"id": "legacy-job", "state": "CONVERTED", "created_at": 99},
    )
    before = {
        kind: source.all(kind, with_ids=True) for kind in source.kinds()
    }

    imported = import_json(settings, source_root)
    assert imported["records"] == 2
    assert imported["upload_domain"] == {
        "records": 1,
        "manifests": {"inline": 1},
    }
    store_engine, sessions = _session(settings)
    try:
        with sessions() as session:
            record = session.execute(
                select(upload_records).where(
                    upload_records.c.id == upload_id
                )
            ).mappings().one()
            restored_payload = deserialize_upload_row(record)
            assert digest(restored_payload) == digest(upload)
            assert record["payload_types"] == {
                "created_at": "int",
                "committed_at": "int",
            }
            assert record["extra_payload"]["custom_dynamic_field"] == {
                "nested": [1, 2, 3]
            }
            file_row = session.execute(
                select(upload_files).where(
                    upload_files.c.upload_id == upload_id
                )
            ).one()
            assert (file_row.path, file_row.size_bytes) == (
                document["files"][0]["path"],
                len(data),
            )
            progress = session.execute(
                select(upload_file_progress).where(
                    upload_file_progress.c.upload_id == upload_id
                )
            ).one()
            assert progress.received_bytes == len(data)
    finally:
        store_engine.dispose()

    verified = verify_state(settings, source_root)
    assert verified["ok"] is True, verified
    assert verified["upload_domain"]["records"] == 1
    assert verified["upload_domain"]["files"] == 1
    assert verified["upload_domain"]["dynamic_field_counts"][
        "custom_dynamic_field"
    ] == 1
    assert verified["upload_domain"]["dynamic_field_counts"][
        "manifest_inline"
    ] == 1
    assert verified["upload_domain"]["compat_projection_mismatches"] == []

    destination = tmp_path / "exported-state"
    exported = export_json(settings, destination)
    assert exported["records"] == 2
    restored = Store(destination)
    assert {
        kind: restored.all(kind, with_ids=True) for kind in restored.kinds()
    } == before

    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                delete(upload_collection_members).where(
                    upload_collection_members.c.upload_id == upload_id
                )
            )
        tampered = verify_state(settings, source_root)
        assert tampered["ok"] is False
        assert tampered["upload_domain"]["collection_mismatches"]
        repaired = backfill_upload_domain(settings)
        assert repaired["ok"] is True
        assert verify_state(settings, source_root)["ok"] is True
        with engine.begin() as connection:
            connection.execute(
                update(state_records)
                .where(
                    state_records.c.kind == "upload",
                    state_records.c.record_id == upload_id,
                )
                .values(payload=upload | {"state": "COMMITTED", "tampered": True})
            )
        mismatch = verify_state(settings, source_root)
        assert mismatch["ok"] is False
        assert upload_id in mismatch["upload_domain"][
            "compat_projection_mismatches"
        ]
    finally:
        engine.dispose()


def test_private_image_evidence_round_trip_bulk_order_and_projection(
    settings_factory,
):
    from pipeline.server.ingest import public_upload
    from pipeline.server.jobs import JobRunner
    from pipeline.server.postgres.projector import WorkbenchProjector

    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    document, data = manifest(settings)
    row = ingest.create(document, "default", "project/test")
    uid = row["id"]
    ingest.chunk(uid, 0, 0, hashlib.sha256(data).hexdigest(), data)
    stored = ingest.store.get("upload", uid)
    evidence = {
        "version": 1,
        "rules_version": 1,
        "provider": "arx_direct_teaching",
        "decoder": {"pillow": "12.3.0"},
        "cameras": {
            "head": {
                "frames": 4,
                "width": 32,
                "height": 24,
                "encoding": "JPEG",
                "mode": "RGB",
            }
        },
        "upload_id": uid,
        "manifest_hash": stored["manifest_hash"],
        "files": document["files"],
        "capture_profile_hash": document["profile_hash"],
        "runtime_profile_hash": "r" * 64,
    }
    stored.update(
        state="COMMITTED",
        image_validation_v1=evidence,
        raw_path="/tmp/not-used",
    )
    ingest.store.put("upload", uid, stored, manifest=document)
    loaded = ingest.store.get("upload", uid)
    assert loaded["image_validation_v1"] == evidence
    assert "image_validation_v1" not in public_upload(loaded)
    assert loaded["image_validation_v1"] == evidence

    engine, sessions = _session(settings)
    try:
        with sessions() as session:
            extra = session.execute(
                select(upload_records.c.extra_payload).where(
                    upload_records.c.id == uid
                )
            ).scalar_one()
            assert extra["image_validation_v1"] == evidence
    finally:
        engine.dispose()

    second_document = json.loads(json.dumps(document))
    second_document["session_id"] = "session-test-private-order"
    second = ingest.create(second_document, "default", "project/test")
    bulk = ingest.store.get_many("upload", [second["id"], uid])
    assert [item["id"] for item in bulk] == [second["id"], uid]
    assert bulk[1]["image_validation_v1"] == evidence
    runner = JobRunner.__new__(JobRunner)
    runner.store = ingest.store
    assert [
        item["id"] for item in runner._load_uploads([second["id"], uid])
    ] == [second["id"], uid]

    projector = WorkbenchProjector.__new__(WorkbenchProjector)
    projector.upload_rows = lambda rows: [
        {**item, "projected": True} for item in rows
    ]
    projected = projector._project_uploads(
        {uid: loaded},
        {("upload", uid): {"content_hash": "hash", "robot_type": "ARX_X5"}},
        {},
        "2026-01-01T00:00:00Z",
    )
    assert projected[uid]["display_payload"]["projected"] is True
    assert "image_validation_v1" not in projected[uid]["display_payload"]
    assert "image_validation_v1" not in json.dumps(projected[uid], default=str)


def test_upload_domain_backfill_is_idempotent_and_reports_missing_manifests(
    settings_factory,
):
    settings = _settings(settings_factory)
    document, data = manifest(settings)
    document["session_id"] = "pre-d1-inline"
    upload_id = "pre-d1-upload"
    payload = {
        "id": upload_id,
        "state": "COMMITTED",
        "created_at": 1.5,
        "robot_type": document["profile"]["robot_type"],
        "collection_id": "pre-d1-collection",
        "dataset_name": "pre d1",
        "manifest_hash": digest(document),
        "manifest_inline": document,
        "file_count": 1,
        "total_bytes": len(data),
        "instruction": "fold",
        "capture_mode": "mock",
    }
    minimal = {
        "id": "pre-d1-minimal",
        "state": "UPLOADING",
        "created_at": 2,
        "robot_type": "agilex_aloha",
        "collection_id": "pre-d1-minimal-collection",
        "dataset_name": "minimal",
        "manifest_hash": "0" * 64,
        "file_count": 2,
        "total_bytes": 10,
    }
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert(),
                [
                    {
                        "kind": "upload",
                        "record_id": upload_id,
                        "payload": payload,
                        "created_at": 1.5,
                        "content_hash": digest(payload),
                        "version": 1,
                    },
                    {
                        "kind": "upload",
                        "record_id": "pre-d1-minimal",
                        "payload": minimal,
                        "created_at": 2.0,
                        "content_hash": digest(minimal),
                        "version": 1,
                    },
                ],
            )
    finally:
        engine.dispose()

    first = backfill_upload_domain(settings)
    assert first["records"] == 2
    assert first["manifests"] == {"inline": 1, "missing": 1}
    assert first["files"] == 1
    assert first["missing_files"] == ["pre-d1-minimal"]
    assert first["ok"] is False
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            versions = dict(
                connection.execute(
                    select(upload_records.c.id, upload_records.c.version)
                ).all()
            )
    finally:
        engine.dispose()
    second = backfill_upload_domain(settings)
    assert second["files"] == 1
    assert second["members"] == 2
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            assert dict(
                connection.execute(
                    select(upload_records.c.id, upload_records.c.version)
                ).all()
            ) == versions
    finally:
        engine.dispose()


def test_pending_conversion_uploads_reads_normalized_table(settings_factory):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    document, data = manifest(settings)
    upload = app.state.ingest.create(document, "default", "")
    app.state.ingest.chunk(
        upload["id"], 0, 0, hashlib.sha256(data).hexdigest(), data
    )
    app.state.ingest.complete(upload["id"])
    pending = app.state.ingest.store.pending_conversion_uploads()
    assert [row["id"] for row in pending] == [upload["id"]]


def test_upload_robot_change_moves_incremental_projection_scope(settings_factory):
    settings = _settings(settings_factory)
    app = create_app(settings, background=False)
    store = app.state.ingest.store
    store.put(
        "upload",
        "moving-upload",
        {
            "id": "moving-upload",
            "state": "COMMITTED",
            "created_at": 1,
            "robot_type": "sim",
            "collection_id": "moving-collection",
        },
    )
    assert "moving-upload" in app.state.projector._scope_rows({"sim"})["upload"]
    store.put(
        "upload",
        "moving-upload",
        {
            "id": "moving-upload",
            "state": "COMMITTED",
            "created_at": 1,
            "robot_type": "agilex_aloha",
            "collection_id": "moving-collection",
        },
    )
    assert "moving-upload" not in app.state.projector._scope_rows({"sim"})["upload"]
    assert (
        "moving-upload"
        in app.state.projector._scope_rows({"agilex_aloha"})["upload"]
    )
    with store.session_factory() as session:
        row = session.execute(
            select(upload_records).where(upload_records.c.id == "moving-upload")
        ).mappings().one()
        assert row["robot_type"] == "agilex_aloha"


def test_unbackfilled_upload_blocks_export_and_is_reported(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    payload = {
        "id": "unbackfilled",
        "state": "COMMITTED",
        "created_at": 1,
        "robot_type": "sim",
    }
    source = tmp_path / "source-state"
    Store(source).put("upload", "unbackfilled", payload)
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert().values(
                    kind="upload",
                    record_id="unbackfilled",
                    payload=payload,
                    created_at=1,
                    content_hash=digest(payload),
                    version=1,
                )
            )
    finally:
        engine.dispose()
    verified = verify_state(settings, source)
    assert verified["ok"] is False
    assert ["upload", "unbackfilled"] in verified["missing_in_database"]
    assert "unbackfilled" in verified["upload_domain"][
        "compat_projection_mismatches"
    ]
    with pytest.raises(DomainError) as error:
        export_json(settings, tmp_path / "blocked")
    assert error.value.code == 409
    repaired = backfill_upload_domain(settings)
    assert repaired["records"] == 1
    assert verify_state(settings, source)["ok"] is True


def test_upload_numeric_filters_are_applied_before_sql_limit(settings_factory):
    settings = _settings(settings_factory)
    engine, sessions = _session(settings)
    store = PostgresStore(settings, sessions)
    try:
        for identifier, created_at, total_bytes, file_count, metric in (
            ("new-low", 500, 1, 1, 5),
            ("old-high", 100, 10, 10, 50),
            ("new-bool", 400, True, True, True),
            ("new-string", 300, "10", "10", "50"),
        ):
            store.put(
                "upload",
                identifier,
                {
                    "id": identifier,
                    "state": "COMMITTED",
                    "created_at": created_at,
                    "total_bytes": total_bytes,
                    "file_count": file_count,
                    "metric": metric,
                },
            )

        assert [
            row["id"]
            for row in store.query_records(
                "upload",
                states={"COMMITTED"},
                number_gte={"total_bytes": 5},
                limit=1,
            )
        ] == ["old-high"]
        assert [
            row["id"]
            for row in store.query_records(
                "upload",
                states={"COMMITTED"},
                number_lt={"file_count": 2},
            )
        ] == ["new-low"]
        assert [
            row["id"]
            for row in store.query_records(
                "upload",
                states={"COMMITTED"},
                non_numeric={"total_bytes"},
            )
        ] == ["new-bool", "new-string"]

        assert [
            row["id"]
            for row in store.query_records(
                "upload",
                states={"COMMITTED"},
                number_gte={"metric": 10},
                limit=1,
            )
        ] == ["old-high"]
        assert [
            row["id"]
            for row in store.query_records(
                "upload",
                states={"COMMITTED"},
                non_numeric={"metric"},
            )
        ] == ["new-bool", "new-string"]
    finally:
        engine.dispose()
