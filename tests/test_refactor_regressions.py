import hashlib
import json
from collections import Counter
from pathlib import Path

import pytest
from test_ingest import manifest

from pipeline.server.app import create_app
from pipeline.server.postgres.database import redact_dsn
from pipeline.shared.config import Settings


def test_status_checks_each_result_availability_once(settings_factory, monkeypatch):
    app = create_app(settings_factory("server"), background=False)
    store = app.state.ingest.store
    for number in range(8):
        store.put(
            "job",
            f"ready-{number}",
            {
                "id": f"ready-{number}",
                "state": "CONVERTED",
                "dataset_ready": True,
                "robot_type": "alpha",
                "created_at": number,
                "dataset_name": f"Dataset {number}",
            },
        )
    calls = Counter()

    def available(row):
        calls[row["id"]] += 1
        return True

    lists = app.state.lists
    lists.index.warm()
    monkeypatch.setattr(lists, "dataset_available", available)
    result = lists.status("alpha")
    assert result["counts"]["results"] == 8
    assert sum(calls.values()) == 8
    assert set(calls.values()) == {1}


def test_upload_completion_reads_fresh_manifest_once(settings_factory, monkeypatch):
    app = create_app(settings_factory("server"), background=False)
    ingest = app.state.ingest
    document, data = manifest(ingest.settings)
    upload = ingest.create(document, "default", "")
    ingest.chunk(
        upload["id"],
        0,
        0,
        hashlib.sha256(data).hexdigest(),
        data,
    )
    original = ingest.manifest
    calls = Counter()

    def counted(row, fresh=False):
        calls["fresh" if fresh else "cached"] += 1
        return original(row, fresh=fresh)

    monkeypatch.setattr(ingest, "manifest", counted)
    completed = ingest.complete(upload["id"])
    assert completed["state"] == "COMMITTED"
    assert calls == {"fresh": 1}


def test_database_dsn_redaction_hides_password():
    value = redact_dsn("postgresql+psycopg://user:top-secret@localhost/imply")
    assert "top-secret" not in value
    assert "localhost/imply" in value


def test_graceful_shutdown_timeout_is_bounded(settings_factory):
    assert settings_factory("server").graceful_shutdown_seconds == 10
    with pytest.raises(ValueError, match="graceful_shutdown_seconds"):
        settings_factory("server", graceful_shutdown_seconds=0)


def test_isolation_root_rejects_overlap_escape_and_forbidden(
    settings_factory, tmp_path
):
    isolation = tmp_path / "isolation"
    isolation.mkdir()
    root = isolation / "run"
    root.mkdir()
    data = isolation / "data"
    data.mkdir()
    with pytest.raises(ValueError, match="root 与 data_root"):
        settings_factory(
            "server",
            root=root,
            data_root=root,
            isolation_root=isolation,
        )
    outside = tmp_path / "outside"
    outside.mkdir()
    with pytest.raises(ValueError, match="isolation_root"):
        settings_factory(
            "server", root=outside, isolation_root=isolation
        )
    link = isolation / "escape"
    link.symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="isolation_root"):
        settings_factory("server", root=link, isolation_root=isolation)
    with pytest.raises(ValueError, match="禁止路径"):
        settings_factory(
            "server",
            root=root,
            isolation_root=isolation,
            forbidden_roots=[isolation],
        )


def test_verify_role_refuses_slurm_and_auto_process(settings_factory):
    with pytest.raises(ValueError, match="Slurm"):
        settings_factory(
            "server", runtime_role="verify", slurm={"enabled": True}
        )
    with pytest.raises(ValueError, match="自动转换"):
        settings_factory(
            "server", runtime_role="verify", auto_process=True
        )


def test_settings_load_rejects_environment_conflicts(tmp_path, monkeypatch):
    profile = json.loads(Path("configs/agilex-aloha.json").read_text())
    profile["minimum_frames"] = 2
    profile_path = tmp_path / "profile.json"
    profile_path.write_text(json.dumps(profile))
    root = tmp_path / "root"
    root.mkdir()
    config_path = tmp_path / "server.json"
    config_path.write_text(
        json.dumps(
            {
                "root": str(root),
                "token": "human-" + "x" * 32,
                "device_token": "device-" + "x" * 32,
                "profile_path": str(profile_path),
                "database_url": "postgresql://user:super-secret@127.0.0.1:5432/imply_configured",
                "database_mode": "off",
            }
        )
    )
    monkeypatch.setenv(
        "PIPELINE_DATABASE_URL",
        "postgresql://user@127.0.0.1:5432/imply_environment",
    )
    with pytest.raises(ValueError, match="冲突"):
        Settings.load("server", str(config_path))
    monkeypatch.delenv("PIPELINE_DATABASE_URL", raising=False)
    monkeypatch.setenv("PIPELINE_DATABASE_MODE", "postgres")
    with pytest.raises(ValueError, match="冲突"):
        Settings.load("server", str(config_path))
    monkeypatch.delenv("PIPELINE_DATABASE_MODE", raising=False)
    loaded = Settings.load("server", str(config_path))
    assert "super-secret" not in repr(loaded)
