import hashlib
import json
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_client import request

from pipeline.client.app import create_app
from pipeline.client.nas_archive import NasArchiveAgent
from pipeline.client.nas_archive_ssh import SshArchive
from pipeline.client.nas_cleanup import NasCleanup
from pipeline.client.service import CaptureService
from pipeline.shared.core import Store


@pytest.fixture
def cleanup_fixture(tmp_path, monkeypatch):
    service, row, hdf5, raw = capture_fixture(tmp_path)
    config = service.settings.capture["nas_archive"]
    root = Path(config["root"])
    root.mkdir()
    key = tmp_path / "placeholder"
    key.touch()
    config.update(transport="ssh", host="nas", user="gyh", identity_file=str(key),
                  known_hosts_file=str(key), local_cleanup={"mode": "delete"})
    receiver = Path(__file__).resolve().parents[1] / "scripts/nas_archive_receive.py"
    def local_transport(self, _):
        self.command = [sys.executable, str(receiver), str(root)]
        self.host = "nas"

    monkeypatch.setattr(SshArchive, "__init__", local_transport)
    monkeypatch.setenv("SSH_ORIGINAL_COMMAND", "grus-capture-archive-v1")
    data = Path(service.settings.capture["data_root"])
    session = data / ".bodypipeline" / "datasets" / "collection" / "sessions" / row["id"] / "raw"
    episode = session / "episode0"
    episode.mkdir(parents=True)
    hidden = [episode / ("episode" + path.suffix) for path in (hdf5, raw)]
    for source, alias in zip((hdf5, raw), hidden):
        os.link(source, alias)
    row["raw_root"] = str(session)
    service.save(row)
    archive = NasArchiveAgent(service)
    assert archive.process_once()
    row = service.store.get("capture", row["id"])
    assert row["nas_state"] == "ACKED", row.get("nas_error")
    row["nas_uploaded_at"] -= 2 * 86400
    service.save(row)
    return NasCleanup(archive, lambda: False), row, (hdf5, raw, *hidden)


def test_cleanup_preview_delete_then_restore(cleanup_fixture):
    cleanup, row, paths = cleanup_fixture
    original = [path.read_bytes() for path in paths]
    cleanup.mode = "preview"
    cleanup.tick()
    assert all(path.is_file() for path in paths)
    cleanup.mode = "delete"
    cleanup.next_run = 0
    cleanup.tick()
    assert not any(path.exists() for path in paths)
    current = cleanup.service.store.get("capture", row["id"])
    assert current["nas_local_state"] == "PRUNED"
    assert current["nas_state"] == "ACKED"
    restored = cleanup.restore(row["id"])
    assert [path.read_bytes() for path in paths] == original
    assert paths[0].samefile(paths[2]) and paths[1].samefile(paths[3])
    assert restored["nas_local_state"] == "RESTORED"
    assert not cleanup.eligible(restored)


@pytest.mark.parametrize("reason", ["corrupt", "changed", "extra_link", "pinned", "recent",
                                   "upload_pending", "busy"])
def test_cleanup_preserves_ineligible_or_unverified_episode(cleanup_fixture, reason):
    cleanup, row, paths = cleanup_fixture
    if reason == "corrupt":
        target = Path(row["nas_path"]) / paths[0].name
        target.write_bytes(b"x" * target.stat().st_size)
    elif reason == "changed":
        paths[0].write_bytes(b"x" * paths[0].stat().st_size)
    elif reason == "extra_link":
        os.link(paths[0], paths[0].with_suffix(".extra"))
    elif reason == "pinned":
        cleanup.pin(row["id"], True)
    elif reason == "recent":
        row["nas_uploaded_at"] = time.time()
        cleanup.service.save(row)
    elif reason == "upload_pending":
        row["upload_state"] = "RETRY"
        cleanup.service.save(row)
    elif reason == "busy":
        cleanup.busy = lambda: True
    cleanup.tick()
    assert all(path.is_file() for path in paths)


@pytest.mark.parametrize("method", ["rename", "unlink"])
def test_cleanup_resumes_after_interruption(cleanup_fixture, monkeypatch, method):
    cleanup, row, paths = cleanup_fixture
    original = getattr(Path, method)
    calls = 0

    def fail_once(path, *args, **kwargs):
        nonlocal calls
        if method == "rename" or path.parent.name == ".nas-cleanup":
            calls += 1
            if calls == 2:
                raise OSError("simulated interruption")
        return original(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, method, fail_once)
        with pytest.raises(OSError, match="simulated interruption"):
            cleanup.clean(row)
    resumed = NasCleanup(cleanup.archive, lambda: False)
    resumed.tick()
    assert not any(path.exists() for path in paths)
    assert cleanup.service.store.get("capture", row["id"])["nas_local_state"] == "PRUNED"


class MemoryService:
    def __init__(self, tmp_path, **archive):
        self.settings = SimpleNamespace(
            capture={
                "data_root": str(tmp_path / "captures"),
                "nas_archive": {
                    "enabled": True,
                    "root": str(tmp_path / "nas"),
                    "require_mount": False,
                    **archive,
                },
            }
        )
        self.lock = threading.RLock()
        self.store = Store(tmp_path / "state")
        self.save = self._save

    def _save(self, row):
        self.store.put("capture", row["id"], row)
        return row


def capture_fixture(tmp_path):
    service = MemoryService(tmp_path)
    data = Path(service.settings.capture["data_root"])
    public = data / "insert" / "alice" / "20261201"
    public.mkdir(parents=True)
    hdf5 = public / "episode7.hdf5"
    raw = public / "episode7.raw"
    hdf5.write_bytes(b"hdf5" * 1000)
    raw.write_bytes(b"raw" * 600)
    row = {
        "id": "capture-seven",
        "state": "SAVED",
        "conversion_state": "DONE",
        "nas_archive_requested": True,
        "data_path": str(public),
        "raw_root": str(public / ".session" / "raw"),
        "published_path": str(hdf5),
        "published_raw_path": str(raw),
        "saved_path": str(hdf5),
        "created_at": 1.0,
        "upload_state": "ACKED",
        "robot_id": "robot",
        "project_id": "project",
        "dataset_name": "insert",
        "task_name": "insert",
        "collector_name": "alice",
        "profile_hash": "a" * 64,
    }
    service.save(row)
    return service, row, hdf5, raw


def test_archives_hdf5_raw_and_manifest_with_independent_receipt(tmp_path):
    service, row, hdf5, raw = capture_fixture(tmp_path)
    agent = NasArchiveAgent(service)

    assert agent.process_once() is True

    saved = service.store.get("capture", row["id"])
    assert saved["nas_state"] == "ACKED", saved.get("nas_error")
    target = Path(saved["nas_path"])
    assert saved["nas_state"] == "ACKED"
    assert saved["nas_receipt"]["transport"] == "nfs-archive"
    assert saved["nas_receipt"]["verified_by"] == "sha256"
    assert target == tmp_path / "nas/insert/alice/20261201/episode7"
    assert (target / "episode7.hdf5").read_bytes() == b"hdf5" * 1000
    assert (target / "episode7.raw").read_bytes() == b"raw" * 600
    manifest = json.loads((target / "archive-manifest.json").read_text())
    assert manifest["session_id"] == "capture-seven"
    assert len(saved["nas_receipt"]["files"]) == 2
    assert (
        saved["nas_receipt"]["files"][0]["sha256"]
        == hashlib.sha256(hdf5.read_bytes()).hexdigest()
    )
    assert (
        saved["nas_receipt"]["files"][1]["sha256"]
        == hashlib.sha256(raw.read_bytes()).hexdigest()
    )
    assert Path(saved["nas_file_path"]) == target / "episode7.hdf5"
    assert Path(saved["published_path"]).is_file()


def test_existing_verified_archive_is_idempotent_after_client_restart(tmp_path):
    service, row, _, _ = capture_fixture(tmp_path)
    agent = NasArchiveAgent(service)
    assert agent.process_once()
    first = service.store.get("capture", row["id"])
    assert first["nas_state"] == "ACKED", first.get("nas_error")
    target = Path(first["nas_path"])
    before = (target / "episode7.hdf5").stat().st_ino

    row.update(nas_state="RETRY", nas_retry_at=0)
    service.save(row)
    assert NasArchiveAgent(service).process_once()

    saved = service.store.get("capture", row["id"])
    assert saved["nas_state"] == "ACKED"
    assert (target / "episode7.hdf5").stat().st_ino == before


def test_ssh_archive_checks_receiver_and_recovers_lost_receipt(tmp_path, monkeypatch):
    service, row, hdf5, raw = capture_fixture(tmp_path)
    root = tmp_path / "nas"
    root.mkdir()
    credential = tmp_path / "placeholder"
    credential.touch()
    service.settings.capture["nas_archive"].update(
        transport="ssh", host="nas", user="gyh",
        identity_file=str(credential), known_hosts_file=str(credential),
    )
    receiver = Path(__file__).resolve().parents[1] / "scripts/nas_archive_receive.py"
    initialize = SshArchive.__init__

    def local_transport(self, config):
        initialize(self, config)
        self.command = [sys.executable, str(receiver), str(root)]

    monkeypatch.setattr(SshArchive, "__init__", local_transport)
    monkeypatch.setenv("SSH_ORIGINAL_COMMAND", "grus-capture-archive-v1")
    assert NasArchiveAgent(service).process_once()
    saved = service.store.get("capture", row["id"])
    assert saved["nas_state"] == "ACKED", saved.get("nas_error")
    assert saved["nas_receipt"]["transport"] == "ssh-archive"
    archive = Path(saved["nas_path"])
    assert (archive / hdf5.name).read_bytes() == hdf5.read_bytes()
    assert (archive / raw.name).read_bytes() == raw.read_bytes()
    inode = (archive / raw.name).stat().st_ino

    row.update(nas_state="RETRY", nas_retry_at=0)
    service.save(row)
    assert NasArchiveAgent(service).process_once()
    assert service.store.get("capture", row["id"])["nas_state"] == "ACKED"
    assert (archive / raw.name).stat().st_ino == inode

    (archive / raw.name).write_bytes(b"x" * raw.stat().st_size)
    service.save(row)
    assert NasArchiveAgent(service).process_once()
    failed = service.store.get("capture", row["id"])
    assert failed["nas_state"] == "RETRY"
    assert "SHA-256 mismatch" in failed["nas_error"]


def test_corrupt_archive_is_not_reported_as_committed(tmp_path):
    service, row, hdf5, _ = capture_fixture(tmp_path)
    agent = NasArchiveAgent(service)
    assert agent.process_once()
    first = service.store.get("capture", row["id"])
    assert first["nas_state"] == "ACKED", first.get("nas_error")
    target = Path(first["nas_path"])
    (target / "episode7.hdf5").write_bytes(b"corrupt")

    row.update(nas_state="RETRY", nas_retry_at=0, nas_error=None)
    service.save(row)
    assert agent.process_once()

    saved = service.store.get("capture", row["id"])
    assert saved["nas_state"] == "RETRY"
    assert "校验失败" in saved["nas_error"]
    assert hdf5.is_file()


def test_discard_prevents_new_archive(tmp_path):
    service, row, hdf5, _ = capture_fixture(tmp_path)
    row["nas_state"] = "RETRY"
    row["discard_requested"] = True
    service.save(row)

    assert NasArchiveAgent(service).process_once() is False
    assert not (tmp_path / "nas/insert").exists()
    assert hdf5.is_file()


def test_unsafe_session_id_never_escapes_nas_root(tmp_path):
    service, row, _, _ = capture_fixture(tmp_path)
    row["id"] = "a..b"
    row.pop("nas_state", None)
    service.store.put("capture", row["id"], row)
    row["created_at"] = 2.0
    service.store.put("capture", "capture-seven", {**row, "id": "capture-seven"})

    assert NasArchiveAgent(service).process_once()
    saved = service.store.get("capture", "a..b")
    assert saved["nas_state"] == "RETRY"
    assert "会话标识不安全" in saved["nas_error"]
    assert not (tmp_path / "nas/incoming").exists()


def test_new_capture_is_marked_and_app_owns_archive_agent(settings_factory, tmp_path):
    settings = settings_factory(
        capture={
            "data_root": str(tmp_path / "captures"),
            "nas_archive": {
                "enabled": True,
                "root": str(tmp_path / "nas"),
                "require_mount": False,
            },
        }
    )
    service = CaptureService(settings)
    row = service.create(request("nas-new-capture"))
    assert row["nas_archive_requested"] is True

    app = create_app(settings, background=False)
    assert app.state.nas_archive.enabled is True
    assert app.state.nas_archive.root == tmp_path / "nas"
