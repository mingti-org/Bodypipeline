import hashlib
import importlib.util
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from test_next_recording_upload import record

from pipeline.client.service import CaptureService
from pipeline.client.upload import UploadAgent
from pipeline.server.app import create_app as server_app
from pipeline.shared.core import DomainError


def test_uploaded_delete_retains_record_and_moves_local_copies(settings_factory, monkeypatch):
    service = CaptureService(settings_factory())
    row = record(service, "uploaded-delete")
    row.update(upload_state="ACKED", upload_id="remote-one")
    service.save(row)
    raw = Path(row["raw_root"])
    staging = raw.parent / "ssh-upload"
    staging.mkdir()
    (staging / "copy.hdf5").write_bytes(b"staged copy")
    calls = []

    def remote(*args):
        calls.append(args)
        assert raw.exists()
        return {"trashed": True, "trash_path": "/data/share/robotsdata/arx/trash/task/one.hdf5"}

    monkeypatch.setattr("pipeline.client.upload_trash.trash_uploaded_copy", remote)
    deleted = service.delete(row["id"])
    assert deleted["state"] == "DISCARDED"
    assert not raw.exists()
    assert Path(deleted["trash_path"]).is_dir()
    assert (Path(deleted["trash_path"]) / "ssh-upload/copy.hdf5").read_bytes() == b"staged copy"
    assert service.store.get("capture", row["id"])["started_at"] == row["started_at"]
    assert service.delete(row["id"])["state"] == "DISCARDED"
    assert len(calls) == 1
    assert len(service.store.all("capture")) == 1


def test_remote_failure_preserves_local_data_and_allows_delete_retry(settings_factory, monkeypatch):
    service = CaptureService(settings_factory())
    row = record(service, "delete-remote-offline")
    row["upload_state"] = "ACKED"
    service.save(row)

    def offline(*args):
        raise DomainError("receiver offline")

    monkeypatch.setattr("pipeline.client.upload_trash.trash_uploaded_copy", offline)
    with pytest.raises(DomainError, match="删除未完成"):
        service.delete(row["id"])
    failed = service.store.get("capture", row["id"])
    assert failed["state"] == "SAVED"
    assert Path(failed["raw_root"]).exists()
    assert failed["delete_error"] and not failed["delete_pending"]
    monkeypatch.setattr("pipeline.client.upload_trash.trash_uploaded_copy", lambda *a: {"trashed": True})
    assert service.delete(row["id"])["state"] == "DISCARDED"


def test_active_upload_is_not_deleted(settings_factory):
    service = CaptureService(settings_factory())
    row = record(service, "delete-during-upload")
    row["upload_state"] = "UPLOADING"
    service.save(row)
    with pytest.raises(DomainError, match="正在上传"):
        service.delete(row["id"])
    assert Path(row["raw_root"]).exists()


def test_legacy_http_upload_is_quarantined_by_its_server(settings_factory, monkeypatch):
    service = CaptureService(settings_factory())
    first = record(service, "legacy-delete-first")
    record(service, "legacy-delete-next")
    server = server_app(settings_factory("server"), background=False)
    client_class = httpx.Client
    with TestClient(server) as receiver:
        def relay(request):
            response = receiver.request(request.method, request.url.raw_path.decode(),
                                        headers=request.headers, content=request.content)
            return httpx.Response(response.status_code, content=response.content)

        monkeypatch.setattr(httpx, "Client", lambda **kwargs: client_class(
            **kwargs, transport=httpx.MockTransport(relay)))
        assert UploadAgent(service).process_once()
        uploaded = service.store.get("capture", first["id"])
        assert uploaded["upload_state"] == "ACKED"
        original = Path(uploaded["receipt"]["raw_path"])
        assert original.exists()
        assert service.delete(first["id"])["state"] == "DISCARDED"
        receipt = server.state.ingest.store.get("upload", uploaded["upload_id"])
        assert receipt["state"] == "TRASHED"
        assert Path(receipt["raw_path"]).exists()
        assert not original.exists()
        assert server.state.ingest.trash(uploaded["upload_id"])["state"] == "TRASHED"


@pytest.fixture
def remote_trash():
    path = Path(__file__).resolve().parents[1] / "scripts/arx_upload_trash.py"
    spec = importlib.util.spec_from_file_location("remote_trash", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.trash


def test_remote_trash_is_bounded_idempotent_and_keeps_bytes(tmp_path, remote_trash):
    root = tmp_path / "arx"
    source = root / "task/alice/20261023/episode7.hdf5"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"sealed hdf5")
    request = {"relative_path": "task/alice/20261023/episode7.hdf5", "session_id": "session-one",
               "sha256": hashlib.sha256(source.read_bytes()).hexdigest()}
    first = remote_trash(root, request)
    assert not source.exists()
    destination = Path(first["trash_path"])
    assert destination.is_relative_to(root / "trash")
    assert destination.read_bytes() == b"sealed hdf5"
    assert remote_trash(root, request) == first


@pytest.mark.parametrize("relative", ["/etc/episode1.hdf5", "../a/20261023/episode1.hdf5",
                                      "trash/a/20261023/episode1.hdf5"])
def test_remote_trash_rejects_non_episode_paths(tmp_path, remote_trash, relative):
    with pytest.raises(ValueError):
        remote_trash(tmp_path, {"relative_path": relative, "session_id": "one"})


def test_wrong_hash_does_not_move_remote_data(tmp_path, remote_trash):
    source = tmp_path / "task/alice/20261023/episode1.hdf5"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"different recording")
    with pytest.raises(ValueError, match="摘要不一致"):
        remote_trash(tmp_path, {"relative_path": "task/alice/20261023/episode1.hdf5",
                               "session_id": "one", "sha256": "0" * 64})
    assert source.exists()
