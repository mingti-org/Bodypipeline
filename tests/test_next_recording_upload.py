import json
import time
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from test_client import request

from pipeline.client.service import CaptureService
from pipeline.client.upload import UploadAgent
from pipeline.server.app import create_app as server_app
from pipeline.shared.core import DomainError, file_hash


def record(service, key, **changes):
    row = service.create(request(key, **changes))
    service.start(row["id"])
    time.sleep(0.12)
    return service.stop(row["id"])


def test_dataset_name_and_directory_include_collector(settings_factory):
    service = CaptureService(settings_factory())
    directory = service.create_data_path("折叠 毛巾", "张三")
    assert directory["date"].isdigit() and len(directory["date"]) == 8
    assert (
        Path(directory["path"])
        == service._capture_root() / "折叠 毛巾" / "张三" / directory["date"]
    )
    one = service.create(
        request("dataset-one", dataset_name="折叠 毛巾", collector_name="张三")
    )
    two = service.create(
        request("dataset-two", dataset_name="折叠 毛巾", collector_name="李四")
    )
    assert one["dataset_name"] == directory["dataset_name"] == "折叠 毛巾-张三"
    assert one["task_name"] == "折叠 毛巾"
    assert one["collection_id"] != two["collection_id"]


def test_waiting_or_failed_start_does_not_upload_previous(
    settings_factory, monkeypatch
):
    service = CaptureService(settings_factory())
    first = record(service, "first-recording")
    assert not UploadAgent(service).process_once()
    second = service.create(request("pending-recording"))
    monkeypatch.setattr(
        service.adapter, "start", lambda *args: {"pending": True, "started": False}
    )
    service.start(second["id"])
    assert (
        service.store.get("capture", first["id"]).get("upload_state", "NONE") == "NONE"
    )
    monkeypatch.setattr(
        service.adapter,
        "status",
        lambda: {
            "session_id": second["id"],
            "phase": "RECORDING",
            "recording_started_at": time.time(),
        },
    )
    service.sync_pending_starts()
    queued = service.store.get("capture", first["id"])
    assert queued["upload_state"] == "QUEUED"
    assert queued["upload_trigger_id"] == second["id"]
    assert not (Path(first["raw_root"]).parent / "manifest.json").exists()


@pytest.mark.parametrize("discard,failed", [(True, False), (False, True)])
def test_discarded_or_failed_episode_never_uploads(settings_factory, discard, failed):
    service = CaptureService(settings_factory())
    first = record(service, "excluded-recording")
    if discard:
        service.stop(first["id"], discard=True)
    if failed:
        service.stop(first["id"], fault="recorder fault")
    second = record(service, "next-recording")
    assert (
        service.store.get("capture", first["id"]).get("upload_state", "NONE") == "NONE"
    )
    assert not UploadAgent(service).process_once()
    service.stop(second["id"], discard=True)


def test_unknown_start_does_not_upload(settings_factory, monkeypatch):
    service = CaptureService(settings_factory())
    first = record(service, "successful-first")

    def fail(*args):
        raise TimeoutError("unknown start")

    monkeypatch.setattr(service.adapter, "start", fail)
    second = service.create(request("failed-next-start"))
    assert service.start(second["id"])["state"] == "RECOVERY_REQUIRED"
    assert (
        service.store.get("capture", first["id"]).get("upload_state", "NONE") == "NONE"
    )


def test_upload_resumes_after_lost_chunk_response_and_preserves_source(
    settings_factory, monkeypatch
):
    settings = settings_factory(chunk_bytes=1024)
    service = CaptureService(settings)
    first = record(service, "upload-first", dataset_name="fold", collector_name="alice")
    second = record(
        service, "upload-second", dataset_name="fold", collector_name="alice"
    )
    assert service.store.get("capture", first["id"])["upload_state"] == "QUEUED"
    assert (
        service.store.get("capture", second["id"]).get("upload_state", "NONE") == "NONE"
    )
    raw = Path(first["raw_root"])
    originals = {
        str(path): file_hash(path) for path in raw.rglob("*") if path.is_file()
    }
    server = server_app(settings_factory("server"), background=False)
    client_class = httpx.Client
    lost_response = True
    offsets = []
    with TestClient(server) as receiver:

        def relay(req):
            nonlocal lost_response
            response = receiver.request(
                req.method,
                req.url.raw_path.decode(),
                headers=req.headers,
                content=req.content,
            )
            if req.method == "PUT":
                offsets.append(int(req.url.params["offset"]))
                if lost_response:
                    lost_response = False
                    raise httpx.ReadError("lost reply after server wrote chunk")
            return httpx.Response(
                response.status_code, headers=response.headers, content=response.content
            )

        def factory(**kwargs):
            return client_class(**kwargs, transport=httpx.MockTransport(relay))

        monkeypatch.setattr(httpx, "Client", factory)
        uploader = UploadAgent(service)
        assert uploader.process_once()
        retry = service.store.get("capture", first["id"])
        assert retry["upload_state"] == "RETRY"
        assert retry["retry_at"] > time.time()
        assert not uploader.process_once()
        restarted = CaptureService(settings)
        restarted.recover()
        retry = restarted.store.get("capture", first["id"])
        retry["retry_at"] = 0
        restarted.save(retry)
        assert UploadAgent(restarted).process_once()
        done = restarted.store.get("capture", first["id"])
        assert done["upload_state"] == "ACKED"
        assert offsets[:2] == [0, 1024]
        received = server.state.ingest.store.get("upload", done["upload_id"])
        assert received["state"] == "COMMITTED"
        assert received["dataset_name"] == "fold-alice"
        manifest = json.loads((raw.parent / "manifest.json").read_text())
        assert manifest["collector_name"] == "alice"
        assert received["collection_id"] == first["collection_id"]
        assert (
            file_hash(Path(received["raw_path"]) / "episode.hdf5")
            == manifest["files"][0]["sha256"]
        )
        assert originals == {
            str(path): file_hash(path) for path in raw.rglob("*") if path.is_file()
        }
        with pytest.raises(DomainError):
            restarted.stop(first["id"], discard=True)
        restarted.adapter.close()


def test_upgrade_preserves_history_and_names_next_confirmed_episode(settings_factory):
    settings = settings_factory()
    service = CaptureService(settings)
    first = record(service, "legacy-latest", dataset_name="pour", collector_name="bob")
    first.pop("task_name")
    first.pop("upload_trigger_checked")
    first["dataset_name"] = "pour"
    service.save(first)
    restarted = CaptureService(settings)
    restarted.recover()
    saved = restarted.store.get("capture", first["id"])
    assert saved["dataset_name"] == "pour"
    assert saved.get("upload_state", "NONE") == "NONE"
    assert saved["upload_trigger_checked"]
    record(restarted, "post-upgrade-next", dataset_name="pour", collector_name="bob")
    confirmed = restarted.store.get("capture", first["id"])
    assert confirmed["dataset_name"] == "pour-bob"
    assert confirmed["task_name"] == "pour"
    assert confirmed["upload_state"] == "QUEUED"
    confirmed["upload_state"] = "UPLOADING"
    restarted.save(confirmed)
    recovered = CaptureService(settings)
    recovered.recover()
    assert recovered.store.get("capture", first["id"])["upload_state"] == "QUEUED"


def test_discarding_latest_does_not_confirm_an_older_episode(settings_factory):
    service = CaptureService(settings_factory())
    old = record(service, "older-history")
    latest = record(service, "latest-history")
    # Model pre-upgrade history, which was never eligible for transfer.
    old = service.store.get("capture", old["id"])
    old.pop("upload_state")
    service.save(old)
    service.stop(latest["id"], discard=True)
    record(service, "after-discard")
    assert service.store.get("capture", old["id"]).get("upload_state", "NONE") == "NONE"
