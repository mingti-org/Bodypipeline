import json
import threading
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from test_next_recording_upload import record

from pipeline.client.app import create_app
from pipeline.server.app import create_app as server_app
from pipeline.shared.config import Settings
from pipeline.shared.core import file_hash


@pytest.mark.parametrize("workers", [1, 3])
def test_upload_workers_claim_distinct_records_and_refill(
    settings_factory, monkeypatch, workers
):
    app = create_app(settings_factory(upload_concurrency=workers))
    service = app.state.service
    rows = [record(service, f"concurrent-{index}") for index in range(4)]
    for row in rows:
        current = service.store.get("capture", row["id"])
        current.update(upload_state="QUEUED", retry_at=0)
        service.save(current)

    server = server_app(settings_factory("server"), background=False)
    client_class = httpx.Client
    condition = threading.Condition()
    entered = []
    gates = {}
    release_all = threading.Event()
    completed = []
    upload = app.state.uploader.upload

    def observed_upload(row):
        try:
            upload(row)
        finally:
            with condition:
                completed.append(row["id"])
                condition.notify_all()

    monkeypatch.setattr(app.state.uploader, "upload", observed_upload)
    with TestClient(server) as receiver:
        def relay(req):
            if req.method == "PUT":
                uid = req.url.path.split("/")[3]
                with condition:
                    assert uid not in gates, "record was uploaded more than once"
                    gate = gates[uid] = threading.Event()
                    entered.append(uid)
                    if release_all.is_set():
                        gate.set()
                    condition.notify_all()
                assert gate.wait(15), "test did not release upload"
            response = receiver.request(
                req.method, req.url.raw_path.decode(),
                headers=req.headers, content=req.content,
            )
            return httpx.Response(response.status_code, content=response.content)

        monkeypatch.setattr(httpx, "Client", lambda **kwargs: client_class(
            **kwargs, transport=httpx.MockTransport(relay)))
        with TestClient(app):
            try:
                with condition:
                    assert condition.wait_for(lambda: len(entered) == workers, timeout=10)
                states = [service.store.get("capture", row["id"]) for row in rows]
                assert sum(row["upload_state"] == "UPLOADING" for row in states) == workers
                assert sum(row["upload_state"] == "QUEUED" for row in states) == 4 - workers
                # One completion must refill its slot while the other workers
                # remain blocked in independent transfers.
                gates[entered[0]].set()
                with condition:
                    assert condition.wait_for(lambda: len(entered) == workers + 1, timeout=10)
                assert sum(not gate.is_set() for gate in gates.values()) == workers
                with condition:
                    release_all.set()
                    for gate in gates.values():
                        gate.set()
                    assert condition.wait_for(lambda: len(completed) == len(rows), timeout=10)
            finally:
                with condition:
                    release_all.set()
                    for gate in gates.values():
                        gate.set()

        assert len(entered) == len(set(entered)) == 4
        for row in rows:
            done = service.store.get("capture", row["id"])
            assert done["upload_state"] == "ACKED"
            receipt = server.state.ingest.store.get("upload", done["upload_id"])
            manifest = json.loads((Path(row["raw_root"]).parent / "manifest.json").read_text())
            assert receipt["state"] == "COMMITTED"
            assert file_hash(Path(receipt["raw_path"]) / "episode.hdf5") == manifest["files"][0]["sha256"]


@pytest.mark.parametrize("value", [0, 17, -1, 1.5, "3", True, None])
def test_upload_concurrency_rejects_invalid_configuration(settings_factory, tmp_path, value):
    settings = settings_factory()
    path = tmp_path / "client.json"
    path.write_text(json.dumps({
        "token": settings.token, "device_token": settings.device_token,
        "profile_path": settings.profile_path, "upload_concurrency": value,
    }))
    with pytest.raises(ValueError, match="upload_concurrency"):
        Settings.load("client", str(path))
