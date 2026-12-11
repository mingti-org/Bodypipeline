import io
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from test_client import request

from pipeline.client.app import create_app
from pipeline.client.service import CaptureService


def stopped_capture(service, key="latency-test-001"):
    row = service.create(request(key))
    service.start(row["id"])
    deadline = time.monotonic() + 3
    while not service.adapter.count and time.monotonic() < deadline:
        time.sleep(0.01)
    assert service.adapter.count
    return service.stop(row["id"])


def test_stop_saves_locally_without_packaging_or_blocking_next_capture(
    settings_factory, monkeypatch
):
    from dataclasses import replace

    service = CaptureService(settings_factory())

    def forbidden_package(*args, **kwargs):
        pytest.fail("Stopping a capture must not package data for transfer")

    service.backend = replace(service.backend, package=forbidden_package)
    try:
        first = stopped_capture(service)
        assert first["state"] == "SAVED"
        assert Path(first["saved_path"]).exists()
        second = stopped_capture(service, "latency-test-002")
        assert second["state"] == "SAVED"
        assert Path(first["saved_path"]).exists()
        assert "upload_state" not in first
        assert not (Path(first["raw_root"]).parent / "manifest.json").exists()
    finally:
        service.adapter.close()


def test_http_start_save_status_and_preview(settings_factory):
    settings = settings_factory()
    app = create_app(settings, background=False)
    with TestClient(app) as http:
        http.post("/api/login", json={"token": settings.token})
        http.headers["Origin"] = "http://testserver"
        response = http.post("/api/captures/start", json=request())
        assert response.status_code == 201
        first = response.json()
        assert first["state"] == "RECORDING"
        assert (
            http.post("/api/captures/start", json=request()).json()["id"] == first["id"]
        )
        status = http.get("/api/capture-status").json()
        assert len(status) == 1
        assert status[0]["state"] == "RECORDING"
        assert "profile" not in status[0]
        assert "idempotency_key" not in status[0]
        assert "raw_root" in status[0]
        assert "profile" in http.get("/api/captures").json()[0]
        full = http.get("/api/cameras/front/frame")
        low = http.get("/api/cameras/front/frame?preview=low")
        assert low.status_code == 200
        assert low.headers["cache-control"] == "no-store"
        assert Image.open(io.BytesIO(full.content)).size == (640, 360)
        assert Image.open(io.BytesIO(low.content)).size == (320, 180)
        assert len(low.content) < len(full.content)
        assert http.get("/api/cameras/front/frame?preview=invalid").status_code == 422
        stopped = http.post(f"/api/captures/{first['id']}/stop").json()
        assert stopped["state"] == "SAVED"
        assert "upload_state" not in stopped
        assert Path(stopped["saved_path"]).exists()
        assert http.post(f"/api/captures/{first['id']}/keep").status_code == 404
        assert http.post(f"/api/captures/{first['id']}/retry-upload").status_code == 409
        assert http.get("/api/targets").status_code == 404
        second = http.post(
            "/api/captures/start", json=request("latency-test-002")
        ).json()
        assert second["state"] == "RECORDING"
        assert http.post(f"/api/captures/{second['id']}/stop").json()["state"] == "SAVED"
        assert http.post("/api/captures/start", json=request()).status_code == 409
        assert http.get(f"/api/captures/{first['id']}").json()["upload_state"] == "QUEUED"
        assert http.post(f"/api/captures/{first['id']}/discard").status_code == 409


def test_combined_start_does_not_repeat_unknown_hardware_call(
    settings_factory, monkeypatch
):
    settings = settings_factory()
    app = create_app(settings, background=False)
    calls = []

    def unknown(*args):
        calls.append(args)
        raise TimeoutError("unknown result")

    monkeypatch.setattr(app.state.service.adapter, "start", unknown)
    with TestClient(app) as http:
        http.post("/api/login", json={"token": settings.token})
        http.headers["Origin"] = "http://testserver"
        assert (
            http.post("/api/captures/start", json=request()).json()["state"]
            == "RECOVERY_REQUIRED"
        )
        assert http.post("/api/captures/start", json=request()).status_code == 409
        assert len(calls) == 1


def test_background_client_waits_for_next_recording(settings_factory, monkeypatch):
    import httpx

    def reject_network(*args, **kwargs):
        pytest.fail("A local capture must not make an outbound HTTP request")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", reject_network)
    settings = settings_factory()
    app = create_app(settings)
    with TestClient(app) as http:
        http.post("/api/login", json={"token": settings.token})
        http.headers["Origin"] = "http://testserver"
        row = http.post("/api/captures/start", json=request()).json()
        time.sleep(0.1)
        result = http.post(f"/api/captures/{row['id']}/stop").json()
        assert result["state"] == "SAVED"
        saved = Path(result["saved_path"])
        before = {str(p): p.read_bytes() for p in saved.rglob("*") if p.is_file()}
        time.sleep(0.3)
        assert http.get(f"/api/captures/{row['id']}").json()["state"] == "SAVED"
        assert before == {str(p): p.read_bytes() for p in saved.rglob("*") if p.is_file()}
        assert hasattr(app.state, "uploader")
