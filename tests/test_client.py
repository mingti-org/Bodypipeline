import time

import pytest
from fastapi.testclient import TestClient

from pipeline.client.app import create_app
from pipeline.client.service import CaptureService
from pipeline.shared.core import DomainError


def request(key="test-key-001", **changes):
    return dict(
        instruction="Fold the cloth",
        idempotency_key=key,
        local_root="default",
        local_prefix="",
        **changes,
    )


def test_mock_capture_lifecycle(settings_factory):
    s = settings_factory()
    service = CaptureService(s)
    row = service.create(request())
    assert service.create(request())["id"] == row["id"]
    assert service.start(row["id"])["state"] == "RECORDING"
    assert service.start(row["id"])["state"] == "RECORDING"
    time.sleep(0.2)
    stopped = service.stop(row["id"])
    assert stopped["state"] == "SAVED"
    assert "upload_state" not in stopped
    from pathlib import Path

    raw = Path(stopped["raw_root"])
    assert raw.is_dir() and list(raw.rglob("*.jpg"))
    assert Path(stopped["saved_path"]).exists()
    assert not (raw.parent / "manifest.json").exists()
    assert not (raw.parent / "episode.hdf5").exists()
    # Saved data remains saved across restarts without a confirmation request.
    restarted = CaptureService(s)
    restarted.recover()
    assert restarted.store.get("capture", row["id"])["state"] == "SAVED"
    dropped = restarted.stop(row["id"], discard=True)
    assert dropped["state"] == "DISCARDED"
    assert not raw.exists() and Path(dropped["trash_path"]).exists()
    service.adapter.close()
    restarted.adapter.close()


def test_discard_is_local(settings_factory):
    service = CaptureService(settings_factory())
    row = service.create(request())
    service.start(row["id"])
    time.sleep(0.1)
    dropped = service.stop(row["id"], discard=True)
    assert dropped["state"] == "DISCARDED"
    assert "upload_state" not in dropped
    service.adapter.close()


def test_unknown_start_is_not_retried(settings_factory):
    class Adapter:
        starts = 0

        def health(self):
            return {"ready": True}

        def start(self, *args):
            self.starts += 1
            raise TimeoutError("unknown result")

    adapter = Adapter()
    service = CaptureService(settings_factory(), adapter)
    row = service.create(request())
    assert service.start(row["id"])["state"] == "RECOVERY_REQUIRED"
    with pytest.raises(DomainError):
        service.start(row["id"])
    assert adapter.starts == 1
    second = service.create(request("test-key-002"))
    with pytest.raises(DomainError):
        service.start(second["id"])


def test_path_and_idempotency_guards(settings_factory):
    service = CaptureService(settings_factory())
    service.create(request())
    changed = request()
    changed["instruction"] = "different"
    with pytest.raises(DomainError):
        service.create(changed)
    for value in ["../outside", "/absolute", "foo;rm", "foo//bar", r"foo\bar"]:
        invalid = request("invalid-key")
        invalid["local_prefix"] = value
        with pytest.raises(DomainError):
            service.create(invalid)


def test_cookie_auth_csrf_and_device_separation(settings_factory):
    s = settings_factory()
    with TestClient(create_app(s, background=False)) as http:
        page = http.get("/")
        assert page.status_code == 200
        assert page.headers["cache-control"] == "no-store"
        assert http.get("/assets/app.js").headers["cache-control"] == "no-store"
        assert http.get("/api/config").status_code == 401
        assert (
            http.get(
                "/api/config", headers={"Authorization": "Bearer " + s.device_token}
            ).status_code
            == 401
        )
        assert http.post("/api/login", json={"token": s.token}).status_code == 200
        assert http.get("/api/config").status_code == 200
        assert http.post("/api/captures", json=request()).status_code == 403
        assert (
            http.post(
                "/api/captures", json=request(), headers={"Origin": "http://testserver"}
            ).status_code
            == 201
        )
        assert http.get("/api/cameras/not-a-camera/frame").status_code == 404
        assert (
            http.get("/api/cameras/front/frame").headers["content-type"] == "image/jpeg"
        )


def test_health_fault_preserves_local_data_after_stop(settings_factory):
    service = CaptureService(settings_factory())
    row = service.create(request())
    service.start(row["id"])
    time.sleep(0.1)
    stopped = service.stop(row["id"], fault="disk low-water mark")
    assert stopped["state"] == "SAVED"
    assert stopped["capture_failed"]
    assert stopped["error"] == "disk low-water mark"
    # A subsequent ordinary stop does not erase the latched failure.
    assert service.stop(row["id"])["capture_failed"]


@pytest.mark.parametrize("legacy_state", ["REVIEW", "SEALING", "SEALED"])
def test_recover_preserves_transfer_metadata(settings_factory, legacy_state):
    from pathlib import Path

    settings = settings_factory()
    service = CaptureService(settings)
    row = service.create(request())
    raw = Path(row["raw_root"])
    raw.mkdir(parents=True)
    (raw / "existing.txt").write_text("preserve me")
    row.update(state=legacy_state, stopped_at=time.time(),
               upload_state="QUEUED", remote_target="default", remote_prefix="",
               upload_error="offline", retry_at=0)
    service.save(row)
    restarted = CaptureService(settings)
    restarted.recover()
    saved = restarted.store.get("capture", row["id"])
    assert saved["state"] == "SAVED"
    assert saved["upload_state"] == "QUEUED"
    assert saved["remote_target"] == "default"
    assert saved["retry_at"] == 0
    assert (raw / "existing.txt").read_text() == "preserve me"
    restarted.recover()
    assert restarted.store.get("capture", row["id"])["state"] == "SAVED"
    service.adapter.close()
    restarted.adapter.close()
