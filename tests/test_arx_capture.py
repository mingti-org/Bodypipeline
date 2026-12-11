from capture_artifacts import package_capture
import copy
import io
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import h5py
import numpy as np
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from pipeline.client.adapters.registry import get_capture_backend
from pipeline.client.arx_bridge import ArxRecorder, create_bridge
from pipeline.client.capture_sources.arx_buttons import ArxButtonSequence
from pipeline.client.service import CaptureService
from pipeline.server.ingest import IngestService
from pipeline.server.jobs import JobRunner
from pipeline.server.providers.arx import ArxProvider
from pipeline.shared.arx import CAMERAS, SOURCES, ArxWriter, package_arx_capture
from pipeline.shared.capture_formats import ARX_HDF5_FORMAT, ARX_RAW_SCHEMA
from pipeline.shared.core import DomainError, digest, file_hash


def profile(*, approved=False):
    result = json.loads(Path("configs/arx-x5-direct-teaching.json").read_text())
    result.update(
        minimum_frames=2, semantics_approved=approved, clock_verified=approved
    )
    return result


def settings_for(settings_factory, role="client", *, approved=False, **kwargs):
    return settings_factory(
        role,
        mode="ros2",
        capture_backend="arx_ros2",
        profiles={
            "arx": {
                "profile": profile(approved=approved),
                "provider": "arx",
                "raw_formats": [ARX_HDF5_FORMAT],
                "label": "ARX 方舟双臂",
            }
        },
        default_profile="arx",
        capture={
            "start_timeout": 0.4,
            "stale_timeout": 0.15,
            "start_trigger": "immediate",
        },
        bridge_token="bridge-" + "b" * 32,
        **kwargs,
    )


def jpeg():
    output = io.BytesIO()
    Image.new("RGB", (64, 48), (31, 62, 93)).save(output, "JPEG")
    return output.getvalue()


def sample(index, timestamp=None):
    # Deliberately above nominal robot limits: conversion must preserve it.
    values = np.arange(14, dtype=np.float32) + 10 + index * 0.001
    timestamp = timestamp if timestamp is not None else 10 + index / 30
    return {
        "qpos": values,
        "qvel": values * 0.01,
        "effort": values * 0.02,
        "eef": values * 0.1,
        "timestamp": timestamp,
        "source_timestamps": {name: 1000 + timestamp for name in SOURCES},
        "images": {name: jpeg() for name in CAMERAS},
    }


class Source:
    def __init__(self, _settings=None):
        self.available = True
        self.reads = 0
        self.closed = False
        self.error = None

    def read(self):
        if self.error:
            raise RuntimeError(self.error)
        if not self.available:
            return None
        self.reads += 1
        return sample(self.reads, time.monotonic())

    def health(self):
        return {"ready": not self.closed}

    def frame(self, _camera):
        return jpeg() if self.available else None

    def close(self):
        self.closed = True


def wait_for(predicate, timeout=2):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    assert predicate()


class ButtonSource(Source):
    def __init__(self):
        super().__init__()
        self.buttons = ArxButtonSequence()
        self.buttons.observe([0, 0], time.monotonic())
        self.stale_receipts = True
        self.enable_calls = 0
        self.reset_calls = 0
        self.reset_reference_ready = True

    def ensure_observation(self):
        return self.health()

    def enable_arm(self):
        self.enable_calls += 1
        self.buttons.observe([1, 0, 0, 0], time.monotonic(), ignore=True)
        return {"enabled": True}

    def check_reset(self):
        if not self.reset_reference_ready:
            raise DomainError("尚未记录收拢位姿", 409)
        return True

    def reset_arm(self):
        self.reset_calls += 1
        return {"resetting": True, "message": "正在返回收拢位姿"}

    def arm_recording(self, at):
        self.buttons.arm(at)

    def recording_started(self, at):
        self.buttons.recording_started(at)

    def preparation(self):
        return self.buttons.status()

    def disarm_recording(self):
        self.buttons.disarm()

    def press(self, values):
        self.buttons.observe(values, time.monotonic())

    def prepare(self):
        self.press([0, 1])
        self.press([0, 0])
        self.press([1, 0])

    def read(self):
        result = super().read()
        if result:
            result["received_monotonic"] = (
                0 if self.stale_receipts else time.monotonic()
            )
            if self.stale_receipts:
                result["qpos"][:] = 999
        return result


def test_button_start_writes_no_preparation_or_buffered_frames(
    settings_factory, tmp_path
):
    from pipeline.client.app import create_app

    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", start_timeout=2)
    source = ButtonSource()
    recorder = ArxRecorder(settings, source)
    app = create_app(settings)
    app.state.service.adapter.close()
    app.state.service.adapter = recorder
    with TestClient(app) as http:
        headers = {"Authorization": "Bearer " + settings.token}
        body = {"dataset_name": "test", "idempotency_key": "button-start-test"}
        source.prepare()  # Old presses cannot trigger the next request.
        row = http.post("/api/captures/start", headers=headers, json=body).json()
        assert row["state"] == "STARTING" and row["start_pending"]
        assert "started_at" not in row
        raw = Path(row["raw_root"])
        first_reads = source.reads
        wait_for(lambda: source.reads >= first_reads + 3)
        assert not (raw / "episode0").exists()
        source.press([0, 0])
        source.prepare()
        wait_for(lambda: recorder.status()["phase"] == "STARTING")
        first_reads = source.reads
        wait_for(lambda: source.reads >= first_reads + 3)
        assert recorder.status()["frames"] == 0
        assert not (raw / "episode0").exists()  # Received before trigger, read later.
        boundary = time.monotonic()
        source.stale_receipts = False
        wait_for(lambda: recorder.status()["frames"] >= 3)
        wait_for(
            lambda: (
                http.get(f"/api/captures/{row['id']}", headers=headers).json()["state"]
                == "RECORDING"
            ),
            timeout=4,
        )
        row = http.get(f"/api/captures/{row['id']}", headers=headers).json()
        assert row["state"] == "RECORDING" and not row["start_pending"]
        assert row["started_at"] > row["start_requested_at"]
        stopped = http.post(f"/api/captures/{row['id']}/stop", headers=headers).json()
        assert stopped["state"] == "SAVED"
        with h5py.File(raw / "episode0/episode.hdf5") as handle:
            assert handle.attrs["complete"]
            assert np.all(handle["observations/qpos"][:] < 999)
            assert np.all(handle["timestamps/monotonic"][:] >= boundary)



@pytest.mark.parametrize("pending", [False, True])
def test_return_to_initial_pose_saves_episode_without_confirmation(
    settings_factory, tmp_path, pending
):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(auto_stop=True, return_pose_min_frames=5)
    source = ButtonSource() if pending else Source()
    if pending:
        settings.capture["start_trigger"] = "arx_buttons"
        source.stale_receipts = False
    recorder = ArxRecorder(settings, source)
    capture = CaptureService(settings, recorder)
    try:
        row = capture.create({
            "dataset_name": "return-home",
            "idempotency_key": "return-home-test",
            "local_root": "default",
        })
        started = capture.start(row["id"])
        assert started["state"] == ("STARTING" if pending else "RECORDING")
        if pending:
            source.prepare()
            wait_for(lambda: recorder.status()["frames"] >= 6)
            assert recorder.status()["phase"] == "RECORDING"
            source.press([0, 1])
        wait_for(lambda: recorder.status()["phase"] == "STOPPED")
        frames = recorder.status()["frames"]
        assert frames >= 6
        assert recorder.status()["stop_reason"] == (
            "data[1] 回位完成，自动保存" if pending else "机械臂回到起始姿态"
        )
        capture.sync_pending_starts()
        capture.sync_recording_stops()
        finished = capture.store.get("capture", row["id"])
        assert finished["state"] == "SAVED"
        assert not finished["capture_failed"]
        assert finished["started_at"] <= finished["stopped_at"]
        with h5py.File(Path(row["raw_root"]) / "episode0/episode.hdf5") as handle:
            assert handle.attrs["complete"]
            assert len(handle["observations/qpos"]) == frames
    finally:
        recorder.close()



def test_home_key_waits_for_actual_return_before_saving(settings_factory, tmp_path):
    class ReturnHomeSource(ButtonSource):
        offset = 0.0

        def read(self):
            result = super().read()
            if result:
                result["qpos"][:] = self.offset
            return result

    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", return_pose_min_frames=5)
    source = ReturnHomeSource()
    source.stale_receipts = False
    recorder = ArxRecorder(settings, source)
    capture = CaptureService(settings, recorder)
    try:
        row = capture.create({"dataset_name": "home-key", "idempotency_key": "home-key-test", "local_root": "default"})
        capture.start(row["id"])
        source.prepare()
        # Remaining near the starting pose cannot finish without a home press.
        wait_for(lambda: recorder.status()["frames"] >= 8)
        assert recorder.status()["phase"] == "RECORDING"
        capture.sync_pending_starts()
        source.offset = 0.7
        before = recorder.status()["frames"]
        wait_for(lambda: recorder.status()["frames"] >= before + 2)
        source.press([0, 1])
        wait_for(lambda: recorder.status().get("save_requested_at") is not None)
        capture.sync_recording_stops()
        assert "等待回到起始姿态" in capture.store.get("capture", row["id"])["recording_message"]
        # A key press alone cannot save while the arm is still away from home.
        before = recorder.status()["frames"]
        wait_for(lambda: recorder.status()["frames"] >= before + 3)
        assert recorder.status()["phase"] == "RECORDING"
        source.press([0, 0])
        source.offset = 0.0
        wait_for(lambda: recorder.status()["phase"] == "STOPPED")
        capture.sync_recording_stops()
        finished = capture.store.get("capture", row["id"])
        assert finished["state"] == "SAVED"
        assert finished["recording_message"] is None
        with h5py.File(finished["saved_path"]) as handle:
            assert handle.attrs["complete"]
            assert np.allclose(handle["observations/qpos"][-1], 0)
    finally:
        recorder.close()



def test_continuous_capture_saves_three_episodes_without_client_polling(
    settings_factory, tmp_path
):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", return_pose_min_frames=5)
    source = ButtonSource()
    source.stale_receipts = False
    recorder = ArxRecorder(settings, source)
    capture = CaptureService(settings, recorder)
    try:
        row = capture.create({
            "dataset_name": "pour", "collector_name": "gzq",
            "local_root": "default", "idempotency_key": "continuous-first",
            "continuous": True,
        })
        assert capture.start(row["id"])["start_pending"]
        completed = []
        for _ in range(3):
            current_id = recorder.status()["session_id"]
            source.press([0, 0])
            source.press([1, 0])
            wait_for(lambda: recorder.status()["phase"] == "RECORDING")
            wait_for(lambda: recorder.status()["frames"] >= 6)
            source.press([0, 1])
            wait_for(lambda: recorder.status()["session_id"] != current_id)
            assert recorder.status()["phase"] == "PREPARING"
            finished = recorder.sessions[current_id]
            assert finished["phase"] == "STOPPED" and not finished["fail"]
            path = Path(finished["raw_root"]) / "episode0/episode.hdf5"
            with h5py.File(path) as handle:
                assert handle.attrs["complete"]
                assert handle.attrs["session_id"] == current_id
            completed.append((path, file_hash(path)))
        # No Client sync or frontend request was needed to advance three times.
        assert len(capture.store.all("capture")) == 1
        capture.sync_continuous()
        rows = capture.store.all("capture")
        assert len(rows) == 4
        assert sum(item["state"] == "SAVED" for item in rows) == 3
        assert sum(item["state"] == "STARTING" for item in rows) == 1
        assert all(item["dataset_name"] == "pour-gzq" and item["collector_name"] == "gzq" for item in rows)
        completed_rows = sorted((item for item in rows if item["state"] == "SAVED"), key=lambda item: item["started_at"])
        assert [item.get("upload_state", "NONE") for item in completed_rows] == ["QUEUED", "QUEUED", "NONE"]
        assert len({item["raw_root"] for item in rows}) == 4
        capture.sync_continuous()
        assert len(capture.store.all("capture")) == 4
        # Restarting the Client observes the existing Bridge, without sending start.
        restarted = CaptureService(settings, recorder)
        restarted.recover()
        restarted.sync_continuous()
        assert len(restarted.store.all("capture")) == 4
        waiting = next(item for item in restarted.store.all("capture") if item["state"] == "STARTING")
        assert restarted.stop(waiting["id"], discard=True)["state"] == "DISCARDED"
        source.press([0, 0])
        source.press([1, 0])
        assert recorder.status()["phase"] == "STOPPED"
        assert len(recorder.sessions) == 4
        assert all(file_hash(path) == checksum for path, checksum in completed)
    finally:
        recorder.close()



def test_continuous_http_client_lists_each_saved_episode(settings_factory, tmp_path):
    from pipeline.client.app import create_app
    from pipeline.client.adapters.http import HttpCaptureAdapter

    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", return_pose_min_frames=3, continuous=True)
    source = ButtonSource()
    source.stale_receipts = False
    bridge_app = create_bridge(settings, source_factory=lambda _: source)
    with TestClient(bridge_app, headers={"Authorization": "Bearer " + settings.bridge_token}) as bridge_http:
        app = create_app(settings)
        app.state.service.adapter.close()
        adapter = HttpCaptureAdapter(settings)
        adapter.http.close()
        adapter.http = bridge_http
        app.state.service.adapter = adapter
        with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
            assert http.get("/api/config").json()["continuous_capture"]
            row = http.post("/api/captures/start", json={
                "dataset_name": "pour", "collector_name": "gzq", "continuous": False,
                "idempotency_key": "continuous-api-test",
            }).json()
            assert row["state"] == "STARTING" and row["start_pending"]
            assert row["continuous"] is True  # Backend also handles stale page requests.
            recorder = bridge_app.state.recorder
            for _ in range(2):
                current_id = recorder.status()["session_id"]
                source.press([0, 0])
                source.press([1, 0])
                wait_for(lambda: recorder.status()["frames"] >= 4)
                source.press([0, 1])
                wait_for(lambda: recorder.status()["session_id"] != current_id)
            # The actual Client background loop discovers the Bridge's new sessions.
            wait_for(lambda: sum(item["state"] == "SAVED" for item in http.get("/api/capture-status").json()) == 2, timeout=6)
            rows = http.get("/api/capture-status").json()
            assert len(rows) == 3
            assert sum(item["state"] == "STARTING" for item in rows) == 1
            assert all(Path(item["saved_path"]).is_file() for item in rows if item["state"] == "SAVED")
            assert all(item["dataset_name"] == "pour-gzq" for item in rows)
            completed_rows = sorted((item for item in rows if item["state"] == "SAVED"), key=lambda item: item["started_at"])
            assert completed_rows[0].get("upload_state") in {"QUEUED", "UPLOADING", "RETRY"}
            assert completed_rows[1].get("upload_state", "NONE") == "NONE"
            # Failure in a later episode must neither rearm nor fault earlier files.
            third_id = recorder.status()["session_id"]
            source.press([0, 0])
            source.press([1, 0])
            wait_for(lambda: recorder.status()["frames"] >= 2)
            source.available = False
            wait_for(lambda: recorder.status()["fail"])
            wait_for(lambda: any(item["id"] == third_id and item["state"] == "RECOVERY_REQUIRED" for item in http.get("/api/capture-status").json()), timeout=6)
            rows = http.get("/api/capture-status").json()
            assert sum(item["state"] == "SAVED" and not item["capture_failed"] for item in rows) == 2
            assert http.post(f"/api/captures/{third_id}/discard").json()["state"] == "DISCARDED"
            assert recorder.status()["phase"] == "STOPPED"
            assert len(recorder.sessions) == 3


def test_continuous_capture_stops_rearming_on_low_disk(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", return_pose_min_frames=5)
    source = ButtonSource()
    source.stale_receipts = False
    recorder = ArxRecorder(settings, source)
    capture = CaptureService(settings, recorder)
    try:
        row = capture.create({"dataset_name": "pour", "local_root": "default",
                              "idempotency_key": "continuous-disk", "continuous": True})
        capture.start(row["id"])
        source.press([1, 0])
        wait_for(lambda: recorder.status()["frames"] >= 6)
        settings.min_free_bytes = 10 ** 30
        source.press([0, 1])
        wait_for(lambda: recorder.status()["phase"] == "STOPPED")
        assert "磁盘低水位" in recorder.status()["continuation_error"]
        assert len(recorder.sessions) == 1
        capture.sync_continuous()
        saved = capture.store.get("capture", row["id"])
        assert saved["state"] == "SAVED" and not saved["capture_failed"]
        with h5py.File(saved["saved_path"]) as handle:
            assert handle.attrs["complete"]
    finally:
        recorder.close()



def test_enable_can_recover_waiting_session_without_recording_or_duplication(settings_factory, tmp_path):
    from pipeline.client.app import create_app

    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", continuous=True)
    source = ButtonSource()
    source.stale_receipts = False
    recorder = ArxRecorder(settings, source)
    app = create_app(settings, background=False)
    app.state.service.adapter.close()
    app.state.service.adapter = recorder
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        body = {"dataset_name": "pour", "collector_name": "gzq", "idempotency_key": "power-cycle-wait"}
        row = http.post("/api/captures/start", json=body).json()
        for i in range(2):
            response = http.post("/api/arm/enable")
            assert response.status_code == 200
            assert response.json()["capture"]["id"] == row["id"]
            retry = {**body, "idempotency_key": f"power-cycle-retry-{i}"}
            assert http.post("/api/captures/start", json=retry).json()["id"] == row["id"]
        assert len(app.state.service.store.all("capture")) == 1
        assert source.enable_calls == 2
        assert recorder.status()["phase"] == "PREPARING"
        assert recorder.status()["frames"] == 0
        assert not list(Path(row["raw_root"]).rglob("*.hdf5"))
        source.press([0, 0])
        source.press([1, 0])
        wait_for(lambda: recorder.status()["frames"] >= 3)
        assert http.post("/api/arm/enable").status_code == 409
        assert source.enable_calls == 2


def test_arm_reset_preserves_recorded_episode_and_ends_continuous_mode(settings_factory, tmp_path):
    from pipeline.client.app import create_app

    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", continuous=True)
    source = ButtonSource()
    source.stale_receipts = False
    recorder = ArxRecorder(settings, source)
    app = create_app(settings, background=False)
    app.state.service.adapter.close()
    app.state.service.adapter = recorder
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        row = http.post("/api/captures/start", json={"dataset_name": "pour", "idempotency_key": "reset-recorded"}).json()
        source.press([1, 0])
        wait_for(lambda: recorder.status()["frames"] >= 3)
        source.reset_reference_ready = False
        assert http.post("/api/arm/reset").status_code == 409
        assert recorder.status()["phase"] == "RECORDING"
        assert source.reset_calls == 0
        source.reset_reference_ready = True
        result = http.post("/api/arm/reset")
        assert result.status_code == 200 and result.json()["resetting"]
        assert source.reset_calls == 1
        assert recorder.status()["phase"] == "STOPPED"
        saved = http.get(f"/api/captures/{row['id']}").json()
        assert saved["state"] == "SAVED" and not saved["capture_failed"]
        with h5py.File(saved["saved_path"]) as handle:
            assert handle.attrs["complete"]
            assert len(handle["observations/qpos"]) >= 3
        source.press([0, 0]); source.press([1, 0])
        assert len(recorder.sessions) == 1 and recorder.status()["phase"] == "STOPPED"


def test_arm_reset_cancels_wait_without_creating_empty_episode(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture.update(start_trigger="arx_buttons", continuous=True)
    source = ButtonSource()
    recorder = ArxRecorder(settings, source)
    capture = CaptureService(settings, recorder)
    try:
        row = capture.create({"dataset_name": "pour", "local_root": "default", "idempotency_key": "reset-pending"})
        capture.start(row["id"])
        assert capture.reset_arm()["resetting"]
        assert capture.store.get("capture", row["id"])["state"] == "DISCARDED"
        assert not list(tmp_path.rglob("*.hdf5"))
    finally:
        recorder.close()


def test_button_wait_can_cancel_without_creating_an_episode(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture["start_trigger"] = "arx_buttons"
    source = ButtonSource()
    recorder = ArxRecorder(settings, source)
    capture = CaptureService(settings, recorder)
    try:
        row = capture.create(
            {
                "dataset_name": "test",
                "idempotency_key": "cancel-button-wait",
                "local_root": "default",
            }
        )
        assert capture.start(row["id"])["state"] == "STARTING"
        assert recorder.start(row["id"], row["raw_root"], "test")["pending"]
        assert capture.stop(row["id"])["state"] == "DISCARDED"
        source.prepare()
        assert recorder.status()["phase"] == "STOPPED"
        assert not list(tmp_path.rglob("*.hdf5"))
    finally:
        recorder.close()


def test_button_trigger_without_fresh_observation_fails_without_a_file(
    settings_factory, tmp_path
):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture["start_trigger"] = "arx_buttons"
    source = ButtonSource()
    recorder = ArxRecorder(settings, source)
    try:
        assert recorder.start("stale-trigger", tmp_path / "raw", "test")["pending"]
        source.prepare()
        wait_for(lambda: recorder.status()["fail"])
        assert "新的完整观测" in recorder.status()["error"]
        assert not list(tmp_path.rglob("*.hdf5"))
        assert recorder.stop("stale-trigger")["fail"]
    finally:
        recorder.close()


def test_http_capture_adapter_accepts_pending_without_reissuing_start(
    settings_factory, tmp_path
):
    from pipeline.client.adapters.http import HttpCaptureAdapter

    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture["start_trigger"] = "arx_buttons"
    source = ButtonSource()
    adapter = HttpCaptureAdapter(settings)
    adapter.http.close()
    app = create_bridge(settings, source_factory=lambda _: source)
    with TestClient(
        app, headers={"Authorization": "Bearer " + settings.bridge_token}
    ) as http:
        adapter.http = http
        first = adapter.start("http-button", tmp_path / "raw", "test")
        assert first["pending"] and not first["started"]
        armed_at = source.buttons.armed_at
        assert adapter.start("http-button", tmp_path / "raw", "test") == first
        assert source.buttons.armed_at == armed_at
        assert adapter.stop("http-button")["cancelled"]


@pytest.mark.parametrize("persisted_phase", ["PREPARING", "RECOVERY_REQUIRED"])
def test_restart_does_not_resume_waiting_for_old_button_sequence(
    settings_factory, tmp_path, persisted_phase
):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture["start_trigger"] = "arx_buttons"
    source = ButtonSource()
    recorder = ArxRecorder(settings, source)
    recorder.start("restart-wait", tmp_path / "raw", "test")
    source.press([0, 1])
    recorder.close()
    state = json.loads(recorder.state_file.read_text())
    state["restart-wait"]["phase"] = persisted_phase
    recorder.state_file.write_text(json.dumps(state))
    restarted_source = ButtonSource()
    recovered = ArxRecorder(settings, restarted_source)
    try:
        restarted_source.prepare()
        assert recovered.status()["phase"] == "STOPPED"
        assert recovered.health()["ready"]
        result = recovered.stop("restart-wait")
        assert result["cancelled"] and not result["fail"]
        assert restarted_source.enable_calls == 0
        assert not list(tmp_path.rglob("*.hdf5"))
    finally:
        recovered.close()


def test_restart_empty_continuous_wait_unblocks_folder_selection(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture["start_trigger"] = "arx_buttons"
    recorder = ArxRecorder(settings, ButtonSource())
    capture = CaptureService(settings, recorder)
    row = capture.create({"dataset_name": "before", "collector_name": "operator",
                          "local_root": "default", "idempotency_key": "restart-empty",
                          "continuous": True})
    try:
        capture.start(row["id"])
    finally:
        recorder.close()
    recovered = ArxRecorder(settings, ButtonSource())
    try:
        restarted = CaptureService(settings, recovered)
        restarted.recover()
        result = restarted.select_destination({"dataset_name": "after",
            "collector_name": "operator", "data_path": str(tmp_path / "after")})
        assert result["applied"]
        cancelled = restarted.store.get("capture", row["id"])
        assert cancelled["state"] == "DISCARDED"
        assert not cancelled["capture_failed"] and cancelled["error"] is None
        assert len(recovered.sessions) == 1
    finally:
        recovered.close()


@pytest.mark.parametrize("frames,started,has_file", [(0, False, True), (0, True, False), (1, False, False)])
def test_restart_preserves_recording_evidence(settings_factory, tmp_path, frames, started, has_file):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture["start_trigger"] = "arx_buttons"
    recorder = ArxRecorder(settings, ButtonSource())
    raw = tmp_path / "raw"
    recorder.start("evidence", raw, "test")
    recorder.close()
    state = json.loads(recorder.state_file.read_text())
    state["evidence"]["frames"] = frames
    if started:
        state["evidence"]["recording_started_at"] = time.time()
    recorder.state_file.write_text(json.dumps(state))
    evidence = raw / "episode0" / "episode.raw"
    if has_file:
        evidence.parent.mkdir(parents=True, exist_ok=True)
        evidence.write_bytes(b"unfinished recording")
    recovered = ArxRecorder(settings, ButtonSource())
    try:
        assert recovered.status()["phase"] == "RECOVERY_REQUIRED"
        assert not recovered.health()["ready"]
        if has_file:
            assert evidence.read_bytes() == b"unfinished recording"
    finally:
        recovered.close()


def create_raw(path, p, session_id="offline-session", count=8):
    path.parent.mkdir(parents=True, exist_ok=True)
    writer = ArxWriter(path, p, session_id, "fold cloth")
    for i in range(count):
        writer.append(sample(i))
    writer.close(complete=True)
    return path


def manifest(settings, path, *, session_id="offline-session"):
    p = settings.profile()
    return {
        "manifest_version": 1,
        "complete": True,
        "session_id": session_id,
        "robot_id": settings.robot_id,
        "project_id": settings.project_id,
        "capture_mode": "ros2",
        "control_mode": "teleoperation",
        "profile": p,
        "profile_hash": digest(p),
        "raw_format": ARX_HDF5_FORMAT,
        "instruction": "fold cloth",
        "dataset_name": "fold cloth",
        "files": [
            {
                "path": "episode.hdf5",
                "size_bytes": path.stat().st_size,
                "sha256": file_hash(path),
            }
        ],
    }


def upload_file(ingest, path, m):
    import hashlib

    uid = ingest.create(m, "default", "")["id"]
    data = path.read_bytes()
    for start in range(0, len(data), ingest.settings.chunk_bytes):
        chunk = data[start : start + ingest.settings.chunk_bytes]
        ingest.chunk(uid, 0, start, hashlib.sha256(chunk).hexdigest(), chunk)
    ingest.complete(uid)
    return uid


def test_backend_binding_cannot_fall_back_to_agilex(settings_factory):
    settings = settings_for(settings_factory)
    assert get_capture_backend(settings, settings.profile()).id == "arx_ros2"
    settings.capture_backend = None
    with pytest.raises(DomainError, match="Profile 不匹配"):
        CaptureService(settings)
    settings.capture_backend = "unknown"
    with pytest.raises(DomainError, match="未知"):
        CaptureService(settings)


def test_recorder_lifecycle_and_immutable_package(settings_factory, tmp_path):
    settings = settings_for(
        settings_factory, local_roots={"default": str(tmp_path / "data")}
    )
    source = Source()
    recorder = ArxRecorder(settings, source)
    capture = CaptureService(settings, adapter=recorder)
    try:
        row = capture.create(
            {
                "idempotency_key": "arx-record",
                "instruction": "fold cloth",
                "local_root": "default",
            }
        )
        assert capture.start(row["id"])["state"] == "RECORDING"
        assert recorder.start(row["id"], row["raw_root"], "fold cloth")["started"]
        with pytest.raises(DomainError, match="参数不同"):
            recorder.start(row["id"], row["raw_root"], "different")
        with pytest.raises(DomainError, match="未知会话"):
            recorder.stop("another-owner")
        wait_for(lambda: recorder.status()["frames"] >= 3)
        assert capture.stop(row["id"])["state"] == "SAVED"
        assert recorder.stop(row["id"]) == {
            "stopped": True,
            "fail": False,
            "error": None,
        }
        raw_file = Path(row["raw_root"]) / "episode0/episode.hdf5"
        before = file_hash(raw_file)
        sealed = package_capture(capture, row["id"])
        assert sealed["state"] == "SAVED", sealed
        assert file_hash(raw_file) == before
        m = json.loads((raw_file.parent.parent.parent / "manifest.json").read_text())
        assert m["raw_format"] == ARX_HDF5_FORMAT
        assert m["capture_mode"] == "ros2"
        assert len(m["files"]) == 1
        with h5py.File(sealed["package_path"], "r") as handle:
            assert handle.attrs["schema"] == ARX_RAW_SCHEMA
            assert np.array_equal(handle["action"][:], handle["observations/qpos"][:])
            assert handle["action"][:].min() > 9  # no limits/clipping
        with pytest.raises(DomainError, match="不能重新启动"):
            recorder.start(row["id"], row["raw_root"], "fold cloth")
    finally:
        recorder.close()


def test_stream_failure_is_latched_and_never_sealed(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    source = Source()
    recorder = ArxRecorder(settings, source)
    try:
        recorder.start("session-a", tmp_path / "raw", "task")
        source.available = False
        wait_for(lambda: recorder.status()["fail"])
        result = recorder.stop("session-a")
        assert result["stopped"] and result["fail"]
        assert recorder.stop("session-a")["fail"]
        with h5py.File(tmp_path / "raw/episode0/episode.hdf5") as f:
            assert not f.attrs["complete"]
        with pytest.raises(DomainError, match="完整结束"):
            package_arx_capture(
                tmp_path / "raw",
                tmp_path / "sealed.hdf5",
                settings.profile(),
                metadata={"session_id": "session-a"},
            )
    finally:
        recorder.close()


def test_start_timeout_and_restart_recovery(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    source = Source()
    source.available = False
    recorder = ArxRecorder(settings, source)
    try:
        with pytest.raises(DomainError):
            recorder.start("no-frame", tmp_path / "raw", "task")
        assert recorder.status()["fail"]
        assert not recorder.health()["ready"]
    finally:
        recorder.close()
    recovered = ArxRecorder(settings, Source())
    try:
        assert recovered.status()["phase"] == "RECOVERY_REQUIRED"
        assert recovered.stop("no-frame")["fail"]
    finally:
        recovered.close()


def test_first_frame_uses_start_timeout_not_stream_timeout(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    settings.capture["start_timeout"] = 5

    class WaitingSource(Source):
        attempts = 0

        def read(self):
            self.attempts += 1
            return super().read()

    source = WaitingSource()
    source.available = False
    recorder = ArxRecorder(settings, source)
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            started = executor.submit(
                recorder.start, "slow-first", tmp_path / "raw", "task"
            )
            wait_for(lambda: recorder.status()["phase"] == "STARTING")
            with recorder.mutex:
                recorder.last_sample = time.monotonic() - 10
                previous_attempts = source.attempts
            wait_for(lambda: source.attempts >= previous_attempts + 2 or started.done())
            assert not started.done(), recorder.status()
            source.available = True
            assert started.result(timeout=2)["started"]
            assert recorder.stop("slow-first")["fail"] is False
    finally:
        recorder.close()


def test_bridge_auth_paths_preview_and_drained_stop(settings_factory, tmp_path):
    settings = settings_for(
        settings_factory, local_roots={"default": str(tmp_path / "captures")}
    )
    source = Source()
    app = create_bridge(settings, source_factory=lambda _: source)
    headers = {"Authorization": "Bearer " + settings.bridge_token}
    with TestClient(app) as http:
        assert http.get("/health").status_code == 401
        assert http.get("/health", headers=headers).json()["profile_hash"] == digest(
            settings.profile()
        )
        assert http.get("/frames/head", headers=headers).content == jpeg()
        outside = {
            "session_id": "outside",
            "raw_root": str(tmp_path / "outside"),
            "instruction": "task",
        }
        assert http.post("/start", headers=headers, json=outside).status_code == 400
        body = {
            **outside,
            "session_id": "allowed",
            "raw_root": str(tmp_path / "captures/recording"),
        }
        assert http.post("/start", headers=headers, json=body).json()["started"]
        assert http.post(
            "/stop", headers=headers, json={"session_id": "allowed"}
        ).json()["stopped"]
        with h5py.File(Path(body["raw_root"]) / "episode0/episode.hdf5") as handle:
            assert handle.attrs["complete"]
        source.available = False
        assert http.get("/frames/head", headers=headers).status_code == 503
    assert source.closed


def test_arx_conversion_needs_no_manual_semantics_approval(settings_factory, tmp_path):
    settings = settings_for(settings_factory, "server")
    path = create_raw(tmp_path / "episode.hdf5", settings.profile())
    before = file_hash(path)
    provider = ArxProvider()
    assert settings.profile()["semantics_approved"] is False
    assert settings.profile()["clock_verified"] is False
    assert provider.profile_blockers(settings.profile()) == []
    prepared = provider.prepare(path, tmp_path / "work/aligned", settings.profile())
    assert prepared["frames"] == 8
    assert file_hash(path) == before
    assert (
        provider.quality(Path(prepared["aligned_path"]), settings.profile())["status"]
        == "PASS"
    )
    ingest = IngestService(settings)
    uid = upload_file(ingest, path, manifest(settings, path))
    from pipeline.server.app import create_app

    with TestClient(create_app(settings, background=False)) as http:
        response = http.get(
            "/api/uploads", headers={"Authorization": "Bearer " + settings.token}
        )
        assert response.status_code == 200
        displayed = next(row for row in response.json() if row["id"] == uid)
        assert displayed["conversion_blockers"] == []
    runner = JobRunner(settings, ingest)
    job = runner.enqueue(uid)
    assert runner.tick()
    result = ingest.store.get("job", job["id"])
    assert result["state"] == "DEMO_READY", result
    lineage = json.loads((Path(result["work_path"]) / "lineage.json").read_text())
    assert lineage["verification"] == {
        "semantics_approved": False,
        "clock_verified": False,
    }


def test_approved_fixture_flows_through_generic_job(settings_factory, tmp_path):
    settings = settings_for(settings_factory, "server", approved=True)
    path = create_raw(tmp_path / "episode.hdf5", settings.profile())
    ingest = IngestService(settings)
    uid = upload_file(ingest, path, manifest(settings, path))
    runner = JobRunner(settings, ingest)
    job = runner.enqueue(uid)
    runner.tick()
    result = ingest.store.get("job", job["id"])
    assert result["state"] == "DEMO_READY", result
    assert result["provider"] == "arx"
    assert result["alignment_report"]["frames"] == 8


@pytest.mark.parametrize(
    "damage",
    [
        "nan",
        "action",
        "timestamp",
        "sensor-skew",
        "missing-camera",
        "external-link",
        "incomplete",
        "wrong-schema",
        "gap",
    ],
)
def test_bad_packages_are_rejected(tmp_path, damage):
    p = profile(approved=True)
    path = create_raw(tmp_path / "episode.hdf5", p)
    with h5py.File(path, "r+") as f:
        if damage == "nan":
            f["observations/qpos"][0, 0] = float("nan")
        elif damage == "action":
            f["action"][0, 0] = 123
        elif damage == "timestamp":
            f["timestamps/monotonic"][2] = f["timestamps/monotonic"][1]
        elif damage == "sensor-skew":
            f["timestamps/source/head"][:] += 1
        elif damage == "missing-camera":
            del f["observations/images/head"]
        elif damage == "external-link":
            f["outside"] = h5py.ExternalLink("/tmp/unrelated.hdf5", "data")
        elif damage == "incomplete":
            f.attrs["complete"] = False
        elif damage == "wrong-schema":
            f.attrs["schema"] = "agilex"
        elif damage == "gap":
            f["timestamps/monotonic"][4:] += 1
    with pytest.raises((DomainError, KeyError)):
        ArxProvider().prepare(path, tmp_path / "aligned", p)
    assert not (tmp_path / "aligned.hdf5").exists()


def test_single_file_manifest_and_runtime_rejection(settings_factory, tmp_path):
    settings = settings_for(settings_factory, "server")
    path = create_raw(tmp_path / "episode.hdf5", settings.profile())
    ingest = IngestService(settings)
    m = manifest(settings, path)
    bad = copy.deepcopy(m)
    bad["files"].append(copy.deepcopy(bad["files"][0]))
    with pytest.raises(DomainError, match="只能包含一个"):
        ingest.validate_manifest(bad)
    agilex = IngestService(settings_factory("server"))
    with pytest.raises(DomainError):
        agilex.create(m, "default", "", runtime=agilex.catalog.default())


def test_raw_import_uses_arx_runtime(settings_factory, tmp_path):
    from pipeline.server.imports import ImportService
    from pipeline.server.providers.registry import RuntimeCatalog

    settings = settings_for(settings_factory, "server", import_roots=[tmp_path])
    path = create_raw(tmp_path / "package/episode.hdf5", settings.profile())
    (path.parent / "manifest.json").write_text(json.dumps(manifest(settings, path)))
    ingest = IngestService(settings)
    imports = ImportService(settings, ingest, RuntimeCatalog(settings))
    row = imports.import_path(str(path.parent), None, runtime_id="arx")
    assert row["runtime_id"] == "arx"


@pytest.mark.parametrize("target_format", ["v2.1", "v3.0"])
def test_real_arx_conversion_optional(
    settings_factory, tmp_path, letools_binary, target_format
):
    settings = settings_for(
        settings_factory,
        "server",
        approved=False,
        processing_mode="real",
        letools_bin=letools_binary,
    )
    path = create_raw(tmp_path / "episode.hdf5", settings.profile(), count=32)
    ingest = IngestService(settings)
    uid = upload_file(ingest, path, manifest(settings, path))
    runner = JobRunner(settings, ingest)
    job = runner.enqueue(uid, target_format=target_format)
    runner.tick()
    result = ingest.store.get("job", job["id"])
    assert result["state"] in {"COMPLETED", "QUARANTINED"}, result
    info = json.loads((Path(result["dataset_path"]) / "meta/info.json").read_text())
    assert info["total_episodes"] == 1
    assert info["features"]["action"]["names"] == settings.profile()["joint_names"]
    assert info["features"]["action"]["units"] == settings.profile()["joint_units"]
    assert json.loads((Path(result["work_path"]) / "validate.json").read_text())[
        "valid"
    ]
    assert result["quality_gate"]["coverage"]["episodes"] == 1
    import subprocess

    probe = subprocess.run(
        [
            str(Path(letools_binary).with_name("python")),
            "-c",
            "import av,json,sys; from pathlib import Path; rows=[]\n"
            "for p in Path(sys.argv[1]).rglob('*.mp4'):\n"
            "    with av.open(str(p)) as f:\n"
            "        frames=list(f.decode(video=0)); rows.append([len(frames), frames[0].width, frames[0].height])\n"
            "print(json.dumps(rows))",
            str(Path(result["dataset_path"]) / "videos"),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(probe.stdout) == [[info["total_frames"], 64, 48]] * 3


def test_approval_updates_preserve_capture_contract(settings_factory, tmp_path):
    draft = profile()
    path = create_raw(tmp_path / "episode.hdf5", draft)
    approved = profile(approved=True)
    result = ArxProvider().prepare(path, tmp_path / "approved", approved)
    assert result["frames"] == 8
    changed = copy.deepcopy(approved)
    changed["joint_units"][6] = "m"
    with pytest.raises(DomainError, match="摘要不匹配"):
        ArxProvider().prepare(path, tmp_path / "changed", changed)


def test_mixed_valid_and_broken_batch_never_succeeds(settings_factory, tmp_path):
    settings = settings_for(settings_factory, "server", approved=True)
    ingest = IngestService(settings)
    ids = []
    for index in range(2):
        sid = f"session-{index}"
        path = create_raw(
            tmp_path / str(index) / "episode.hdf5", settings.profile(), sid
        )
        if index:
            with h5py.File(path, "r+") as handle:
                handle["action"][0, 0] += 1
        ids.append(upload_file(ingest, path, manifest(settings, path, session_id=sid)))
    runner = JobRunner(settings, ingest)
    job = runner._enqueue(ids, "v3.0", True, "fold cloth")
    runner.tick()
    result = ingest.store.get("job", job["id"])
    assert result["state"] == "FAILED", result
    assert [r["passed"] for r in result["episode_diagnostics"]] == [True, False]
    assert not (Path(result["work_path"]) / "dataset").exists()


def test_http_profile_mismatch_is_not_ready(settings_factory):
    import httpx

    from pipeline.client.adapters.http import HttpCaptureAdapter

    settings = settings_for(settings_factory)
    adapter = get_capture_backend(settings, settings.profile()).adapter(
        settings, settings.profile()
    )
    assert isinstance(adapter, HttpCaptureAdapter)
    adapter.http.close()
    adapter.http = httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200, json={"ready": True, "profile_hash": "other"}
            )
        ),
        base_url="http://bridge",
    )
    try:
        with pytest.raises(DomainError, match="Profile 不匹配"):
            adapter.health()
    finally:
        adapter.close()


def test_writer_failure_is_latched(settings_factory, tmp_path, monkeypatch):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    recorder = ArxRecorder(settings, Source())
    try:
        recorder.start("disk-failure", tmp_path / "raw", "task")

        def fail(_sample):
            raise OSError("disk full")

        monkeypatch.setattr(recorder.writer, "append", fail)
        wait_for(lambda: recorder.status()["fail"])
        assert recorder.stop("disk-failure")["fail"]
        with h5py.File(tmp_path / "raw/episode0/episode.hdf5") as handle:
            assert not handle.attrs["complete"]
    finally:
        recorder.close()


def test_server_dropdown_lists_registered_robot_without_uploads():
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("node unavailable")
    source = Path("pipeline/web/app.js").read_text()
    funcs = []
    for name in ("rowRobotType", "robotTypeLabel", "availableRobotTypes"):
        start = source.index(f"function {name}(")
        end = source.index("\n}", start) + 2
        funcs.append(source[start:end])
    script = "\n".join(
        [
            "const assert = require('node:assert/strict');",
            "const serverUploads = []; const unknownRobotType = '__unknown__';",
            "const config = {runtimes:[{robot_type:'arx_x5',label:'ARX 方舟双臂'}]};",
            *funcs,
            "assert.deepEqual(availableRobotTypes(['arx_x5','agilex_aloha'],[]),['agilex_aloha','arx_x5']);",
            "assert.deepEqual(availableRobotTypes(['arx_x5'],[{robot_type:'arx_x5'}]),['arx_x5']);",
            "assert.equal(robotTypeLabel('arx_x5'),'ARX 方舟双臂 · arx_x5');",
        ]
    )
    subprocess.run([node, "-e", script], check=True, capture_output=True, text=True)


def test_saved_draft_cannot_start_on_changed_device(settings_factory, tmp_path):
    settings = settings_for(settings_factory, local_roots={"default": str(tmp_path)})
    source = Source()
    recorder = ArxRecorder(settings, source)
    service = CaptureService(settings, adapter=recorder)
    try:
        row = service.create(
            {
                "instruction": "task",
                "idempotency_key": "bound-draft",
                "local_root": "default",
            }
        )
        settings.robot_id = "different-device"
        with pytest.raises(DomainError, match="绑定"):
            service.start(row["id"])
        assert recorder.status()["phase"] == "IDLE"
    finally:
        recorder.close()
