import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
import zipfile

import h5py
import httpx
import numpy as np
import pytest
from PIL import Image
from fastapi.testclient import TestClient

from pipeline.client.app import create_app
from pipeline.client.dagger_episodes import DaggerEpisodeService, episode_provider
from pipeline.client.external_recording import ExternalRecordingService
from pipeline.client.service import CaptureService
from pipeline.client.upload import UploadAgent
from pipeline.shared.capture_formats import ARX_HDF5_FORMAT
from pipeline.shared.core import DomainError, digest


def settings_for(settings_factory, tmp_path):
    profile = json.loads(Path("configs/arx-x5-direct-teaching.json").read_text())
    return settings_factory(mode="ros2", capture_backend="arx_ros2",
        profiles={"arx": {"profile": profile, "provider": "arx", "raw_formats": [ARX_HDF5_FORMAT]}},
        default_profile="arx", local_roots={"data": str(tmp_path / "data")},
        capture={"data_root": str(tmp_path / "data"), "recording_enabled": False,
                 "inference": {"dashboard_url": "http://native.test", "dagger_dashboard_url": "http://native.test",
                               "episode_provider": "enactive_arx_kinesthetic_v1",
                               "dagger_episode_mode": "segments"},
                 "upload_ssh": {"host": "receiver"}})


def bundle_fixture():
    png = io.BytesIO()
    Image.new("RGB", (8, 8), (20, 40, 60)).save(png, "PNG")
    frames = []
    for index in range(4):
        state = [index * 0.01] * 14
        state[6], state[13] = -2.8 + index * 0.01, -1.9 + index * 0.01
        frames.append({"captured_at": 100 + index / 10, "state": state,
                       "images": {view: f"{index}_{view}.png" for view in ("base", "left_wrist", "right_wrist")}})
    raw = io.BytesIO()
    with zipfile.ZipFile(raw, "w") as archive:
        archive.writestr("metadata.json", json.dumps({"schema": "enactive_arx_kinesthetic_dagger_v1",
            "label_source": "kinesthetic_next_measured_position", "instruction": "Unscrew the screw.", "fps": 10, "checkpoint": "/mnt/data0/arx_ckpts/checkpoint-8190"}))
        archive.writestr("segment.json", json.dumps({"complete": True, "keep": True, "frames": len(frames)}))
        archive.writestr("frames.jsonl", "\n".join(json.dumps(frame) for frame in frames))
        for frame in frames:
            for name in frame["images"].values():
                archive.writestr("images/" + name, png.getvalue())
    body = raw.getvalue()
    episode_id = "a" * 32
    episode = {"id": episode_id, "session_id": "arx_session", "segment_id": "correction_000000", "episode_index": 1,
               "instruction": "Unscrew the screw.", "fps": 10, "checkpoint": "/mnt/data0/arx_ckpts/checkpoint-8190", "started_at": 1792810000.0,
               "stopped_at": 1792810000.3, "frames": 4, "saved_frames": 4, "duration_s": 0.3,
               "state": "SAVED", "bundle_url": f"/dagger/episodes/{episode_id}/bundle",
               "bundle_bytes": len(body), "bundle_sha256": hashlib.sha256(body).hexdigest()}
    return episode, body, frames


def connect(service, episode, bundle):
    def handler(request):
        if request.method == "POST" and request.url.path.endswith("/delete"):
            return httpx.Response(200, json={"deleted": True, "episode_id": episode["id"], "trash_path": "/native/trash"})
        if request.url.path == "/dagger/episodes":
            return httpx.Response(200, json={"episodes": [episode]})
        return httpx.Response(200, content=bundle)
    service.http.close()
    service.http = httpx.Client(transport=httpx.MockTransport(handler))


def test_saved_episode_uses_existing_uploader_immediately_and_preserves_labels(settings_factory, tmp_path, monkeypatch):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, frames = bundle_fixture()
    connect(episodes, source, bundle)
    episodes.tick()
    episodes.future.result(timeout=5)
    row = capture.store.all("capture")[0]
    assert row["state"] == "SAVED" and row["upload_state"] == "QUEUED"
    assert row["source"] == "dagger" and row["continuous"] is False
    assert Path(row["saved_path"]).relative_to(tmp_path / "data").as_posix() == "DAgger/arx_ckpts__checkpoint-8190/20261024/episode1.hdf5"
    assert row["collector_name"] == ""
    assert Path(row["published_raw_path"]).is_file()
    assert Path(row["published_raw_path"]).stem == Path(row["saved_path"]).stem
    assert len(capture.store.all("capture")) == 1
    with h5py.File(row["saved_path"]) as handle:
        np.testing.assert_allclose(handle["action"][0], frames[1]["state"], atol=1e-6)
        np.testing.assert_allclose(handle["observation.state"][0], frames[0]["state"], atol=1e-6)
        assert handle["action"][0, 6] < 0
        assert "observations/effort" not in handle
        assert len(handle["observation.state"]) == len(frames)
        assert handle["action_valid_mask"][:].tolist() == [True, True, True, False]
    transferred = []

    def transfer(_settings, record, manifest, progress):
        transferred.append(record["id"])
        progress(manifest["files"][0]["size_bytes"])
        return {"state": "COMMITTED", "remote_path": "/remote/episode1.hdf5", "manifest_hash": digest(manifest)}

    monkeypatch.setattr("pipeline.client.ssh_upload.upload_package", transfer)
    assert UploadAgent(capture).process_once()
    assert episodes.rows()[0]["upload_state"] == "ACKED"
    episodes.tick()
    assert len(capture.store.all("capture")) == 1 and len(transferred) == 1
    assert not UploadAgent(capture).process_once()
    episodes.close()


def test_raw_is_published_before_conversion_and_retry_reuses_it(settings_factory, tmp_path, monkeypatch):
    capture = CaptureService(settings_for(settings_factory, tmp_path), adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(capture.settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, _ = bundle_fixture()
    connect(episodes, source, bundle)
    convert = episodes.provider.materialize

    def fail_after_raw(*args):
        record = capture.store.all("capture")[0]
        assert record["state"] == "SAVED" and record["conversion_state"] == "RUNNING"
        assert Path(record["saved_path"]).suffix == ".raw"
        assert Path(record["saved_path"]).read_bytes() == bundle
        assert not UploadAgent(capture).process_once()
        raise RuntimeError("conversion interrupted")

    monkeypatch.setattr(episodes.provider, "materialize", fail_after_raw)
    episodes.tick(); episodes.future.result(timeout=5)
    record = capture.store.all("capture")[0]
    assert record["conversion_state"] == "FAILED" and Path(record["published_raw_path"]).is_file()
    # Recovery must convert the saved raw even if the source no longer serves downloads.
    episodes.http.close()
    episodes.http = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(
        200, json={"episodes": [source]}) if req.url.path == "/dagger/episodes" else httpx.Response(503)))
    monkeypatch.setattr(episodes.provider, "materialize", convert)
    episodes.retry(source["id"])
    episodes.tick(); episodes.future.result(timeout=5)
    recovered = capture.store.get("capture", record["id"])
    assert recovered["conversion_state"] == "DONE"
    assert Path(recovered["saved_path"]).name == "episode1.hdf5"
    assert Path(recovered["published_raw_path"]).read_bytes() == bundle
    episodes.close()


def test_checkpoint_required_and_destination_ignores_workbench_collector(settings_factory, tmp_path, monkeypatch):
    capture = CaptureService(settings_for(settings_factory, tmp_path), adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(capture.settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, _, _ = bundle_fixture()
    monkeypatch.setattr(capture, "capture_destination", lambda: {"collector_name": "yrj", "task_name": "unscrew_the_screw"})
    task, collector, directory = episodes._destination(source)
    assert task == "DAgger-arx_ckpts__checkpoint-8190" and collector == ""
    assert "yrj" not in str(directory) and "unscrew" not in str(directory).lower()
    with pytest.raises(DomainError, match="权重"):
        episodes._destination({**source, "checkpoint": None})
    episodes.close()


@pytest.mark.parametrize("state", ["RECORDING", "DISCARDED", "RECOVERY_REQUIRED"])
def test_active_discarded_and_interrupted_episodes_never_upload(settings_factory, tmp_path, state):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, _ = bundle_fixture()
    source["state"] = state
    connect(episodes, source, bundle)
    episodes.tick()
    assert episodes.rows()[0]["saved_frames"] == 4
    assert episodes.future is None and capture.store.all("capture") == []
    episodes.close()


def test_transfer_corruption_retains_episode_for_retry_without_upload(settings_factory, tmp_path):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, _ = bundle_fixture()
    connect(episodes, source, bundle[:-1])
    episodes.tick()
    episodes.future.result(timeout=5)
    assert episodes.rows()[0]["import_state"] == "RETRY"
    assert not UploadAgent(capture).process_once()
    connect(episodes, source, bundle)
    episodes.retry(source["id"])
    episodes.tick()
    episodes.future.result(timeout=5)
    assert len(capture.store.all("capture")) == 1
    assert episodes.rows()[0]["import_state"] == "DONE"
    episodes.close()


def test_long_sensor_gap_preserves_all_raw_frames_and_marks_labels(settings_factory, tmp_path):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, frames = bundle_fixture()
    frames[2]["captured_at"] = 101.0
    frames[3]["captured_at"] = 101.1
    payload = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(bundle)) as original, zipfile.ZipFile(payload, "w") as edited:
        for item in original.infolist():
            edited.writestr(item.filename, "\n".join(json.dumps(row) for row in frames).encode()
                            if item.filename == "frames.jsonl" else original.read(item.filename))
    bundle = payload.getvalue()
    source.update(bundle_bytes=len(bundle), bundle_sha256=hashlib.sha256(bundle).hexdigest())
    connect(episodes, source, bundle)
    episodes.tick()
    episodes.future.result(timeout=5)
    row = capture.store.all("capture")[0]
    assert row["upload_state"] == "QUEUED"
    with h5py.File(row["saved_path"]) as handle:
        np.testing.assert_array_equal(handle["timestamps/monotonic"][:], [100, 100.1, 101, 101.1])
        assert handle["action_valid_mask"][:].tolist() == [True, False, True, False]
        assert len(handle["observation.images.head"]) == 4
    episodes.close()


def test_episode_api_requires_login_and_keeps_page_generic(settings_factory):
    app = create_app(settings_factory(), background=False)
    with TestClient(app) as http:
        assert http.get("/api/inference/dagger/episodes").status_code == 401
        http.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        assert http.get("/api/inference/dagger/episodes").json()["episodes"] == []
        assert 'id="inf-episode-list"' in http.get("/").text
        script = http.get("/assets/client-inference.js").text
        assert "ARX" not in script and "upload_state" in script
    with pytest.raises(DomainError):
        episode_provider("enactive_arx_kinesthetic_v1", {"robot_type": "other_robot"})


def test_delete_recycles_uploaded_copy_and_does_not_reimport(settings_factory, tmp_path, monkeypatch):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, _ = bundle_fixture()
    connect(episodes, source, bundle)
    episodes.tick(); episodes.future.result(timeout=5)
    record = capture.store.all("capture")[0]
    record.update(upload_state="ACKED", receipt={"transport": "ssh-rsync"})
    capture.save(record)
    calls = []
    monkeypatch.setattr("pipeline.client.upload_trash.trash_uploaded_copy", lambda *args: calls.append(args[1]["id"]) or {"trashed": True})
    assert episodes.delete(source["id"])["delete_pending"]
    episodes.tick(); episodes.future.result(timeout=5)
    assert capture.store.get("capture", record["id"])["state"] == "DISCARDED"
    assert not Path(record["saved_path"]).exists()
    assert episodes.rows()[0]["deleted_at"]
    assert len(calls) == 1
    episodes.tick()
    assert len(capture.store.all("capture")) == 1
    assert episodes.delete(source["id"])["deleted"]
    with pytest.raises(DomainError):
        episodes.retry(source["id"])
    episodes.close()


def test_delete_can_be_requested_during_upload_then_finishes_after_ack(settings_factory, tmp_path, monkeypatch):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, _ = bundle_fixture()
    connect(episodes, source, bundle)
    episodes.tick(); episodes.future.result(timeout=5)
    record = capture.store.all("capture")[0]
    record.update(upload_state="UPLOADING")
    capture.save(record)
    episodes.delete(source["id"])
    episodes.tick(); episodes.future.result(timeout=5)
    assert episodes.rows()[0]["delete_state"] == "WAITING_UPLOAD"
    record = capture.store.get("capture", record["id"])
    assert record["discard_requested"]
    record.update(upload_state="ACKED")
    capture.save(record)
    monkeypatch.setattr("pipeline.client.upload_trash.trash_uploaded_copy", lambda *args: {"trashed": True})
    episodes.update(source["id"], delete_retry_at=0)
    episodes.tick(); episodes.future.result(timeout=5)
    assert episodes.rows()[0]["deleted_at"]
    episodes.close()


def test_delete_waiting_episode_cancels_import_without_creating_capture(settings_factory, tmp_path):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, _ = bundle_fixture()
    source["state"] = "SEALING"
    connect(episodes, source, bundle)
    episodes.tick()
    episodes.delete(source["id"])
    source["state"] = "SAVED"
    episodes.tick(); episodes.future.result(timeout=5)
    episodes.tick()
    assert capture.store.all("capture") == []
    assert episodes.rows()[0]["deleted_at"]
    episodes.close()


def test_failed_remote_delete_keeps_local_data_and_can_retry(settings_factory, tmp_path, monkeypatch):
    settings = settings_for(settings_factory, tmp_path)
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    source, bundle, _ = bundle_fixture()
    connect(episodes, source, bundle)
    episodes.tick(); episodes.future.result(timeout=5)
    record = capture.store.all("capture")[0]
    record.update(upload_state="ACKED")
    capture.save(record)

    def offline(*args):
        raise DomainError("remote offline")

    monkeypatch.setattr("pipeline.client.upload_trash.trash_uploaded_copy", offline)
    episodes.delete(source["id"])
    episodes.tick(); episodes.future.result(timeout=5)
    row = episodes.rows()[0]
    assert row["delete_state"] == "RETRY" and "offline" in row["delete_error"]
    assert Path(record["saved_path"]).is_file()
    assert capture.store.get("capture", record["id"])["discard_requested"]
    monkeypatch.setattr("pipeline.client.upload_trash.trash_uploaded_copy", lambda *args: {"trashed": True})
    episodes.delete(source["id"])
    episodes.tick(); episodes.future.result(timeout=5)
    assert episodes.rows()[0]["deleted_at"]
    episodes.close()


def test_operator_dataset_name_is_published_verbatim(settings_factory, tmp_path):
    capture = CaptureService(settings_for(settings_factory, tmp_path), adapter=SimpleNamespace())
    inference = SimpleNamespace(urls={"dagger": "http://native.test"},
                                dagger_dataset_name=lambda started_at=None: "My DAgger Run")
    episodes = DaggerEpisodeService(capture.settings, capture, inference)
    source, _, _ = bundle_fixture()
    task, collector, directory = episodes._destination(source)
    assert task == "My DAgger Run" and collector == ""
    assert directory.relative_to(capture._capture_root()).parts[:2] == ("DAgger", "My_DAgger_Run")
    episodes.close()


def test_session_mode_does_not_import_legacy_segments(settings_factory, tmp_path):
    settings = settings_for(settings_factory, tmp_path)
    settings.capture["inference"].pop("dagger_episode_mode")
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    assert episodes.segment_import is False
    calls = []
    episodes.http.close()
    episodes.http = httpx.Client(transport=httpx.MockTransport(
        lambda request: calls.append(str(request.url)) or httpx.Response(200, json={"episodes": []})))
    episodes.tick()
    assert calls == [] and episodes.rows() == [] and capture.store.all("capture") == []
    episodes.close()


def test_segments_mode_restores_legacy_import(settings_factory, tmp_path):
    settings = settings_for(settings_factory, tmp_path)
    settings.capture["inference"]["dagger_episode_mode"] = "segments"
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    assert episodes.segment_import is True
    episodes.close()


def session_recording(settings_factory, tmp_path, rollout=None):
    settings = settings_for(settings_factory, tmp_path)
    settings.capture["inference"].pop("dagger_episode_mode")
    settings.capture["external_recording_enabled"] = True
    capture = CaptureService(settings, adapter=SimpleNamespace(status=lambda: {}))
    native = {"dagger_active": True, "checkpoint": "/weights/checkpoint-100",
              "dagger": {"session_id": "owner", "mode": "human"}}
    inference = SimpleNamespace(urls={"dagger": "http://native.test"},
                                _state=lambda mode: dict(native))
    episodes = DaggerEpisodeService(settings, capture, inference)
    external = ExternalRecordingService(settings, capture, episodes)
    external.rollouts = rollout if rollout is not None else SimpleNamespace(current={
        "id": "f" * 32, "operation": "dagger", "state": "RECORDING", "frames": 42})
    body = {"session_id": "owner", "segment_id": "correction_000000",
            "instruction": "Unscrew the screw.", "checkpoint": "/weights/checkpoint-100"}
    episode_id = hashlib.sha256(b"owner/correction_000000").hexdigest()[:32]
    return episodes, capture, external, body, episode_id


def test_whole_session_dagger_acknowledges_corrections_without_a_capture(settings_factory, tmp_path):
    episodes, capture, external, body, episode_id = session_recording(settings_factory, tmp_path)
    try:
        assert external.begin(body) == {"episode_id": episode_id, "capture_id": None,
                                        "recording": True, "frames": 42}
        assert external.heartbeat(episode_id, "owner")["frames"] == 42
        assert external.result(episode_id, "owner")["state"] == "RECORDING"
        # No per-segment capture or history row is created or written to disk.
        assert capture.store.all("capture") == [] and capture.store.all("dagger_episode") == []
        ended = external.end(episode_id, "owner", keep=True)
        assert ended == {"episode_id": episode_id, "boundary_closed": True,
                         "keep": True, "capture_failed": False}
        assert external.result(episode_id, "owner")["boundary_closed"] is True
        assert capture.store.all("capture") == [] and capture.store.all("dagger_episode") == []
    finally:
        episodes.close()


def test_whole_session_dagger_refuses_an_unknown_owner_and_stale_begin(settings_factory, tmp_path):
    episodes, _, external, body, episode_id = session_recording(settings_factory, tmp_path)
    try:
        external.begin(body)
        with pytest.raises(DomainError, match="归属不匹配"):
            external.heartbeat(episode_id, "someone-else")
        with pytest.raises(DomainError, match="不能更改录制参数"):
            external.begin({**body, "instruction": "Other instruction"})
    finally:
        episodes.close()


def test_whole_session_dagger_requires_a_live_rollout(settings_factory, tmp_path):
    episodes, capture, external, body, _ = session_recording(
        settings_factory, tmp_path, rollout=SimpleNamespace(current=None))
    try:
        with pytest.raises(DomainError, match="整段录制尚未开始"):
            external.begin(body)
        assert capture.store.all("capture") == []
    finally:
        episodes.close()


def test_whole_session_discard_excludes_the_open_human_segment(settings_factory, tmp_path):
    excluded = []
    rollout = SimpleNamespace(current={"id": "f" * 32, "operation": "dagger",
                                       "state": "RECORDING", "frames": 3},
                              exclude_last_human=excluded.append)
    episodes, _, external, body, episode_id = session_recording(settings_factory, tmp_path, rollout=rollout)
    try:
        external.begin(body)
        assert external.end(episode_id, "owner", keep=False)["keep"] is False
        assert excluded == ["dagger_discard"]
    finally:
        episodes.close()


def test_session_mode_still_syncs_external_recordings(settings_factory, tmp_path):
    settings = settings_for(settings_factory, tmp_path)
    settings.capture["inference"].pop("dagger_episode_mode")
    capture = CaptureService(settings, adapter=SimpleNamespace())
    episodes = DaggerEpisodeService(settings, capture, SimpleNamespace(urls={"dagger": "http://native.test"}))
    calls = []
    episodes.external_recording = SimpleNamespace(sync=lambda: calls.append("sync"))
    try:
        episodes.tick()
        assert calls == ["sync"]
    finally:
        episodes.close()
