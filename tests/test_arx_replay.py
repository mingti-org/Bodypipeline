import json
import sys
import threading
import time
from pathlib import Path

import h5py
import numpy as np
import pytest
from fastapi.testclient import TestClient
from test_arx_capture import create_raw, profile, settings_for

from pipeline.client.app import create_app
from pipeline.client.replay_providers.arx import ArxReplayProvider
from pipeline.client.replay_providers.arx_formats import REPLAY_SCHEMA
from pipeline.client.replay_providers.arx_runner import run_replay
from pipeline.shared.capture_formats import ARX_ALIGNED_SCHEMA
from pipeline.shared.core import file_hash


def replay_provider(**config):
    return ArxReplayProvider(config, profile())


def test_raw_replay_uses_qpos_and_preserves_both_grippers(tmp_path):
    path = create_raw(tmp_path / "episode.hdf5", profile(), count=4)
    with h5py.File(path, "r+") as handle:
        # Training action can differ; replay always uses recorded feedback.
        handle["action"][:] = 0
    original = file_hash(path)
    provider = replay_provider()
    info = provider.probe(path)
    assert info["supported"] and info["frames"] == 4
    assert info["metadata"]["source_field"] == "observations/qpos"
    assert info["metadata"]["trajectory_source"] == "state"
    prepared = provider.prepare(path, tmp_path / "cache")
    with h5py.File(prepared) as dst, h5py.File(path) as src:
        assert dst.attrs["schema"] == REPLAY_SCHEMA
        np.testing.assert_allclose(dst["positions"][:], src["observations/qpos"][:])
        np.testing.assert_allclose(
            dst["positions"][:, [6, 13]], src["observations/qpos"][:, [6, 13]]
        )
    assert file_hash(path) == original
    with h5py.File(prepared, "r+") as dst:
        dst["positions"][:] = 0
    provider.prepare(path, tmp_path / "cache")
    with h5py.File(prepared) as dst:
        assert dst["positions"][:].min() > 0  # damaged cache never supplies commands


def test_recorded_timing_resampling_preserves_endpoints(tmp_path):
    path = create_raw(tmp_path / "episode.hdf5", profile(), count=3)
    with h5py.File(path, "r+") as handle:
        handle["timestamps/monotonic"][:] = [20, 20.05, 20.11]
    provider = replay_provider()
    info = provider.probe(path)
    assert info["frames"] == 5
    prepared = provider.prepare(path, tmp_path / "cache")
    with h5py.File(prepared) as dst, h5py.File(path) as src:
        np.testing.assert_array_equal(dst["positions"][0], src["observations/qpos"][0])
        np.testing.assert_array_equal(
            dst["positions"][-1], src["observations/qpos"][-1]
        )
        assert dst.attrs["fps"] == 30


def test_explicit_processed_grippers_use_actions_without_replacing_measured_joints(tmp_path):
    path = tmp_path / "processed.hdf5"
    states = np.full((4, 14), .2, dtype=np.float32)
    states[:, [6, 13]] = [-.07, -1.4]
    actions = np.full((4, 14), 2.0, dtype=np.float32)
    actions[:, 6] = [-.07, 0, 0, -.2]
    actions[:, 13] = [-2.5, 0, 0, 0]
    with h5py.File(path, "w") as handle:
        handle.attrs.update(schema=ARX_ALIGNED_SCHEMA, fps=30, replay_gripper_source="action")
        handle["observation.state"] = states
        handle["action"] = actions
    original = file_hash(path)
    provider = replay_provider()
    info = provider.probe(path)
    assert info["supported"] and info["metadata"]["gripper_source"] == "action"
    with h5py.File(provider.prepare(path, tmp_path / "cache")) as prepared:
        values = prepared["positions"][:]
        np.testing.assert_array_equal(values[:, [6, 13]], actions[:, [6, 13]])
        joints = [0, 1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12]
        np.testing.assert_array_equal(values[:, joints], states[:, joints])
        assert prepared.attrs["gripper_source"] == "action"
    assert file_hash(path) == original
    with h5py.File(path, "r+") as handle:
        del handle.attrs["replay_gripper_source"]
    # Ordinary recorded-state replay keeps its established source semantics.
    info = provider.probe(path)
    assert info["metadata"]["gripper_source"] == "state"
    with h5py.File(provider.prepare(path, tmp_path / "cache")) as prepared:
        np.testing.assert_array_equal(prepared["positions"][:], states)


@pytest.mark.parametrize("damage", ["missing", "shape", "nan", "source"])
def test_invalid_processed_grippers_are_rejected(tmp_path, damage):
    path = tmp_path / "processed.hdf5"
    with h5py.File(path, "w") as handle:
        handle.attrs.update(schema=ARX_ALIGNED_SCHEMA, fps=30, replay_gripper_source="action")
        handle["observation.state"] = np.zeros((3, 14))
        if damage != "missing":
            handle["action"] = np.zeros((2 if damage == "shape" else 3, 14))
        if damage == "nan":
            handle["action"][0, 13] = np.nan
        if damage == "source":
            handle.attrs["replay_gripper_source"] = "unknown"
    assert not replay_provider().probe(path)["supported"]


def test_aligned_and_explicit_legacy_fps(tmp_path):
    aligned = tmp_path / "aligned.hdf5"
    values = np.arange(42, dtype=float).reshape(3, 14)
    with h5py.File(aligned, "w") as h:
        h.attrs.update(schema=ARX_ALIGNED_SCHEMA, fps=15)
        h["observation.state"] = values
    provider = replay_provider()
    assert provider.probe(aligned)["fps"] == 15
    with h5py.File(provider.prepare(aligned, tmp_path / "cache")) as h:
        np.testing.assert_array_equal(h["positions"][:], values)
    old = tmp_path / "old.hdf5"
    with h5py.File(old, "w") as h:
        h["observations/qpos"] = values
    assert not provider.probe(old)["supported"]
    assert "FPS" in provider.probe(old)["error"]
    assert replay_provider(legacy_fps=30).probe(old)["supported"]


@pytest.mark.parametrize(
    "damage",
    ["nan", "dimensions", "incomplete", "timestamp", "profile", "robot", "link"],
)
def test_incompatible_trajectory_never_reaches_runner(tmp_path, damage):
    path = create_raw(tmp_path / "episode.hdf5", profile(), count=3)
    with h5py.File(path, "r+") as h:
        if damage == "nan":
            h["observations/qpos"][0, 0] = np.nan
        elif damage == "dimensions":
            del h["observations/qpos"]
            h["observations/qpos"] = np.zeros((3, 7))
        elif damage == "incomplete":
            h.attrs["complete"] = False
        elif damage == "timestamp":
            h["timestamps/monotonic"][:] = [2, 1, 3]
        elif damage == "profile":
            h.attrs["capture_contract_hash"] = "other"
        elif damage == "robot":
            h.attrs["robot_type"] = "agilex_aloha"
        elif damage == "link":
            h["outside"] = h5py.ExternalLink("/tmp/unrelated.hdf5", "data")
    assert not replay_provider().probe(path)["supported"]


class Backend:
    def __init__(self, statuses):
        self.statuses = iter(statuses)
        self.calls = []
        self.start_error = False

    def start_services(self):
        self.calls.append(("services", None))

    def status(self):
        return {"feedback_fresh": True}

    def request(self, path, body):
        self.calls.append((path, body))
        if path == "/start" and self.start_error:
            raise TimeoutError("response lost")
        if path == "/heartbeat":
            return next(self.statuses)
        return {}


def test_runner_waits_for_backend_completion_before_last_progress():
    backend = Backend(
        [
            {"state": "aligning", "frame": 0},
            {"state": "replaying", "frame": 0},
            {"state": "finishing", "frame": 2},
            {"state": "holding", "result": "completed", "frame": 2},
        ]
    )
    output = []

    def emit(line, **_):
        output.append((line, len(backend.calls)))

    assert (
        run_replay(backend, np.ones((3, 14)), 30, 1, 5, emit=emit, wait=lambda _: None)
        == 0
    )
    frames = [line for line, _ in output if line.startswith("ARX_FRAME")]
    assert frames == ["ARX_FRAME 0", "ARX_FRAME 1", "ARX_FRAME 2"]
    final = next(calls for line, calls in output if line == "ARX_FRAME 2")
    assert final == len(backend.calls)
    assert not any(path == "/stop" for path, _ in backend.calls)
    body = next(body for path, body in backend.calls if path == "/start")
    assert body["values"] == np.ones((3, 14)).tolist()
    assert (
        len({body["owner"] for path, body in backend.calls if path != "services"}) == 1
    )


def test_unknown_start_result_sends_owned_stop_not_restart():
    backend = Backend([])
    backend.start_error = True
    output = []
    result = run_replay(
        backend, np.zeros((2, 14)), 30, 1, 5, emit=lambda line, **_: output.append(line)
    )
    assert result == 1
    assert [path for path, _ in backend.calls] == ["services", "/start", "/stop"]
    assert any("response lost" in line for line in output)


def test_runner_stop_does_not_stop_driver_services():
    event = threading.Event()
    backend = Backend([{"state": "replaying", "frame": 0}])

    def wait(_):
        event.set()

    assert (
        run_replay(
            backend,
            np.zeros((3, 14)),
            30,
            1,
            5,
            stop=event,
            emit=lambda *_a, **_k: None,
            wait=wait,
        )
        == 0
    )
    assert [path for path, _ in backend.calls] == [
        "services",
        "/start",
        "/heartbeat",
        "/stop",
    ]


def test_backend_partial_completion_is_failure():
    backend = Backend([{"state": "holding", "result": "completed", "frame": 0}])
    output = []
    assert (
        run_replay(
            backend,
            np.zeros((3, 14)),
            30,
            1,
            5,
            emit=lambda line, **_: output.append(line),
        )
        == 1
    )
    assert not any(line.startswith("ARX_FRAME") for line in output)
    assert backend.calls[-1][0] == "/stop"


def fake_tool(root, *, long_running=False):
    root.mkdir()
    # This subprocess fixture has no ROS, CAN, SDK or service-manager calls.
    (root / "ros_client.py").write_text(
        """import json
from pathlib import Path
root=Path(__file__).parent
values=[]
count=0

def save(event):
    with (root/'calls.jsonl').open('a') as f: f.write(json.dumps(event)+'\\n')

def start_services(): save({'call':'services'})
def status(): return {'feedback_fresh':True}
def request(path,body):
    global values,count
    save({'call':path,'owner':body.get('owner')})
    if path=='/start':
        values=body['values']; (root/'received.json').write_text(json.dumps(body)); return {}
    if path=='/heartbeat':
        count+=1
        if count==1 or LONG_RUNNING: return {'state':'replaying','frame':0}
        return {'state':'holding','result':'completed','frame':len(values)-1}
    return {}
""".replace("LONG_RUNNING", repr(long_running))
    )
    return root


def test_saved_capture_replays_through_unchanged_client_api(settings_factory, tmp_path):
    tool = fake_tool(tmp_path / "tool")
    settings = settings_for(
        settings_factory,
        replay={
            "enabled": True,
            "provider": "arx_tool",
            "tool_root": str(tool),
            "python": sys.executable,
        },
    )
    app = create_app(settings, background=False)
    service = app.state.service
    row = service.create(
        {
            "instruction": "fold cloth",
            "idempotency_key": "replay-capture",
            "local_root": "default",
        }
    )
    source = create_raw(
        Path(row["raw_root"]) / "episode0/episode.hdf5",
        settings.profile(),
        row["id"],
        count=4,
    )
    row.update(state="SAVED", saved_path=str(source), started_at=time.time(), stopped_at=time.time())
    service.save(row)
    before = file_hash(source)
    headers = {"Authorization": "Bearer " + settings.token}
    with TestClient(app) as http:
        captures = http.get("/api/replay/captures", headers=headers).json()
        item = next(c for c in captures if c["id"] == row["id"])
        info = http.get(
            "/api/replay/inspect",
            headers=headers,
            params={"root": item["root"], "path": item["path"]},
        ).json()
        assert info["supported"] and info["frames"] == 4
        state = http.get("/api/replay/status", headers=headers).json()
        assert state["enabled"] and state["provider"]["id"] == "arx_tool"
        request = {
            "root": item["root"],
            "path": item["path"],
            "request_id": "arx-replay-001",
        }
        assert (
            http.post("/api/replay/start", headers=headers, json=request).status_code
            == 202
        )
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            state = http.get("/api/replay/status", headers=headers).json()
            if state["state"] not in ("PREPARING", "RUNNING", "STOPPING"):
                break
            time.sleep(0.03)
        assert state["state"] == "COMPLETED", state
        assert state["frame"] == state["frames"] == 4
        repeated = http.post("/api/replay/start", headers=headers, json=request).json()
        assert repeated["started_at"] == state["started_at"]
    assert file_hash(source) == before
    body = json.loads((tool / "received.json").read_text())
    with h5py.File(source) as original:
        np.testing.assert_allclose(body["values"], original["observations/qpos"][:])
    calls = [
        json.loads(line)["call"]
        for line in (tool / "calls.jsonl").read_text().splitlines()
    ]
    assert calls.count("/start") == 1
    assert "/stop" not in calls


def test_stop_from_client_signals_only_owned_tool(settings_factory, tmp_path):
    tool = fake_tool(tmp_path / "tool", long_running=True)
    settings = settings_for(
        settings_factory,
        replay={
            "enabled": True,
            "provider": "arx_tool",
            "tool_root": str(tool),
            "python": sys.executable,
            "roots": {"files": str(tmp_path)},
        },
    )
    source = create_raw(tmp_path / "episode.hdf5", settings.profile(), count=4)
    app = create_app(settings, background=False)
    headers = {"Authorization": "Bearer " + settings.token}
    with TestClient(app) as http:
        assert (
            http.post(
                "/api/replay/start",
                headers=headers,
                json={
                    "root": "files",
                    "path": source.name,
                    "request_id": "arx-stop-001",
                },
            ).status_code
            == 202
        )
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            state = http.get("/api/replay/status", headers=headers).json()
            if state["frame"] > 0:
                break
            time.sleep(0.03)
        assert state["state"] == "RUNNING", state
        assert (
            http.post("/api/replay/stop", headers=headers, json={}).status_code == 202
        )
        while time.monotonic() < deadline:
            state = http.get("/api/replay/status", headers=headers).json()
            if state["state"] == "STOPPED":
                break
            time.sleep(0.03)
        assert state["state"] == "STOPPED", state
    calls = [
        json.loads(line)["call"]
        for line in (tool / "calls.jsonl").read_text().splitlines()
    ]
    assert calls.count("/start") == 1 and calls.count("/stop") == 1
