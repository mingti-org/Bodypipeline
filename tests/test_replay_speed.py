from types import SimpleNamespace

import h5py
import pytest
from fastapi.testclient import TestClient

from pipeline.client.app import create_app
from pipeline.client.replay_providers.arx import ArxReplayProvider
from pipeline.client.replay_providers.simulated import SimulatedReplayProvider
from pipeline.shared.core import DomainError


def arx_config(tmp_path):
    return {
        "backend": "resident_control",
        "python": "/usr/bin/python3",
        "tool_root": str(tmp_path),
        "ros_setup": "/opt/ros/jazzy/setup.bash",
        "robot_setup": "/tmp/robot/setup.bash",
        "hardware_profile": "/tmp/guards.json",
        "controller_nodes": ["left", "right"],
        "command_topics": ["/l", "/r"],
        "feedback_topics": ["/fl", "/fr"],
        "observer_nodes": [],
        "speed": 0.7,
        "alignment_duration": 6,
    }


def test_arx_slow_job_scales_speed_and_alignment_without_mutating_normal(tmp_path):
    provider = ArxReplayProvider(arx_config(tmp_path), {})
    path = tmp_path / "prepared.hdf5"
    normal = provider.command(path)
    slow = provider.command_at_speed(path, 0.2)
    assert float(slow[slow.index("--speed") + 1]) == pytest.approx(0.14)
    assert float(slow[slow.index("--alignment-duration") + 1]) == 30
    assert provider.command(path) == normal
    assert provider.speed == 0.7 and provider.alignment_duration == 6
    assert provider.capabilities.speed_scales == (1, 0.2)
    for value in [0, -1, 0.5, 2, float("nan"), False]:
        with pytest.raises(DomainError):
            provider.command_at_speed(path, value)


def test_other_arx_backends_do_not_advertise_unsupported_slow_speed(tmp_path):
    config = arx_config(tmp_path)
    config["backend"] = "capture_bridge"
    provider = ArxReplayProvider(config, {})
    assert provider.capabilities.speed_scales == (1,)
    with pytest.raises(DomainError):
        provider.command_at_speed(tmp_path / "p.hdf5", 0.2)


def test_simulated_rate_is_one_fifth(tmp_path):
    path = tmp_path / "prepared.hdf5"
    with h5py.File(path, "w") as h:
        h["size"] = 2
        h.attrs["fps"] = 30
    provider = SimulatedReplayProvider({}, {})
    assert float(provider.command(path)[-1]) == 30
    assert float(provider.command_at_speed(path, 0.2)[-1]) == 6
    assert float(provider.command(path)[-1]) == 30


def test_speed_request_validation_idempotency_and_worker_routing(
    settings_factory, tmp_path, monkeypatch
):
    settings = settings_factory(
        replay={
            "enabled": True,
            "provider": "simulated",
            "roots": {"test": str(tmp_path)},
        }
    )
    app = create_app(settings, background=False)
    replay = app.state.replay
    file = tmp_path / "trajectory.hdf5"
    file.write_bytes(b"fixture")
    monkeypatch.setattr(
        replay.provider,
        "probe",
        lambda p: {"supported": True, "frames": 2, "format": "fixture", "fps": 30},
    )
    # Record launch intent without creating a process or starting real replay.
    prepare_and_run = replay._prepare_and_run
    monkeypatch.setattr(replay, "_prepare_and_run", lambda file: None)
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        body = {
            "root": "test",
            "path": file.name,
            "request_id": "slow-request-001",
            "speed_scale": 0.2,
        }
        result = http.post("/api/replay/start", json=body)
        assert result.status_code == 202, result.text
        assert result.json()["speed_scale"] == 0.2
        assert http.post("/api/replay/start", json=body).status_code == 202
        assert (
            http.post("/api/replay/start", json={**body, "speed_scale": 1}).status_code
            == 409
        )
        for value in [0, 0.5, 2, -1, "fast"]:
            assert (
                http.post(
                    "/api/replay/start", json={**body, "speed_scale": value}
                ).status_code
                == 422
            )
        replay.row.update(state="COMPLETED")
        normal = http.post(
            "/api/replay/start",
            json={
                k: v
                for k, v in {**body, "request_id": "normal-request-2"}.items()
                if k != "speed_scale"
            },
        )
        assert normal.status_code == 202 and normal.json()["speed_scale"] == 1
        replay.row.update(state="COMPLETED")
    monkeypatch.setattr(replay, "_prepare_and_run", prepare_and_run)
    # Exercise command assembly with a fake Popen, not a robot worker.
    called = []
    monkeypatch.setattr(replay.provider, "prepare", lambda p, c: p)
    monkeypatch.setattr(
        replay.provider, "command", lambda p: called.append(("normal", p)) or ["true"]
    )
    monkeypatch.setattr(
        replay.provider,
        "command_at_speed",
        lambda p, s: called.append(("slow", p, s)) or ["true"],
    )
    monkeypatch.setattr(
        "pipeline.client.replay.subprocess.Popen",
        lambda *a, **kw: SimpleNamespace(pid=999999),
    )
    monkeypatch.setattr(replay, "_run", lambda p: None)
    replay.stop_event.clear()
    replay.row.update(speed_scale=0.2)
    replay._prepare_and_run(file)
    assert called[-1] == ("slow", file, 0.2)
    replay.row.update(speed_scale=1)
    replay._prepare_and_run(file)
    assert called[-1] == ("normal", file)


def test_extended_alignment_is_only_enabled_for_capable_transport():
    from test_arx_replay_bridge import make_control, request

    normal, _ = make_control()
    with pytest.raises(DomainError):
        normal.start(request(duration=150))
    resident, transport = make_control()
    transport.max_alignment_duration = 150
    resident.start(request(duration=150, speed=0.2))
    assert resident.motion.phase == "aligning"
    assert transport.sent == []
