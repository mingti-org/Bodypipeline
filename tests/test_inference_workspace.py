import copy
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from pipeline.client.app import create_app
from pipeline.client.capture_sources.arx_ros2 import ArxRos2Source
from pipeline.shared.core import DomainError


def test_preparation_uses_configured_pose_axes_and_retains_tool_error(settings_factory, monkeypatch):
    app, _, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, robot_enabled=True)
    service = app.state.inference
    service.config.update(prepare_hardware=True, prepare_pose=[0.25, -2.8, 0.5], prepare_pose_indices=[0, 2])
    positions = [0.25, -4.78, 0.5]
    monkeypatch.setattr(app.state.service.adapter, "joints", lambda: {"ready": True, "positions": positions})
    status = service.status()
    assert status["arm_state"] == "prepared" and status["arm_max_error"] == 0
    assert status["arm_all_max_error"] == pytest.approx(1.98)
    assert status["arm_checked_indices"] == [0, 2]
    assert status["start_blocked_reason"] is None
    assert "策略服务已启动" in status["message"]
    positions[2] = 1.0
    status = service.status()
    assert status["arm_state"] == "other" and status["start_blocked_reason"]
    assert "预备位" in status["message"]
    service.config.pop("prepare_pose_indices")
    positions[2] = 0.5
    assert service.status()["arm_state"] == "other"


@pytest.mark.parametrize("indices", [[], [3], [True], [0, 0], [-1], "all"])
def test_invalid_preparation_axes_fail_closed(settings_factory, monkeypatch, indices):
    app, _, _ = connected_app(settings_factory)
    app.state.inference.config.update(prepare_hardware=True, prepare_pose=[0, 0, 0], prepare_pose_indices=indices)
    monkeypatch.setattr(app.state.service.adapter, "joints", lambda: {"ready": True, "positions": [0, 0, 0]})
    status = app.state.inference.status()
    assert status["arm_state"] == "unknown" and not status["hardware_enabled"]
    assert status["start_blocked_reason"] == "预备位检查维度配置无效"


def test_joint_snapshot_keeps_recording_queues_and_invalid_data_separate():
    source = ArxRos2Source.__new__(ArxRos2Source)
    source.lock = threading.Lock()
    source.closed = False
    source.executor_error = None
    source.joint_can_checked_at = 0.0
    source.joint_missing_can = []
    source.hardware = SimpleNamespace(_missing_can=lambda: [])
    left = SimpleNamespace(joint_pos=[float(i) / 10 for i in range(7)])
    right = SimpleNamespace(joint_pos=[float(i) / 10 + 1 for i in range(7)])
    now = time.monotonic()
    source.receipts = {"left_arm": deque([(left, now)], maxlen=32),
                       "right_arm": deque([(right, now)], maxlen=32)}
    snapshot = source.joints()
    assert snapshot["ready"] and not snapshot["simulated"]
    assert snapshot["positions"] == left.joint_pos + right.joint_pos
    assert len(source.receipts["left_arm"]) == len(source.receipts["right_arm"]) == 1
    assert all(age >= 0 for age in snapshot["ages"].values())
    snapshot["positions"][0] = 99
    assert left.joint_pos[0] == 0
    source.receipts["right_arm"][-1] = (right, now - 2)
    stale = source.joints()
    assert not stale["ready"] and stale["positions"][7:] == [None] * 7
    right.joint_pos[0] = float("nan")
    source.receipts["right_arm"][-1] = (right, time.monotonic())
    assert source.joints()["positions"][7:] == [None] * 7
    source.joint_can_checked_at = 0
    source.hardware._missing_can = lambda: ["can1"]
    assert source.joints()["positions"] == [None] * 14


def test_inference_page_and_disconnected_monitor_do_not_start_hardware(settings_factory, monkeypatch):
    app = create_app(settings_factory(), background=False)
    monkeypatch.setattr(app.state.inference.http, "request", lambda *a, **kw: (_ for _ in ()).throw(httpx.ConnectError("offline")))
    with TestClient(app) as http:
        assert http.get("/api/joints").status_code == 401
        assert http.get("/api/inference/status").status_code == 401
        assert http.get("/assets/client-inference.js").status_code == 200
        page = http.get("/").text
        assert 'data-client-tab="inference"' in page
        assert 'id="inf-checkpoint"' in page and 'id="inf-prompt"' in page
        http.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        status = http.get("/api/inference/status").json()
        assert status["provider"] == "enactive"
        assert not status["connected"] and not any(status["capabilities"].values())
        joints = http.get("/api/joints").json()
        assert joints["ready"] and joints["simulated"]
        assert len(joints["positions"]) == 14
        assert len(joints["names"]) == 14
        body = {"checkpoint_path": "/weights/one", "prompt": "Pour water.", "request_id": "inference-offline"}
        assert http.post("/api/inference/start", json=body).status_code == 503
        assert http.post("/api/inference/start", json={**body, "prompt": "   "}).status_code == 422
        assert http.post("/api/inference/stage2", json=body).status_code == 503
        assert http.get("/api/captures").json() == []
        assert app.state.service.adapter.session is None


def connected_app(settings_factory):
    settings = settings_factory(capture={"inference": {
        "dashboard_url": "http://inference.test", "stage2_dashboard_url": "http://stage2.test",
        "dagger_dashboard_url": "http://dagger.test", "policy_url": "http://policy.test",
    }})
    app = create_app(settings, background=False)
    states = {"inference.test": {"running": False, "observer_mode": False, "execution_horizon": 10, "execution_horizon_supported": True},
              "dagger.test": {"running": False, "observer_mode": False},
              "stage2.test": {"instruction": "Pour water.", "rl_training": {
                  "episode_id": 42, "phase": "ready", "running": False, "awaiting_label": False}}}
    commands = []
    def native(request):
        host, path = request.url.host, request.url.path
        if request.method == "GET":
            if host == "policy.test":
                return httpx.Response(200, json={"checkpoint": "/weights/one"})
            return httpx.Response(200, json=copy.deepcopy(states[host]))
        body = json.loads(request.content)
        commands.append((host, path, body))
        if path == "/instruction":
            states[host].update(instruction=body["instruction"], running=True)
            return httpx.Response(200, json={"ok": True})
        if path == "/control":
            if host == "inference.test":
                if body["action"] == "robot_quiesce":
                    revision = states[host].get("control_revision", 0) + 1
                    states[host].update(running=False, control_pending=False, control_revision=revision,
                                        last_control_result={"action": "robot_quiesce", "revision": revision, "ok": True})
                    return httpx.Response(200, json={"ok": True, "control_revision": revision})
                if body["action"] == "pause":
                    states[host]["running"] = False
                elif body["action"] in {"robot_enable", "episode_reset"}:
                    states[host].update(running=False, control_pending=True, robot_enabled=False)
                return httpx.Response(200, json={"ok": True})
            training = states[host]["rl_training"]
            if body["action"] == "start":
                training.update(running=True, phase="running")
            else:
                training.update(label=body["action"], running=False, awaiting_label=False)
            return httpx.Response(200, json={"ok": True})
        pytest.fail("Unexpected native API: " + path)
    app.state.inference.http.close()
    app.state.inference.http = httpx.Client(transport=httpx.MockTransport(native))
    return app, commands, states


@pytest.mark.parametrize("rtc_mode", ["off", "inference_guidance", "training_prefix"])
@pytest.mark.parametrize("accepted", [True, False])
def test_dagger_start_waits_for_new_session_and_exact_receipt(settings_factory, monkeypatch, accepted, rtc_mode):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    service.inference_rtc = rtc_mode == "inference_guidance"
    service.training_rtc = rtc_mode == "training_prefix"
    monkeypatch.setattr(service, "_policy_health", lambda: {"rtc_mode": rtc_mode})
    initial = {"dagger_rtc_supported": True, "dagger_controls": ["finish"], "dagger": {"session_id": "old-owner"}}
    pending = {**initial, "control_pending": True, "control_revision": 17}
    final = {"dagger_active": accepted, "control_pending": False,
             "dagger": {"session_id": "new-owner" if accepted else "old-owner"},
             "last_control_result": {"revision": 17, "ok": accepted}}
    states = iter(([initial] if rtc_mode != "off" else []) + [initial, pending, final])
    monkeypatch.setattr(service, "_state", lambda mode: next(states))
    monkeypatch.setattr(service, "_verify_checkpoint", lambda *a: None)
    monkeypatch.setattr(service, "_arm_snapshot", lambda: {"state": "prepared"})
    monkeypatch.setattr(service, "status", lambda: initial)
    calls = []
    def call(method, url, body):
        calls.append(body)
        assert body["action"] == "dagger:start"
        # The receipt is NOT the new session identity.
        return {"ok": True, "control_revision": 17}
    monkeypatch.setattr(service, "call", call)
    if accepted:
        result = service.action("dagger", {"checkpoint_path": "/weights/one", "prompt": "Pour water.", "request_id": "async-start"})
        assert result["dagger"]["session_id"] == "new-owner"
        assert result["dagger_start_revision"] == 17
    else:
        with pytest.raises(DomainError, match="未能确认"):
            service.action("dagger", {"checkpoint_path": "/weights/one", "prompt": "Pour water.", "request_id": "async-start"})
    assert len(calls) == 1


def test_native_enactive_inference_checks_weights_and_submits_prompt_once(settings_factory):
    app, commands, states = connected_app(settings_factory)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        body = {"checkpoint_path": "/weights/wrong", "prompt": "Pour water.", "request_id": "native-model-start"}
        assert http.post("/api/inference/start", json=body).status_code == 409
        assert commands == []
        response = http.post("/api/inference/start", json={**body, "checkpoint_path": "/weights/one"})
        assert response.status_code == 200
        assert response.json()["inference_active"]
        assert commands == [("inference.test", "/instruction", {"instruction": "Pour water."})]
        states["inference.test"].update(robot_enable_supported=True, robot_enabled=False)
        assert http.post("/api/inference/start", json={**body, "checkpoint_path": "/weights/one"}).status_code == 409
        assert len(commands) == 1
        states["inference.test"].update(robot_enabled=True, control_pending=True)
        assert http.post("/api/inference/start", json={**body, "checkpoint_path": "/weights/one"}).status_code == 409
        assert len(commands) == 1


@pytest.mark.parametrize("result,native_result", [("failed", "failure"), ("success", "success")])
def test_stage2_feedback_uses_native_labels_and_current_episode(settings_factory, result, native_result):
    app, commands, states = connected_app(settings_factory)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        body = {"checkpoint_path": "/weights/one", "prompt": "Pour water.", "request_id": "native-stage2-start"}
        response = http.post("/api/inference/stage2", json=body)
        assert response.status_code == 200
        assert response.json()["session_id"] == "42"
        assert response.json()["feedback_allowed"]
        feedback = {"result": result, "session_id": "41", "request_id": "native-result-42"}
        assert http.post("/api/inference/feedback", json=feedback).status_code == 409
        response = http.post("/api/inference/feedback", json={**feedback, "session_id": "42"})
        assert response.status_code == 200
        assert response.json()["last_feedback"] == result
        assert commands[-1] == ("stage2.test", "/control", {"action": native_result, "episode_id": 42, "request_id": "native-result-42"})
        assert http.post("/api/inference/feedback", json={**feedback, "session_id": "42"}).status_code == 409


def test_dagger_uses_separate_runtime_and_cannot_take_over_recording(settings_factory):
    app, commands, states = connected_app(settings_factory)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        body = {"checkpoint_path": "/weights/one", "prompt": "Pour water.", "request_id": "native-dagger-start"}
        response = http.post("/api/inference/dagger", json=body)
        assert response.status_code == 200 and response.json()["dagger_active"]
        assert commands[-1] == ("dagger.test", "/instruction", {"instruction": "Pour water."})
        capture = http.post("/api/captures/start", json={"dataset_name": "pour", "idempotency_key": "capture-in-progress"}).json()
        assert http.post("/api/inference/start", json=body).status_code == 409
        assert len(commands) == 1
        http.post(f"/api/captures/{capture['id']}/stop")


def test_joint_monitor_uses_profile_dimensions_without_starting_capture(settings_factory):
    settings = settings_factory()
    profile_path = Path(settings.profile_path)
    profile = json.loads(profile_path.read_text())
    profile["joint_names"] = ["axis_a", "axis_b", "tool"]
    profile["joint_units"] = ["rad", "rad", "m"]
    profile_path.write_text(json.dumps(profile))
    app = create_app(settings, background=False)
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        row = http.get("/api/joints").json()
        assert row["names"] == profile["joint_names"]
        assert row["units"] == profile["joint_units"]
        assert len(row["positions"]) == 3
        assert row["simulated"]
        assert http.get("/api/captures").json() == []
        assert app.state.service.adapter.session is None


def test_enactive_status_exposes_loaded_model_and_native_prompt(settings_factory):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(episode_instruction="Unscrew the screw.", robot_enable_supported=True,
                                  robot_enabled=False, episode_reset_supported=True)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        status = http.get("/api/inference/status").json()
        assert status["checkpoint_path"] == "/weights/one"
        assert status["prompt"] == "Unscrew the screw."
        assert status["policy_connected"] and status["robot_enable_supported"]
        assert commands == []


def test_enactive_prepare_reset_pause_use_native_controls_without_capture(settings_factory):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, episode_reset_supported=True)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert http.post("/api/inference/prepare").status_code == 200
        assert commands == [("inference.test", "/control", {"action": "pause"}),
                            ("inference.test", "/control", {"action": "robot_enable"})]
        # Pending preparation cannot be submitted twice or converted into RUN.
        assert http.post("/api/inference/prepare").status_code == 409
        assert len(commands) == 2
        states["inference.test"].update(control_pending=False, robot_enabled=True)
        assert http.post("/api/inference/reset").status_code == 200
        assert commands[-1] == ("inference.test", "/control", {"action": "episode_reset"})
        assert http.post("/api/inference/pause").status_code == 200
        assert commands[-1] == ("inference.test", "/control", {"action": "pause"})
        assert http.get("/api/captures").json() == []
        assert app.state.service.adapter.session is None


def test_pure_inference_configuration_blocks_recording_but_keeps_monitor(settings_factory):
    settings = settings_factory(capture={"recording_enabled": False})
    app = create_app(settings, background=False)
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        result = http.post("/api/captures/start", json={"dataset_name": "blocked", "idempotency_key": "pure-inference"})
        assert result.status_code == 409
        assert http.get("/api/captures").json() == []
        assert http.get("/api/joints").status_code == 200
        assert http.get("/api/config").json()["recording_enabled"] is False


def test_enactive_model_disconnect_disables_start_but_leaves_pause_available(settings_factory):
    app, commands, states = connected_app(settings_factory)
    native = app.state.inference.http
    def request(method, url, **kwargs):
        if "policy.test" in url:
            raise httpx.ConnectError("policy unavailable")
        return native.request(method, url, **kwargs)
    app.state.inference.http = SimpleNamespace(request=request, close=native.close)
    states["inference.test"]["running"] = True
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        status = http.get("/api/inference/status").json()
        assert status["connected"] and not status["policy_connected"]
        assert not status["capabilities"]["inference"]
        assert http.post("/api/inference/pause").status_code == 200
        assert commands[-1][2] == {"action": "pause"}


def test_enactive_enable_pauses_idle_executor_before_hardware_enable(settings_factory, monkeypatch):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, running=False)
    app.state.inference.config["prepare_hardware"] = True
    enabled = []
    def enable():
        assert commands[-1] == ("inference.test", "/control", {"action": "pause"})
        assert not states["inference.test"]["running"]
        enabled.append(True)
        return {"enabled": True}
    monkeypatch.setattr(app.state.service, "enable_arm", enable)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert http.post("/api/inference/enable").status_code == 200
        assert enabled == [True]
        assert commands[-1][2] == {"action": "pause"}
        assert not any(command[2]["action"] == "robot_enable" for command in commands)


def test_recording_blocks_prepare_and_reset_but_never_blocks_policy_pause(settings_factory):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, episode_reset_supported=True)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        row = http.post("/api/captures/start", json={"dataset_name": "busy", "idempotency_key": "native-controls-busy"}).json()
        assert http.post("/api/inference/prepare").status_code == 409
        assert http.post("/api/inference/reset").status_code == 409
        assert commands == []
        assert http.post("/api/inference/pause").status_code == 200
        assert commands[-1][2] == {"action": "pause"}
        http.post(f"/api/captures/{row['id']}/stop")


def test_enable_and_prepare_are_distinct_and_reset_keeps_original_action(settings_factory, monkeypatch):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, robot_enabled=True,
                                   episode_reset_supported=True)
    app.state.inference.config["prepare_hardware"] = True
    monkeypatch.setattr(app.state.service, "enable_arm", lambda: {"enabled": True})
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert not app.state.inference.hardware_enabled
        assert http.get("/api/inference/status").json()["hardware_enabled"]
        assert commands == []
        enabled = http.post("/api/inference/enable").json()
        assert enabled["hardware_enabled"] and not enabled["robot_enabled"]
        assert commands == [("inference.test", "/control", {"action": "pause"})]
        body = {"checkpoint_path": "/weights/one", "prompt": "Pour water.", "request_id": "needs-prepare"}
        assert http.post("/api/inference/start", json=body).status_code == 409
        prepared = http.post("/api/inference/prepare").json()
        assert prepared["preparing"] and not prepared["robot_enabled"]
        assert commands[-1][2] == {"action": "robot_enable"}
        states["inference.test"].update(control_pending=False, robot_enabled=True)
        assert http.get("/api/inference/status").json()["robot_enabled"]
        assert http.post("/api/inference/start", json=body).status_code == 200
        assert http.post("/api/inference/reset").status_code == 409
        assert http.post("/api/inference/pause").status_code == 200
        reset = http.post("/api/inference/reset").json()
        assert commands[-1] == ("inference.test", "/control", {"action": "episode_reset"})
        assert not reset["robot_enabled"]
        assert http.get("/api/captures").json() == []


def test_hardware_enable_works_when_enactive_runtime_is_offline(settings_factory, monkeypatch):
    app, commands, states = connected_app(settings_factory)
    calls = []
    monkeypatch.setattr(app.state.service, "enable_arm", lambda: calls.append(True) or {"enabled": True})
    monkeypatch.setattr(app.state.inference.http, "request", lambda *a, **kw: (_ for _ in ()).throw(httpx.ConnectError("offline")))
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        result = http.post("/api/inference/enable")
        assert result.status_code == 200
        assert result.json()["hardware_enabled"]
        assert not result.json()["connected"]
        assert calls == [True]
        assert commands == []


def test_hardware_feedback_loss_invalidates_preparation_without_sending_motion(settings_factory, monkeypatch):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, robot_enabled=True)
    app.state.inference.config["prepare_hardware"] = True
    app.state.inference.hardware_enabled = True
    app.state.inference.preparation_required = False
    monkeypatch.setattr(app.state.service.adapter, "joints", lambda: {"ready": False, "positions": [None] * 14})
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        status = http.get("/api/inference/status").json()
        assert not status["hardware_enabled"] and not status["robot_enabled"]
        assert commands == []


@pytest.mark.parametrize("order", [
    ("prepare", "reset", "enable"), ("prepare", "enable", "reset"),
    ("reset", "prepare", "enable"), ("reset", "enable", "prepare"),
    ("enable", "prepare", "reset"), ("enable", "reset", "prepare"),
])
def test_idle_arm_operations_have_no_enable_prerequisite(settings_factory, monkeypatch, order):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, episode_reset_supported=True)
    app.state.inference.config["prepare_hardware"] = True
    monkeypatch.setattr(app.state.service, "enable_arm", lambda: {"enabled": True})
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        for operation in order:
            # Simulate a fresh Client losing its old in-memory enable flag.
            app.state.inference.hardware_enabled = False
            response = http.post("/api/inference/" + operation)
            assert response.status_code == 200, response.text
            states["inference.test"].update(control_pending=False, robot_enabled=True)
        assert http.get("/api/captures").json() == []


@pytest.mark.parametrize("active", ["inference", "stage2", "dagger", "dagger_human", "pending"])
def test_active_sessions_block_arm_controls_without_sending_commands(settings_factory, active):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, episode_reset_supported=True)
    if active == "inference":
        states["inference.test"]["running"] = True
    elif active == "stage2":
        states["stage2.test"]["rl_training"]["running"] = True
    elif active == "dagger":
        states["dagger.test"]["running"] = True
    elif active == "dagger_human":
        states["dagger.test"].update(running=False, dagger_active=True)
    else:
        states["inference.test"]["control_pending"] = True
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert http.get("/api/inference/status").json()["arm_controls_blocked"]
        for operation in ("enable", "prepare", "reset"):
            assert http.post("/api/inference/" + operation).status_code == 409
        assert commands == []


def test_prepared_pose_does_not_need_enable_after_client_restart(settings_factory, monkeypatch):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, episode_reset_supported=True)
    app.state.inference.config.update(prepare_hardware=True, prepare_pose=[0.25] * 14)
    monkeypatch.setattr(app.state.service.adapter, "joints", lambda: {"ready": True, "positions": [0.25] * 14})
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        status = http.get("/api/inference/status").json()
        assert status["hardware_enabled"] and status["robot_enabled"]
        assert status["arm_state"] == "prepared"
        assert not status["arm_controls_blocked"]
        assert http.post("/api/inference/prepare").status_code == 200
        assert commands == []
        assert http.post("/api/inference/reset").status_code == 200
        assert commands[-1][2] == {"action": "episode_reset"}

def correction_app(settings_factory):
    app, commands, states = connected_app(settings_factory)
    app.state.inference.preparation_required = False
    states["dagger.test"].update(
        checkpoint="/weights/one", instruction="Pour water.", robot_enable_supported=True, robot_enabled=True,
        dagger_active=False, dagger_controls=["takeover", "resume", "save", "discard", "finish"],
        dagger={"session_id": "correction-session", "mode": "hold", "saved_segments": 0,
                "discarded_segments": 0, "segment_id": None, "frames": 0, "output": "/corrections/session"})
    original = app.state.inference.http

    def runtime(request):
        if request.url.host != "dagger.test":
            return original.send(request)
        state = states["dagger.test"]
        if request.method == "GET":
            return httpx.Response(200, json=copy.deepcopy(state))
        body = json.loads(request.content)
        commands.append((request.url.host, request.url.path, body))
        action = body["action"].removeprefix("dagger:")
        dagger = state["dagger"]
        if action == "start":
            state.update(dagger_active=True, running=True)
            dagger["mode"] = "policy"
        elif action == "takeover":
            state["running"] = False
            dagger.update(mode="human", segment_id="segment-1", frames=8)
        else:
            if dagger["segment_id"]:
                field = "discarded_segments" if action == "discard" else "saved_segments"
                dagger[field] += 1
            dagger.update(segment_id=None, frames=0, mode="policy" if action == "resume" else "hold")
            state["running"] = action == "resume"
            if action == "finish":
                state["dagger_active"] = False
        return httpx.Response(200, json={"ok": True})

    app.state.inference.http = httpx.Client(transport=httpx.MockTransport(runtime))
    return app, commands, states


def test_dagger_controls_use_native_contract_and_keep_recording_isolated(settings_factory):
    app, commands, states = correction_app(settings_factory)
    headers = {"Authorization": "Bearer " + app.state.service.settings.token}
    with TestClient(app, headers=headers) as http:
        start = {"checkpoint_path": "/weights/one", "prompt": "Pour water.", "request_id": "correction-start"}
        response = http.post("/api/inference/dagger", json=start)
        assert response.status_code == 200 and response.json()["dagger_active"]
        assert commands[-1] == ("dagger.test", "/control", {"action": "dagger:start", "instruction": "Pour water.", "request_id": "correction-start"})
        body = {"action": "takeover", "session_id": "correction-session", "request_id": "correction-takeover"}
        assert http.post("/api/inference/dagger/control", json={**body, "session_id": "stale"}).status_code == 409
        response = http.post("/api/inference/dagger/control", json=body)
        assert response.status_code == 200 and response.json()["dagger"]["mode"] == "human"
        assert commands[-1][2] == {"action": "dagger:takeover", "session_id": "correction-session", "request_id": "correction-takeover"}
        response = http.post("/api/inference/dagger/control", json={**body, "action": "resume", "request_id": "correction-resume"})
        assert response.json()["dagger"]["saved_segments"] == 1
        response = http.post("/api/inference/dagger/control", json={**body, "action": "finish", "request_id": "correction-finish"})
        assert not response.json()["dagger_active"]
        assert http.get("/api/captures").json() == []
        assert app.state.service.adapter.session is None
        page = http.get("/").text
        assert all(f'id="inf-dagger-{action}"' in page for action in ("takeover", "resume", "save", "discard", "finish"))
        assert "ARX" not in http.get("/assets/client-inference.js").text


def test_dagger_controls_require_auth_capability_and_current_session(settings_factory):
    app, commands, states = correction_app(settings_factory)
    with TestClient(app) as http:
        body = {"action": "takeover", "session_id": "correction-session", "request_id": "correction-request"}
        assert http.post("/api/inference/dagger/control", json=body).status_code == 401
        http.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        assert http.post("/api/inference/dagger/control", json=body).status_code == 409
        assert http.post("/api/inference/dagger/control", json={**body, "action": "unknown"}).status_code == 422
        states["dagger.test"].update(dagger_active=True, observer_mode=True)
        assert http.post("/api/inference/dagger/control", json=body).status_code == 409
        states["dagger.test"].update(observer_mode=False, control_pending=True)
        assert http.post("/api/inference/dagger/control", json=body).status_code == 409
        assert commands == []



@pytest.fixture
def managed_strategy_app(settings_factory, tmp_path):
    app, commands, states = connected_app(settings_factory)
    service = app.state.inference
    service.config['policy_start'] = {
        'command': [sys.executable, '-c', 'import time; time.sleep(120)', '{checkpoint}'],
        'cwd': str(tmp_path), 'log_path': str(tmp_path / 'policy.log'), 'startup_timeout_s': 2,
    }
    original = service.http

    def runtime(request):
        if request.url.host == 'policy.test':
            process = service.policy_process
            if process is not None and process.poll() is None:
                return httpx.Response(200, json={'checkpoint': process.args[-1]})
            return httpx.Response(503, json={'error': 'stopped'})
        return original.send(request)

    service.http = httpx.Client(transport=httpx.MockTransport(runtime))
    try:
        yield app, commands, states
    finally:
        process = service.policy_process
        if process is not None and process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=5)
        original.close()


def test_strategy_stop_waits_for_quiescence_exits_process_and_allows_new_weights(managed_strategy_app):
    app, commands, states = managed_strategy_app
    with TestClient(app, headers={'Authorization': 'Bearer ' + app.state.service.settings.token}) as http:
        started = http.post('/api/inference/strategy', json={'checkpoint_path': '/weights/one', 'execution_horizon': 10})
        assert started.status_code == 200 and started.json()['policy_stop_supported']
        process = app.state.inference.policy_process
        states['inference.test']['running'] = True
        result = http.post('/api/inference/strategy/stop')
        assert result.status_code == 200 and result.json()['strategy_stopped']
        assert process.poll() is not None
        assert commands == [('inference.test', '/control', {'action': 'robot_quiesce'})]
        assert not result.json()['policy_connected'] and not result.json()['inference_active']
        assert not result.json()['policy_stop_supported']
        assert app.state.inference.policy_log is None
        assert http.post('/api/inference/strategy/stop').status_code == 200
        restarted = http.post('/api/inference/strategy', json={'checkpoint_path': '/weights/two', 'execution_horizon': 10})
        assert restarted.status_code == 200
        assert restarted.json()['checkpoint_path'] == '/weights/two'
        assert app.state.inference.policy_process.pid != process.pid
        assert http.post('/api/inference/strategy/stop').status_code == 200


@pytest.fixture
def offline_strategy_app(managed_strategy_app, tmp_path):
    app, commands, states = managed_strategy_app
    service = app.state.inference
    service.urls.update(stage2="", dagger=service.urls["inference"])
    marker = tmp_path / "executor-starts"
    service.config["executor_start"] = {
        "command": [sys.executable, "-c",
                    "from pathlib import Path; import sys; p=Path(sys.argv[1]); "
                    "p.write_text(p.read_text()+'start\\n' if p.exists() else 'start\\n')", str(marker)],
        "startup_timeout_s": 2,
    }
    original = service.http

    def runtime(request):
        if request.url.host == "inference.test" and not marker.exists():
            raise httpx.ConnectError("executor stopped", request=request)
        return original.send(request)

    service.http = httpx.Client(transport=httpx.MockTransport(runtime))
    try:
        yield app, commands, marker
    finally:
        original.close()


def test_strategy_bootstraps_both_services_without_motion_and_reuses_them(offline_strategy_app):
    app, commands, marker = offline_strategy_app
    service = app.state.inference
    with TestClient(app) as http:
        body = {"checkpoint_path": "/weights/one", "execution_horizon": 10}
        assert http.post('/api/inference/strategy', json=body).status_code == 401
        http.headers['Authorization'] = 'Bearer ' + app.state.service.settings.token
        status = http.get('/api/inference/status').json()
        assert not status['executor_connected'] and not status['policy_connected']
        assert status['executor_start_supported'] and status['strategy_start_supported']
        assert not marker.exists() and service.policy_process is None
        response = http.post('/api/inference/strategy', json=body)
        assert response.status_code == 200, response.text
        status = response.json()
        assert status['strategy_started'] and status['executor_connected'] and status['policy_connected']
        assert not status['inference_active'] and not status['dagger_active']
        process = service.policy_process
        assert http.post('/api/inference/strategy', json=body).status_code == 200
        assert service.policy_process is process and marker.read_text() == 'start\n'
        assert commands == [] and app.state.service.adapter.session is None


def test_strategy_reconnects_executor_without_reloading_existing_model(offline_strategy_app):
    app, commands, marker = offline_strategy_app
    service = app.state.inference
    service._ensure_policy_server('/weights/one')
    process = service.policy_process
    status = service.status()
    assert status['policy_connected'] and not status['executor_connected']
    assert service.start_strategy('/weights/one')['strategy_started']
    assert marker.exists() and service.policy_process is process and commands == []


def test_strategy_requires_executor_start_configuration_when_offline(offline_strategy_app):
    app, commands, marker = offline_strategy_app
    service = app.state.inference
    service.config.pop('executor_start')
    assert not service.status()['strategy_start_supported']
    with pytest.raises(DomainError, match='未配置自动启动') as error:
        service.start_strategy('/weights/one')
    assert error.value.code == 503
    assert service.policy_process is None and not marker.exists() and commands == []


@pytest.mark.parametrize('failure', ['exit', 'command_timeout', 'readiness_timeout', 'missing_binary'])
def test_executor_start_failure_does_not_launch_model_and_can_retry(offline_strategy_app, failure):
    app, commands, marker = offline_strategy_app
    service = app.state.inference
    configured = service.config['executor_start']
    command = {'exit': [sys.executable, '-c', 'import sys; sys.exit("executor failed")'],
               'command_timeout': [sys.executable, '-c', 'import time; time.sleep(10)'],
               'readiness_timeout': [sys.executable, '-c', 'pass'],
               'missing_binary': ['/nonexistent/executor-start']}[failure]
    service.config['executor_start'] = {'command': command, 'startup_timeout_s': .15}
    with pytest.raises(DomainError) as error:
        service.start_strategy('/weights/one')
    assert error.value.code == (504 if 'timeout' in failure else 503)
    assert service.policy_process is None and not marker.exists() and commands == []
    service.config['executor_start'] = configured
    assert service.start_strategy('/weights/one')['strategy_started']
    assert marker.read_text() == 'start\n' and commands == []


def test_executor_disconnect_during_model_load_is_not_reported_as_success(offline_strategy_app, monkeypatch):
    app, commands, marker = offline_strategy_app
    service = app.state.inference
    ensure = service._ensure_policy_server

    def lose_executor(checkpoint):
        ensure(checkpoint)
        marker.unlink()

    monkeypatch.setattr(service, '_ensure_policy_server', lose_executor)
    with pytest.raises(DomainError, match='连接中断'):
        service.start_strategy('/weights/one')
    assert service.status()['policy_connected'] and commands == []


def test_strategy_stop_keeps_model_alive_if_executor_does_not_acknowledge(managed_strategy_app, monkeypatch):
    app, commands, states = managed_strategy_app
    with TestClient(app, headers={'Authorization': 'Bearer ' + app.state.service.settings.token}) as http:
        assert http.post('/api/inference/strategy', json={'checkpoint_path': '/weights/one', 'execution_horizon': 10}).status_code == 200
        process = app.state.inference.policy_process

        def no_ack():
            raise DomainError('暂停确认失败', 409)

        monkeypatch.setattr(app.state.inference.control_modes, 'quiesce_inference', no_ack)
        response = http.post('/api/inference/strategy/stop')
        assert response.status_code == 409
        assert process.poll() is None
        assert app.state.inference.policy_process is process


def test_strategy_stop_requires_auth_and_rejects_external_models(settings_factory):
    app, commands, _ = connected_app(settings_factory)
    with TestClient(app) as http:
        assert http.post('/api/inference/strategy/stop').status_code == 401
        http.headers['Authorization'] = 'Bearer ' + app.state.service.settings.token
        response = http.post('/api/inference/strategy/stop')
        assert response.status_code == 409
        assert '不是由此工作台启动' in response.text
        assert commands == []


def test_strategy_stop_does_not_interrupt_separate_active_training(managed_strategy_app):
    app, commands, states = managed_strategy_app
    with TestClient(app, headers={'Authorization': 'Bearer ' + app.state.service.settings.token}) as http:
        assert http.post('/api/inference/strategy', json={'checkpoint_path': '/weights/one', 'execution_horizon': 10}).status_code == 200
        process = app.state.inference.policy_process
        states['stage2.test']['rl_training']['running'] = True
        assert http.post('/api/inference/strategy/stop').status_code == 409
        assert process.poll() is None and commands == []


def test_strategy_stop_finishes_shared_dagger_before_terminating_model(managed_strategy_app, monkeypatch):
    app, commands, states = managed_strategy_app
    service = app.state.inference
    service.urls['dagger'] = service.urls['inference']
    with TestClient(app, headers={'Authorization': 'Bearer ' + app.state.service.settings.token}) as http:
        assert http.post('/api/inference/strategy', json={'checkpoint_path': '/weights/one', 'execution_horizon': 10}).status_code == 200
        process = service.policy_process
        state = states['inference.test']
        state.update(dagger_active=True, dagger={'mode': 'human', 'segment_id': 'seg1', 'saved_segments': 0})
        original = service.control_modes.quiesce_inference

        def ack():
            assert process.poll() is None
            original()
            state.update(dagger_active=False)
            state['dagger'].update(mode='hold', segment_id=None, saved_segments=1)

        monkeypatch.setattr(service.control_modes, 'quiesce_inference', ack)
        response = http.post('/api/inference/strategy/stop')
        assert response.status_code == 200
        assert not response.json()['dagger_active']
        assert response.json()['dagger']['saved_segments'] == 1
        assert process.poll() is not None


def test_strategy_stop_escalates_only_its_own_process_group(managed_strategy_app, monkeypatch):
    app, commands, states = managed_strategy_app
    service = app.state.inference
    with TestClient(app, headers={'Authorization': 'Bearer ' + app.state.service.settings.token}) as http:
        assert http.post('/api/inference/strategy', json={'checkpoint_path': '/weights/one', 'execution_horizon': 10}).status_code == 200
        process = service.policy_process
        signals = []
        original_killpg = os.killpg
        original_wait = process.wait

        def killpg(pid, sig):
            assert pid == process.pid
            signals.append(sig)
            if sig == signal.SIGKILL:
                original_killpg(pid, sig)

        def wait(timeout):
            if timeout == 10:
                raise subprocess.TimeoutExpired(process.args, timeout)
            return original_wait(timeout=timeout)

        monkeypatch.setattr(os, 'killpg', killpg)
        monkeypatch.setattr(process, 'wait', wait)
        response = http.post('/api/inference/strategy/stop')
        assert response.status_code == 200
        assert signals == [signal.SIGTERM, signal.SIGKILL]
        assert process.poll() is not None
