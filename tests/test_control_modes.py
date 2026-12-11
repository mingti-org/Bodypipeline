"""Mode transitions exercise the generic adapter contract without robot motion."""
import time

from fastapi.testclient import TestClient
from test_inference_workspace import connected_app

from pipeline.shared.core import DomainError


def mode_app(settings_factory):
    app, commands, states = connected_app(settings_factory)
    app.state.service.control_modes.enabled = True
    return app, commands, states


def client(app):
    return TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token})


def test_pages_can_switch_modes_without_globally_disabling_capture(settings_factory):
    app, commands, _ = mode_app(settings_factory)
    with client(app) as http:
        assert http.get("/api/control-mode").json()["mode"] == "capture"
        assert commands == []
        assert http.post("/api/control-mode", json={"mode": "inference"}).json()["mode"] == "inference"
        assert commands[-1] == ("inference.test", "/control", {"action": "robot_quiesce"})
        assert http.get("/api/config").json()["recording_enabled"]
        assert http.post("/api/control-mode", json={"mode": "capture"}).json()["mode"] == "capture"
        assert http.get("/api/captures").json() == []
        assert http.post("/api/control-mode", json={"mode": "invalid"}).status_code == 422


def test_switching_to_inference_saves_the_active_episode_before_driver_change(settings_factory):
    app, _, _ = mode_app(settings_factory)
    with client(app) as http:
        row = http.post("/api/captures/start", json={"dataset_name": "mode-change", "idempotency_key": "active-mode-change"}).json()
        deadline = time.monotonic() + 2
        while app.state.service.adapter.count < 2 and time.monotonic() < deadline:
            time.sleep(.01)
        assert http.post("/api/control-mode", json={"mode": "inference"}).status_code == 200
        saved = app.state.service.store.get("capture", row["id"])
        assert saved["state"] == "SAVED"
        assert app.state.service.adapter.session is None
        assert http.post("/api/captures/start", json={"dataset_name": "wrong-mode", "idempotency_key": "wrong-mode-start"}).status_code == 409
        assert app.state.service.adapter.session is None


def test_unconfirmed_save_never_changes_drivers(settings_factory, monkeypatch):
    app, _, _ = mode_app(settings_factory)
    with client(app) as http:
        http.post("/api/captures/start", json={"dataset_name": "mode-change", "idempotency_key": "unconfirmed-save"})
        monkeypatch.setattr(app.state.service, "stop", lambda cid: {"state": "RECOVERY_REQUIRED"})
        assert http.post("/api/control-mode", json={"mode": "inference"}).status_code == 409
        assert http.get("/api/control-mode").json()["mode"] == "capture"


def test_prepare_records_original_reference_and_reset_reuses_capture_adapter(settings_factory, monkeypatch):
    app, commands, states = mode_app(settings_factory)
    states["inference.test"].update(robot_enable_supported=True, robot_enabled=True)
    remembered, reset = [], []
    monkeypatch.setattr(app.state.service.adapter, "remember_fold", lambda: remembered.append(True) or {"remembered": True})
    monkeypatch.setattr(app.state.service.adapter, "reset", lambda: reset.append(True) or {"resetting": True})
    with client(app) as http:
        assert http.post("/api/control-mode", json={"mode": "inference"}).status_code == 200
        status = http.get("/api/inference/status").json()
        assert status["arm_reset_supported"] and not status["episode_reset_supported"]
        assert http.post("/api/inference/prepare").status_code == 200
        assert remembered == [True]
        states["inference.test"].update(control_pending=False, robot_enabled=True)
        assert http.post("/api/inference/reset").status_code == 200
        assert reset == [True]
        assert not any(body.get("action") == "episode_reset" for _, _, body in commands)


def test_driver_start_failure_is_reported_without_claiming_success(settings_factory, monkeypatch):
    app, _, _ = mode_app(settings_factory)
    def fail(mode):
        raise DomainError("CAN disconnected", 503)
    monkeypatch.setattr(app.state.service.adapter, "set_control_mode", fail)
    with client(app) as http:
        assert http.post("/api/control-mode", json={"mode": "inference"}).status_code == 503
        assert http.get("/api/control-mode").json()["mode"] == "capture"


def test_busy_native_motion_is_not_interrupted_by_driver_switch(settings_factory):
    app, commands, states = mode_app(settings_factory)
    states["inference.test"]["control_pending"] = True
    with client(app) as http:
        assert http.post("/api/control-mode", json={"mode": "inference"}).status_code == 409
        assert http.get("/api/control-mode").json()["mode"] == "capture"
        assert commands == []


def test_observation_selection_ignores_policy_commands_in_inference_mode():
    from pipeline.client.capture_sources.arx_ros2 import ArxRos2Source
    source = ArxRos2Source.__new__(ArxRos2Source)
    source.arm_topics_by_mode = {"capture": {"left": "/measured-master"},
                                 "inference": {"left": "/measured-slave"}}
    source.control_mode = "capture"
    received = []
    master = source.select_arm_callback("/measured-master", received.append)
    slave = source.select_arm_callback("/measured-slave", received.append)
    master("capture feedback")
    slave("inactive feedback")
    source.control_mode = "inference"
    master("policy command on master namespace")
    slave("inference feedback")
    source.control_mode = None
    master("during switch")
    slave("during switch")
    assert received == ["capture feedback", "inference feedback"]


def test_legacy_restart_switch_is_refused_and_same_mode_is_noop(settings_factory, monkeypatch):
    app, commands, _ = mode_app(settings_factory)
    monkeypatch.setattr(app.state.service.adapter, "control_state", lambda: {
        "mode": "capture", "hot_switch_supported": False})
    with client(app) as http:
        assert http.post("/api/control-mode", json={"mode": "capture"}).status_code == 200
        assert http.post("/api/control-mode", json={"mode": "inference"}).status_code == 409
        assert commands == []


def test_missing_executor_ack_never_selects_new_mode(settings_factory, monkeypatch):
    app, _, _ = mode_app(settings_factory)
    inference = app.state.inference
    monkeypatch.setattr(inference, "call", lambda *args: {"ok": True})
    monkeypatch.setattr(inference, "_state", lambda *args: {"running": False})
    with client(app) as http:
        assert http.post("/api/control-mode", json={"mode": "inference"}).status_code == 409
        assert app.state.service.adapter.control_mode == "capture"


def test_resident_mode_selection_never_starts_or_stops_devices(settings_factory, monkeypatch):
    from pipeline.client.capture_sources.arx_hardware import ArxObservationLauncher
    settings = settings_factory(capture={"hardware": {"resident_control": True}})
    launcher = ArxObservationLauncher(settings)
    monkeypatch.setattr(launcher, "_external_running", lambda marker: False)
    def forbidden(*args):
        raise AssertionError("a mode button must never restart/initialize hardware")
    for action in ("start", "_stop_named", "_spawn", "_ensure_can"):
        monkeypatch.setattr(launcher, action, forbidden)
    launcher.switch_mode("inference")
    launcher.switch_mode("capture")
    assert launcher.control_mode == "capture"
    assert launcher.controller_launch == "v2_workbench.launch.py"


def test_live_legacy_driver_cannot_be_silently_replaced(settings_factory, monkeypatch):
    import pytest

    from pipeline.client.capture_sources.arx_hardware import ArxObservationLauncher
    launcher = ArxObservationLauncher(settings_factory(capture={"hardware": {"resident_control": True}}))
    monkeypatch.setattr(launcher, "_external_running", lambda marker: "v2_collect" in marker)
    with pytest.raises(DomainError, match="旧电机驱动"):
        launcher.switch_mode("inference")
    assert launcher.control_mode == "capture"
