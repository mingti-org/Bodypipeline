import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app

from pipeline.shared.core import DomainError


def ready_rtc(settings_factory, monkeypatch):
    app, commands, states = connected_app(settings_factory)
    states["inference.test"].update(inference_rtc_supported=True, inference_rtc_enabled=False)
    monkeypatch.setattr(app.state.inference, "_policy_health", lambda: None)
    original = app.state.inference.call

    def call(method, url, body=None):
        if url == 'http://policy.test/health':
            policy = app.state.inference._policy_health()
            if policy is None:
                raise DomainError('offline', 503)
            return policy
        return original(method, url, body)

    monkeypatch.setattr(app.state.inference, 'call', call)
    return app, commands, states


def test_toggle_persists_without_starting_policy_or_moving(settings_factory, monkeypatch):
    app, commands, _ = ready_rtc(settings_factory, monkeypatch)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        response = http.post("/api/inference/rtc", json={"enabled": True})
        assert response.status_code == 200
        rtc = response.json()["inference_rtc"]
        assert rtc["enabled"] and not rtc["active"] and rtc["editable"]
        assert commands == []
        assert json.loads(app.state.inference.rtc_settings_path.read_text()) == {"enabled": True, "mode": "inference_guidance"}
        assert http.post("/api/inference/rtc", json={"enabled": "true"}).status_code == 422
        assert http.post("/api/inference/rtc", json={"enabled": False}).status_code == 200
        assert not app.state.inference.inference_rtc and commands == []


def test_toggle_rejects_loaded_model_running_task_and_rollout(settings_factory, monkeypatch):
    app, commands, states = ready_rtc(settings_factory, monkeypatch)
    service = app.state.inference
    monkeypatch.setattr(service, "_policy_health", lambda: {"checkpoint": "/weights/one", "rtc_mode": "off"})
    with pytest.raises(DomainError, match="关闭策略"):
        service.set_inference_rtc(True)
    monkeypatch.setattr(service, "_policy_health", lambda: None)
    states["inference.test"]["running"] = True
    with pytest.raises(DomainError):
        service.set_inference_rtc(True)
    states["inference.test"]["running"] = False
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        app.state.rollouts.current = {"id": "existing"}
        assert http.post("/api/inference/rtc", json={"enabled": True}).status_code == 409
        app.state.rollouts.current = None
    assert commands == []


def test_startup_overrides_disable_flag_and_forces_inference_guidance(settings_factory, monkeypatch):
    app, _, _ = ready_rtc(settings_factory, monkeypatch)
    service = app.state.inference
    service.inference_rtc = True
    service.config["policy_start"] = {"command": ["policy", "{checkpoint}", "--disable-rtc"],
                                      "cwd": str(service.capture.settings.root),
                                      "log_path": str(service.capture.settings.root / "policy.log")}
    snapshots = iter([None, {"checkpoint": "/weights/one", "rtc_mode": "inference_guidance"}])
    monkeypatch.setattr(service, "_policy_health", lambda: next(snapshots))
    launched = []

    def launch(command, **kwargs):
        launched.append((command, kwargs["env"]))
        return SimpleNamespace(pid=123, poll=lambda: None)

    monkeypatch.setattr("pipeline.client.inference.subprocess.Popen", launch)
    monkeypatch.setattr("pipeline.client.inference.OwnedPolicyProcess.remember", lambda *args: None)
    try:
        service._ensure_policy_server("/weights/one")
        command, env = launched[0]
        assert "--disable-rtc" not in command
        assert env["ENACTIVE_MANIPULATION_USE_RTC"] == "1"
        assert env["ENACTIVE_MANIPULATION_RTC_MODE"] == "inference_guidance"
    finally:
        service.policy_log.close()


def test_rtc_status_requires_both_model_and_executor_and_rejects_rlt(settings_factory, monkeypatch):
    app, _, states = ready_rtc(settings_factory, monkeypatch)
    service = app.state.inference
    service.inference_rtc = True
    monkeypatch.setattr(service, "_policy_health", lambda: {"checkpoint": "/weights/one", "rtc_mode": "inference_guidance", "policy_action_horizon": 50})
    assert not service.status()["inference_rtc"]["active"]
    states["inference.test"]["inference_rtc_enabled"] = True
    status = service.status()
    assert status["inference_rtc"]["active"] and not status["capabilities"]["stage2"]
    with pytest.raises(DomainError, match="RLT"):
        service.action("stage2", {})
    with pytest.raises(DomainError, match="RLT"):
        service.rlt_control({"action": "actor"})
    with pytest.raises(DomainError, match="小于"):
        service.set_execution_horizon(50)


def test_matching_horizon_still_configures_rtc_mode(settings_factory, monkeypatch):
    app, _, states = ready_rtc(settings_factory, monkeypatch)
    service = app.state.inference
    service.inference_rtc = True
    monkeypatch.setattr(service, "_policy_health", lambda: {"checkpoint": "/weights/one", "rtc_mode": "inference_guidance", "policy_action_horizon": 50})
    original = service.call
    sent = []

    def call(method, url, body=None):
        if method == 'POST' and url.endswith('/settings'):
            sent.append(body)
            states['inference.test'].update(inference_rtc_enabled=True, execution_horizon=10,
                                           last_control_result={'revision': 4, 'ok': True})
            return {'control_revision': 4}
        return original(method, url, body)

    monkeypatch.setattr(service, "call", call)
    service.set_execution_horizon(10)
    assert sent == [{'execution_horizon': 10, 'inference_rtc': True}]


def test_new_navigation_asset_is_public_but_rtc_setting_requires_auth(settings_factory):
    app, _, _ = connected_app(settings_factory)
    with TestClient(app) as http:
        assert http.get('/assets/client-inference-tabs.js').status_code == 200
        assert http.post('/api/inference/rtc', json={'enabled': True}).status_code == 401


def test_rtc_cold_start_loads_model_before_configuring_executor(settings_factory, monkeypatch):
    app, _, _ = ready_rtc(settings_factory, monkeypatch)
    service = app.state.inference
    service.inference_rtc = True
    order = []
    monkeypatch.setattr(service, '_ensure_policy_server', lambda checkpoint: order.append('load'))

    def configure(horizon):
        order.append('configure')
        raise DomainError('stop before motion')

    monkeypatch.setattr(service, 'set_execution_horizon', configure)
    with pytest.raises(DomainError, match='stop before motion'):
        service.action('start', {'checkpoint_path': '/weights/one', 'execution_horizon': 10})
    assert order == ['load', 'configure']


def test_old_executor_rejected_before_any_model_launch(settings_factory, monkeypatch):
    app, _, states = ready_rtc(settings_factory, monkeypatch)
    service = app.state.inference
    states["inference.test"].pop("execution_horizon_supported", None)
    launches = []
    monkeypatch.setattr(service, "_ensure_policy_server", lambda *args: launches.append(args))
    with pytest.raises(DomainError, match="未启动模型"):
        service.start_strategy("/weights/one", "Pour water.", execution_horizon=10)
    assert launches == []


def test_rtc_dagger_rejected_before_loading_or_sending_commands(settings_factory, monkeypatch):
    app, commands, _ = ready_rtc(settings_factory, monkeypatch)
    service = app.state.inference
    service.inference_rtc = True
    with pytest.raises(DomainError, match="DAgger"):
        service.action("dagger", {"checkpoint_path":"/weights/one", "execution_horizon":10})
    assert commands == []


def test_missing_executor_capability_is_distinguished_from_explicit_false(settings_factory, monkeypatch):
    app, _, states = ready_rtc(settings_factory, monkeypatch)
    states["inference.test"].pop("inference_rtc_supported")
    assert app.state.inference.status()["inference_rtc"]["capabilities_reported"] is False
    states["inference.test"]["inference_rtc_supported"] = False
    assert app.state.inference.status()["inference_rtc"]["capabilities_reported"] is True
