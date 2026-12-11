import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_inference_rtc import ready_rtc

from pipeline.client.inference import InferenceService
from pipeline.shared.core import DomainError


def checkpoint(tmp_path, *, trained=True, delay=5):
    root = tmp_path / "checkpoint-rtc"
    root.mkdir(exist_ok=True)
    (root / "config.json").write_text(
        json.dumps(
            {
                "dit_config": {
                    "generator_cfg": {
                        "pi0_use_training_rtc": trained,
                        "rtc_train_max_delay": delay,
                    }
                }
            }
        )
    )
    return str(root)


def fixture(settings_factory, monkeypatch):
    app, commands, states = ready_rtc(settings_factory, monkeypatch)
    states["inference.test"].update(
        rtc_mode="off",
        rtc_modes=["off", "inference_guidance", "training_prefix"],
        model_hz=30,
    )
    return app, commands, states


def test_training_toggle_is_exclusive_persistent_and_does_not_move(
    settings_factory, monkeypatch, tmp_path
):
    app, commands, states = fixture(settings_factory, monkeypatch)
    path = checkpoint(tmp_path)
    service = app.state.inference
    service.set_inference_rtc(True)
    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        result = http.post(
            "/api/inference/training-rtc",
            json={"enabled": True, "checkpoint_path": path},
        )
        assert result.status_code == 200, result.text
        status = result.json()["inference_rtc"]
        assert (
            status["mode"] == "training_prefix"
            and status["training_enabled"]
            and not status["inference_enabled"]
        )
        assert not status["active"] and commands == []
        restored = InferenceService(
            app.state.service.settings, app.state.service, app.state.replay
        )
        try:
            assert restored.training_rtc and not restored.inference_rtc
        finally:
            restored.close()
        assert (
            http.post("/api/inference/rtc", json={"enabled": True}).status_code == 200
        )
        assert service.inference_rtc and not service.training_rtc
        assert (
            http.post("/api/inference/rtc", json={"enabled": False}).status_code == 200
        )
        assert service.rtc_mode == "off"


@pytest.mark.parametrize(
    "trained,delay", [(False, 5), (True, 0), (True, -1), (True, True), (True, "5")]
)
def test_untrained_or_invalid_checkpoint_is_rejected_before_start(
    settings_factory, monkeypatch, tmp_path, trained, delay
):
    app, commands, _ = fixture(settings_factory, monkeypatch)
    with pytest.raises(DomainError, match="训练配置"):
        app.state.inference.set_training_rtc(
            True, checkpoint(tmp_path, trained=trained, delay=delay)
        )
    assert app.state.inference.rtc_mode == "off" and commands == []


def test_missing_training_checkpoint_reports_path_without_spawning(
    settings_factory, monkeypatch, tmp_path
):
    app, commands, _ = fixture(settings_factory, monkeypatch)
    with pytest.raises(DomainError, match="无法读取模型配置"):
        app.state.inference.set_training_rtc(True, str(tmp_path / "missing"))
    assert commands == []


def test_running_or_loaded_model_cannot_be_switched(
    settings_factory, monkeypatch, tmp_path
):
    app, commands, states = fixture(settings_factory, monkeypatch)
    path = checkpoint(tmp_path)
    states["inference.test"]["running"] = True
    with pytest.raises(DomainError, match="关闭策略"):
        app.state.inference.set_training_rtc(True, path)
    states["inference.test"]["running"] = False
    monkeypatch.setattr(
        app.state.inference,
        "_policy_health",
        lambda: {"checkpoint": path, "rtc_mode": "off"},
    )
    with pytest.raises(DomainError, match="关闭策略"):
        app.state.inference.set_training_rtc(True, path)
    assert commands == []


def test_startup_uses_training_prefix_and_keeps_selected_checkpoint(
    settings_factory, monkeypatch, tmp_path
):
    app, _, states = fixture(settings_factory, monkeypatch)
    service = app.state.inference
    path = checkpoint(tmp_path)
    service.set_training_rtc(True, path)
    service.config["policy_start"] = {
        "command": ["policy", "{checkpoint}", "--disable-rtc"],
        "cwd": str(tmp_path),
        "log_path": str(tmp_path / "server.log"),
    }
    policy = {
        "checkpoint": path,
        "rtc_mode": "training_prefix",
        "rtc_train_max_delay": 5,
        "supports_training_rtc": True,
        "policy_action_horizon": 50,
    }
    values = iter([None, policy])
    monkeypatch.setattr(service, "_policy_health", lambda: next(values))
    launched = []

    def launch(command, **kwargs):
        launched.append((command, kwargs["env"]))
        return SimpleNamespace(pid=123, poll=lambda: None)

    monkeypatch.setattr("pipeline.client.inference.subprocess.Popen", launch)
    monkeypatch.setattr(
        "pipeline.client.inference.OwnedPolicyProcess.remember", lambda *a: None
    )
    try:
        service._ensure_policy_server(path)
        args, env = launched[0]
        assert path in args and "--disable-rtc" not in args
        assert env["ENACTIVE_MANIPULATION_USE_RTC"] == "1"
        assert env["ENACTIVE_MANIPULATION_RTC_MODE"] == "training_prefix"
    finally:
        service.policy_log.close()


def test_executor_must_acknowledge_exact_training_mode(
    settings_factory, monkeypatch, tmp_path
):
    app, _, states = fixture(settings_factory, monkeypatch)
    service = app.state.inference
    path = checkpoint(tmp_path)
    service.set_training_rtc(True, path)
    policy = {
        "checkpoint": path,
        "rtc_mode": "training_prefix",
        "rtc_train_max_delay": 5,
        "supports_training_rtc": True,
        "policy_action_horizon": 50,
    }
    monkeypatch.setattr(service, "_policy_health", lambda: policy)
    states["inference.test"].update(
        inference_rtc_enabled=True, rtc_mode="inference_guidance"
    )
    assert not service.status()["inference_rtc"]["active"]
    original = service.call
    sent = []

    def call(method, url, body=None):
        if method == "POST" and url.endswith("/settings"):
            sent.append(body)
            states["inference.test"].update(
                rtc_mode=body["rtc_mode"],
                execution_horizon=body["execution_horizon"],
                last_control_result={"revision": 8, "ok": True},
            )
            return {"control_revision": 8}
        return original(method, url, body)

    monkeypatch.setattr(service, "call", call)
    result = service.set_execution_horizon(10)
    assert sent == [{"execution_horizon": 10, "rtc_mode": "training_prefix"}]
    assert result["inference_rtc"]["active"]
    assert result["inference_rtc"]["train_max_delay_steps"] == 5
    with pytest.raises(DomainError):
        service.action("stage2", {})


def test_training_api_auth_and_rollout_guard(settings_factory, monkeypatch, tmp_path):
    app, _, _ = fixture(settings_factory, monkeypatch)
    path = checkpoint(tmp_path)
    with TestClient(app) as http:
        assert (
            http.post(
                "/api/inference/training-rtc",
                json={"enabled": True, "checkpoint_path": path},
            ).status_code
            == 401
        )
        http.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        app.state.rollouts.current = {"id": "recording"}
        assert (
            http.post(
                "/api/inference/training-rtc",
                json={"enabled": True, "checkpoint_path": path},
            ).status_code
            == 409
        )
        app.state.rollouts.current = None
        assert (
            http.post(
                "/api/inference/training-rtc",
                json={"enabled": "true", "checkpoint_path": path},
            ).status_code
            == 422
        )


@pytest.mark.parametrize("rlt_enabled", [False, True])
def test_training_rtc_with_rlt_is_configuration_only(settings_factory, monkeypatch, tmp_path, rlt_enabled):
    from test_inference_rlt_switch import FakeRLT
    app, commands, _ = fixture(settings_factory, monkeypatch)
    service=app.state.inference
    service.rlt_session=FakeRLT()
    service.rlt_enabled=rlt_enabled
    with TestClient(app,headers={"Authorization":"Bearer "+app.state.service.settings.token}) as http:
        reply=http.post("/api/inference/training-rtc",json={"enabled":True,"checkpoint_path":checkpoint(tmp_path)})
    assert reply.status_code==200,reply.text
    assert reply.json()["rlt"]["enabled"] is rlt_enabled
    assert reply.json()["inference_rtc"]["phase_rtc_available"] is True
    assert reply.json()["inference_rtc"]["mode"]=="training_prefix"
    assert not commands and not service.rlt_session.calls


def test_loaded_model_explains_lock_without_blaming_rlt(settings_factory,monkeypatch,tmp_path):
    app, commands, _ = fixture(settings_factory,monkeypatch)
    service=app.state.inference
    monkeypatch.setattr(service,"_policy_health",lambda:{"checkpoint":checkpoint(tmp_path),"rtc_mode":"off"})
    rtc=service.status()["inference_rtc"]
    assert not rtc["editable"] and "模型已加载" in rtc["switch_blocked_reason"]
    assert "RLT" not in rtc["switch_blocked_reason"] and not commands
