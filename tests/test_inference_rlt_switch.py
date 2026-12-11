import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app

from pipeline.shared.core import DomainError
from pipeline.client.rlt_session import RLTSession


class FakeRLT:
    enabled = True

    def __init__(self):
        self.is_active = False
        self.calls = []

    def active(self):
        return self.is_active

    def finish(self, *, wait=False):
        self.calls.append(('finish', wait))
        self.is_active = False

    def snapshot(self):
        return {}

    def supports(self, checkpoint, prompt):
        return True

    def owns_ready(self, training):
        return False

    def can_prepare_after_discard(self, training, native):
        return False

    def warmup_progress(self, training):
        return None

    def dataset(self, training):
        return None

    def sources(self, checkpoint, prompt):
        return {"enabled": True, "options": [{"id": "initial"}]}

    def validate_selection(self, *args):
        self.calls.append(("validate", args))

    def prepare(self, *args):
        self.calls.append(("prepare", args))

    def _save(self, **kwargs):
        self.calls.append(("save", kwargs))


def test_measured_critic_strategy_parameter_is_strict_and_forwarded(settings_factory, monkeypatch):
    app, commands, _ = connected_app(settings_factory)
    calls = []
    monkeypatch.setattr(app.state.inference, "start_strategy", lambda *args: calls.append(args) or {"ok": True})
    request = {"checkpoint_path": "/weights", "prompt": "task", "execution_horizon": 10,
               "rlt_source": "paper_warmup", "critic_use_measured_positions": True}
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert http.post("/api/inference/strategy", json=request).status_code == 200
        assert http.post("/api/inference/strategy", json={
            **request, "critic_use_measured_positions": "true",
        }).status_code == 422
    assert calls == [("/weights", "task", "paper_warmup", 10, None, True)]
    assert not commands


@pytest.mark.parametrize("confirmed", [False, True])
def test_measured_critic_cannot_enter_standby_without_runtime_confirmation(
    settings_factory, tmp_path, confirmed,
):
    settings = settings_factory()
    settings.root.mkdir(parents=True, exist_ok=True)
    calls = []
    training = SimpleNamespace(
        create=lambda *args, **kwargs: (calls.append(kwargs) or {"id": "job"}),
        get=lambda identity: {"state": "RUNNING"},
        directory=lambda identity: tmp_path / identity,
        cancel=lambda identity: calls.append(identity),
    )
    runtime = {"phase": "ready", "standby": True, "run_output_dir": str(tmp_path / "job" / "runs")}
    if confirmed:
        runtime["critic_action"] = "measured_position_normalized_v1"
    provider = SimpleNamespace(urls={}, _state=lambda mode: {"rl_training": runtime})
    session = RLTSession(settings, training, provider)
    session._save(phase="starting", launch_request="measured", selection="paper_warmup",
                  critic_use_measured_positions=True)
    session._prepare("task", {"dashboard_url": "http://stage2.test"}, {"kind": "warmup"})
    assert calls[0]["critic_use_measured_positions"] is True
    assert session.record["phase"] == ("standby" if confirmed else "failed")
    if not confirmed:
        assert calls[-1] == "job"
        assert "未确认实测" in session.record["message"]


def test_rlt_switch_defaults_off_persists_and_is_exposed_by_status(
    settings_factory, monkeypatch
):
    app, commands, _ = connected_app(settings_factory)
    service = app.state.inference
    service.rlt_session = FakeRLT()
    monkeypatch.setattr(service, "_policy_health", lambda: None)
    original_call = service.call

    def call(method, url, body=None):
        if url == "http://policy.test/health":
            raise DomainError("offline", 503)
        return original_call(method, url, body)

    monkeypatch.setattr(service, "call", call)

    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        initial = http.get("/api/inference/status").json()
        assert initial["rlt"] == {
            "available": True,
            "enabled": False,
            "editable": True,
        }
        assert initial["stage2_requires_ready"] is False
        assert initial["capabilities"]["stage2"] is False

        response = http.post("/api/inference/rlt", json={"enabled": True})
        assert response.status_code == 200, response.text
        assert response.json()["rlt"]["enabled"] is True
        assert json.loads(service.rlt_settings_path.read_text()) == {"enabled": True}

        assert http.post("/api/inference/rlt", json={"enabled": "true"}).status_code == 422
        response = http.post("/api/inference/rlt", json={"enabled": False})
        assert response.status_code == 200
        assert response.json()["rlt"]["enabled"] is False
    assert commands == []


def test_rlt_switch_defaults_off_and_restores_saved_value(settings_factory):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    service.rlt_session = FakeRLT()
    assert service.rlt_enabled is False

    service.rlt_settings_path.write_text(json.dumps({"enabled": True}))
    restored = type(service)(app.state.service.settings, app.state.service, app.state.replay)
    try:
        assert restored.rlt_enabled is True
    finally:
        restored.close()


def test_rlt_disabled_start_skips_prepare_until_explicitly_enabled(
    settings_factory, monkeypatch
):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    automatic = FakeRLT()
    service.rlt_session = automatic
    monkeypatch.setattr(service, "_ensure_executor", lambda: {})
    monkeypatch.setattr(service, "_policy_start_config", lambda: None)
    monkeypatch.setattr(service, "_verify_checkpoint", lambda *args: None)
    monkeypatch.setattr(
        service,
        "status",
        lambda: {
            "executor_connected": True,
            "policy_connected": True,
            "stage2_warming": False,
        },
    )

    service.start_strategy("/weights/one", "Pour water.", execution_horizon=10)
    assert automatic.calls == []

    service.rlt_enabled = True
    service.start_strategy("/weights/one", "Pour water.", execution_horizon=10)
    assert [call[0] for call in automatic.calls[:2]] == ["validate", "prepare"]


def test_standby_rlt_can_close_without_unloading_policy_or_changing_rtc(
    settings_factory, monkeypatch,
):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    automatic = FakeRLT()
    automatic.is_active = True
    service.rlt_session = automatic
    service.rlt_enabled = True
    service.inference_rtc = False
    service.training_rtc = True
    monkeypatch.setattr(service, '_policy_health', lambda: {'checkpoint':'/weights/one'})
    monkeypatch.setattr(service, 'stop_strategy', lambda: pytest.fail('VLA must stay loaded'))
    assert service.status()['rlt']['editable']
    result = service.set_rlt_enabled(False)
    assert automatic.calls == [('finish', True)]
    assert service.rlt_enabled is False
    assert result['rlt']['enabled'] is False
    assert not result['automatic_rlt']
    assert service.rtc_mode == 'training_prefix'
    assert service._policy_health()['checkpoint'] == '/weights/one'
    assert json.loads(service.rlt_settings_path.read_text()) == {'enabled':False}


def test_rlt_switch_allows_idle_loaded_policy_and_reports_sources_disabled(
    settings_factory, monkeypatch
):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    automatic = FakeRLT()
    service.rlt_session = automatic
    monkeypatch.setattr(
        service,
        "_policy_health",
        lambda: {"checkpoint": "/weights/one", "rtc_mode": "off"},
    )
    assert service.set_rlt_enabled(True)['rlt']['enabled']
    assert not service.set_rlt_enabled(False)['rlt']['enabled']
    assert service.training_sources("/weights/one", "Pour water.") == {
        "enabled": False,
        "options": [],
        "message": "请先启用 RLT，再读取训练起点。",
    }


@pytest.mark.parametrize('flag', ['inference_active', 'dagger_active', 'stage2_active',
                                  'preparing', 'arm_operation', 'arm_controls_blocked'])
def test_rlt_switch_still_rejects_real_execution(settings_factory, monkeypatch, flag):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    service.rlt_session = automatic = FakeRLT()
    automatic.is_active = True
    service.rlt_enabled = True
    monkeypatch.setattr(service, 'status', lambda: {flag:True})
    with pytest.raises(DomainError):
        service.set_rlt_enabled(False)
    assert automatic.calls == [] and service.rlt_enabled


def test_rlt_shutdown_failure_does_not_report_off(settings_factory, monkeypatch):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    service.rlt_session = automatic = FakeRLT()
    automatic.is_active = True
    service.rlt_enabled = True
    def fail(**kwargs):
        raise DomainError('save timeout', 504)
    automatic.finish = fail
    with pytest.raises(DomainError, match='save timeout'):
        service.set_rlt_enabled(False)
    assert service.rlt_enabled and service.status()['rlt']['enabled']


def test_disabled_rlt_ignores_remembered_warmup_source(settings_factory, monkeypatch):
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    service.rlt_session = automatic = FakeRLT()
    monkeypatch.setattr(service, '_ensure_executor', lambda: {})
    monkeypatch.setattr(service, '_require_executor_settings', lambda: None)
    monkeypatch.setattr(service, '_policy_start_config', lambda: None)
    monkeypatch.setattr(service, '_verify_checkpoint', lambda *args: None)
    monkeypatch.setattr(service, 'status', lambda: {'executor_connected':True, 'policy_connected':True})
    service.start_strategy('/weights/any-rlt-trained-checkpoint', 'task', 'paper_warmup')
    assert automatic.calls == []
