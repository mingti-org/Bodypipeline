import json

import pytest
from fastapi.testclient import TestClient

from pipeline.client.app import create_app
from pipeline.client.training import TrainingService, write_json
from pipeline.shared.core import DomainError


def training(settings_factory, tmp_path):
    import sys
    (tmp_path/"online.yaml").write_text("{}")
    profile = {"python": sys.executable, "cwd": str(tmp_path), "config": str(tmp_path/"online.yaml"),
               "checkpoint": str(tmp_path), "instruction": "task", "dashboard_url": "http://stage2.test",
               "data_config": "data.yaml", "imitation_config": "imitation.yaml"}
    settings = settings_factory(capture={"inference": {"training": {"root": str(tmp_path/"jobs"), "profiles": {"task": profile}}}})
    return settings, TrainingService(settings)


def test_jobs_are_opt_in_and_survive_service_reconstruction(settings_factory, tmp_path, monkeypatch):
    settings, service = training(settings_factory, tmp_path)
    launched = []
    monkeypatch.setattr("pipeline.client.training.subprocess.Popen", lambda argv, **kwargs: launched.append((argv, kwargs)))
    row = service.create("task", "initialize", request_id="initialize-one")
    again = service.create("task", "initialize", request_id="initialize-one")
    assert row["id"] == again["id"] and len(launched) == 1
    assert "shell" not in launched[0][1] and launched[0][1]["start_new_session"]
    restored = TrainingService(settings)
    assert restored.jobs()[0]["id"] == row["id"]
    with pytest.raises(DomainError):
        restored.create("task", "initialize", request_id="different-task")
    restored.cancel(row["id"])
    assert (restored.directory(row["id"])/"cancel.request").exists()


def test_training_requires_validated_actor_and_never_accepts_arbitrary_artifact(settings_factory, tmp_path, monkeypatch):
    _, service = training(settings_factory, tmp_path)
    monkeypatch.setattr("pipeline.client.training.subprocess.Popen", lambda *a, **kw: None)
    with pytest.raises(DomainError, match="初始化"):
        service.create("task", "train", request_id="new-train")
    row = service.create("task", "initialize", request_id="initialize")
    root = service.directory(row["id"])
    write_json(root/"status.json", {"state": "SUCCEEDED"})
    actor = root/"actor_init"/"actor-init-00003000"
    actor.mkdir(parents=True)
    write_json(actor/"actor_init.json", {})
    write_json(actor/"validation.json", {"passed": False})
    assert service.artifacts(row["id"]) == []
    with pytest.raises(DomainError):
        service.create("task", "train", source_job=row["id"], artifact="../../weights", request_id="unsafe-path")
    write_json(actor/"validation.json", {"passed": True})
    artifact = service.artifacts(row["id"])[0]
    new = service.create("task", "train", source_job=row["id"], artifact=artifact["id"], request_id="train-ready")
    assert new["kind"] == "train"
    assert json.loads((service.directory(new["id"])/"job.json").read_text())["source"]["path"] == str(actor)


def test_snapshot_listing_rejects_incomplete_round_and_logs_are_bounded(settings_factory, tmp_path, monkeypatch):
    _, service = training(settings_factory, tmp_path)
    monkeypatch.setattr("pipeline.client.training.subprocess.Popen", lambda *a, **kw: None)
    row = service.create("task", "initialize", request_id="initialize")
    root = service.directory(row["id"])
    snapshot = root/"round-000001.incomplete"
    snapshot.mkdir()
    write_json(snapshot/"accepted_actor.json", {})
    assert not service.artifacts(row["id"])
    (snapshot/"complete").write_text("complete")
    snapshot.rename(root/"round-000001")
    assert service.artifacts(row["id"])[0]["kind"] == "snapshot"
    (root/"training.log").write_text("x"*100000)
    assert len(service.logs(row["id"])) == 65536


def test_training_routes_require_existing_client_auth(settings_factory, tmp_path):
    settings, _ = training(settings_factory, tmp_path)
    app = create_app(settings, background=False)
    with TestClient(app) as http:
        assert http.get("/api/training/jobs").status_code == 401
        http.headers["Authorization"] = "Bearer " + settings.token
        assert http.get("/api/training/jobs").json()["enabled"]
        assert http.post("/api/training/jobs", json={"profile":"unknown", "kind":"initialize", "request_id":"request-valid"}).status_code == 400
        assert http.get("/api/training/jobs/invalid").status_code == 400


def test_rlt_control_is_episode_bound_and_forwards_actor(settings_factory):
    from test_inference_workspace import connected_app
    app, commands, states = connected_app(settings_factory)
    states["stage2.test"]["rl_training"].update(running=True, control_actions=["actor", "stop"])
    with TestClient(app) as http:
        http.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        body = {"action":"actor", "session_id":"42", "request_id":"switch-actor"}
        assert http.post("/api/inference/rlt/control", json={**body,"session_id":"41"}).status_code == 409
        assert http.post("/api/inference/rlt/control", json=body).status_code == 200
        assert commands[-1][2]["action"] == "actor"
        assert commands[-1][2]["episode_id"] == 42


def test_resource_check_blocks_launch_without_signalling_other_jobs(settings_factory, tmp_path, monkeypatch):
    from types import SimpleNamespace
    _, service = training(settings_factory, tmp_path)
    service.profiles['task']['minimum_free_gpu_mib'] = 18000
    calls = []
    monkeypatch.setattr('pipeline.client.training.subprocess.run',
                        lambda command, **kwargs: (calls.append(command) or SimpleNamespace(stdout='4000\n')))
    with pytest.raises(DomainError, match='GPU'):
        service.create('task', 'initialize', request_id='gpu-blocked')
    assert len(calls) == 1 and calls[0][0] == 'nvidia-smi'
    assert not service.root.exists()


def test_systemd_supervisor_has_its_own_service(settings_factory, tmp_path, monkeypatch):
    _, service = training(settings_factory, tmp_path)
    service.config['supervisor'] = 'systemd_user'
    calls = []
    monkeypatch.setattr('pipeline.client.training.subprocess.run', lambda command, **kwargs: calls.append(command))
    row = service.create('task', 'initialize', request_id='isolated-supervisor')
    assert len(calls) == 1
    assert calls[0][:3] == ['systemd-run', '--user', '--collect']
    assert '--unit=bodypipeline-training-' + row['id'] in calls[0]


def test_stopped_training_dashboard_does_not_block_policy_close(settings_factory, monkeypatch):
    from types import SimpleNamespace

    from test_inference_workspace import connected_app
    app, _, _ = connected_app(settings_factory)
    service = app.state.inference
    calls = []
    service.control_modes = SimpleNamespace(quiesce_inference=lambda: calls.append('quiesce'))
    monkeypatch.setattr(service, '_policy_health', lambda: {})
    monkeypatch.setattr(service, 'status', lambda: {})
    def state(mode):
        if mode == 'stage2':
            raise DomainError('offline', 503)
        return {'rlt_leased': False}
    monkeypatch.setattr(service, '_state', state)
    assert service.stop_strategy()['strategy_stopped']
    assert calls == ['quiesce']
    monkeypatch.setattr(service, '_state', lambda mode: {'rlt_leased':True} if mode == 'inference' else state(mode))
    with pytest.raises(DomainError):
        service.stop_strategy()
