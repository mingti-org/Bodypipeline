import json
from types import SimpleNamespace

import pytest

from pipeline.client.rlt_session import RLTSession
from pipeline.client.training import TrainingService
from pipeline.shared.core import DomainError


def service(settings_factory, tmp_path):
    template = {"python": "/trusted/python", "config": "/trusted/runtime.yaml",
                "cwd": "/trusted/code", "dashboard_url": "http://stage2.test",
                "checkpoint": "/old/weights", "instruction": "old task",
                "actor_init_dir": "/old/actor", "data_config": "/old/data.yaml",
                "imitation_config": "/old/imitation.yaml"}
    settings = settings_factory(capture={"inference": {"training": {
        "root": str(tmp_path / "jobs"), "runtime_template": template}}})
    return settings, TrainingService(settings)


def test_task_inputs_are_dynamic_and_assets_are_isolated_and_durable(settings_factory, tmp_path):
    settings, training = service(settings_factory, tmp_path)
    one, profile = training.resolve_task(str(tmp_path / "weights-one"), "new task")
    two, other = training.resolve_task(str(tmp_path / "weights-two"), "new task")
    three, changed_prompt = training.resolve_task(str(tmp_path / "weights-one"), "another task")
    assert len({one, two, three}) == 3
    assert profile["checkpoint"] == str(tmp_path / "weights-one")
    assert profile["instruction"] == "new task"
    assert profile["actor_init_dir"] != other["actor_init_dir"] != changed_prompt["actor_init_dir"]
    assert profile["python"] == "/trusted/python"
    assert "data_config" not in profile and "imitation_config" not in profile
    assert not training.root.exists()  # Listing must not launch or write a job.
    training.resolve_task(profile["checkpoint"], profile["instruction"], persist=True)
    restored = TrainingService(settings)
    assert restored.profiles[one] == profile
    assert restored.profiles[two]["instruction"] == "new task"
    assert not list(training.root.glob("*/job.json"))


def test_new_task_lists_initialization_requirement_without_old_snapshots(settings_factory, tmp_path):
    _, training = service(settings_factory, tmp_path)
    training.jobs = lambda: [{"id": "old-job", "profile": "old", "checkpoint": "/old/weights",
                              "instruction": "old task", "kind": "train"}]
    session = RLTSession.__new__(RLTSession)
    session.training = training
    session.snapshot = lambda: {"pending": False}
    session.active = lambda: False
    result = session.sources(str(tmp_path / "new"), "new task")
    assert result["enabled"] and result["initialization_required"]
    assert [option["id"] for option in result["options"]] == ["initial"]
    assert result["initial_actor"] is None
    assert result["instruction"] == "new task"
    with pytest.raises(DomainError, match="初始化"):
        session.validate_selection(str(tmp_path / "new"), "new task", "initial")
    assert not training.root.exists()


def test_historical_explicit_binding_remains_compatible(settings_factory, tmp_path):
    _, training = service(settings_factory, tmp_path)
    training.profiles["legacy"] = {"checkpoint": "/old/weights", "instruction": "old task",
                                   "actor_init_dir": "/old/validated-actor"}
    identity, profile = training.resolve_task("/old/weights", "old task")
    assert identity == "legacy" and profile["actor_init_dir"] == "/old/validated-actor"
    assert training.resolve_task("/old/weights", "new instruction")[0] != "legacy"


def test_start_base_policy_does_not_require_rlt_registration(settings_factory, monkeypatch):
    from test_inference_workspace import connected_app

    app, commands, _ = connected_app(settings_factory)
    provider = app.state.inference
    provider.rlt_enabled = True
    calls = []
    def missing(*args):
        raise DomainError("当前任务需要初始化", 409)
    provider.rlt_session = SimpleNamespace(enabled=True, active=lambda: False,
        validate_selection=missing, prepare=lambda *args: pytest.fail("missing actor cannot be prepared"),
        _save=lambda **kwargs: calls.append(kwargs))
    monkeypatch.setattr(provider, "_ensure_executor", lambda: {})
    monkeypatch.setattr(provider, "_policy_start_config", lambda: {"command": ["trusted"]})
    monkeypatch.setattr(provider, "_ensure_policy_server", lambda checkpoint: calls.append(checkpoint))
    monkeypatch.setattr(provider, "status", lambda: {"executor_connected": True, "policy_connected": True})
    result = provider.start_strategy("/new/weights", "new instruction", "initial")
    assert result["strategy_started"]
    assert calls[0] == "/new/weights"
    assert "需要初始化" in result["message"]
    assert not commands


def test_active_training_still_blocks_incompatible_task_before_model_load(settings_factory, monkeypatch):
    from test_inference_workspace import connected_app

    app, _, _ = connected_app(settings_factory)
    provider = app.state.inference
    def reject(*args):
        raise DomainError("请先关闭当前策略", 409)
    provider.rlt_session = SimpleNamespace(enabled=True, active=lambda: True, validate_selection=reject)
    monkeypatch.setattr(provider, "_ensure_executor", lambda: pytest.fail("must not start another task"))
    with pytest.raises(DomainError, match="先关闭"):
        provider.start_strategy("/new/weights", "new instruction", "initial")


def test_job_config_uses_selected_instruction_and_own_feature_assets(tmp_path, monkeypatch):
    from pipeline.client.training import run_job, write_json

    template = tmp_path / "template.yaml"
    template.write_text("model: {}\nenv:\n  backend: example\n  example:\n    instruction: old task\ntraining:\n  actor_init_dir: /old/actor\n  actor_update_bound:\n    features: /old/features\n  candidate_guard:\n    datasets:\n    - kind: features\n      path: /old/features\nrollout: {}\n")
    actor = tmp_path / "actor"
    actor.mkdir()
    write_json(actor / "actor_init.json", {"training_episodes": ["new-train"], "validation_episodes": ["new-val"]})
    write_json(actor / "validation.json", {"passed": True, "thresholds": {
        "max_joint_mae_rad": .02, "max_joint_error_rad": .1, "max_second_diff_ratio": 2.,
        "min_reference_response_gain": .25, "max_gripper_mae_rad": .05}})
    root = tmp_path / "job"
    root.mkdir()
    spec = {"id": "job", "output_dir": str(root), "kind": "train", "profile": {
        "checkpoint": "/new/weights", "instruction": "new task", "config": str(template),
        "python": "/trusted/python", "cwd": str(tmp_path), "dynamic_task": True,
        "actor_init_dir": str(actor), "feature_dir": "/new/features"}}
    write_json(root / "job.json", spec)
    monkeypatch.setattr("pipeline.client.training.subprocess.Popen",
                        lambda *a, **kw: SimpleNamespace(poll=lambda: 0, returncode=0))
    run_job(root / "job.json")
    import yaml
    result = yaml.safe_load((root / "online.yaml").read_text())
    assert result["model"]["model_path"] == "/new/weights"
    assert result["env"]["example"]["instruction"] == "new task"
    assert result["training"]["actor_update_bound"]["features"] == "/new/features"
    assert result["training"]["candidate_guard"]["datasets"][0]["episode_ids"] == ["new-val"]
    assert json.loads((root / "status.json").read_text())["state"] == "SUCCEEDED"


def test_completed_initialization_uses_its_own_feature_cache(settings_factory, tmp_path, monkeypatch):
    from pipeline.client.training import write_json

    settings, training = service(settings_factory, tmp_path)
    (tmp_path / "weights").mkdir()
    identity, profile = training.resolve_task(str(tmp_path / "weights"), "new task")
    config = tmp_path / "online.yaml"
    config.write_text("{}")
    profile.update(python=__import__('sys').executable, config=str(config), minimum_free_gpu_mib=0,
                   data_config="data.yaml", imitation_config="imitation.yaml")
    monkeypatch.setattr("pipeline.client.training.subprocess.Popen", lambda *a, **kw: None)
    first = training.create(identity, "initialize", request_id="init")
    assert identity in TrainingService(settings).profiles
    job = training.directory(first["id"])
    write_json(job / "status.json", {"state": "SUCCEEDED"})
    actor = job / "actor_init" / "actor-init-1"
    actor.mkdir(parents=True)
    write_json(actor / "actor_init.json", {})
    write_json(actor / "validation.json", {"passed": True})
    second = training.create(identity, "train", source_job=first["id"],
        artifact=training.artifacts(first["id"])[0]["id"], request_id="train")
    spec = json.loads((training.directory(second["id"])/"job.json").read_text())
    assert spec["profile"]["feature_dir"] == str(job / "features")
    assert spec["profile"]["actor_init_dir"] == str(actor)


def test_dynamic_paper_policy_uses_trusted_config_for_other_dimensions(settings_factory, tmp_path):
    import yaml
    from test_paper_warmup import new_config
    from pipeline.client.training_policy import SCHEMA
    _, training = service(settings_factory, tmp_path)
    config = new_config()
    config['algorithm'].update(actor_mlp=[64,32],critic_mlp=[128],mlp_activation='tanh',action_std=[.002]*5)
    config['algorithm']['action_encoding'].update(joint_delta_scale=[.2]*3,gripper_ranges_rad=[[0,1],[0,2]])
    config['training']['vla_warmup'].update(min_replay_records=1000,actor_enable_after_critic_updates=12,warmup_post_collect_updates=0)
    config['algorithm']['actor_weight_schedule']['ramp_updates']=50000
    path=tmp_path/'simulation.yaml'
    path.write_text(yaml.safe_dump(config))
    training.runtime_template['paper_warmup']={'cwd':str(tmp_path),'config':str(path)}
    identity,_=training.resolve_task(str(tmp_path/'other-robot'),'another task')
    resolved=training.runtime_profile(identity,'warmup')
    assert resolved['training_policy']['schema']==SCHEMA
    assert resolved['training_policy']['algorithm']['actor_mlp']==[64,32]
    assert len(resolved['training_policy']['algorithm']['action_std'])==5
    assert resolved['vla_warmup']['min_replay_records']==1000
    assert resolved['training_policy']['algorithm']['actor_weight_schedule']['ramp_updates']==50000
