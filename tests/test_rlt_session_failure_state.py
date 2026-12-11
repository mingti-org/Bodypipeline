import json
from types import SimpleNamespace

from pipeline.client.rlt_session import RLTSession


def session_with_job(settings_factory, job):
    settings = settings_factory()
    settings.root.mkdir(parents=True)
    (settings.root / "automatic-rlt.json").write_text(json.dumps({
        "phase": "running",
        "job_id": "job-one",
        "message": "Stage 2 执行中。",
    }))
    training = SimpleNamespace(profiles={}, jobs=lambda: [], get=lambda identity: job)
    return settings, RLTSession(settings, training, provider=None)


def test_failed_training_job_replaces_stale_stage2_running_state(settings_factory):
    settings, session = session_with_job(settings_factory, {
        "state": "FAILED",
        "message": "online exited with 1; see training.log",
    })

    snapshot = session.snapshot()

    assert snapshot["phase"] == "failed"
    assert snapshot["pending"] is False
    assert snapshot["prepare_error"].startswith("强化学习策略后台任务失败")
    assert "Stage 2 执行中" not in snapshot["message"]
    assert not session.active()
    assert json.loads((settings.root / "automatic-rlt.json").read_text())["phase"] == "failed"


def test_running_training_job_remains_active(settings_factory):
    _, session = session_with_job(settings_factory, {
        "state": "RUNNING",
        "message": "",
    })

    snapshot = session.snapshot()

    assert snapshot["phase"] == "running"
    assert snapshot["message"] == "Stage 2 执行中。"
    assert session.active()
