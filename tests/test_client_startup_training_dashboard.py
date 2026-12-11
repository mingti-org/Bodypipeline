import os

from pipeline.client.app import create_app
from pipeline.client.training import process_identity, write_json


def test_running_training_job_restores_dashboard_without_breaking_startup(
    settings_factory, tmp_path
):
    job_id = "a" * 32
    job_root = tmp_path / "jobs" / job_id
    dashboard_url = "http://stage2.running.test"
    settings = settings_factory(
        capture={
            "inference": {
                "dashboard_url": "http://inference.test",
                "stage2_dashboard_url": "",
                "training": {"root": str(job_root.parent)},
            }
        }
    )
    job_root.mkdir(parents=True)
    write_json(
        job_root / "job.json",
        {
            "id": job_id,
            "profile_id": "running-task",
            "kind": "train",
            "created_at": 1,
            "request_id": "restore-running-dashboard",
            "profile": {
                "checkpoint": "/weights/running",
                "instruction": "Continue the task.",
                "dashboard_url": dashboard_url,
            },
        },
    )
    write_json(
        job_root / "status.json",
        {
            "state": "RUNNING",
            "pid": os.getpid(),
            "start_ticks": process_identity(os.getpid()),
        },
    )

    app = create_app(settings, background=False)
    assert app.state.inference.urls["stage2"] == dashboard_url
