"""Unit, API and real-workdir tests for idle boundary trimming."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from fastapi.testclient import TestClient

from pipeline.client.adapters.mock import MockAdapter
from pipeline.server.app import create_app
from pipeline.server.providers.base import configured_trim_policy
from pipeline.server.providers.tianji import TianjiProvider
from pipeline.server.quality import DOCTOR_REQUIRED_CHECKS
from pipeline.server.stationary_trim import (
    ALGORITHM,
    detect_dataset,
    detect_episode,
    normalize_policy,
    resolve_policy,
    summarize,
)
from pipeline.server.user_sessions import UserSession
from pipeline.shared.core import DomainError, digest, now
from pipeline.shared.identity import Principal

SCENARIO = Path(__file__).parent / "fixtures/trim_scenario.py"

FEATURES = {
    "observation.state": {
        "dtype": "float32",
        "shape": [2],
        "names": ["joint0", "joint1"],
        "units": ["rad", "normalized"],
    }
}


def admin(settings):
    return {"Authorization": "Bearer " + settings.token}


def policy(**overrides):
    base = {
        "feature": "observation.state",
        "min_idle_seconds": 0.2,
        "min_active_seconds": 0.1,
        "padding_before_seconds": 0.0,
        "padding_after_seconds": 0.0,
    }
    base.update(overrides)
    return resolve_policy(normalize_policy(base), FEATURES, 10)


def seed(app, jid="source", *, path=None, **updates):
    settings = app.state.runner.settings
    path = Path(path or settings.root / "work" / jid / "dataset")
    if not (path / "meta/info.json").exists():
        (path / "meta").mkdir(parents=True, exist_ok=True)
        info = {
            "codebase_version": "v3.0",
            "robot_type": "test_arm",
            "fps": 10,
            "total_episodes": 2,
            "total_frames": 11,
            "splits": {"train": "0:2"},
            "features": FEATURES,
            **updates,
        }
        (path / "meta/info.json").write_text(json.dumps(info))
    info = json.loads((path / "meta/info.json").read_text())
    job = {
        "id": jid,
        "key": jid,
        "state": "CONVERTED",
        "dataset_name": "source dataset",
        "robot_type": info["robot_type"],
        "created_at": 1,
        "dataset_ready": True,
        "dataset_path": str(path),
        "target_format": info["codebase_version"],
        "episode_count": info["total_episodes"],
        "frame_count": info["total_frames"],
    }
    app.state.ingest.store.put("job", jid, job)
    return job, path


def test_manual_trim_persists_submitting_user_and_redacts_handle(
    settings_factory, monkeypatch
):
    settings = settings_factory("server", letools_bin=sys.executable)
    app = create_app(settings, background=False)
    seed(app)
    captured = []

    monkeypatch.setattr(
        app.state.runner,
        "require_principal_path_access",
        lambda principal, path, writable: captured.append(
            (principal.username, path, writable)
        ),
    )
    principal = Principal(
        username="alice",
        uid=1001,
        login_node="cluster-login.example",
        execution_id="execution-a",
        auth_method="h800-ssh",
    )
    job = app.state.trims.enqueue_manual(
        "source",
        0,
        [[1, 2]],
        principal=principal,
    )
    stored = app.state.runner.store.get("job", job["id"])

    assert captured[0][0] == "alice"
    assert str(captured[0][1]) == stored["source_path"]
    assert captured[0][2] is True
    assert stored["owner_user_id"] == "alice"
    assert stored["owner_uid"] == 1001
    assert stored["submitted_as"] == "alice"
    assert stored["slurm_user"] == "alice"
    assert stored["slurm_execution_id"] == "execution-a"
    assert stored["submission_auth"] == "h800-ssh"


def test_manual_trim_permission_denial_does_not_enqueue(
    settings_factory, monkeypatch
):
    settings = settings_factory(
        "server",
        letools_bin=sys.executable,
        user_sessions={
            "enabled": True,
            "login_nodes": ["cluster-login.example"],
        },
    )
    app = create_app(settings, background=False)
    seed(app)
    principal = Principal(
        username="alice",
        uid=1001,
        login_node="cluster-login.example",
        execution_id="execution-a",
        auth_method="h800-ssh",
    )
    session = SimpleNamespace(username="alice", uid=1001)
    calls = []

    monkeypatch.setattr(
        app.state.user_sessions,
        "session_for_execution",
        lambda execution_id: session,
    )

    def run(active, argv, **kwargs):
        assert active is session
        calls.append(argv)
        writable_probe = argv[:2] == ["/usr/bin/test", "-w"]
        return SimpleNamespace(returncode=1 if writable_probe else 0)

    monkeypatch.setattr(app.state.user_sessions, "run", run)
    with pytest.raises(DomainError, match="无权访问") as denied:
        app.state.trims.enqueue_manual(
            "source",
            0,
            [[1, 2]],
            principal=principal,
        )

    assert denied.value.code == 403
    assert calls[-1][:2] == ["/usr/bin/test", "-w"]
    assert not any(
        row.get("operation") == "manual_trim"
        for row in app.state.runner.store.all("job")
    )


def test_personal_manual_trim_sanitizes_remote_worker_diagnostics(
    settings_factory, tmp_path, monkeypatch
):
    settings = settings_factory(
        "server",
        letools_bin=sys.executable,
        user_sessions={
            "enabled": True,
            "login_nodes": ["cluster-login.example"],
        },
    )
    app = create_app(settings, background=False)
    seed(app)
    session = UserSession(
        session_id="opaque-cookie",
        execution_id="execution-a",
        username="alice",
        uid=1001,
        login_node="cluster-login.example",
        control_path=tmp_path / "private-control.sock",
        expires_at=now() + 3600,
    )
    with app.state.user_sessions._lock:
        app.state.user_sessions._by_token[session.session_id] = session
        app.state.user_sessions._by_execution[session.execution_id] = session
    principal = session.principal()
    control_path = "/tmp/bodypipeline-501/ssh/alice-secret.sock"
    session_token = "SSH_SESSION_TOKEN_8f93c"
    diagnostic = (
        f"ssh: ControlPath={control_path} session={session_token} "
        "connection failed"
    )
    monkeypatch.setattr(
        app.state.runner,
        "require_principal_path_access",
        lambda *_args, **_kwargs: None,
    )
    job = app.state.trims.enqueue_manual(
        "source",
        0,
        [[1, 2]],
        principal=principal,
        in_place=False,
    )

    def popen(_session, _argv, **kwargs):
        kwargs["stderr"].write(diagnostic.encode())
        kwargs["stderr"].flush()
        return SimpleNamespace(poll=lambda: 1, returncode=1)

    def run(_session, _argv, **_kwargs):
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(app.state.user_sessions, "popen", popen)
    monkeypatch.setattr(app.state.user_sessions, "run", run)

    assert app.state.runner.tick() is True

    stored = app.state.runner.store.get("job", job["id"])
    error_log = Path(stored["work_path"]) / "trim.stderr.log"
    with TestClient(app, headers=admin(settings)) as client:
        public = client.get(f"/api/jobs/{job['id']}")

    assert stored["state"] == "FAILED"
    assert "手动裁剪失败" in stored["error"]
    assert error_log.is_file()
    for text in (stored["error"], error_log.read_text(), public.text):
        assert control_path not in text
        assert session_token not in text
        assert "execution-a" not in text


def test_manual_trim_dedup_is_per_submitter(settings_factory, monkeypatch):
    settings = settings_factory("server", letools_bin=sys.executable)
    app = create_app(settings, background=False)
    seed(app)
    monkeypatch.setattr(
        app.state.runner,
        "require_principal_path_access",
        lambda principal, path, writable: None,
    )
    alice = Principal(
        username="alice",
        uid=1001,
        login_node="cluster-login.example",
        execution_id="execution-a",
        auth_method="h800-ssh",
    )
    bob = Principal(
        username="bob",
        uid=1002,
        login_node="cluster-login.example",
        execution_id="execution-b",
        auth_method="h800-ssh",
    )

    first = app.state.trims.enqueue_manual(
        "source", 0, [[1, 2]], principal=alice
    )
    same = app.state.trims.enqueue_manual(
        "source", 0, [[1, 2]], principal=alice
    )
    other = app.state.trims.enqueue_manual(
        "source", 0, [[1, 2]], principal=bob
    )
    service = app.state.trims.enqueue_manual(
        "source",
        0,
        [[1, 2]],
        principal=Principal(
            username="admin-a",
            auth_method="service-token",
            is_admin=True,
        ),
    )
    same_service = app.state.trims.enqueue_manual(
        "source",
        0,
        [[1, 2]],
        principal=Principal(
            username="admin-b",
            auth_method="service-token",
            is_admin=True,
        ),
    )

    assert same["id"] == first["id"]
    assert other["id"] != first["id"]
    assert same_service["id"] == service["id"]
    assert service["submitted_as"] == "service-account"


@pytest.mark.parametrize(
    ("identity_enabled", "submitted_as", "execution_id"),
    [
        (True, "alice", "execution-a"),
        (False, "service-account", None),
    ],
)
@pytest.mark.parametrize(
    "path",
    [
        "/api/jobs/source/manual-trims",
        "/api/manual-trims/source",
    ],
)
def test_manual_trim_routes_respect_identity_gate(
    settings_factory,
    monkeypatch,
    path,
    identity_enabled,
    submitted_as,
    execution_id,
):
    settings = settings_factory(
        "server",
        letools_bin=sys.executable,
        viewer_gateway={"embedded": True},
        viewer_execution_identity={"enabled": identity_enabled},
        viewer_origin="http://testserver",
        user_sessions={
            "enabled": True,
            "login_nodes": ["cluster-login.example"],
        },
    )
    app = create_app(settings, background=False)
    _, source_path = seed(app)
    app.state.viewer.registry.register("source", source_path)
    principal = Principal(
        username="alice",
        uid=1001,
        login_node="cluster-login.example",
        execution_id="execution-a",
        auth_method="h800-ssh",
    )
    monkeypatch.setattr(
        app.state.user_sessions,
        "principal",
        lambda cookie: principal
        if cookie == "opaque-user-cookie"
        else None,
    )
    monkeypatch.setattr(
        app.state.runner,
        "require_principal_path_access",
        lambda principal, path, writable: None,
    )

    with TestClient(app) as client:
        client.cookies.set("pipeline_server", "opaque-user-cookie")
        response = client.post(
            path,
            headers={"Origin": "http://testserver"},
            json={"episode_index": 0, "remove_ranges": [[1, 2]]},
        )

    assert response.status_code == 202, response.text
    body = response.json()
    stored = app.state.runner.store.get("job", body["id"])
    assert body["submitted_as"] == submitted_as
    assert "slurm_execution_id" not in body
    assert stored["slurm_execution_id"] == execution_id


def completed_preview(app, preview_id, episodes=None):
    trims = app.state.trims
    row = app.state.ingest.store.get("trim_preview", preview_id)
    episodes = episodes or [
        {
            "episode_index": index,
            "frames": 6,
            "keep_start": 1,
            "keep_stop": 5,
            "head_removed": 1,
            "tail_removed": 1,
            "active_start": 1,
            "active_stop": 5,
            "status": "trimmed",
            "reason": "",
        }
        for index in range(row["source"]["episode_count"])
    ]
    summary = summarize(episodes, row["source"]["fps"])
    trims._save_preview(
        row,
        state="COMPLETED",
        stage="首尾静止帧检测完成",
        episodes=episodes,
        summary=summary,
        plan_digest=digest({"episodes": episodes}),
    )
    return row


# --------------------------------------------------------------------------- unit
def test_video_parallelism_respects_budget_and_task_count(monkeypatch):
    from pipeline.server import trim_worker

    monkeypatch.setattr(trim_worker, "_available_cpus", lambda: 8)
    # More tasks than CPUs: one encoder thread per worker.
    assert trim_worker.video_parallelism({}, 20) == (8, 1)
    # Fewer tasks than CPUs: give each encoder the spare threads.
    assert trim_worker.video_parallelism({}, 3) == (3, 2)
    # An explicit override still respects the task count.
    assert trim_worker.video_parallelism({"video_workers": 2}, 20) == (2, 4)
    assert trim_worker.video_parallelism({"video_workers": 4}, 2) == (2, 4)
    assert trim_worker.video_parallelism({}, 0) == (0, 1)
    with pytest.raises(ValueError, match="正整数"):
        trim_worker.video_parallelism({"video_workers": 0}, 5)
    with pytest.raises(ValueError, match="正整数"):
        trim_worker.video_parallelism({"video_workers": True}, 5)
    monkeypatch.setattr(trim_worker, "_available_cpus", lambda: 96)
    assert trim_worker.video_parallelism({}, 100) == (32, 3)


def test_normalize_policy_applies_defaults_and_rejects_unknown_keys():
    value = normalize_policy({})
    assert value["feature"] == "observation.state"
    assert value["threshold_per_frame"] is False
    assert value["min_idle_seconds"] == 0.5
    assert value["remove_fully_static"] is False
    with pytest.raises(DomainError, match="未知字段"):
        normalize_policy({"min_idle_second": 1})
    with pytest.raises(DomainError, match="布尔"):
        normalize_policy({"trim_start": "yes"})
    with pytest.raises(DomainError, match="秒"):
        normalize_policy({"min_idle_seconds": -1})
    with pytest.raises(DomainError, match="正数"):
        normalize_policy({"unit_thresholds": {"rad": 0}})


def test_resolve_policy_uses_declared_units_and_per_frame_thresholds():
    resolved = resolve_policy(normalize_policy({}), FEATURES, 10)
    assert resolved["feature"] == "observation.state"
    assert resolved["dimensions"] == 2
    # Per-second thresholds: rad and normalized are not scaled by FPS.
    assert resolved["thresholds"] == [0.02, 0.02]
    scaled = resolve_policy(
        normalize_policy({"threshold_per_frame": True}), FEATURES, 10
    )
    assert scaled["thresholds"] == [0.2, 0.2]
    custom = resolve_policy(
        normalize_policy({"unit_thresholds": {"rad": 0.5}, "threshold_per_frame": True}),
        FEATURES,
        10,
    )
    assert custom["thresholds"] == [5.0, 0.2]


def test_resolve_policy_falls_back_to_candidates_and_rejects_impossible_specs():
    features = {**FEATURES, "action": FEATURES["observation.state"]}
    resolved = resolve_policy(
        normalize_policy({"feature": "missing.feature"}), features, 10
    )
    assert resolved["feature"] == "observation.state"
    custom = resolve_policy(
        normalize_policy(
            {"feature": "missing.feature", "candidate_features": ["action"]}
        ),
        {"action": FEATURES["observation.state"]},
        10,
    )
    assert custom["feature"] == "action"
    with pytest.raises(DomainError, match="数值特征"):
        resolve_policy(normalize_policy({}), {"observation.state": {"dtype": "video"}}, 10)
    with pytest.raises(DomainError, match="shape"):
        resolve_policy(
            normalize_policy({}), {"observation.state": {"dtype": "float32"}}, 10
        )
    with pytest.raises(DomainError, match="排除"):
        resolve_policy(
            normalize_policy({}),
            {
                "observation.state": {
                    "dtype": "float32",
                    "shape": [1],
                    "units": ["padding"],
                }
            },
            10,
        )
    # A dataset that does not declare units must still be usable: it falls back
    # to the policy's default threshold instead of silently disabling trimming.
    undeclared = resolve_policy(
        normalize_policy({}), {"observation.state": {"dtype": "float32", "shape": [1]}}, 10
    )
    assert undeclared["thresholds"] == [0.02]
    assert resolve_policy(
        normalize_policy({"default_threshold": 0.5}),
        {
            "observation.state": {
                "dtype": "float32",
                "shape": [1],
                "units": ["unknown"],
            }
        },
        10,
    )["thresholds"] == [0.5]
    with pytest.raises(DomainError, match="FPS"):
        resolve_policy(normalize_policy({}), FEATURES, 0)


def test_provider_hook_reads_only_the_trusted_trim_block():
    assert configured_trim_policy(
        {"trim": {"feature": "action", "min_idle_seconds": 1, "other": 2}}
    ) == {"feature": "action", "min_idle_seconds": 1}
    assert configured_trim_policy({"trim": "invalid"}) == {}
    tianji = TianjiProvider().stationary_trim_policy(
        {
            "tianji": {
                "motion_joint_threshold_rad": 0.01,
                "motion_gripper_threshold": 0.2,
            }
        }
    )
    assert tianji["threshold_per_frame"] is True
    assert tianji["feature"] == "observation.state"
    assert tianji["unit_thresholds"] == {"rad": 0.01, "normalized": 0.2}


values = [
    {"frame": 0, "state": [0.0, 0.0]},
    {"frame": 1, "state": [0.0, 0.0]},
    {"frame": 2, "state": [0.1, 0.1]},
    {"frame": 3, "state": [0.2, 0.2]},
    {"frame": 4, "state": [0.3, 0.3]},
    {"frame": 5, "state": [0.3, 0.3]},
    {"frame": 6, "state": [0.3, 0.3]},
]


def test_detect_episode_trims_only_boundary_idle_frames():
    result = detect_episode([row["state"] for row in values], policy())
    assert result["keep_start"] == 2
    assert result["keep_stop"] == 5
    assert result["head_removed"] == 2
    assert result["tail_removed"] == 2
    assert result["status"] == "trimmed"


def test_detect_episode_preserves_mid_episode_pauses_and_short_idle():
    sequence = [0, 1, 1, 1, 2, 2, 2, 2, 2, 2]
    result = detect_episode(
        [[float(value), float(value)] for value in sequence], policy()
    )
    # The pause at frames 2–3 stays and the short head idle is not trimmed.
    assert result["keep_start"] == 0
    assert result["keep_stop"] == 5


def test_padding_does_not_hide_a_long_enough_idle_span():
    sequence = [0.0, 0.0, 0.0, 0.1, 0.2, 0.3, 0.3, 0.3]
    result = detect_episode(
        [[value, value] for value in sequence],
        policy(min_idle_seconds=0.2, padding_before_seconds=0.2),
    )
    assert result["keep_start"] == 1
    assert result["head_removed"] == 1
    # Tail idle is exactly the minimum, so it is still trimmed.
    assert result["keep_stop"] == 6
    assert result["status"] == "trimmed"


def test_detect_episode_static_episode_and_padding_and_validation():
    static = detect_episode([[0.0, 0.0]] * 6, policy())
    assert static["status"] == "static"
    assert static["keep_start"] == 0 and static["keep_stop"] == 6
    removed = detect_episode(
        [[0.0, 0.0]] * 6, policy(remove_fully_static=True)
    )
    assert removed["status"] == "removed"
    assert removed["keep_stop"] - removed["keep_start"] == 0
    padded = detect_episode(
        [
            [0.0, 0.0],
            [0.0, 0.0],
            [0.0, 0.0],
            [0.1, 0.1],
            [0.2, 0.2],
            [0.3, 0.3],
            [0.3, 0.3],
            [0.3, 0.3],
        ],
        policy(padding_before_seconds=0.2, min_idle_seconds=0.0),
    )
    assert padded["keep_start"] == 1
    with pytest.raises(ValueError, match="非有限"):
        detect_episode([[0.0, 0.0], [float("nan"), 0.0]], policy())
    short = detect_episode([[0.0, 0.0]], policy())
    assert short["status"] == "too_short"


def test_detect_dataset_adds_episode_index_and_summary():
    plan = detect_dataset(
        {0: [row["state"] for row in values], 1: [[0.0, 0.0]] * 6},
        policy(),
    )
    assert plan["algorithm"] == ALGORITHM
    assert [row["episode_index"] for row in plan["episodes"]] == [0, 1]
    assert plan["summary"]["episodes"] == 2
    assert plan["summary"]["episodes_trimmed"] == 1
    assert plan["summary"]["episodes_static"] == 1
    assert plan["summary"]["frames_removed"] == 4


# ---------------------------------------------------------------------------- api
def test_embedded_server_owns_gateway_only_apis(settings_factory, monkeypatch):
    settings = settings_factory(
        "server",
        letools_bin=sys.executable,
        viewer_gateway={"embedded": True},
        viewer_origin="http://testserver",
        server_url="http://127.0.0.1:1",
    )
    app = create_app(settings, background=False)
    seed(app)
    source_path = app.state.runner.settings.root / "work/source/dataset"
    app.state.viewer.registry.register("source", source_path)
    headers = {"Authorization": "Bearer " + settings.token}

    monkeypatch.setattr(
        app.state.viewer_transport.scores,
        "start",
        lambda preview, *, principal: {"state": "QUEUED"},
    )
    with TestClient(app, headers=headers) as client:
        score_status = client.get("/api/episode-scores/source")
        assert score_status.json() == {"state": "NONE"}
        score = client.post("/api/episode-scores/source")
        assert score.status_code == 202
        assert score.json() == {"state": "QUEUED"}
        recycle = client.get("/api/recycle/source")
        assert recycle.status_code == 200
        trim = client.post(
            "/api/manual-trims/source",
            json={"episode_index": 0, "remove_ranges": [[1, 2]]},
        )
        assert trim.status_code == 202, trim.text
        job = trim.json()
        assert job["operation"] == "manual_trim"
        assert job["submitted_as"] == "service-account"
        assert "slurm_execution_id" not in job
        assert job["manual_episode"] == 0
        assert job["manual_removed_ranges"] == [[1, 2]]
        assert job["run_doctor"] is False
        assert job["in_place"] is True
        status = client.get(f"/api/manual-trims/source/jobs/{job['id']}")
        assert status.status_code == 200
        assert status.json()["id"] == job["id"]
        preview = client.post(f"/api/manual-trims/source/jobs/{job['id']}/preview")
        assert preview.status_code == 409
        invalid_action = client.post(
            "/api/recycle/source/invalid",
            json={"episodes": [1], "revision": 0},
        )
        assert invalid_action.status_code == 404
        trashed = client.post(
            "/api/recycle/source/trash",
            json={"episodes": [1], "revision": 0},
        )
        assert trashed.status_code == 200
        assert [row["episode"] for row in trashed.json()["entries"]] == [1]

    for response in (
        score_status,
        score,
        recycle,
        trashed,
        trim,
        status,
        preview,
    ):
        assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("GET", "/api/episode-scores/missing", None),
        ("POST", "/api/episode-scores/missing", None),
        ("GET", "/api/recycle/missing", None),
        (
            "POST",
            "/api/recycle/missing/trash",
            {"episodes": [0], "revision": 0},
        ),
        (
            "POST",
            "/api/manual-trims/missing",
            {"episode_index": 0, "remove_ranges": [[1, 2]]},
        ),
        ("GET", "/api/manual-trims/missing/jobs/job-id", None),
        ("POST", "/api/manual-trims/missing/jobs/job-id/preview", None),
    ],
)
def test_embedded_apis_require_registered_preview(settings_factory, method, path, body):
    settings = settings_factory(
        "server",
        letools_bin=sys.executable,
        viewer_gateway={"embedded": True},
    )
    app = create_app(settings, background=False)
    headers = {"Authorization": "Bearer " + settings.token}
    with TestClient(app, headers=headers) as client:
        response = client.request(method, path, json=body)
    assert response.status_code == 404


def test_embedded_manual_trim_jobs_require_matching_preview(
    settings_factory, monkeypatch
):
    settings = settings_factory(
        "server",
        letools_bin=sys.executable,
        viewer_gateway={"embedded": True},
    )
    app = create_app(settings, background=False)
    _, source_path = seed(app)
    seed(app, "other")
    app.state.viewer.registry.register("source", source_path)
    store = app.state.ingest.store
    store.put(
        "job",
        "manual-ok",
        {
            "id": "manual-ok",
            "key": "manual-ok",
            "state": "QUEUED",
            "operation": "manual_trim",
            "source_job_id": "source",
            "created_at": 1,
        },
    )
    store.put(
        "job",
        "manual-foreign",
        {
            "id": "manual-foreign",
            "key": "manual-foreign",
            "state": "QUEUED",
            "operation": "manual_trim",
            "source_job_id": "other",
            "created_at": 1,
        },
    )
    store.put(
        "job",
        "ordinary",
        {
            "id": "ordinary",
            "key": "ordinary",
            "state": "QUEUED",
            "created_at": 1,
        },
    )
    monkeypatch.setattr(
        app.state.viewer,
        "open",
        lambda job: {"url": f"/bp/{job['id']}/episode_0"},
    )
    headers = {"Authorization": "Bearer " + settings.token}

    with TestClient(app, headers=headers) as client:
        assert client.get("/api/manual-trims/source/jobs/manual-ok").status_code == 200
        for job_id in ("bad.id", "missing-job", "manual-foreign", "ordinary"):
            assert (
                client.get(f"/api/manual-trims/source/jobs/{job_id}").status_code == 404
            )
        assert (
            client.post("/api/manual-trims/source/jobs/manual-ok/preview").status_code
            == 409
        )
        row = store.get("job", "manual-ok")
        row["state"] = "COMPLETED"
        store.put("job", "manual-ok", row)
        opened = client.post("/api/manual-trims/source/jobs/manual-ok/preview")
        assert opened.status_code == 200
        assert opened.json() == {"url": "/bp/manual-ok/episode_0"}


def test_builtin_in_place_trim_preview_refreshes_open_generation(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    _, source_path = seed(app)
    app.state.viewer.registry.register("source", source_path)
    store = app.state.ingest.store
    store.put(
        "job",
        "manual-in-place",
        {
            "id": "manual-in-place",
            "key": "manual-in-place",
            "state": "COMPLETED",
            "operation": "manual_trim",
            "source_job_id": "source",
            "in_place": True,
            "created_at": 1,
        },
    )
    info = json.loads((source_path / "meta/info.json").read_text())
    info["bodypipeline_revision"] = "trimmed-2"
    (source_path / "meta/info.json").write_text(json.dumps(info))
    headers = {"Authorization": "Bearer " + settings.token}

    with TestClient(app, headers=headers) as client:
        opened = client.post(
            "/api/manual-trims/source/jobs/manual-in-place/preview"
        )
        assert opened.status_code == 200, opened.text
        assert opened.json() == {"url": "/bp/source/episode_0"}
    assert (
        app.state.viewer.registry.check("bp/source", verify_asset=True)[1]
        == "ok"
    )


def test_in_place_trim_finalizer_refreshes_open_preview_generation(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    _, source_path = seed(app)
    app.state.viewer.registry.register("source", source_path)
    info = json.loads((source_path / "meta/info.json").read_text())
    info["bodypipeline_revision"] = "trimmed-3"
    (source_path / "meta/info.json").write_text(json.dumps(info))
    assert (
        app.state.viewer.registry.check("bp/source", verify_asset=True)[1]
        == "stale"
    )

    job = {
        "id": "manual-in-place",
        "source_job_id": "source",
        "manual_episode": 0,
    }
    app.state.trims._refresh_source_job(job, source_path, info)
    assert (
        app.state.viewer.registry.check("bp/source", verify_asset=True)[1]
        == "ok"
    )


def test_embedded_gateway_apis_stay_absent_when_disabled(settings_factory):
    settings = settings_factory("server", letools_bin=sys.executable)
    app = create_app(settings, background=False)
    headers = {"Authorization": "Bearer " + settings.token}
    requests = [
        ("GET", "/api/episode-scores/source", None),
        ("POST", "/api/episode-scores/source", None),
        ("GET", "/api/recycle/source", None),
        (
            "POST",
            "/api/recycle/source/trash",
            {"episodes": [0], "revision": 0},
        ),
        (
            "POST",
            "/api/manual-trims/source",
            {"episode_index": 0, "remove_ranges": [[1, 2]]},
        ),
        ("GET", "/api/manual-trims/source/jobs/job-id", None),
        ("POST", "/api/manual-trims/source/jobs/job-id/preview", None),
    ]
    with TestClient(app, headers=headers) as client:
        for method, path, body in requests:
            assert client.request(method, path, json=body).status_code == 404


def test_trim_api_auth_candidates_policy_and_preview_dedup(settings_factory):
    settings = settings_factory("server", letools_bin=sys.executable)
    app = create_app(settings, background=False)
    seed(app)
    auth = admin(settings)
    with TestClient(app) as client:
        assert client.get("/api/trim-candidates").status_code == 401
        assert (
            client.get(
                "/api/jobs/source/trim-policy",
                headers={"Authorization": "Bearer " + settings.device_token},
            ).status_code
            == 401
        )
        rows = client.get("/api/trim-candidates", headers=auth).json()
        row = next(item for item in rows if item["source_job_id"] == "source")
        assert row["selectable"] is True
        assert row["policy_feature"] == "observation.state"
        assert row["source_format"] == "v3.0"
        assert row["episode_count"] == 2

        result = client.get("/api/jobs/source/trim-policy", headers=auth).json()
        assert result["available"] is True
        assert result["feature"] == "observation.state"
        assert result["units"] == ["rad", "normalized"]
        assert result["defaults"]["min_idle_seconds"] == 0.5
        assert result["defaults"]["threshold_scale"] == 1.0

        assert (
            client.post(
                "/api/jobs/source/trim-previews",
                headers=auth,
                json={"options": {"bogus": 1}},
            ).status_code
            == 422
        )
        assert (
            client.post(
                "/api/jobs/source/trim-previews",
                headers=auth,
                json={"options": {"min_idle_seconds": -1}},
            ).status_code
            == 422
        )
        body = {
            "options": {
                "min_idle_seconds": 0.1,
                "min_active_seconds": 0.1,
                "padding_before_seconds": 0,
                "padding_after_seconds": 0,
            }
        }
        response = client.post(
            "/api/jobs/source/trim-previews", headers=auth, json=body
        )
        assert response.status_code == 202, response.text
        preview = response.json()
        assert preview["state"] == "QUEUED"
        assert preview["source"]["episode_count"] == 2
        assert preview["policy"]["thresholds"] == [0.02, 0.02]
        deduped = client.post(
            "/api/jobs/source/trim-previews", headers=auth, json=body
        ).json()
        assert deduped["id"] == preview["id"]

        changed = client.post(
            "/api/jobs/source/trim-previews",
            headers=auth,
            json={"options": {"threshold_scale": 2}},
        ).json()
        assert changed["id"] != preview["id"]
        assert changed["policy"]["thresholds"] == [0.04, 0.04]

        listing = client.get(
            "/api/jobs/source/trim-previews", headers=auth
        ).json()
        assert {item["id"] for item in listing} >= {preview["id"], changed["id"]}
        assert client.get("/api/jobs/missing/trim-previews", headers=auth).status_code == 404

        completed = completed_preview(app, preview["id"])
        page = client.get(f"/api/trim-previews/{completed['id']}", headers=auth).json()
        assert page["state"] == "COMPLETED"
        assert page["summary"]["frames_removed"] == 4
        assert len(page["episodes"]) == 2
        assert page["total"] == 2
        limited = client.get(
            f"/api/trim-previews/{completed['id']}?offset=1&limit=1", headers=auth
        ).json()
        assert limited["total"] == 2
        assert len(limited["episodes"]) == 1


def test_trim_enqueue_requires_a_completed_matching_preview(settings_factory):
    settings = settings_factory("server", letools_bin=sys.executable)
    app = create_app(settings, background=False)
    seed(app)
    auth = admin(settings)
    with TestClient(app) as client:
        previews = client.get("/api/jobs/source/trim-previews", headers=auth).json()
        assert previews == []
        pending = client.post("/api/jobs/source/trim-previews", headers=auth, json={}).json()
        assert (
            client.post(
                "/api/jobs/source/trims",
                headers=auth,
                json={"preview_id": pending["id"]},
            ).status_code
            == 409
        )
        assert (
            client.post(
                "/api/jobs/source/trims",
                headers=auth,
                json={"preview_id": pending["id"], "run_doctor": "yes"},
            ).status_code
            == 422
        )
        completed = completed_preview(app, pending["id"])
        assert (
            client.post(
                "/api/jobs/source/trims",
                headers=auth,
                json={"preview_id": completed["id"], "run_doctor": False},
            ).status_code
            == 202
        )
        jobs = client.get("/api/jobs", headers=auth).json()
        job = next(row for row in jobs if row.get("operation") == "stationary_trim")
        assert job["operation"] == "stationary_trim"
        assert job["source_job_id"] == "source"
        assert job["dataset_name"] == "source dataset · 首尾裁剪"
        assert job["episode_count"] == 2
        assert job["frame_count"] == 8
        assert job["capture_mode"] == "stationary_trim"
        assert job["dataset_available"] is False

        body = {"preview_id": completed["id"], "run_doctor": True}
        first = client.post("/api/jobs/source/trims", headers=auth, json=body)
        second = client.post("/api/jobs/source/trims", headers=auth, json=body)
        assert first.json()["id"] == second.json()["id"]
        named = client.post(
            "/api/jobs/source/trims",
            headers=auth,
            json={"preview_id": completed["id"], "name": "裁剪副本"},
        )
        assert named.json()["dataset_name"] == "裁剪副本"
        assert named.json()["id"] != first.json()["id"]


def test_trim_enqueue_rejects_foreign_and_stale_previews(settings_factory):
    settings = settings_factory("server", letools_bin=sys.executable)
    app = create_app(settings, background=False)
    _, first_path = seed(app, "source")
    seed(app, "other")
    auth = admin(settings)
    with TestClient(app) as client:
        preview = client.post(
            "/api/jobs/other/trim-previews", headers=auth, json={}
        ).json()
        completed_preview(app, preview["id"])
        assert (
            client.post(
                "/api/jobs/source/trims",
                headers=auth,
                json={"preview_id": preview["id"]},
            ).status_code
            == 409
        )
        own = client.post(
            "/api/jobs/source/trim-previews", headers=auth, json={}
        ).json()
        completed = completed_preview(app, own["id"])
        (first_path / "meta/extra.json").write_text("{}")
        response = client.post(
            "/api/jobs/source/trims",
            headers=auth,
            json={"preview_id": completed["id"]},
        )
        assert response.status_code == 409
        assert "发生变化" in response.json()["detail"]


def test_trim_is_unavailable_without_the_toolchain(settings_factory):
    settings = settings_factory("server", letools_bin="definitely-missing-tool")
    app = create_app(settings, background=False)
    seed(app)
    auth = admin(settings)
    with TestClient(app) as client:
        row = next(
            item
            for item in client.get("/api/trim-candidates", headers=auth).json()
            if item["source_job_id"] == "source"
        )
        assert row["selectable"] is False
        assert "LeTools" in row["reason"]
        result = client.get("/api/jobs/source/trim-policy", headers=auth).json()
        assert result["available"] is False
        assert "LeTools" in result["reason"]
        assert (
            client.post(
                "/api/jobs/source/trim-previews", headers=auth, json={}
            ).status_code
            == 503
        )


# --------------------------------------------------------------- doctor gating
def _doctor_report(total_episodes, total_frames, severity):
    return {
        "total_episodes": total_episodes,
        "total_frames": total_frames,
        "overall_severity": severity,
        "checks": [
            {"name": name, "severity": severity, "messages": []}
            for name in sorted(DOCTOR_REQUIRED_CHECKS)
        ],
    }


def _mock_trim_commands(runner, monkeypatch, doctor_severity):
    opened, closed, calls = [], [], []
    monkeypatch.setattr(
        runner,
        "_open_allocation",
        lambda work: opened.append(work) or "allocation-71",
    )
    monkeypatch.setattr(runner, "_close_allocation", lambda: closed.append(True))

    def command(args, work, name, allocation=None):
        assert allocation == "allocation-71"
        calls.append(name)
        output, error = work / f"{name}.json", work / f"{name}.stderr.log"
        error.write_text("")
        if name == "trim":
            dataset = work / "dataset"
            (dataset / "meta").mkdir(parents=True)
            (dataset / "meta/info.json").write_text(
                json.dumps(
                    {
                        "codebase_version": "v3.0",
                        "total_episodes": 2,
                        "total_frames": 8,
                    }
                )
            )
            output.write_text(
                json.dumps(
                    {
                        "validated": True,
                        "version": "v3.0",
                        "episodes": 2,
                        "frames": 8,
                        "frames_before": 12,
                        "mapping": {"0": 0, "1": 1},
                    }
                )
            )
        elif name == "doctor":
            output.write_text(
                json.dumps(_doctor_report(2, 8, doctor_severity))
            )
        else:
            output.write_text("")
        return (1 if name == "doctor" and doctor_severity != "PASS" else 0), output, error

    monkeypatch.setattr(runner, "command", command)
    return opened, closed, calls


@pytest.mark.parametrize(
    ("severity", "state", "allocation"),
    [
        ("PASS", "COMPLETED", "allocation-71"),
        ("WARN", "QUARANTINED", "allocation-71"),
    ],
)
def test_trim_runs_doctor_in_the_same_allocation_and_gates_the_result(
    settings_factory, monkeypatch, severity, state, allocation
):
    settings = settings_factory("server", letools_bin=sys.executable)
    app = create_app(settings, background=False)
    seed(app)
    runner, trims = app.state.runner, app.state.trims
    opened, closed, calls = _mock_trim_commands(runner, monkeypatch, severity)
    preview = trims.enqueue_preview("source", {"min_idle_seconds": 0.1})
    completed = completed_preview(app, preview["id"])
    job = trims.enqueue("source", completed["id"], run_doctor=True)
    runner.tick()
    result = runner.store.get("job", job["id"])
    assert result["state"] == state, result
    assert result["dataset_ready"] is True
    assert result["doctor_report"]["overall_severity"] == severity
    assert result["trim_report"]["frames"] == 8
    assert calls == ["trim", "validate", "doctor"]
    assert opened and len(closed) == 1


# ------------------------------------------------------------------- real worker
@pytest.mark.parametrize("version", ["v2.1", "v3.0"])
def test_real_preview_then_trim_job_produces_a_new_dataset(
    settings_factory, tmp_path, letools_binary, version
):
    python = str(Path(letools_binary).with_name("python"))
    settings = settings_factory(
        "server",
        letools_bin=letools_binary,
        min_free_bytes=0,
        command_timeout=600,
    )
    source_parent = settings.root / "work" / "source"
    subprocess.run(
        [python, str(SCENARIO), "create", str(source_parent), version],
        check=True,
        env={**os.environ, "PYTHONPATH": str(Path.cwd())},
    )
    source = source_parent / "source"
    source.rename(source_parent / "dataset")

    app = create_app(settings, background=False)
    job, path = seed(app, "source", path=source_parent / "dataset")
    auth = admin(settings)
    with TestClient(app) as client:
        response = client.post(
            "/api/jobs/source/trim-previews",
            headers=auth,
            json={
                "options": {
                    "min_idle_seconds": 0,
                    "min_active_seconds": 0.1,
                    "padding_before_seconds": 0,
                    "padding_after_seconds": 0,
                }
            },
        )
        assert response.status_code == 202, response.text
        preview = response.json()
        assert preview["source_snapshot"]
        assert app.state.trims.tick() is True

        completed = client.get(
            f"/api/trim-previews/{preview['id']}", headers=auth
        ).json()
        assert completed["state"] == "COMPLETED", completed
        assert completed["summary"]["frames_removed"] == 9
        assert [row["keep_start"] for row in completed["episodes"]] == [2, 2, 2]
        assert [row["keep_stop"] for row in completed["episodes"]] == [6, 6, 6]
        assert completed["plan_digest"]

        response = client.post(
            "/api/jobs/source/trims",
            headers=auth,
            json={"preview_id": preview["id"], "run_doctor": False},
        )
        assert response.status_code == 202, response.text
        trimmed_job = response.json()
        assert trimmed_job["episode_count"] == 3
        assert trimmed_job["frame_count"] == 12
        assert app.state.runner.tick() is True

        result = client.get(
            f"/api/jobs/{trimmed_job['id']}", headers=auth
        ).json()
        assert result["state"] == "CONVERTED", result
        assert result["dataset_ready"] is True
        assert result["target_format"] == version
        assert result["dataset_path"]
        output = Path(result["dataset_path"])
        assert output.is_relative_to(settings.root)
        assert (output / "meta/bodypipeline-stationary-trim.json").is_file()

    inspected = json.loads(
        subprocess.run(
            [python, str(SCENARIO), "inspect", str(output)],
            check=True,
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONPATH": str(Path.cwd())},
        ).stdout
    )
    assert inspected["valid"] is True
    assert inspected["total_episodes"] == 3
    assert inspected["total_frames"] == 12
    assert sum(inspected["videos"].values()) == 12
    for episode in inspected["episodes"]:
        assert episode["length"] == 4
        assert episode["frame_index"] == [0, 1, 2, 3]
        assert episode["episode_index"] == [episode["index"]] * 4
        assert [
            [round(value, 6) for value in row] for row in episode["state"]
        ] == [
            [0.05, 0.1],
            [0.1, 0.2],
            [0.15, 0.3],
            [0.2, 0.4],
        ]
    original = json.loads(
        subprocess.run(
            [python, str(SCENARIO), "inspect", str(path)],
            check=True,
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONPATH": str(Path.cwd())},
        ).stdout
    )
    assert original["valid"] is True
    assert original["total_frames"] == 21
    assert all(episode["length"] == 7 for episode in original["episodes"])


# ------------------------------------------------------- conversion integration
def capture_with_positions(settings_factory, positions, *, session_id="idle-session"):
    """Build an AgileX-shaped capture with explicit joint positions per frame."""

    client = settings_factory("client")
    profile = client.profile()
    root = client.root / "captures" / "idle"
    episode = root / "episode0"
    adapter = MockAdapter(profile)
    fps = profile["output_fps"]
    for camera in profile["cameras"]:
        (episode / "camera/color" / camera["id"]).mkdir(parents=True)
    roles = profile["state_streams"] + profile["action_streams"]
    for role in roles:
        (episode / "arm/jointState" / role).mkdir(parents=True)
    (episode / "instructions.json").write_text(
        json.dumps({"full-instructions": ["fold cloth"]})
    )
    for index, position in enumerate(positions):
        stamp = f"{(index * 1_000_000_000 // fps) / 1e9:.9f}"
        for role in roles:
            (episode / "arm/jointState" / role / f"{stamp}.json").write_text(
                json.dumps({"position": position, "velocity": [], "effort": []})
            )
        for camera in profile["cameras"]:
            (episode / "camera/color" / camera["id"] / f"{stamp}.jpg").write_bytes(
                adapter.frame(camera["id"])
            )
    files = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        data = path.read_bytes()
        files.append(
            {
                "path": str(path.relative_to(root)),
                "size_bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
    manifest = {
        "manifest_version": 1,
        "session_id": session_id,
        "robot_id": client.robot_id,
        "project_id": client.project_id,
        "control_mode": "teleoperation",
        "raw_format": "agilex_timestamped_directory_v1",
        "capture_mode": "mock",
        "instruction": "fold cloth",
        "profile": profile,
        "profile_hash": digest(profile),
        "complete": True,
        "files": files,
    }
    return root, manifest


def idle_capture(settings_factory, *, frames=90, head=20, tail=20):
    """Build an AgileX-shaped capture whose first and last frames never move."""

    active_end = frames - tail
    last_active = round(0.05 * (active_end - head), 6)
    positions = []
    for index in range(frames):
        if index < head:
            position = [0.0] * 7
        elif index < active_end:
            position = [round(0.05 * (index - head + 1), 6)] * 7
        else:
            position = [last_active] * 7
        positions.append(position)
    return capture_with_positions(settings_factory, positions)


def static_interval_capture(
    settings_factory, *, head=60, motion=30, middle=60, session_id="static-session"
):
    """Move, hold still long enough to remove, then move again."""

    positions = [[0.0] * 7 for _ in range(head)]
    level = 0.0
    for index in range(motion):
        level = round(0.05 * (index + 1), 6)
        positions.append([level] * 7)
    positions.extend([list(positions[-1]) for _ in range(middle)])
    for _ in range(motion):
        level = round(level + 0.05, 6)
        positions.append([level] * 7)
    return capture_with_positions(
        settings_factory, positions, session_id=session_id
    )


def upload_raw(ingest, raw, manifest):
    uid = ingest.create(manifest, "default", "")["id"]
    for index, entry in enumerate(manifest["files"]):
        data = (raw / entry["path"]).read_bytes()
        size = ingest.settings.chunk_bytes
        for offset in range(0, len(data), size):
            chunk = data[offset : offset + size]
            ingest.chunk(uid, index, offset, hashlib.sha256(chunk).hexdigest(), chunk)
    ingest.complete(uid)
    return uid


def test_conversion_trim_requires_real_mode_and_a_boolean(settings_factory):
    settings = settings_factory("server")
    app = create_app(settings, background=False)
    auth = admin(settings)
    with TestClient(app) as client:
        response = client.post(
            "/api/uploads/missing/process",
            headers=auth,
            json={"trim_idle_frames": True},
        )
        assert response.status_code == 400
        assert "演示模式" in response.text
        assert (
            client.post(
                "/api/uploads/missing/process",
                headers=auth,
                json={"trim_idle_frames": "yes"},
            ).status_code
            == 422
        )
    with pytest.raises(DomainError, match="布尔值"):
        app.state.runner.enqueue("missing", trim_idle_frames=1)


@pytest.mark.parametrize("target_format", ["v2.1", "v3.0"])
def test_real_conversion_trims_boundary_idle_frames(
    settings_factory, letools_binary, target_format
):
    raw, manifest = idle_capture(settings_factory)
    settings = settings_factory(
        "server",
        processing_mode="real",
        letools_bin=letools_binary,
        min_free_bytes=0,
        command_timeout=600,
    )
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    uid = upload_raw(ingest, raw, manifest)
    job = app.state.runner.enqueue(
        uid,
        target_format,
        run_doctor=False,
        trim_idle_frames=True,
    )
    assert job["trim_idle_frames"] is True
    assert app.state.runner.tick() is True
    result = ingest.store.get("job", job["id"])
    assert result["state"] == "CONVERTED", result
    assert result["trim_idle_frames"] is True
    summary = result["trim_summary"]
    assert summary["episodes"] == 1
    assert summary["frames"] == 90
    assert summary["frames_kept"] == 62
    assert summary["frames_removed"] == 28
    assert result["trim_report"]["frames"] == 62
    assert result["trim_policy"]["feature"] == "observation.state"
    assert result["trim_policy"]["remove_fully_static"] is False
    assert result["episode_count"] == 1
    assert result["frame_count"] == 62
    output = Path(result["dataset_path"])
    info = json.loads((output / "meta/info.json").read_text())
    assert info["codebase_version"] == target_format
    assert info["total_episodes"] == 1
    assert info["total_frames"] == 62
    lineage = json.loads(
        (output / "meta/bodypipeline-stationary-trim.json").read_text()
    )
    assert lineage["entry"] == "conversion"
    assert lineage["summary"]["frames_removed"] == 28
    # The raw capture is a separate dataset and is never rewritten by trimming.
    assert all((raw / entry["path"]).is_file() for entry in manifest["files"])


def test_real_conversion_skips_the_rewrite_when_nothing_is_trimmed(
    settings_factory, letools_binary
):
    # A fully static recording has no boundary idle span to cut, so detection
    # must report zero removed frames and the converted dataset must be kept
    # as-is instead of being rewritten and re-encoded.
    raw, manifest = capture_with_positions(
        settings_factory, [[0.0] * 7 for _ in range(40)]
    )
    settings = settings_factory(
        "server",
        processing_mode="real",
        letools_bin=letools_binary,
        min_free_bytes=0,
        command_timeout=600,
    )
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    uid = upload_raw(ingest, raw, manifest)
    job = app.state.runner.enqueue(
        uid,
        "v3.0",
        run_doctor=False,
        trim_idle_frames=True,
    )
    assert app.state.runner.tick() is True
    result = ingest.store.get("job", job["id"])
    assert result["state"] == "CONVERTED", result
    summary = result["trim_summary"]
    assert summary["frames_removed"] == 0
    assert "裁剪首尾静止帧与全部相机视频" not in result.get("stage_timings", {})
    assert result["trim_report"] is None
    output = Path(result["dataset_path"])
    lineage = json.loads(
        (output / "meta/bodypipeline-stationary-trim.json").read_text()
    )
    assert lineage["entry"] == "conversion"
    assert lineage["summary"]["frames_removed"] == 0
    assert not (output.parent / "trimmed").exists()
    info = json.loads((output / "meta/info.json").read_text())
    assert info["total_frames"] == summary["frames"]
    assert info["total_episodes"] == summary["episodes"]


def test_real_conversion_removes_mid_recording_static_intervals(
    settings_factory, letools_binary
):
    raw, manifest = static_interval_capture(settings_factory)
    settings = settings_factory(
        "server",
        processing_mode="real",
        letools_bin=letools_binary,
        min_free_bytes=0,
        command_timeout=600,
    )
    app = create_app(settings, background=False)
    ingest = app.state.ingest
    uid = upload_raw(ingest, raw, manifest)
    job = app.state.runner.enqueue(
        uid,
        "v3.0",
        run_doctor=False,
        trim_static_intervals=True,
    )
    assert job["trim_static_intervals"] is True
    assert job["trim_idle_frames"] is False
    assert app.state.runner.tick() is True
    result = ingest.store.get("job", job["id"])
    assert result["state"] == "CONVERTED", result
    summary = result["interval_summary"]
    assert summary["frames_removed"] > 0
    # One source episode in, one output episode out: the static ranges are
    # removed and the kept ranges are joined back together.
    assert summary["source_episodes"] == 1
    assert summary["output_episodes"] == 1
    assert summary["episodes_joined"] == 1
    assert result["episode_count"] == 1
    assert result["frame_count"] == summary["frames_kept"]
    assert result["interval_report"]["validated"] is True
    assert result["interval_report"]["frames_removed"] == summary["frames_removed"]
    assert result["interval_algorithm"] == "static-intervals-v2"
    assert result["interval_policy"]["feature"] == "observation.state"
    assert "min_static_seconds" not in result["interval_policy"]
    assert "padding_seconds" not in result["interval_policy"]
    output = Path(result["dataset_path"])
    info = json.loads((output / "meta/info.json").read_text())
    assert info["codebase_version"] == "v3.0"
    assert info["total_episodes"] == 1
    assert info["total_frames"] == summary["frames_kept"]
    lineage = json.loads(
        (output / "meta/bodypipeline-static-intervals.json").read_text()
    )
    assert lineage["entry"] == "conversion"
    assert lineage["algorithm"] == "static-intervals-v2"
    assert lineage["summary"]["frames_removed"] == summary["frames_removed"]
    assert len(lineage["episodes"]) == 1
    # The raw capture is only read, never mutated by the in-conversion trim.
    assert all((raw / entry["path"]).is_file() for entry in manifest["files"])


def test_video_trim_reports_link_remux_and_reencode_without_changing_outputs(
    tmp_path, monkeypatch
):
    import sys
    from fractions import Fraction
    from types import SimpleNamespace

    from pipeline.server.recycle_worker import _trim_video

    class Packet:
        def __init__(self, pts, keyframe):
            self.pts = pts
            self.dts = pts
            self.time_base = Fraction(1, 10)
            self.is_keyframe = keyframe
            self.stream = None

    class Container:
        def __init__(self, path, *, mode, frames, keyframe_at=0):
            self.path = path
            self.mode = mode
            self.frames = frames
            self.keyframe_at = keyframe_at
            stream = SimpleNamespace(
                duration=frames,
                time_base=Fraction(1, 10),
                codec_context=SimpleNamespace(has_b_frames=mode == "reencode"),
                width=32,
                height=24,
            )
            self.streams = SimpleNamespace(video=[stream])
            self.stream = stream
            self.muxed = 0

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def add_stream_from_template(self, stream):
            return SimpleNamespace(time_base=stream.time_base)

        def add_stream(self, codec, *, rate):
            assert codec == "libx264"
            target = SimpleNamespace(
                width=0,
                height=0,
                pix_fmt="",
                options={},
                thread_count=0,
                encoded_frames=0,
            )

            def encode(frame=None):
                if frame is None:
                    return []
                target.encoded_frames += 1
                return [Packet(frame.pts, False)]

            target.encode = encode
            return target

        def demux(self, stream):
            for index in range(self.frames):
                yield Packet(index, index == self.keyframe_at)

        def decode(self, stream_or_video=0, *, video=None):
            if video is not None:
                stream_or_video = video
            if isinstance(stream_or_video, int):
                count = FakeAV.output_frames.get(self.path, 0)
            else:
                count = self.frames
            for index in range(count):
                frame = SimpleNamespace(
                    pts=index, time_base=Fraction(1, 10)
                )

                def reformat(_frame=frame, **_kwargs):
                    return _frame

                frame.reformat = reformat
                yield frame

        def mux(self, packet):
            self.muxed += 1

    class FakeAV:
        output_frames = {}
        source_mode = {}

        @classmethod
        def open(cls, path, mode="r"):
            path = str(path)
            if mode == "r" and path in cls.source_mode:
                spec = cls.source_mode[path]
                return Container(
                    path,
                    mode=spec["mode"],
                    frames=spec["frames"],
                    keyframe_at=spec.get("keyframe_at", 0),
                )
            if mode == "w":
                return Container(path, mode="write", frames=0)
            return Container(path, mode="check", frames=0)

    monkeypatch.setitem(sys.modules, "av", FakeAV)
    source = tmp_path / "source.mp4"
    source.write_bytes(b"fake-video")
    fps = Fraction(10, 1)

    full = tmp_path / "full.mp4"
    FakeAV.source_mode = {str(source): {"mode": "link", "frames": 10}}
    assert _trim_video(source, full, [(0, 1)], fps) == {
        "mode": "link",
        "encoded_frames": 0,
    }
    assert full.stat().st_ino == source.stat().st_ino

    remux = tmp_path / "remux.mp4"
    FakeAV.source_mode = {
        str(source): {"mode": "remux", "frames": 10, "keyframe_at": 2}
    }
    FakeAV.output_frames = {str(remux): 3}
    assert _trim_video(source, remux, [(0.2, 0.5)], fps) == {
        "mode": "remux",
        "encoded_frames": 0,
    }

    encoded = tmp_path / "encoded.mp4"
    FakeAV.source_mode = {
        str(source): {"mode": "reencode", "frames": 10, "keyframe_at": 0}
    }
    FakeAV.output_frames = {str(encoded): 3}
    assert _trim_video(source, encoded, [(0.2, 0.5)], fps) == {
        "mode": "reencode",
        "encoded_frames": 3,
    }


def _moving_sequence(count: int, start: float = 0.0):
    return np.asarray(
        [[start + index * 0.1, start + index * 0.1] for index in range(count)],
        dtype=np.float64,
    )


def _static_sequence(count: int, value: float = 0.0):
    return np.full((count, 2), value, dtype=np.float64)


def _sequence_cases():
    moving = _moving_sequence(30)
    boundary = np.concatenate(
        [
            _static_sequence(8, 0.0),
            _moving_sequence(12, 0.5),
            _static_sequence(8, 1.6),
        ]
    )
    interior = np.concatenate(
        [
            _static_sequence(6, 0.0),
            _moving_sequence(10, 0.0),
            _static_sequence(6, 0.9),
            _moving_sequence(10, 0.9),
            _static_sequence(6, 1.8),
        ]
    )
    single_action = np.concatenate(
        [
            _static_sequence(5, 0.0),
            np.asarray([[0.2, 0.2]]),
            _static_sequence(5, 0.2),
        ]
    )
    threshold = np.asarray(
        [
            [0.0, 0.0],
            [0.0019, 0.0],
            [0.0038, 0.0],
            [0.0038, 0.0038],
            [0.0059, 0.0038],
            [0.0080, 0.0038],
            [0.0101, 0.0038],
        ],
        dtype=np.float64,
    )
    repeated = np.repeat(
        np.asarray(
            [
                [0.0, 0.0],
                [0.5, 0.5],
                [0.5, 0.5],
                [1.0, 1.0],
                [1.0, 1.0],
                [1.5, 1.5],
            ],
            dtype=np.float64,
        ),
        [4, 1, 3, 1, 3, 4],
        axis=0,
    )
    return {
        "zero_delete": moving,
        "boundary": boundary,
        "interior_multi": interior,
        "short_action": single_action,
        "threshold_boundary": threshold,
        "repeated_sampling": repeated,
        "fully_static": _static_sequence(20),
        "too_short": _static_sequence(1),
        "single_frame_motion": _moving_sequence(1),
    }


@pytest.mark.parametrize("case", list(_sequence_cases()))
def test_shared_conversion_plan_matches_both_legacy_detectors(case):
    import json

    from pipeline.server import conversion_trim, static_intervals
    from pipeline.server.trim_worker import _plan_ranges

    values = _sequence_cases()[case]
    stationary_policy = policy()
    old_stationary = detect_dataset({0: values}, stationary_policy)["episodes"][0]
    planned = conversion_trim.plan_episode(
        conversion_trim.MODE_STATIONARY,
        values,
        stationary_policy,
        0,
    )
    assert planned["ranges"] == [
        list(value)
        for value in _plan_ranges(old_stationary, old_stationary["frames"])
    ]
    for key in (
        "status",
        "reason",
        "frames",
        "keep_start",
        "keep_stop",
        "head_removed",
        "tail_removed",
    ):
        assert planned["row"][key] == old_stationary[key], key
    assert planned["policy"]["thresholds"] == stationary_policy["thresholds"]
    assert planned["detection_policy"] == detect_dataset(
        {0: values}, stationary_policy
    )["policy"]
    assert planned["output_frames"] == sum(
        stop - start for start, stop in planned["ranges"]
    )
    assert conversion_trim.conversion_error(
        conversion_trim.MODE_STATIONARY, planned
    ) is None
    json.dumps(planned)

    interval_policy = static_intervals.resolve_policy(
        static_intervals.normalize_policy(
            {
                "feature": "observation.state",
                "default_threshold": 0.02,
                "candidate_features": ["observation.state"],
            }
        ),
        FEATURES,
        10,
    )
    old_static = static_intervals.detect_dataset({0: values}, interval_policy)[
        "episodes"
    ][0]
    static_plan = conversion_trim.plan_episode(
        conversion_trim.MODE_STATIC, values, interval_policy, 0
    )
    assert static_plan["ranges"] == [
        list(value) for value in _plan_ranges(old_static, old_static["frames"])
    ]
    for key in (
        "status",
        "reason",
        "frames",
        "keep_frames",
        "removed_frames",
        "output_episodes",
    ):
        assert static_plan["row"][key] == old_static[key], key
    assert static_plan["policy"]["thresholds"] == interval_policy["thresholds"]
    assert static_plan["output_frames"] == sum(
        stop - start for start, stop in static_plan["ranges"]
    )
    json.dumps(static_plan)


def test_shared_conversion_plan_rejects_removed_episodes_and_bad_ranges():
    from pipeline.server import conversion_trim

    stationary_policy = policy(remove_fully_static=True)
    values = _static_sequence(6)
    removed = conversion_trim.plan_episode(
        conversion_trim.MODE_STATIONARY,
        values,
        stationary_policy,
        3,
    )
    assert removed["row"]["status"] == "removed"
    assert removed["ranges"] == []
    assert removed["output_frames"] == 0
    assert "不允许删除整段" in conversion_trim.conversion_error(
        conversion_trim.MODE_STATIONARY, removed
    )
    assert conversion_trim.PLAN_VERSION == 1
    assert removed["source_episode_index"] == 3

    assert conversion_trim.normalize_ranges(
        {"keep_ranges": [[0, 2], [2, 4], [6, 7]]}, 8
    ) == [(0, 4), (6, 7)]
    assert conversion_trim.normalize_ranges(
        {"keep_start": 1, "keep_stop": 4}, 5
    ) == [(1, 4)]
    for bad in (
        {"keep_ranges": [[2, 2]]},
        {"keep_ranges": [[0, 3], [2, 4]]},
        {"keep_ranges": [[0, 6]]},
        {"keep_ranges": [[-1, 2]]},
        {"keep_ranges": [[0, 2, 3]]},
    ):
        with pytest.raises(ValueError):
            conversion_trim.normalize_ranges(bad, 5)


def test_conversion_policy_forces_keep_fully_static_episode():
    from pipeline.server.trims import TrimRunner

    runner = TrimRunner.__new__(TrimRunner)
    runner.provider_policy = lambda job, hook="stationary_trim_policy": (
        {
            "remove_fully_static": True,
            "min_idle_seconds": 0.2,
            "min_active_seconds": 0.1,
        }
        if hook == "stationary_trim_policy"
        else {}
    )
    info = {
        "features": FEATURES,
        "fps": 10,
    }
    mode, resolved = runner.conversion_policy(
        {"trim_idle_frames": True, "trim_static_intervals": False}, info
    )
    assert mode == "trim_idle_frames"
    assert resolved["remove_fully_static"] is False
    # Static-interval conversion keeps the policy shape but never rewrites
    # standalone threshold scaling.
    mode, resolved = runner.conversion_policy(
        {"trim_idle_frames": False, "trim_static_intervals": True}, info
    )
    assert mode == "trim_static_intervals"
    assert resolved["thresholds"] == [0.02, 0.02]

