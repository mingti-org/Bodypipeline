"""Contract parity for the 21 legacy Viewer handlers and built-in Server routes."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from pipeline.server.app import create_app
from pipeline.server.viewer import create_gateway


def _dataset(tmp_path, name="contract"):
    data = tmp_path / name
    (data / "meta").mkdir(parents=True)
    (data / "meta/info.json").write_text(
        json.dumps(
            {
                "codebase_version": "v3.0",
                "fps": 10,
                "total_episodes": 2,
                "total_frames": 12,
                "robot_type": "test_arm",
            }
        )
    )
    (data / "videos").mkdir()
    (data / "videos/a.mp4").write_bytes(b"0123456789")
    return data


def _auth(settings):
    return {"Authorization": "Bearer " + settings.token}


def _has_route(app, method, path):
    return any(
        getattr(route, "path", None) == path
        and method in (getattr(route, "methods", None) or set())
        for route in app.routes
    )


# (method, route template, concrete path, optional JSON body)
HANDLERS = [
    ("GET", "/api/task-templates", "/api/task-templates", None),
    ("POST", "/api/task-templates", "/api/task-templates", None),
    (
        "GET",
        "/api/subtask-review/{dataset_id}/episodes/{episode}",
        "/api/subtask-review/missing/episodes/0",
        None,
    ),
    (
        "POST",
        "/api/subtask-review/{dataset_id}/episodes/{episode}",
        "/api/subtask-review/missing/episodes/0",
        {"revision": 0, "source_signature": "a" * 64, "segments": []},
    ),
    (
        "POST",
        "/api/subtask-review/{dataset_id}/exports",
        "/api/subtask-review/missing/exports",
        {"revision": 0, "source_signature": "a" * 64},
    ),
    (
        "GET",
        "/api/subtask-review/{dataset_id}/exports/{export_id}",
        "/api/subtask-review/missing/exports/export-a",
        None,
    ),
    (
        "GET",
        "/api/instructions/{dataset_id}",
        "/api/instructions/missing",
        None,
    ),
    (
        "PUT",
        "/api/instructions/{dataset_id}/template",
        "/api/instructions/missing/template",
        {"revision": 0, "source_signature": "a" * 64, "template": {}},
    ),
    (
        "GET",
        "/api/instructions/{dataset_id}/episodes/{episode}",
        "/api/instructions/missing/episodes/0",
        None,
    ),
    (
        "PUT",
        "/api/instructions/{dataset_id}/episodes/{episode}",
        "/api/instructions/missing/episodes/0",
        {"revision": 0, "source_signature": "a" * 64, "selections": {}},
    ),
    (
        "POST",
        "/api/instructions/{dataset_id}/episodes/{episode}/apply",
        "/api/instructions/missing/episodes/0/apply",
        {"revision": 0, "source_signature": "a" * 64},
    ),
    (
        "POST",
        "/api/instructions/{dataset_id}/apply",
        "/api/instructions/missing/apply",
        {"revision": 0, "source_signature": "a" * 64},
    ),
    (
        "GET",
        "/api/instructions/{dataset_id}/apply/{apply_id}",
        "/api/instructions/missing/apply/apply-a",
        None,
    ),
    (
        "GET",
        "/api/episode-scores/{dataset_id}",
        "/api/episode-scores/missing",
        None,
    ),
    (
        "POST",
        "/api/episode-scores/{dataset_id}",
        "/api/episode-scores/missing",
        None,
    ),
    (
        "POST",
        "/api/manual-trims/{dataset_id}/preflight",
        "/api/manual-trims/missing/preflight",
        {},
    ),
    (
        "POST",
        "/api/manual-trims/{dataset_id}",
        "/api/manual-trims/missing",
        {},
    ),
    (
        "GET",
        "/api/manual-trims/{dataset_id}/jobs/{job_id}",
        "/api/manual-trims/missing/jobs/trim-a",
        None,
    ),
    (
        "POST",
        "/api/manual-trims/{dataset_id}/jobs/{job_id}/preview",
        "/api/manual-trims/missing/jobs/trim-a/preview",
        None,
    ),
    ("GET", "/api/recycle/{dataset_id}", "/api/recycle/missing", None),
    (
        "POST",
        "/api/recycle/{dataset_id}/{action}",
        "/api/recycle/missing/trash",
        {"episodes": [0], "revision": 0},
    ),
]


@pytest.fixture
def builtin_app(settings_factory, tmp_path):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    data = _dataset(tmp_path, "contract")
    app.state.ingest.store.put(
        "job",
        "job-a",
        {
            "id": "job-a",
            "state": "CONVERTED",
            "dataset_path": str(data),
            "dataset_name": "Contract",
            "created_at": 1,
            "robot_type": "test_arm",
        },
    )
    app.state.viewer.registry.register("job-a", data)
    return app


def test_all_legacy_viewer_handlers_exist_in_builtin_and_gateway(
    builtin_app, settings_factory
):
    gateway = create_gateway(settings_factory("viewer"))
    for method, template, _, _ in HANDLERS:
        assert _has_route(builtin_app, method, template), (method, template)
        assert _has_route(gateway, method, template), (method, template)


def test_all_legacy_viewer_handlers_require_authentication(
    builtin_app, settings_factory
):
    gateway = create_gateway(settings_factory("viewer"))
    with TestClient(builtin_app) as client:
        for method, _, path, body in HANDLERS:
            response = client.request(method, path, json=body)
            assert response.status_code == 401, (method, path, response.text)
    with TestClient(gateway) as client:
        for method, _, path, body in HANDLERS:
            response = client.request(method, path, json=body)
            assert response.status_code == 401, (method, path, response.text)


def test_builtin_dataset_handlers_reject_unknown_preview_consistently(builtin_app):
    settings = builtin_app.state.runner.settings
    with TestClient(builtin_app, headers=_auth(settings)) as client:
        for method, _, path, body in HANDLERS:
            if path.startswith("/api/task-templates"):
                continue
            response = client.request(method, path, json=body)
            assert response.status_code == 404, (method, path, response.text)
            assert response.json()["detail"] in {
                "预览已过期或不存在，请在管理台重新打开",
                "预览已过期，请从管理台重新打开数据集",
            }, (method, path, response.text)


def test_workbench_dataset_listing_get_has_no_preview_write_side_effect(
    builtin_app, tmp_path
):
    settings = builtin_app.state.runner.settings
    data = _dataset(tmp_path, "unregistered")
    builtin_app.state.ingest.store.put(
        "job",
        "job-unregistered",
        {
            "id": "job-unregistered",
            "state": "CONVERTED",
            "dataset_path": str(data),
            "dataset_name": "Unregistered",
            "created_at": 1,
        },
    )
    registry = builtin_app.state.annotation_workbench.legacy.registry
    assert registry.lookup("bp/job-unregistered") is None
    with TestClient(builtin_app, headers=_auth(settings)) as client:
        response = client.get("/api/annotation-workbench/datasets")
        assert response.status_code == 200, response.text
        assert any(
            row["id"] == "job-unregistered" for row in response.json()["datasets"]
        )
        assert registry.lookup("bp/job-unregistered") is None
        for path in (
            "/api/annotation-workbench/job-unregistered/episodes",
            "/api/annotation-workbench/job-unregistered/episodes/0",
            "/api/annotation-workbench/job-unregistered/exports/export-a",
        ):
            assert client.get(path).status_code == 404, path
