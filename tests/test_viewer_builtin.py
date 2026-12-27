import hashlib
import json
import re

import pytest
from fastapi.testclient import TestClient
from test_viewer import make_dataset, make_recycle_dataset

from pipeline.server.app import create_app
from pipeline.server.viewer_builtin import VIEWER_STATIC


def auth(settings):
    return {"Authorization": "Bearer " + settings.token}


def test_builtin_viewer_mode_configuration_is_strict(settings_factory):
    assert settings_factory("server").viewer_mode == "legacy"
    assert (
        settings_factory("server", viewer_mode="builtin").viewer_mode == "builtin"
    )
    assert (
        settings_factory("server", viewer_mode="disabled").viewer_mode
        == "disabled"
    )
    with pytest.raises(ValueError, match="viewer_mode"):
        settings_factory("server", viewer_mode="unknown")
    for mode in ("builtin", "disabled"):
        with pytest.raises(ValueError, match="冲突"):
            settings_factory(
                "server",
                viewer_mode=mode,
                viewer_gateway={"embedded": True},
            )
    for key, value in (
        ("viewer_stream_limit", 0),
        ("viewer_stream_limit", 129),
        ("viewer_stream_buffer", 1024),
        ("viewer_stream_buffer", 5 * 1024**2),
    ):
        with pytest.raises(ValueError, match="viewer_stream"):
            settings_factory("server", **{key: value})


def test_builtin_static_bundle_is_hashed_offline_and_complete():
    manifest = json.loads((VIEWER_STATIC / "manifest.json").read_text())
    assert manifest["base"] == "/_viewer/"
    assert manifest["upstream"] == "dc59887796fd41f37040c0df6b10e6f6a30a1854"
    assert manifest["upstream_license"] == "Apache-2.0"
    index = (VIEWER_STATIC / "index.html").read_text()
    assert "/_viewer/assets/" in index
    assert "http://" not in index and "https://" not in index
    for relative, expected in manifest["files"].items():
        path = VIEWER_STATIC / relative
        assert path.is_file(), relative
        assert hashlib.sha256(path.read_bytes()).hexdigest() == expected


def test_builtin_preview_opens_without_spawning_or_proxying(
    settings_factory, tmp_path, monkeypatch
):
    settings = settings_factory(
        "server",
        viewer_mode="builtin",
        import_roots=[tmp_path],
    )
    app = create_app(settings, background=False)
    data = make_recycle_dataset(tmp_path, "builtin")
    monkeypatch.setattr(
        "pipeline.server.viewer.dataset_for_job", lambda settings, job: data
    )
    monkeypatch.setattr(
        "subprocess.Popen",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("spawned")),
    )

    async def no_proxy(*args, **kwargs):
        raise AssertionError("builtin viewer must not proxy")

    monkeypatch.setattr("pipeline.server.viewer_gateway.httpx.AsyncClient", no_proxy)
    app.state.ingest.store.put(
        "job",
        "job-9",
        {"id": "job-9", "state": "CONVERTED", "dataset_name": "Builtin"},
    )

    with TestClient(app) as client:
        opened = client.post("/api/jobs/job-9/viewer", headers=auth(settings))
        assert opened.status_code == 200, opened.text
        payload = opened.json()
        assert payload["state"] == "READY"
        assert payload["job_id"] == "job-9"
        assert payload["url"] == "/bp/job-9/episode_0"
        assert payload["expires_at"] > 0

        status = client.get("/api/viewer", headers=auth(settings)).json()
        assert status["state"] == "READY"
        assert [row["job_id"] for row in status["previews"]] == ["job-9"]

        page = client.get("/bp/job-9/episode_0", headers=auth(settings))
        assert page.status_code == 200
        assert "/_viewer/assets/" in page.text
        policy = page.headers["content-security-policy"]
        assert "script-src 'self'" in policy
        assert "unsafe-eval" not in policy
        assert "connect-src 'self'" in policy

        asset_url = re.search(
            r'src="(/_viewer/assets/[^"]+\.js)"', page.text
        ).group(1)
        asset = client.get(asset_url, headers=auth(settings))
        assert asset.status_code == 200
        assert asset.headers["content-type"].startswith("text/javascript")
        assert "immutable" in asset.headers["cache-control"]

        closed = client.delete(
            "/api/jobs/job-9/viewer", headers=auth(settings)
        )
        assert closed.json()["state"] == "CLOSED"
        assert (
            client.get("/bp/job-9/episode_0", headers=auth(settings)).status_code
            == 404
        )


def test_builtin_does_not_touch_legacy_viewer_process_state(
    settings_factory, monkeypatch
):
    settings = settings_factory("server", viewer_mode="builtin")
    app = create_app(settings, background=False)
    app.state.ingest.store.put(
        "viewer", "service", {"state": "READY", "pid": 4_000_000}
    )
    manager = app.state.viewer
    monkeypatch.setattr(
        manager,
        "_kill_group",
        lambda *args: (_ for _ in ()).throw(AssertionError("killed process group")),
    )
    monkeypatch.setattr(
        manager,
        "_reap_matching_processes",
        lambda: (_ for _ in ()).throw(AssertionError("reaped processes")),
    )
    monkeypatch.setattr(
        "subprocess.Popen",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("spawned")),
    )

    manager.recover()
    manager.autostart()
    manager.poll()
    manager.stop()

    assert manager.status()["state"] == "READY"
    assert manager.process is None


def test_builtin_preview_expiry_and_disabled_mode(settings_factory, tmp_path):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    app.state.viewer.registry.register("job-a", make_recycle_dataset(tmp_path))
    with TestClient(app) as client:
        assert (
            client.get("/bp/job-a/episode_0", headers=auth(settings)).status_code
            == 200
        )
        row = app.state.ingest.store.get("preview", "job-a")
        row["expires_at"] = 1
        app.state.ingest.store.put("preview", "job-a", row)
        assert (
            client.get("/bp/job-a/episode_0", headers=auth(settings)).status_code
            == 404
        )
        assert (
            client.get(
                "/_data/bp/job-a/resolve/main/videos/a.mp4",
                headers=auth(settings),
            ).status_code
            == 404
        )

    disabled = settings_factory("server", viewer_mode="disabled")
    disabled_app = create_app(disabled, background=False)
    with TestClient(disabled_app) as client:
        assert client.get("/api/viewer", headers=auth(disabled)).json()["state"] == (
            "DISABLED"
        )
        assert client.get("/bp/job-a/episode_0", headers=auth(disabled)).status_code == 404


def test_builtin_media_range_head_and_boundaries(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    data = make_dataset(tmp_path, "media")
    (tmp_path / "secret.txt").write_text("secret")
    (data / "link").symlink_to(tmp_path / "secret.txt")
    app.state.viewer.registry.register("job-a", data)
    app.state.viewer.registry.register("job-b", make_dataset(tmp_path, "other"))
    headers = auth(settings)
    with TestClient(app) as client:
        for prefix in (
            "/_data/bp/job-a/resolve/main/videos/a.mp4",
            "/bp/job-a/resolve/main/videos/a.mp4",
        ):
            full = client.get(prefix, headers=headers)
            assert full.status_code == 200 and full.content == b"0123456789"
            ranged = client.get(prefix, headers={**headers, "Range": "bytes=2-5"})
            assert ranged.status_code == 206 and ranged.content == b"2345"
            assert ranged.headers["content-range"] == "bytes 2-5/10"
            suffix = client.get(prefix, headers={**headers, "Range": "bytes=-3"})
            assert suffix.status_code == 206 and suffix.content == b"789"
            bad = client.get(prefix, headers={**headers, "Range": "bytes=50-60"})
            assert bad.status_code == 416
            head = client.head(prefix, headers=headers)
            assert head.status_code == 200
            assert head.headers["content-length"] == "10"
        for path in (
            "/_data/bp/job-a/resolve/main/../secret.txt",
            "/_data/bp/job-a/resolve/main/%2e%2e/secret.txt",
            "/_data/bp/job-a/resolve/main/link",
            "/_data/bp/job-a/resolve/main/missing.bin",
            "/bp/job-a/resolve/main/link",
            "/_data/bp/unknown/resolve/main/videos/a.mp4",
        ):
            assert client.get(path, headers=headers).status_code == 404, path
        assert (
            client.get("/_data/bp/job-b/resolve/main/videos/a.mp4", headers=headers).content
            == b"0123456789"
        )


def test_builtin_optional_asset_manifest_is_preview_scoped(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    data = make_dataset(tmp_path, "assets")
    app.state.viewer.registry.register("job-a", data)
    (data / "sarm_progress.parquet").write_bytes(b"progress")
    headers = auth(settings)
    with TestClient(app) as client:
        response = client.get("/api/preview-assets/job-a", headers=headers)
        assert response.status_code == 200
        assert response.json() == {"progress_files": ["sarm_progress.parquet"]}
        assert (
            client.get("/api/preview-assets/missing", headers=headers).status_code
            == 404
        )
        row = app.state.ingest.store.get("preview", "job-a")
        row["expires_at"] = 1
        app.state.ingest.store.put("preview", "job-a", row)
        assert (
            client.get("/api/preview-assets/job-a", headers=headers).status_code
            == 404
        )


def test_builtin_unknown_paths_are_json_404_not_spa_fallback(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    app.state.viewer.registry.register("job-a", make_dataset(tmp_path))
    headers = auth(settings)
    with TestClient(app) as client:
        for path in (
            "/bp/job-a/not-a-real-route",
            "/bp/job-a/episode_x",
            "/_viewer/../pyproject.toml",
            "/_viewer/%2e%2e/pyproject.toml",
            "/_viewer/assets/missing.js",
            "/_next/static/chunk.js",
        ):
            response = client.get(path, headers=headers)
            assert response.status_code == 404, path
            if path.startswith(("/bp/", "/_")):
                assert "application/json" in response.headers["content-type"]
                assert "<html" not in response.text


def test_builtin_recycle_redirect_page_and_interaction_apis(
    settings_factory, tmp_path
):
    from test_episode_ratings import write_parquet

    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    data = make_recycle_dataset(tmp_path)
    write_parquet(data / "meta/episodes/chunk-000/file-000.parquet", [0, 1, 2])
    app.state.viewer.registry.register("job-a", data)
    app.state.viewer_transport.recycle.change("bp/job-a", "trash", [1], 0)
    headers = auth(settings)
    with TestClient(app) as client:
        redirect = client.get(
            "/bp/job-a/episode_1",
            headers=headers,
            follow_redirects=False,
        )
        assert redirect.status_code == 303
        assert redirect.headers["location"] == "/bp/job-a/trash"
        page = client.get("/bp/job-a/trash", headers=headers)
        assert page.status_code == 200
        assert "Episode 回收站" in page.text
        assert "unsafe-inline" in page.headers["content-security-policy"]
        status = client.get("/api/recycle/job-a", headers=headers)
        assert status.status_code == 200
        assert status.json()["total_episodes"] == 3
        scores = client.get("/api/episode-scores/job-a", headers=headers)
        assert scores.status_code == 200
        assert scores.headers["cache-control"] == "no-store"
        templates = client.get("/api/task-templates", headers=headers)
        assert templates.status_code == 200
        ratings = client.get(
            "/api/episode-ratings/job-a/0", headers=headers
        )
        assert ratings.status_code == 200
        assert ratings.json()["rating"]["code"] == "job-a/episode_0"


def test_builtin_qc_flags_and_selection(settings_factory, tmp_path, monkeypatch):
    settings = settings_factory("server", viewer_mode="builtin", import_roots=[tmp_path])
    app = create_app(settings, background=False)
    transport = app.state.viewer_transport
    dataset = make_recycle_dataset(tmp_path)
    (dataset / "meta/episodes").mkdir(exist_ok=True)
    transport.registry.register("job-a", dataset)
    transport.recycle.change("bp/job-a", "trash", [1], 0)
    transport.store.put("review_flags", "job-a", {
        "generation": 0, "flags": [2], "updated_at": 11.5, "criteria": {},
    })
    monkeypatch.setattr(transport.qc_export, "start", lambda key, excluded, name: {"excluded": excluded})
    with TestClient(app, headers=auth(settings)) as client:
        path = "/api/review-flags/job-a"
        assert client.get("/api/review-flags/missing").status_code == 404
        previous = client.get(path).json()
        assert previous["exists"] and previous["flags"] == [2]
        update = {"generation": 0, "flags": [0, 0], "criteria": {"sourceFilter": "batch"}, "previous_update": previous["updated_at"]}
        assert client.put(path, json={**update, "generation": 1}).status_code == 409
        assert client.put(path, json={**update, "flags": [3]}).status_code == 400
        assert client.put(path, json=update).json()["flags"] == [0]
        assert client.put(path, json=update).status_code == 409
        assert client.get(path).json()["criteria"] == update["criteria"]
        export = client.post("/api/qc-export/job-a", json={"excluded_episodes": [0]})
        assert export.status_code == 202, export.text
        assert export.json()["excluded"] == [0, 1]
        assert client.post("/api/qc-export/job-a", json={"excluded_episodes": [0, 2]}).status_code == 400
        assert client.get("/api/ai-review/config").status_code == 200
        assert client.get("/api/ai-review/job-a").json()["history"] == []
        request = {"provider": "openai", "prompt": "review", "base_url": "https://other.invalid"}
        assert client.post("/api/ai-review/job-a", json=request).status_code == 400


def test_builtin_open_rejects_missing_dataset_metadata_without_registering(
    settings_factory, tmp_path, monkeypatch
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    empty = tmp_path / "empty"
    empty.mkdir()
    monkeypatch.setattr(
        "pipeline.server.viewer.dataset_for_job", lambda settings, job: empty
    )
    app.state.ingest.store.put(
        "job", "job-empty", {"id": "job-empty", "state": "CONVERTED"}
    )
    with TestClient(app) as client:
        response = client.post(
            "/api/jobs/job-empty/viewer", headers=auth(settings)
        )
        assert response.status_code == 409
        assert "meta/info.json" in response.json()["detail"]
        assert client.get("/api/viewer", headers=auth(settings)).json()[
            "previews"
        ] == []


def test_builtin_doctor_uses_local_data_bridge(
    settings_factory, tmp_path, monkeypatch
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    data = make_dataset(tmp_path, "doctor")
    app.state.viewer.registry.register("job-a", data)
    calls = []

    class Result:
        returncode = 0
        stderr = ""
        stdout = json.dumps(
            {
                "overall_severity": "PASS",
                "total_episodes": 1,
                "total_frames": 10,
                "checks": [],
            }
        )

    def fake_run(command, **kwargs):
        calls.append(command)
        return Result()

    monkeypatch.setattr("pipeline.server.viewer_gateway.subprocess.run", fake_run)
    monkeypatch.setattr(
        "pipeline.server.viewer_gateway.executable_path", lambda value: "/bin/letools"
    )
    with TestClient(app) as client:
        page = client.get(
            "/_data/doctor?dataset=bp/job-a", headers=auth(settings)
        )
        assert page.status_code == 200
        assert "LeRobot Doctor" in page.text
        report = client.get(
            "/_data/doctor/report.json?dataset=bp/job-a",
            headers=auth(settings),
        )
        assert report.status_code == 200
        assert report.json()["overall_severity"] == "PASS"
        assert len(calls) == 1
        assert (
            client.get(
                "/_data/doctor?dataset=bp/missing", headers=auth(settings)
            ).status_code
            == 404
        )


def test_builtin_preview_asset_generation_requires_reopen(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    data = make_recycle_dataset(tmp_path, "generation")
    app.state.viewer.registry.register("job-a", data)
    headers = auth(settings)
    with TestClient(app) as client:
        page = "/bp/job-a/episode_0"
        media = "/_data/bp/job-a/resolve/main/videos/a.mp4"
        assert client.get(page, headers=headers).status_code == 200
        assert client.get(media, headers=headers).status_code == 200
        info = json.loads((data / "meta/info.json").read_text())
        info["bodypipeline_revision"] = "rev-2"
        (data / "meta/info.json").write_text(json.dumps(info))
        stale_page = client.get(page, headers=headers)
        stale_media = client.get(media, headers=headers)
        assert stale_page.status_code == 409
        assert "资产已更新" in stale_page.json()["detail"]
        assert stale_media.status_code == 409
        assert "资产已更新" in stale_media.json()["detail"]
        app.state.viewer.registry.register("job-a", data)
        assert client.get(page, headers=headers).status_code == 200
        assert client.get(media, headers=headers).status_code == 200

        minimal = make_dataset(tmp_path, "minimal")
        app.state.viewer.registry.register("job-minimal", minimal)
        minimal_media = "/_data/bp/job-minimal/resolve/main/videos/a.mp4"
        assert client.get(minimal_media, headers=headers).status_code == 200
        (minimal / "meta/info.json").write_text(json.dumps({"fps": 31}))
        assert client.get(minimal_media, headers=headers).status_code == 409


def test_preview_registry_refresh_updates_open_preview_only(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server", viewer_mode="builtin", import_roots=[tmp_path]
    )
    app = create_app(settings, background=False)
    data = make_recycle_dataset(tmp_path, "refresh")
    registry = app.state.viewer.registry
    registry.register("job-a", data)
    assert registry.refresh("never-opened", data) is None

    info = json.loads((data / "meta/info.json").read_text())
    info["bodypipeline_revision"] = "trimmed-2"
    (data / "meta/info.json").write_text(json.dumps(info))
    assert registry.check("bp/job-a", verify_asset=True)[1] == "stale"

    refreshed = registry.refresh("job-a", data)
    assert refreshed is not None
    assert registry.check("bp/job-a", verify_asset=True)[1] == "ok"
    headers = auth(settings)
    with TestClient(app) as client:
        assert (
            client.get("/bp/job-a/episode_0", headers=headers).status_code == 200
        )
        assert (
            client.get(
                "/_data/bp/job-a/resolve/main/videos/a.mp4", headers=headers
            ).status_code
            == 200
        )


def test_builtin_media_stream_limit_is_per_file_and_releases(
    settings_factory, tmp_path
):
    settings = settings_factory(
        "server",
        viewer_mode="builtin",
        import_roots=[tmp_path],
        viewer_stream_limit=1,
        viewer_stream_buffer=64 * 1024,
    )
    app = create_app(settings, background=False)
    data = make_dataset(tmp_path, "limited")
    app.state.viewer.registry.register("job-a", data)
    registry = app.state.viewer_transport.registry
    target = str((data / "videos/a.mp4").resolve())
    headers = auth(settings)
    with TestClient(app) as client:
        assert registry.streams.try_acquire(target)
        busy = client.get(
            "/_data/bp/job-a/resolve/main/videos/a.mp4", headers=headers
        )
        assert busy.status_code == 429
        assert busy.headers["retry-after"] == "1"
        registry.streams.release(target)
        ok = client.get(
            "/_data/bp/job-a/resolve/main/videos/a.mp4", headers=headers
        )
        assert ok.status_code == 200 and ok.content == b"0123456789"
    assert registry.streams.active(target) == 0
