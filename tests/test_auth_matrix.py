"""End-to-end authorization boundaries for authenticated Server deployments."""

from __future__ import annotations

import hashlib
import hmac
import re
import shutil
import tempfile
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from test_viewer import make_recycle_dataset

from pipeline.server.app import create_app
from pipeline.server.user_sessions import UserSession

DEVICE_TOKEN = "matrix-device-" + "d" * 32


def _device_settings(settings_factory, tmp_path, **kwargs):
    devices = [
        {
            "robot_id": "matrix-robot",
            "project_id": "matrix-project",
            "token_env": "MATRIX_DEVICE_TOKEN",
            "targets": ["default"],
        }
    ]
    return settings_factory(
        "server",
        viewer_mode="builtin",
        import_roots=[tmp_path],
        devices=devices,
        **kwargs,
    )


def _register_preview(app, tmp_path):
    data = make_recycle_dataset(tmp_path, "matrix-preview")
    app.state.ingest.store.put(
        "job",
        "matrix-job",
        {"id": "matrix-job", "state": "CONVERTED", "dataset_name": "Matrix"},
    )
    app.state.viewer.registry.register("matrix-job", data)
    return data


def _add_user_session(app, tmp_path, session_id: str, expires_at: float):
    broker = app.state.user_sessions
    session = UserSession(
        session_id=session_id,
        execution_id="execution-" + session_id,
        username="alice",
        uid=1001,
        login_node="cluster-login.example",
        control_path=tmp_path / f"{session_id}.sock",
        expires_at=expires_at,
    )
    broker._by_token[session.session_id] = session
    broker._by_execution[session.execution_id] = session
    return session


@pytest.fixture
def device_environment(monkeypatch):
    monkeypatch.setenv("MATRIX_DEVICE_TOKEN", DEVICE_TOKEN)


@pytest.fixture
def short_control_dir():
    path = Path(tempfile.mkdtemp(prefix="imply-auth-"))
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)


def test_h800_session_authorization_matrix(
    device_environment, settings_factory, tmp_path, short_control_dir, monkeypatch
):
    settings = _device_settings(
        settings_factory,
        tmp_path,
        user_sessions={
            "enabled": True,
            "login_nodes": ["cluster-login.example"],
            "control_dir": str(short_control_dir),
        },
    )
    app = create_app(settings, background=False)
    monkeypatch.setattr(app.state.user_sessions, "_exit_control", lambda *_: None)
    _register_preview(app, tmp_path)
    _add_user_session(app, tmp_path, "active-user-cookie", time.time() + 3600)
    _add_user_session(app, tmp_path, "expired-user-cookie", time.time() - 10)

    service = {"Authorization": "Bearer " + settings.token}
    device = {"Authorization": "Bearer " + DEVICE_TOKEN}
    user = {"Cookie": "pipeline_server=active-user-cookie"}
    expired = {"Cookie": "pipeline_server=expired-user-cookie"}
    invalid_bearer = {"Authorization": "Bearer invalid-token"}
    invalid_cookie = {"Cookie": "pipeline_server=not-a-session"}
    write = "/api/analyses/missing/cancel"

    with TestClient(app) as client:
        for path in (
            "/",
            "/healthz",
            "/readyz",
            "/metrics",
            "/report",
            "/assets/app.js",
            "/api/auth-options",
        ):
            assert client.get(path).status_code == 200, path

        for path in (
            "/api/config",
            "/api/jobs",
            "/api/viewer",
            "/api/annotations",
            "/api/preview-assets/matrix-job",
            "/bp/matrix-job/episode_0",
            "/_data/bp/matrix-job/resolve/main/videos/a.mp4",
            "/bp/matrix-job/resolve/main/videos/a.mp4",
        ):
            for headers in (None, invalid_bearer, device, expired, invalid_cookie):
                response = client.get(path, headers=headers)
                assert response.status_code == 401, (path, headers)
            for headers in (service, user):
                response = client.get(path, headers=headers)
                assert response.status_code == 200, (path, headers)

        page = client.get(
            "/bp/matrix-job/episode_0", headers=service
        )
        asset_url = re.search(
            r'src="(/_viewer/assets/[^"]+\.js)"', page.text
        ).group(1)
        assert client.get(asset_url).status_code == 401
        assert client.get(asset_url, headers=user).status_code == 200

        for path in (
            "/_data/bp/matrix-job/resolve/main/videos/a.mp4",
            "/bp/matrix-job/resolve/main/videos/a.mp4",
        ):
            for headers in (None, invalid_bearer, device, expired, invalid_cookie):
                response = client.get(
                    path, headers={**(headers or {}), "Range": "bytes=2-5"}
                )
                assert response.status_code == 401, (path, headers)
            for headers in (service, user):
                response = client.get(
                    path, headers={**headers, "Range": "bytes=2-5"}
                )
                assert response.status_code == 206, (path, headers)
                assert response.content == b"2345"
                assert response.headers["content-range"] == "bytes 2-5/10"
                head = client.head(path, headers=headers)
                assert head.status_code == 200
                assert head.headers["content-length"] == "10"

        assert client.get("/device/targets", headers=device).status_code == 200
        for headers in (None, invalid_bearer, service, user, expired):
            response = client.get("/device/targets", headers=headers)
            assert response.status_code == 401, headers

        for headers in (None, invalid_bearer, device, expired, invalid_cookie):
            response = client.post(
                write, headers={**(headers or {}), "Origin": "http://testserver"}
            )
            assert response.status_code == 401, headers
        assert client.post(write, headers=service).status_code == 404
        assert client.post(write, headers=user).status_code == 403
        assert (
            client.post(
                write,
                headers={**user, "Origin": "https://evil.invalid"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                write,
                headers={**user, "Origin": "http://testserver"},
            ).status_code
            == 404
        )
        assert (
            client.post(
                write,
                headers={
                    **service,
                    "Cookie": "pipeline_server=expired-user-cookie",
                },
            ).status_code
            == 404
        )

        service_config = client.get("/api/config", headers=service).json()
        assert service_config["current_user"] == {
            "username": "service-account",
            "uid": None,
            "login_node": None,
            "auth_method": "service-token",
            "is_admin": True,
        }
        user_config = client.get("/api/config", headers=user).json()
        assert user_config["current_user"]["username"] == "alice"
        assert user_config["current_user"]["auth_method"] == "h800-ssh"
        assert user_config["current_user"]["is_admin"] is False
        assert "execution-" not in user_config["current_user"].__str__()


def test_service_cookie_origin_expiry_logout_and_media_matrix(
    device_environment, settings_factory, tmp_path
):
    settings = _device_settings(settings_factory, tmp_path)
    app = create_app(settings, background=False)
    _register_preview(app, tmp_path)
    write = "/api/analyses/missing/cancel"

    with TestClient(app) as client:
        assert (
            client.post(
                "/api/login",
                json={"token": settings.token},
                headers={"Origin": "https://evil.invalid"},
            ).status_code
            == 403
        )
        login = client.post("/api/login", json={"token": settings.token})
        assert login.status_code == 200
        cookie = login.cookies.get("pipeline_server")
        assert cookie and len(cookie.split(".", 1)) == 2

        config = client.get("/api/config")
        assert config.status_code == 200
        assert config.json()["current_user"]["auth_method"] == "browser-token"
        assert config.json()["current_user"]["is_admin"] is True

        for path in (
            "/_data/bp/matrix-job/resolve/main/videos/a.mp4",
            "/bp/matrix-job/resolve/main/videos/a.mp4",
        ):
            ranged = client.get(path, headers={"Range": "bytes=2-5"})
            assert ranged.status_code == 206
            assert ranged.content == b"2345"
            assert ranged.headers["content-range"] == "bytes 2-5/10"
            assert client.head(path).status_code == 200

        assert client.post(write).status_code == 403
        assert (
            client.post(write, headers={"Origin": "https://evil.invalid"}).status_code
            == 403
        )
        assert (
            client.post(write, headers={"Origin": "http://testserver"}).status_code
            == 404
        )
        assert (
            client.post(
                write, headers={"Authorization": "Bearer " + settings.token}
            ).status_code
            == 404
        )

        expired_expiry = str(int(time.time()) - 30)
        expired_signature = hmac.new(
            settings.token.encode(),
            f"server:{expired_expiry}".encode(),
            hashlib.sha256,
        ).hexdigest()
        tampered_expiry = str(int(time.time()) + 3600)
        tampered_signature = "0" * 64
        future_expiry = str(int(time.time()) + 3600)
        future_signature = hmac.new(
            settings.token.encode(),
            f"server:{future_expiry}".encode(),
            hashlib.sha256,
        ).hexdigest()
        client.cookies.clear()
        for value in (
            f"{expired_expiry}.{expired_signature}",
            f"{tampered_expiry}.{tampered_signature}",
            "not-a-cookie",
        ):
            response = client.get(
                "/api/config",
                headers={"Cookie": "pipeline_server=" + value},
            )
            assert response.status_code == 401, value

        client.cookies.set(
            "pipeline_server", f"{future_expiry}.{future_signature}"
        )
        assert client.get("/api/config").status_code == 200

    with TestClient(app) as client:
        assert client.post("/api/login", json={"token": settings.token}).status_code == 200
        assert client.get("/api/config").status_code == 200
        assert client.post("/api/logout").status_code == 200
        assert client.get("/api/config").status_code == 401


def test_trusted_network_and_service_identity_are_explicit(
    device_environment, settings_factory, tmp_path
):
    settings = _device_settings(
        settings_factory, tmp_path, trusted_network=True
    )
    app = create_app(settings, background=False)
    _register_preview(app, tmp_path)
    device = {"Authorization": "Bearer " + DEVICE_TOKEN}
    service = {"Authorization": "Bearer " + settings.token}

    with TestClient(app) as client:
        assert client.get("/api/config").status_code == 200
        assert client.get("/api/config").json()["current_user"] is None
        assert client.get("/api/jobs").status_code == 200
        assert client.get("/bp/matrix-job/episode_0").status_code == 200
        assert client.get("/device/targets").status_code == 401
        assert client.get("/device/targets", headers=service).status_code == 401
        assert client.get("/device/targets", headers=device).status_code == 200

    identified = _device_settings(
        settings_factory,
        tmp_path,
        trusted_network=True,
        trusted_network_service_identity=True,
    )
    identified_app = create_app(identified, background=False)
    with TestClient(identified_app) as client:
        current = client.get("/api/config").json()["current_user"]
        assert current["auth_method"] == "trusted-network"
        assert current["is_admin"] is True
