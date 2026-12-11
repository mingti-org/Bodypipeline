import hashlib
import hmac
import time

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pipeline.shared import atlas_auth
from pipeline.shared.config import Settings
from pipeline.shared.core import DomainError
from pipeline.shared.security import install_security
from pipeline.shared.web import mount_ui

LOGIN = {"username": "demo-user", "password": "test-only-password", "node": "h800-node11"}
ORIGIN = {"Origin": "http://testserver"}


@pytest.fixture
def auth_app(monkeypatch):
    async def authenticate(self, body):
        if body != LOGIN:
            raise DomainError("H800 用户名或密码错误", 401)
        return {k: body[k] for k in ("username", "node")}

    monkeypatch.setattr(atlas_auth.AtlasAuth, "authenticate", authenticate)
    app = FastAPI()
    settings = Settings(browser_auth="atlas", token="machine-" + "x" * 32)
    install_security(app, settings)
    mount_ui(app)
    return app, settings


def test_login_identity_refresh_logout_and_replay(auth_app):
    app, _ = auth_app
    with TestClient(app) as client:
        assert client.get("/api/auth/session").status_code == 401
        reply = client.post("/api/login", json=LOGIN, headers=ORIGIN)
        assert reply.status_code == 200
        cookie = client.cookies.get("arclient_session")
        assert LOGIN["password"] not in reply.text and LOGIN["username"] not in cookie
        header = reply.headers["set-cookie"]
        assert "HttpOnly" in header and "SameSite=strict" in header and "Max-Age=86400" in header
        assert client.get("/api/auth/session").json()["user"]["username"] == LOGIN["username"]
        assert client.post("/api/logout").status_code == 403
        assert client.post("/api/logout", headers=ORIGIN).status_code == 200
        client.cookies.set("arclient_session", cookie)
        assert client.get("/api/auth/session").status_code == 401


def test_old_cookie_and_shared_password_rejected_machine_token_preserved(auth_app):
    app, settings = auth_app
    expiry = str(int(time.time()) + 3600)
    sig = hmac.new(settings.token.encode(), f"client:{expiry}".encode(), hashlib.sha256).hexdigest()
    with TestClient(app) as client:
        client.cookies.set("pipeline_client", expiry + "." + sig)
        assert client.get("/api/auth/session").status_code == 401
        assert client.post("/api/login", json={"token": settings.token}).status_code == 401
        assert client.get("/api/auth/session", headers={"Authorization": "Bearer " + settings.token}).status_code == 200
        assert client.post("/api/login", json=LOGIN, headers={"Origin": "https://evil.example"}).status_code == 403


def test_expiry_and_rotation(auth_app):
    app, _ = auth_app
    with TestClient(app) as client:
        client.post("/api/login", json=LOGIN)
        first = client.cookies.get("arclient_session")
        client.post("/api/login", json=LOGIN)
        assert app.state.atlas_auth.resolve(first) is None
        current = client.cookies.get("arclient_session")
        app.state.atlas_auth.sessions[app.state.atlas_auth.digest(current)]["deadline"] = 0
        assert client.get("/api/auth/session").status_code == 401


def test_public_assets_and_request_limits(auth_app):
    app, _ = auth_app
    with TestClient(app) as client:
        assert client.get("/api/auth/options").json() == {"mode": "atlas", "nodes": list(atlas_auth.LOGIN_NODES)}
        for asset in ("arclient.css", "arclient-mark.svg", "arclient-cover.png"):
            assert client.get("/assets/" + asset).status_code == 200
        assert client.get("/assets/not-published.txt").status_code in (401, 404)
        assert client.post("/api/login", content=b"x" * 4097).status_code == 413
        assert client.post("/api/login", content=b"not-json").status_code == 400
        for _ in range(10):
            assert client.post("/api/login", json={"token": "wrong"}).status_code == 401
        assert client.post("/api/login", json=LOGIN).status_code == 429


@pytest.mark.asyncio
@pytest.mark.parametrize("changes", [{"username": "../root"}, {"password": "bad\nvalue"}, {"node": "arbitrary-host"}, {"password": ""}])
async def test_invalid_ssh_input(changes):
    with pytest.raises(DomainError) as error:
        await atlas_auth.AtlasAuth().authenticate({**LOGIN, **changes})
    assert error.value.code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize("status, expected", [(200, None), (401, 401), (429, 429), (503, 503), (302, 503)])
async def test_atlas_https_protocol_and_worker_cleanup(monkeypatch, status, expected):
    requests = []
    def handler(request):
        requests.append(request)
        assert str(request.url).startswith(atlas_auth.ATLAS_ORIGIN + "/auth/")
        assert request.headers["origin"] == atlas_auth.ATLAS_ORIGIN
        if request.url.path == "/auth/login":
            return httpx.Response(status, json={"user": LOGIN["username"]}, headers={"Set-Cookie": "__Host-h800atlas_session=test-worker; Secure; Path=/; HttpOnly"})
        assert request.headers["x-atlas-action"] == "logout"
        assert "test-worker" in request.headers["cookie"]
        return httpx.Response(200, json={"ok": True})
    factory = httpx.AsyncClient
    monkeypatch.setattr(atlas_auth.httpx, "AsyncClient", lambda **kwargs: factory(transport=httpx.MockTransport(handler), **kwargs))
    if expected:
        with pytest.raises(DomainError) as error:
            await atlas_auth.AtlasAuth().authenticate(LOGIN)
        assert error.value.code == expected
    else:
        result = await atlas_auth.AtlasAuth().authenticate(LOGIN)
        assert result == {"username": LOGIN["username"], "node": LOGIN["node"]}
        assert len(requests) == 2


@pytest.mark.asyncio
async def test_upstream_failure_has_safe_error(monkeypatch):
    def handler(request):
        raise httpx.ConnectError("sensitive upstream diagnostic", request=request)
    factory = httpx.AsyncClient
    monkeypatch.setattr(atlas_auth.httpx, "AsyncClient", lambda **kwargs: factory(transport=httpx.MockTransport(handler), **kwargs))
    with pytest.raises(DomainError) as error:
        await atlas_auth.AtlasAuth().authenticate(LOGIN)
    assert error.value.code == 503
    assert "sensitive" not in error.value.message
