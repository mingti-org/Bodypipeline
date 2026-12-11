import json
import pytest
from pipeline.shared.config import Settings


@pytest.fixture
def shared_config(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPELINE_TOKEN", "client-" + "c" * 32)
    monkeypatch.setenv("PIPELINE_BRIDGE_TOKEN", "bridge-" + "b" * 32)
    monkeypatch.setenv("PIPELINE_DEVICE_TOKEN", "device-" + "d" * 32)
    path = tmp_path / "shared.json"
    path.write_text(json.dumps({"browser_auth": "atlas"}))
    return path


def test_client_and_bridge_load_same_atlas_config(shared_config):
    client = Settings.load("client", str(shared_config))
    bridge = Settings.load("bridge", str(shared_config))
    assert client.browser_auth == "atlas"
    assert bridge.browser_auth == "token"
    assert bridge.bridge_token == "bridge-" + "b" * 32
    assert bridge.bridge_token != bridge.token
    assert json.loads(shared_config.read_text())["browser_auth"] == "atlas"


@pytest.mark.parametrize("role", ["server", "viewer"])
def test_atlas_rejects_other_browser_roles(shared_config, role):
    with pytest.raises(ValueError, match="Atlas"):
        Settings.load(role, str(shared_config))


@pytest.mark.parametrize("token", ["", "short", "client-" + "c" * 32])
def test_bridge_requires_independent_secret(shared_config, monkeypatch, token):
    monkeypatch.setenv("PIPELINE_BRIDGE_TOKEN", token)
    with pytest.raises(ValueError, match="Bridge|BRIDGE_TOKEN"):
        Settings.load("bridge", str(shared_config))


def test_bridge_rejects_unknown_auth_mode(shared_config):
    shared_config.write_text(json.dumps({"browser_auth": "invalid"}))
    with pytest.raises(ValueError, match="browser_auth"):
        Settings.load("bridge", str(shared_config))


def test_internal_none_mode_is_client_only(shared_config):
    shared_config.write_text(json.dumps({"browser_auth": "none"}))
    client = Settings.load("client", str(shared_config))
    bridge = Settings.load("bridge", str(shared_config))
    assert client.browser_auth == "none"
    assert bridge.browser_auth == "token"
    for role in ("server", "viewer"):
        with pytest.raises(ValueError, match="browser_auth=none"):
            Settings.load(role, str(shared_config))
