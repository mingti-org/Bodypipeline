import copy
import json
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app


@pytest.mark.parametrize("value", [None, 0, -1, 1.5, True, "10", 1001])
def test_strategy_requires_explicit_integer_execution_horizon(settings_factory, value):
    app, commands, _ = connected_app(settings_factory)
    body = {"checkpoint_path": "/weights/one"}
    if value is not None:
        body["execution_horizon"] = value
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert http.post("/api/inference/strategy", json=body).status_code == 422
    assert commands == []


def configured_app(settings_factory):
    app, commands, states = connected_app(settings_factory)
    service = app.state.inference
    original = service.http

    def native(request):
        if request.url.host == "policy.test":
            return httpx.Response(200, json={"checkpoint": "/weights/one", "policy_action_horizon": 50})
        if request.url.path == "/settings":
            body = json.loads(request.content)
            commands.append((request.url.host, request.url.path, body))
            state = states["inference.test"]
            revision = state.get("control_revision", 0) + 1
            updates = {"control_pending": False, "control_revision": revision,
                       "last_control_result": {"action": "settings", "revision": revision, "ok": True}}
            if "execution_horizon" in body:
                updates["execution_horizon"] = body["execution_horizon"]
            if "model_hz" in body:
                updates["model_hz"] = body["model_hz"]
            if "publish_hz" in body:
                updates["publish_hz"] = body["publish_hz"]
            state.update(**updates)
            return httpx.Response(200, json={"ok": True, "control_revision": revision})
        return original.send(request)

    service.http = httpx.Client(transport=httpx.MockTransport(native))
    return app, commands, states


def test_execution_horizon_reaches_runtime_before_inference_and_can_change_without_reload(settings_factory):
    app, commands, states = configured_app(settings_factory)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        for horizon in [3, 25, 10]:
            response = http.post("/api/inference/settings", json={"execution_horizon": horizon})
            assert response.status_code == 200, response.text
            assert response.json()["execution_horizon"] == horizon
        body = {"checkpoint_path": "/weights/one", "prompt": "Pour water.",
                "request_id": "horizon-start-001", "execution_horizon": 5}
        response = http.post("/api/inference/start", json=body)
        assert response.status_code == 200, response.text
        assert commands[-2:] == [
            ("inference.test", "/settings", {"execution_horizon": 5}),
            ("inference.test", "/instruction", {"instruction": "Pour water."}),
        ]
        assert states["inference.test"]["execution_horizon"] == 5
        assert app.state.inference.policy_process is None


@pytest.mark.parametrize("busy", [{"running": True}, {"control_pending": True},
                                  {"rlt_leased": True}, {"dagger": {"mode": "human"}}])
def test_execution_horizon_cannot_change_during_active_operations(settings_factory, busy):
    app, commands, states = configured_app(settings_factory)
    states["inference.test"].update(copy.deepcopy(busy))
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert http.post("/api/inference/settings", json={"execution_horizon": 20}).status_code == 409
    assert commands == []
    assert states["inference.test"]["execution_horizon"] == 10


def test_matching_execution_horizon_is_idempotent_during_active_operations(settings_factory):
    app, commands, states = configured_app(settings_factory)
    states["inference.test"].update(running=True, execution_horizon=10)
    row = app.state.inference.set_execution_horizon(10)
    assert row["execution_horizon"] == 10
    assert commands == []


def test_stage2_ignores_normal_execution_horizon_and_enters_rlt(settings_factory):
    app, commands, states = connected_app(settings_factory)
    service = app.state.inference
    service.rlt_enabled = True
    entered = []
    service.rlt_session = SimpleNamespace(
        enabled=True,
        enter=lambda body: entered.append(body) or {"stage2_started": True},
    )
    states["inference.test"].update(running=True, execution_horizon=25)
    body = {
        "checkpoint_path": "/weights/one",
        "prompt": "Pour water.",
        "execution_horizon": 10,
        "run_id": "run-one",
        "session_id": "42",
        "request_id": "stage2-after-warmup",
    }
    assert service.action("stage2", body) == {"stage2_started": True}
    assert entered == [body]
    assert commands == []


def test_execution_horizon_rejects_model_overflow_and_requires_auth(settings_factory):
    app, commands, _ = configured_app(settings_factory)
    with TestClient(app) as http:
        assert http.post("/api/inference/settings", json={"execution_horizon": 20}).status_code == 401
        http.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        response = http.post("/api/inference/settings", json={"execution_horizon": 51})
        assert response.status_code == 400
        assert "50" in response.text
    assert commands == []


def test_strategy_forwards_execution_horizon_to_selected_provider(settings_factory, monkeypatch):
    app, _, _ = connected_app(settings_factory)
    received = []

    def start(*args):
        received.append(args)
        return {"strategy_started": True, "execution_horizon": args[3]}

    monkeypatch.setattr(app.state.inference, "start_strategy", start)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        response = http.post("/api/inference/strategy", json={
            "checkpoint_path": "/weights/one", "prompt": "Pour water.", "execution_horizon": 25})
        assert response.status_code == 200
    assert received == [("/weights/one", "Pour water.", "continue", 25)]


def test_control_rates_defaults_validation_and_runtime_update(settings_factory):
    app, commands, states = configured_app(settings_factory)
    states["inference.test"].update(
        model_hz=30.0,
        publish_hz=200.0,
        default_model_hz=30.0,
        default_publish_hz=200.0,
        control_rates_supported=True,
    )
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        status = http.get("/api/inference/status")
        assert status.status_code == 200
        row = status.json()
        assert row["model_hz"] == 30.0
        assert row["publish_hz"] == 200.0
        assert row["default_model_hz"] == 30.0
        assert row["default_publish_hz"] == 200.0
        assert row["control_rates_supported"] is True

        # Reject invalid rates and publish_hz < model_hz
        for bad in [
            {"model_hz": 0},
            {"model_hz": 201},
            {"model_hz": True},
            {"publish_hz": 0},
            {"publish_hz": 1001},
            {"model_hz": 50, "publish_hz": 30},
            {},
        ]:
            assert http.post("/api/inference/settings", json=bad).status_code == 422

        # Cross-check against current publish_hz/model_hz
        resp = http.post("/api/inference/settings", json={"publish_hz": 20})
        assert resp.status_code == 400

        # Update model_hz and publish_hz via /api/inference/settings
        resp = http.post("/api/inference/settings", json={"model_hz": 32.0, "publish_hz": 192.0})
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["model_hz"] == 32.0
        assert data["publish_hz"] == 192.0
        assert commands[-1] == ("inference.test", "/settings", {
            "execution_horizon": 10, "model_hz": 32.0, "publish_hz": 192.0,
        })

        # Forward updated rates on /api/inference/start
        resp = http.post("/api/inference/start", json={
            "checkpoint_path": "/weights/one",
            "prompt": "Pick up the screw and insert it.",
            "request_id": "rates-start-001",
            "execution_horizon": 25,
            "model_hz": 31.5,
            "publish_hz": 200.0,
        })
        assert resp.status_code == 200, resp.text
        assert states["inference.test"]["execution_horizon"] == 25
        assert states["inference.test"]["model_hz"] == 31.5
        assert states["inference.test"]["publish_hz"] == 200.0


def test_control_rates_rejected_when_executor_lacks_support_or_busy(settings_factory):
    app, commands, states = configured_app(settings_factory)
    states["inference.test"].update(model_hz=30.0, publish_hz=200.0, control_rates_supported=False)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        assert http.post("/api/inference/settings", json={"model_hz": 32.0}).status_code == 409
        states["inference.test"].update(control_rates_supported=True, running=True)
        assert http.post("/api/inference/settings", json={"model_hz": 32.0}).status_code == 409
    assert commands == []
