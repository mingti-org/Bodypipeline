import threading
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app

from pipeline.client.arm_controls import ArmControlService
from pipeline.shared.core import DomainError, Store


@pytest.fixture
def arm(tmp_path):
    calls = []
    store = Store(tmp_path / "state")
    mode = {"mode": "capture"}
    runtime = {"connected": True, "arm_prepare_supported": True, "arm_state": "other"}
    adapter = SimpleNamespace(
        joints=lambda: {"ready": True}, enable=lambda: None, reset=lambda: None
    )

    def enable():
        calls.append(("enable", mode["mode"]))
        return {"enabled": True, "message": "enabled"}

    def reset():
        calls.append(("reset", mode["mode"]))
        for row in store.all("capture"):
            row["state"] = "SAVED"
            store.put("capture", row["id"], row)
        return {"resetting": True, "message": "reset submitted"}

    def create_and_start(body):
        calls.append(("capture_wait", body))
        row = {
            **body,
            "id": "restored",
            "state": "STARTING",
            "start_pending": True,
            "frames": 0,
        }
        store.put("capture", row["id"], row)
        return row

    capture = SimpleNamespace(
        store=store,
        adapter=adapter,
        enable_arm=enable,
        reset_arm=reset,
        create_and_start=create_and_start,
    )

    def switch(value):
        calls.append(("mode", value))
        mode["mode"] = value
        for row in store.all("capture"):
            if row["state"] == "STARTING":
                row["state"] = "DISCARDED"
                store.put("capture", row["id"], row)
        return dict(mode)

    modes = SimpleNamespace(
        enabled=True,
        status=lambda: {**mode, "supported_modes": ["capture", "inference", "replay"]},
        switch=switch,
    )

    def control(action):
        assert mode["mode"] == "inference"
        calls.append(("prepare", mode["mode"]))
        runtime["arm_state"] = "prepared"
        return dict(runtime)

    inference = SimpleNamespace(
        status=lambda: dict(runtime),
        control=control,
        quiesce=lambda: calls.append(("quiesce",)),
        invalidate_preparation=lambda: calls.append(("invalidate",)),
    )
    replay = SimpleNamespace(row={"state": "IDLE"})
    rollouts = SimpleNamespace(current=None, lock=threading.RLock())
    service = ArmControlService(capture, inference, replay, modes, rollouts)
    return SimpleNamespace(
        service=service,
        capture=capture,
        inference=inference,
        replay=replay,
        rollouts=rollouts,
        mode=mode,
        runtime=runtime,
        calls=calls,
    )


@pytest.mark.parametrize("mode", ["capture", "replay", "inference"])
def test_enable_is_same_device_only_action_in_every_mode(arm, mode):
    arm.mode["mode"] = mode
    row = arm.service.run(
        "enable", {"request_id": "same-control", "expected_mode": mode}
    )
    assert row["enabled"] and arm.mode["mode"] == mode
    assert arm.calls == [("quiesce",), ("invalidate",), ("enable", mode)]
    assert arm.capture.store.all("capture") == []


@pytest.mark.parametrize("mode", ["capture", "replay", "inference"])
def test_prepare_restores_actual_mode_without_enabling_or_starting_capture(arm, mode):
    arm.mode["mode"] = mode
    row = arm.service.run(
        "prepare", {"request_id": "prepare-shared", "expected_mode": mode}
    )
    assert row["prepared"] and arm.mode["mode"] == mode
    assert ("prepare", "inference") in arm.calls
    assert not any(c[0] in {"enable", "capture_wait", "reset"} for c in arm.calls)
    expected = [] if mode == "inference" else [("mode", "inference"), ("mode", mode)]
    assert [c for c in arm.calls if c[0] == "mode"] == expected


def test_preparation_restores_only_an_existing_empty_capture_wait(arm):
    arm.capture.store.put(
        "capture",
        "old",
        {
            "id": "old",
            "state": "STARTING",
            "start_pending": True,
            "task_name": "assembly",
            "dataset_name": "assembly-operator",
            "collector_name": "operator",
            "instruction": "assemble",
            "data_path": "/data/assembly",
            "continuous": True,
            "frames": 0,
        },
    )
    result = arm.service.run("prepare", {"request_id": "restore-wait"})
    assert result["capture"]["start_pending"] and result["capture"]["frames"] == 0
    assert result["capture"]["dataset_name"] == "assembly"
    assert result["capture"]["collector_name"] == "operator"
    assert result["capture"]["data_path"] == "/data/assembly"
    assert [c[0] for c in arm.calls] == ["mode", "prepare", "mode", "capture_wait"]


def test_failed_preparation_never_releases_control_or_rearms_capture(arm):
    arm.inference.control = lambda action: {
        "preparing": False,
        "arm_state": "other",
        "message": "prepare failed",
    }
    with pytest.raises(DomainError, match="prepare failed"):
        arm.service.run("prepare")
    assert arm.mode["mode"] == "inference"
    assert arm.service.operation is None
    assert arm.service.last_operation["state"] == "FAILED"
    assert arm.calls == [("mode", "inference")]


def test_reset_preserves_mode_and_uses_existing_capture_reset(arm):
    arm.capture.store.put(
        "capture", "recording", {"id": "recording", "state": "RECORDING"}
    )
    assert not arm.service.status()["actions"]["enable"]["enabled"]
    assert not arm.service.status()["actions"]["prepare"]["enabled"]
    assert arm.service.status()["actions"]["reset"]["enabled"]
    assert arm.service.run("reset")["resetting"]
    assert arm.mode["mode"] == "capture"
    assert arm.calls == [("quiesce",), ("invalidate",), ("reset", "capture")]
    assert arm.capture.store.get("capture", "recording")["state"] == "SAVED"


@pytest.mark.parametrize(
    "field",
    [
        "inference_active",
        "dagger_active",
        "stage2_active",
        "preparing",
        "arm_controls_blocked",
        "arm_operation",
    ],
)
def test_busy_runtime_cannot_be_bypassed_from_another_workspace(arm, field):
    arm.runtime[field] = True
    for action in ["enable", "prepare", "reset"]:
        assert not arm.service.status()["actions"][action]["enabled"]
        with pytest.raises(DomainError):
            arm.service.run(action)
    assert arm.calls == []


@pytest.mark.parametrize("owner", ["rollout", "replay"])
def test_rollout_and_replay_ownership_block_shared_controls(arm, owner):
    if owner == "rollout":
        arm.rollouts.current = {"id": "running"}
    else:
        arm.replay.row["state"] = "RUNNING"
    assert not any(s["enabled"] for s in arm.service.status()["actions"].values())
    with pytest.raises(DomainError):
        arm.service.run("prepare")
    assert arm.calls == []


def test_stale_mode_and_request_reuse_never_send_new_motion(arm):
    with pytest.raises(DomainError, match="模式已"):
        arm.service.run("enable", {"expected_mode": "replay"})
    assert arm.calls == []
    arm.service.run("enable", {"request_id": "retry-safe", "expected_mode": "capture"})
    assert arm.service.run(
        "enable", {"request_id": "retry-safe", "expected_mode": "capture"}
    )["duplicate"]
    with pytest.raises(DomainError):
        arm.service.run(
            "reset", {"request_id": "retry-safe", "expected_mode": "capture"}
        )
    assert len([c for c in arm.calls if c[0] == "enable"]) == 1


def test_sync_button_recovers_a_stale_cobot_control_mode(arm):
    restarted = False
    cleared_activity = []

    def connected():
        if not restarted:
            return {
                "mode": None,
                "supported_modes": ["capture", "inference"],
                "switching": False,
                "error": "Cobot 同步服务未连接或状态已过期。",
            }
        return {
            "mode": None,
            "phase": "idle",
            "supported_modes": ["capture", "inference"],
            "switching": False,
        }

    def restart():
        nonlocal restarted
        restarted = True
        arm.calls.append(("sync_start",))

    arm.service.modes.status = connected
    arm.service._restart_sync_service = restart
    arm.inference.remember_activity = lambda backend, value: cleared_activity.append(
        (backend, value)
    )
    status = arm.service.status()
    assert status["actions"]["sync"]["enabled"]
    assert not status["actions"]["enable"]["enabled"]
    assert not status["actions"]["prepare"]["enabled"]
    result = arm.service.start_sync()
    assert result["mode"]["phase"] == "idle"
    assert arm.calls == [("sync_start",)]
    assert cleared_activity == [("enactive", False)]


def test_sync_button_clears_stale_activity_when_control_mode_is_already_idle(arm):
    arm.service.modes.status = lambda: {
        "mode": None,
        "phase": "idle",
        "supported_modes": ["capture", "inference"],
        "switching": False,
    }
    arm.runtime.update(inference_active=True, activity_uncertain=True)
    cleared_activity = []
    arm.inference.remember_activity = lambda backend, value: cleared_activity.append(
        (backend, value)
    )

    status = arm.service.status()
    assert status["actions"]["sync"]["enabled"]
    assert not status["actions"]["enable"]["enabled"]

    result = arm.service.start_sync()
    assert result["message"] == "Cobot 同步服务已连接。"
    assert cleared_activity == [("enactive", False)]
    assert arm.calls == []


def test_shared_status_remains_available_and_parallel_commands_are_rejected(arm):
    entered, release = threading.Event(), threading.Event()
    original = arm.capture.enable_arm

    def enable():
        entered.set()
        assert release.wait(3)
        return original()

    arm.capture.enable_arm = enable
    thread = threading.Thread(target=lambda: arm.service.run("enable"))
    thread.start()
    try:
        assert entered.wait(2)
        status = arm.service.status()
        assert status["operation"]["phase"] == "enabling"
        assert not any(a["enabled"] for a in status["actions"].values())
        with pytest.raises(DomainError, match="公共控制"):
            arm.service.run("reset")
        with pytest.raises(DomainError):
            arm.service.require_idle()
    finally:
        release.set()
        thread.join(3)
    assert not thread.is_alive() and arm.service.operation is None


def test_shared_api_auth_and_public_assets(settings_factory):
    app, _, _ = connected_app(settings_factory)
    with TestClient(app) as http:
        assert http.get("/api/arm/status").status_code == 401
        assert http.post("/api/arm/sync").status_code == 401
        assert http.post("/api/arm/prepare", json={}).status_code == 401
        assert http.get("/assets/client-robot-controls.js").status_code == 200
        assert http.get("/assets/client-robot-controls.css").status_code == 200
        http.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        assert http.get("/api/arm/status").status_code == 200
        assert (
            http.post("/api/arm/enable", json={"expected_mode": "invalid"}).status_code
            == 422
        )
        html = http.get("/").text
        controls = http.get("/assets/client-robot-controls.js").text
        assert 'id="robot-sync"' in html
        assert "/api/arm/sync" in controls


def test_sync_api_only_starts_the_sync_service(settings_factory, monkeypatch):
    app, _, _ = connected_app(settings_factory)
    calls = []
    monkeypatch.setattr(
        app.state.arm_controls,
        "start_sync",
        lambda: calls.append("sync")
        or {"message": "Cobot 同步服务已启动。", "mode": {"mode": "capture"}},
    )
    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        response = http.post("/api/arm/sync")
        assert response.status_code == 200
        assert response.json()["mode"]["mode"] == "capture"
    assert calls == ["sync"]


def test_capture_only_deployment_never_contacts_default_inference_service(
    settings_factory, monkeypatch
):
    from pipeline.client.app import create_app

    app = create_app(settings_factory(), background=False)

    def forbidden(*args, **kwargs):
        raise AssertionError("An unconfigured inference endpoint must not be contacted")

    monkeypatch.setattr(app.state.inference.http, "request", forbidden)
    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        state = http.get("/api/arm/status").json()
        assert state["actions"]["enable"]["enabled"]
        assert not state["actions"]["prepare"]["enabled"]
        assert http.post("/api/arm/enable", json={}).status_code == 200
        assert app.state.service.store.all("capture") == []


def test_emergency_pause_is_not_blocked_by_a_reserved_shared_arm_operation(
    settings_factory,
):
    app, commands, _ = connected_app(settings_factory)
    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        arms = app.state.arm_controls
        arms.operation = {"id": "reserved", "phase": "checking"}
        arms.owner = -1
        try:
            assert http.post("/api/inference/pause").status_code == 200
            assert commands[-1][2]["action"] == "pause"
            response = http.post(
                "/api/inference/start",
                json={
                    "checkpoint_path": "/weights/one",
                    "prompt": "test",
                    "request_id": "blocked-start",
                },
            )
            assert response.status_code == 409
        finally:
            arms.operation = arms.owner = None


def test_pause_delivery_does_not_wait_for_preparation_transaction_lock(
    settings_factory,
):
    import time

    app, commands, _ = connected_app(settings_factory)
    locked, release = threading.Event(), threading.Event()

    def hold_transaction():
        with app.state.rollouts.lock:
            locked.set()
            release.wait(3)

    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        thread = threading.Thread(target=hold_transaction)
        thread.start()
        try:
            assert locked.wait(1)
            started = time.monotonic()
            assert http.post("/api/inference/pause").status_code == 200
            assert time.monotonic() - started < 1
            assert commands[-1][2]["action"] == "pause"
        finally:
            release.set()
            thread.join(3)


def test_prepared_pose_start_reacquires_policy_gate_after_mode_round_trip(
    settings_factory, monkeypatch
):
    app, _, states = connected_app(settings_factory)
    provider = app.state.inference
    app.state.service.control_modes.enabled = True
    app.state.service.adapter.control_mode = "inference"
    provider.config["prepare_pose"] = [0.0] * 14
    monkeypatch.setattr(
        provider, "_arm_snapshot", lambda: {"state": "prepared", "ready": True}
    )
    order = []
    monkeypatch.setattr(
        app.state.service.adapter,
        "remember_fold",
        lambda: order.append("authorize") or {},
    )
    original = provider.call

    def call(method, url, body=None):
        if method == "POST" and url.endswith("/instruction"):
            order.append("start")
        return original(method, url, body)

    monkeypatch.setattr(provider, "call", call)
    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        result = http.post(
            "/api/inference/start",
            json={
                "checkpoint_path": "/weights/one",
                "prompt": "Put part in fixture",
                "request_id": "reacquire-gate",
            },
        )
        assert result.status_code == 200, result.text
    assert order == ["authorize", "start"]


def test_prepare_at_target_reopens_gate_without_sending_another_pose(
    settings_factory, monkeypatch
):
    app, commands, _ = connected_app(settings_factory)
    provider = app.state.inference
    app.state.service.control_modes.enabled = True
    app.state.service.adapter.control_mode = "inference"
    monkeypatch.setattr(
        provider, "_arm_snapshot", lambda: {"state": "prepared", "ready": True}
    )
    authorized = []
    monkeypatch.setattr(
        app.state.service.adapter,
        "remember_fold",
        lambda: authorized.append(True) or {},
    )
    result = provider.control("prepare")
    assert result["robot_enabled"] and authorized == [True]
    assert not any(
        body.get("action") in ["robot_enable", "episode_reset"]
        for _, _, body in commands
    )
