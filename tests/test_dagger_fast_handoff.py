import threading
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import correction_app

from pipeline.client.external_recording import ExternalRecordingService
from pipeline.shared.core import DomainError, Store


def test_takeover_bypasses_capture_history_and_rollout_locks(
    settings_factory, monkeypatch
):
    app, commands, states = correction_app(settings_factory)
    native = states["dagger.test"]
    native.update(dagger_active=True, running=True)
    native["dagger"]["mode"] = "policy"
    entered, release = threading.Event(), threading.Event()

    def history_work():
        with app.state.service.lock, app.state.rollouts.lock:
            entered.set()
            release.wait(3)

    def forbidden(*args, **kwargs):
        pytest.fail("handoff must not synchronize archive/model history")

    monkeypatch.setattr(app.state.service, "sync_continuous", forbidden)
    monkeypatch.setattr(app.state.inference, "status", forbidden)
    thread = threading.Thread(target=history_work)
    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        thread.start()
        try:
            assert entered.wait(1)
            started = time.monotonic()
            response = http.post(
                "/api/inference/dagger/control",
                json={
                    "action": "takeover",
                    "session_id": "correction-session",
                    "request_id": "fast-handoff-1",
                },
            )
            assert response.status_code == 200, response.text
            assert time.monotonic() - started < 0.5
            assert commands[-1][2]["action"] == "dagger:takeover"
            assert http.get("/api/inference/dagger/status").status_code == 200
        finally:
            release.set()
            thread.join(3)


def test_fast_handoff_rejects_stale_owner_pending_and_rlt_lease(settings_factory):
    app, commands, states = correction_app(settings_factory)
    native = states["dagger.test"]
    native.update(dagger_active=True)
    with TestClient(
        app, headers={"Authorization": "Bearer " + app.state.service.settings.token}
    ) as http:
        body = {
            "action": "takeover",
            "session_id": "correction-session",
            "request_id": "reject-handoff",
        }
        assert (
            http.post(
                "/api/inference/dagger/control", json={**body, "session_id": "stale"}
            ).status_code
            == 409
        )
        native["rlt_leased"] = True
        assert http.post("/api/inference/dagger/control", json=body).status_code == 409
        native["rlt_leased"] = False
        native["control_pending"] = True
        assert http.post("/api/inference/dagger/control", json=body).status_code == 409
        assert commands == []


def test_fast_handoff_status_requires_auth(settings_factory):
    app, _, _ = correction_app(settings_factory)
    with TestClient(app) as http:
        assert http.get("/api/inference/dagger/status").status_code == 401


def test_recording_end_returns_after_boundary_ack_without_global_sync(tmp_path):
    store = Store(tmp_path / "state")
    store.put(
        "capture",
        "capture-one",
        {"id": "capture-one", "state": "RECORDING", "frames": 3},
    )
    store.put(
        "dagger_episode",
        "segment-one",
        {
            "id": "segment-one",
            "capture_id": "capture-one",
            "local_recording": True,
            "source": {"session_id": "owner"},
        },
    )
    calls = []

    def boundary(session, owner, **kwargs):
        calls.append((session, owner, kwargs))
        return {
            "session_id": session,
            "external_owner": owner,
            "boundary_closed": True,
            "frames": 4,
        }

    capture = SimpleNamespace(
        store=store,
        lock=threading.RLock(),
        adapter=SimpleNamespace(external_recording=boundary),
        save=lambda row: store.put("capture", row["id"], row),
    )
    service = ExternalRecordingService(
        SimpleNamespace(capture={"external_recording_enabled": True}), capture, None
    )
    service.sync = lambda: pytest.fail(
        "archive sync must run in background, not handoff"
    )
    result = service.end("segment-one", "owner", keep=True)
    assert result["boundary_closed"] and result["keep"]
    assert store.get("capture", "capture-one")["state"] == "STOPPING"
    assert calls[0][2] == {"stop": True, "discard": False}


def test_recording_end_never_claims_success_without_boundary_ack(tmp_path):
    store = Store(tmp_path / "state")
    store.put(
        "capture",
        "capture-one",
        {"id": "capture-one", "state": "RECORDING", "frames": 3},
    )
    store.put(
        "dagger_episode",
        "segment-one",
        {
            "id": "segment-one",
            "capture_id": "capture-one",
            "local_recording": True,
            "source": {"session_id": "owner"},
        },
    )
    capture = SimpleNamespace(
        store=store,
        lock=threading.RLock(),
        adapter=SimpleNamespace(
            external_recording=lambda *args, **kwargs: {
                "session_id": "capture-one",
                "external_owner": "owner",
                "boundary_closed": False,
            }
        ),
        save=lambda row: store.put("capture", row["id"], row),
    )
    service = ExternalRecordingService(
        SimpleNamespace(capture={"external_recording_enabled": True}), capture, None
    )
    with pytest.raises(DomainError, match="不能恢复策略"):
        service.end("segment-one", "owner", keep=True)


def test_recording_priority_yields_background_history_and_keeps_guards(
    settings_factory,
):
    from pipeline.client.service import CaptureService

    service = CaptureService(settings_factory())
    try:
        with service.prioritize_recording_boundary():
            assert service.control_priority.is_set()
            with service.prioritize_recording_boundary():
                assert service.priority_count == 2
            assert service.control_priority.is_set()
            # If processed, this nonexistent malformed session would fail.
            service._sync_conversion_status(
                {"conversion_sessions": [{"not_a_session": True}]}
            )
        assert not service.control_priority.is_set() and service.priority_count == 0
    finally:
        service.adapter.close()


def test_router_handoff_reserves_backend_without_taking_capture_lock():
    from pipeline.client.inference_backends import InferenceBackends

    router = InferenceBackends.__new__(InferenceBackends)
    router.lock = threading.RLock()
    router.operation = None
    router.selected = "enactive"
    called = []

    def handoff(body):
        assert router.operation == "dagger_handoff"
        called.append(body)
        return {"dagger_active": True}

    router.providers = {"enactive": SimpleNamespace(dagger_handoff=handoff)}
    result = router.handoff({"action": "takeover"}, expected="enactive")
    assert (
        result["backend"] == "enactive"
        and router.operation is None
        and len(called) == 1
    )
    with pytest.raises(DomainError):
        router.handoff({"action": "takeover"}, expected="phyai")
    router.operation = "start_strategy"
    with pytest.raises(DomainError):
        router.handoff({"action": "takeover"}, expected="enactive")
