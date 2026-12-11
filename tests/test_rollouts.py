import json
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from pipeline.client.app import create_app
from pipeline.client.rollout_providers.arx import ArxRolloutProvider
from pipeline.client.rollouts import RolloutService
from pipeline.shared.core import DomainError


class Recorder:
    def __init__(self):
        self.started = self.stopped = 0
        self.fail_start = False
        self.state = "RECORDING"
        self.error = None

    def start(self, directory, row):
        self.started += 1
        self.directory = directory
        (directory / "executor-events.jsonl").touch()
        (directory / "observations.raw").write_bytes(b"raw")
        if self.fail_start:
            raise DomainError("camera missing", 503)
        return self.status()

    def status(self):
        return {"ready": True, "state": self.state, "frames": 30,
                "counts": {"head": 30, "left_wrist": 29}, "error": self.error,
                "action_coverage": "executed_interpolation_endpoints"}

    def stop(self):
        self.stopped += 1
        if self.state != "FAILED":
            self.state = "SAVED"
        return self.status()


@pytest.fixture
def recording(settings_factory, monkeypatch):
    settings = settings_factory(capture={"rollout": {"enabled": True, "min_free_bytes": 0}})
    recorder = Recorder()
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: recorder)
    inference = SimpleNamespace(status=lambda: {"connected": True, "inference_active": True})
    service = RolloutService(settings, settings.profile(), inference)
    stops = []
    service.stop_execution = lambda backend: stops.append(backend)
    return service, recorder, stops, settings


def request(**extra):
    return {"checkpoint_path": "/weights/one", "prompt": "Put part in fixture",
            "execution_horizon": 10, "request_id": "request-one", **extra}


def execute(service, body=None, callback=None):
    return service.execute(body or request(), "enactive", "start", callback or (lambda _: {"connected": True}))


def controls(service, recorder, items):
    with (recorder.directory / "executor-events.jsonl").open("a") as stream:
        for index, (action, mode) in enumerate(items):
            stream.write(json.dumps({"event": {"kind": "control", "time": time.monotonic(),
                                               "mode": mode, "action": action, "revision": index}}) + "\n")
    service.tick()


@pytest.mark.parametrize('backend', ['phyai', 'auto'])
def test_unified_engine_keeps_exact_executor_event_coverage(recording, backend):
    service, recorder, _, _ = recording
    state = {'connected': True, 'inference_active': True, 'execution_provider': 'enactive'}
    service.inference.status = lambda: state
    service.execute(request(), backend, 'start', lambda _: state)
    controls(service, recorder, [('start', 'policy'), ('pause', 'hold')])
    service.observe(state)
    assert service.current['action_coverage'] == 'executed_interpolation_endpoints'
    assert service.current['segments']
    assert all(s['boundary_source'] != 'sampled_status_not_exact_boundary' for s in service.current['segments'])


@pytest.mark.parametrize("supported", [False, True])
def test_dagger_rtc_capability_checked_before_recording(recording, supported):
    service, recorder, _, _ = recording
    service.inference.status = lambda: {"inference_rtc": {
        "enabled": True, "mode": "training_prefix", "training_enabled": True,
        "dagger_supported": supported,
    }}
    if supported:
        row, _ = service.begin(request(), "enactive", "dagger")
        assert recorder.started == 1 and row["training_rtc"]
    else:
        with pytest.raises(DomainError, match="联用能力"):
            service.begin(request(), "enactive", "dagger")
        assert recorder.started == 0 and not service.rows


def test_recorder_ready_before_execution_and_start_failure_never_moves(recording):
    service, recorder, _, _ = recording
    recorder.fail_start = True
    called = []
    with pytest.raises(DomainError, match="camera missing"):
        execute(service, callback=lambda _: called.append("move"))
    assert called == [] and recorder.stopped == 1
    assert service.current is None
    assert list(service.rows.values())[0]["state"] == "FAILED"


def test_dagger_always_records_the_whole_session_regardless_of_auto_record(recording):
    service, recorder, _, _ = recording
    service.auto_record = False
    row = service.execute(request(), "enactive", "dagger",
                          lambda _: {"connected": True})["rollout"]
    assert row["operation"] == "dagger" and recorder.started == 1
    controls(service, recorder, [("policy", "policy"), ("human", "human"), ("policy", "policy")])
    assert row["takeovers"] == 1
    assert [s["mode"] for s in row["segments"] if s["mode"] in {"policy", "human"}] == ["policy", "human", "policy"]
    final = service.end(row["id"], "success")
    assert final["complete"] and final["assisted"] and recorder.stopped == 1


def test_dagger_samples_policy_and_human_segments_and_excludes_discards(recording):
    service, _, _, _ = recording
    row = service.execute(request(), "enactive", "dagger",
                          lambda _: {"connected": True, "dagger_active": True,
                                     "dagger": {"mode": "policy"}})["rollout"]

    def status(mode):
        return lambda: {"connected": True, "dagger_active": True, "dagger": {"mode": mode}}

    service.inference.status = status("human")
    service.tick(); service.tick()
    service.inference.status = status("policy")
    service.tick()
    assert [s["mode"] for s in row["segments"]] == ["transition", "policy", "human", "policy"]
    # Only an open human segment can be attributed to a just-discarded correction.
    service.exclude_last_human("dagger_discard")
    assert not row["segments"][-1]["training_excluded"]
    service.inference.status = status("human")
    service.tick()
    service.exclude_last_human("dagger_discard")
    assert row["segments"][-1]["training_excluded"]
    assert row["segments"][-1]["exclusion_reason"] == "dagger_discard"


def test_start_still_honors_auto_record_off(recording):
    service, recorder, _, _ = recording
    service.auto_record = False
    result = service.execute(request(), "enactive", "start", lambda _: {"connected": True})
    assert "rollout" not in result and recorder.started == 0 and service.current is None


def test_dagger_requires_a_configured_whole_session_recorder(settings_factory):
    settings = settings_factory(capture={"rollout": {"enabled": False}})
    service = RolloutService(settings, settings.profile(),
                             SimpleNamespace(status=lambda: {"connected": True}))
    called = []
    with pytest.raises(DomainError, match="整段录制尚未启用"):
        service.execute(request(), "enactive", "dagger", lambda _: called.append("start") or {})
    assert called == [] and service.current is None


def test_whole_episode_survives_two_takeovers_pause_and_discard(recording):
    service, recorder, stops, _ = recording
    seen = []
    row = execute(service, callback=lambda _: seen.append(recorder.started) or {})["rollout"]
    controls(service, recorder, [("policy", "policy"), ("human", "human"),
                                ("discard", "hold"), ("policy", "policy"),
                                ("human", "human"), ("policy", "policy"), ("hold", "hold")])
    assert seen == [1] and len(service.rows) == 1 and row["takeovers"] == 2
    humans = [s for s in row["segments"] if s["mode"] == "human"]
    assert humans[0]["training_excluded"] and not humans[1]["training_excluded"]
    assert recorder.stopped == 0 and row["state"] == "RECORDING"
    final = service.end(row["id"], "success")
    assert final["state"] == "SAVED" and final["assisted"] and final["result"] == "success"
    assert stops == ["enactive"] and recorder.stopped == 1
    assert all(s["ended_monotonic"] is not None for s in final["segments"])
    assert (recorder.directory / "observations.raw").read_bytes() == b"raw"


def test_start_retry_and_end_retry_do_not_repeat_commands(recording):
    service, recorder, stops, _ = recording
    movements = []
    def callback(_):
        return movements.append("start") or {}
    row = execute(service, callback=callback)["rollout"]
    execute(service, callback=callback)
    service.end(row["id"])
    service.end(row["id"])
    execute(service, callback=callback)
    assert movements == ["start"] and recorder.started == 1 and stops == ["enactive"]
    with pytest.raises(DomainError, match="同一开始请求"):
        execute(service, request(prompt="different"))


def test_paused_run_resumes_without_splitting_or_changing_configuration(recording):
    service, recorder, _, _ = recording
    first = execute(service)["rollout"]
    resumed = execute(service, request(request_id="resume-request"))["rollout"]
    assert resumed["id"] == first["id"] and recorder.started == 1
    movements = []
    execute(service, request(request_id="resume-request"), lambda _: movements.append("duplicate"))
    assert movements == []
    with pytest.raises(DomainError, match="配置已固定"):
        execute(service, request(request_id="new-params", execution_horizon=25))
    with pytest.raises(DomainError, match="尚未结束"):
        service.settings(False)


def test_uncertain_execution_keeps_recording_and_stop_failure_never_seals(recording):
    service, recorder, _, _ = recording
    def timeout(_):
        raise DomainError("execution reply lost", 504)
    with pytest.raises(DomainError):
        execute(service, callback=timeout)
    row = service.current
    assert row["execution_uncertain"] and row["state"] == "RECORDING"
    def failed_stop(_):
        raise DomainError("stop not confirmed", 503)
    service.stop_execution = failed_stop
    with pytest.raises(DomainError):
        service.end(row["id"])
    assert recorder.stopped == 0 and service.current["id"] == row["id"]


def test_recorder_failure_requests_stop_and_preserves_incomplete_data(recording):
    service, recorder, stops, _ = recording
    row = execute(service)["rollout"]
    recorder.state, recorder.error = "FAILED", "disk full"
    service.tick()
    assert row["state"] == "RECOVERY_REQUIRED" and stops == ["enactive"]
    service.tick()
    assert stops == ["enactive"]  # No repeated automatic robot commands.
    final = service.end(row["id"])
    assert final["state"] == "INTERRUPTED" and not final["complete"]


def test_service_restart_preserves_episode_without_resuming(recording):
    service, recorder, _, settings = recording
    row = execute(service)["rollout"]
    restarted = RolloutService(settings, settings.profile(), service.inference)
    assert restarted.current is None
    assert restarted.rows[row["id"]]["state"] == "INTERRUPTED"
    assert (recorder.directory / "STOP").exists()
    assert recorder.started == 1


def test_training_feedback_seals_without_stopping_or_restarting_training(recording):
    service, recorder, stops, _ = recording
    row = execute(service)["rollout"]
    service.end(row["id"], "success", reason="training_feedback", feedback_ack=True)
    assert stops == [] and recorder.stopped == 1
    assert row["end_boundary"] == "training_feedback_ack"


def test_get_does_not_capture_and_snapshot_does_not_share_mutable_state(recording):
    service, recorder, _, _ = recording
    assert service.snapshot()["current"] is None and recorder.started == 0
    row = execute(service)["rollout"]
    copy = service.snapshot()
    copy["current"]["segments"].clear()
    assert row["segments"]


def test_manual_drag_does_not_fabricate_action_labels(recording):
    service, recorder, _, _ = recording
    row = execute(service)["rollout"]
    controls(service, recorder, [("human", "human")])
    assert row["teacher_action_coverage"] == "measured_states_only"
    assert "action" not in row["segments"][-1]


def test_rollout_api_auth_and_archive_and_label(settings_factory, monkeypatch):
    settings = settings_factory(capture={"rollout": {"enabled": True, "min_free_bytes": 0}})
    recorder = Recorder()
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: recorder)
    app = create_app(settings, background=False)
    service = app.state.rollouts
    service.stop_execution = lambda _: None
    with TestClient(app) as http:
        assert http.get("/api/inference/rollouts").status_code == 401
        assert http.get("/assets/client-rollout.js").status_code == 200
        assert http.get("/assets/client-rollout.css").status_code == 200
        http.headers["Authorization"] = "Bearer " + settings.token
        assert http.get("/api/inference/rollouts").json()["current"] is None
        assert recorder.started == 0
        row = execute(service)["rollout"]
        base = "/api/inference/rollouts/" + row["id"]
        assert http.get(base + "/download").status_code == 409
        assert http.post(base + "/result", json={"result": "success"}).status_code == 409
        assert http.post(base + "/end", json={"result": "success"}).json()["state"] == "SAVED"
        assert http.post(base + "/result", json={"result": "failed"}).json()["result"] == "failed"
        response = http.get(base + "/download")
        assert response.status_code == 200 and response.content[:2] == b"PK"
        assert http.post(base + "/result", json={"result": "invalid"}).status_code == 422


def test_provider_rejects_unmatched_robot_profile():
    with pytest.raises(DomainError, match="Profile"):
        ArxRolloutProvider({}, {"robot_type": "other"})


def test_start_api_preflight_and_record_before_action(settings_factory, monkeypatch):
    settings = settings_factory(capture={"rollout": {"enabled": True, "min_free_bytes": 0}})
    recorder = Recorder()
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: recorder)
    app = create_app(settings, background=False)
    state = {"connected": True, "inference_active": True}
    monkeypatch.setattr(app.state.inference, "status", lambda: dict(state))
    calls = []

    def action(operation, body):
        assert recorder.started == 1
        assert "record_rollout" not in body
        calls.append(operation)
        state["inference_active"] = True
        return dict(state)

    monkeypatch.setattr(app.state.inference, "action", action)
    monkeypatch.setattr(app.state.inference, "quiesce", lambda: state.update(inference_active=False))
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        assert http.post("/api/inference/start", json=request()).status_code == 409
        assert recorder.started == 0 and calls == []
        state["inference_active"] = False
        response = http.post("/api/inference/start", json=request())
        assert response.status_code == 200
        row = response.json()["rollout"]
        assert http.post("/api/inference/start", json=request()).status_code == 200
        assert calls == ["start"]
        assert http.post("/api/inference/settings", json={"execution_horizon": 25}).status_code == 409
        assert http.post(f'/api/inference/rollouts/{row["id"]}/end', json={}).status_code == 200
        assert recorder.stopped == 1 and not state["inference_active"]


def test_recorder_failure_still_requests_stop_when_status_endpoint_fails(recording):
    service, recorder, stops, _ = recording
    execute(service)
    recorder.state, recorder.error = "FAILED", "disk full"

    def unavailable():
        raise RuntimeError("status unavailable")

    service.inference.status = unavailable
    service.tick()
    assert stops == ["enactive"] and service.current["state"] == "RECOVERY_REQUIRED"


def test_full_manifest_disk_cannot_prevent_stop(recording, monkeypatch):
    service, recorder, stops, _ = recording
    execute(service)

    def disk_full(_):
        raise OSError("No space left")

    monkeypatch.setattr(service, "_save", disk_full)
    service.tick()
    assert stops == ["enactive"] and service.current["state"] == "RECOVERY_REQUIRED"


def test_operator_dataset_name_is_fixed_for_the_whole_rollout(recording):
    service, _, _, _ = recording
    execute(service, request(dataset_name="  Pick bracket 4  "))
    row = service.rows[service.current["id"]]
    assert row["dataset_name"] == "Pick bracket 4"
    with pytest.raises(DomainError, match="Rollout 参数"):
        execute(service, request(dataset_name="Other name"))


def test_blank_dataset_name_keeps_automatic_rollout_naming(recording):
    service, _, _, _ = recording
    execute(service, request(dataset_name="   "))
    assert service.rows[service.current["id"]]["dataset_name"] is None


def test_discard_persists_intent_before_finish_and_never_publishes(recording):
    service, recorder, stops, settings = recording
    row = service.execute(request(), "enactive", "dagger", lambda _: {})["rollout"]
    service.publication = SimpleNamespace(enabled=True)
    def finish():
        persisted = json.loads((service.root / row["id"] / "manifest.json").read_text())
        assert persisted["discard_requested"] and persisted["upload_state"] == "CANCELLED"
        assert recorder.stopped == 0
    service.discard(row["id"], finish)
    assert row["state"] == "DISCARDED" and row["upload_state"] == "CANCELLED"
    assert row["conversion_state"] == "CANCELLED" and row["result"] == "aborted"
    assert recorder.stopped == 1 and stops == ["enactive"] and service.current is None
    service.discard(row["id"], lambda: pytest.fail("repeat finish"))
    restarted = RolloutService(settings, settings.profile(), service.inference)
    assert restarted.get(row["id"])["state"] == "DISCARDED"
    assert (recorder.directory / "observations.raw").is_file()


@pytest.mark.parametrize("failure", ["finish", "quiesce", "recorder"])
def test_discard_failure_keeps_recording_and_upload_cancellation(recording, failure):
    service, recorder, _, settings = recording
    row = service.execute(request(), "enactive", "dagger", lambda _: {})["rollout"]
    def failed(*args):
        raise DomainError("stop unavailable", 503)
    finish = failed if failure == "finish" else lambda: None
    if failure == "quiesce":
        service.stop_execution = failed
    if failure == "recorder":
        recorder.stop = failed
    with pytest.raises(DomainError, match="stop unavailable"):
        service.discard(row["id"], finish)
    assert service.current is row and row["state"] == "RECOVERY_REQUIRED"
    assert row["upload_state"] == "CANCELLED" and row["discard_requested"]
    with pytest.raises(DomainError, match="已请求丢弃"):
        service.execute(request(request_id="new-request"), "enactive", "dagger", lambda _: {})
    restarted = RolloutService(settings, settings.profile(), service.inference)
    assert restarted.get(row["id"])["discard_requested"]
    assert restarted.get(row["id"])["upload_state"] == "CANCELLED"


@pytest.mark.parametrize("mode", ["policy", "human", "hold"])
@pytest.mark.parametrize("explicit", [False, True])
def test_discard_session_api_checks_owner_and_finishes_any_control_mode(settings_factory, monkeypatch, mode, explicit):
    settings = settings_factory(capture={"rollout": {"enabled": True, "min_free_bytes": 0}})
    recorder = Recorder()
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: recorder)
    app = create_app(settings, background=False)
    rollouts = app.state.rollouts
    state = {"dagger_active": True, "dagger": {"session_id": "owner", "mode": mode}}
    monkeypatch.setattr(app.state.inference, "dagger_handoff_status", lambda: dict(state))
    calls = []
    def handoff(body):
        assert rollouts.current["discard_requested"]
        calls.append(body["action"])
        state["dagger_active"] = False
        return dict(state)
    monkeypatch.setattr(app.state.inference, "dagger_handoff", handoff)
    rollouts.stop_execution = lambda _: None
    row = rollouts.execute(request(), "enactive", "dagger", lambda _: dict(state))["rollout"]
    body = {"action": "discard_session", "session_id": "owner", "request_id": "discard-whole"}
    with TestClient(app) as http:
        assert http.post("/api/inference/dagger/control", json=body).status_code == 401
        http.headers["Authorization"] = "Bearer " + settings.token
        assert http.post("/api/inference/dagger/control", json={**body, "session_id": "stale"}).status_code == 409
        assert http.post("/api/inference/dagger/control", json={**body, "run_id": "rlt"}).status_code == 409
        assert not row.get("discard_requested") and calls == []
        if explicit:
            body["rollout_id"] = row["id"]
        response = http.post("/api/inference/dagger/control", json=body)
        assert response.status_code == 200, response.text
        assert response.json()["rollout"]["state"] == "DISCARDED"
        assert calls == ["finish"] and recorder.stopped == 1
        assert http.post("/api/inference/dagger/control", json=body).status_code == 200
        assert calls == ["finish"]


@pytest.mark.parametrize("ok", [True, False])
def test_dagger_finish_waits_for_executor_ack_without_capture_history_lock(monkeypatch, ok):
    from pipeline.client.inference import InferenceService
    service = InferenceService.__new__(InferenceService)
    service.urls = {"dagger": "http://executor.test"}
    service.mode = "dagger"
    states = iter([
        {"dagger_active": True, "dagger_controls": ["finish"],
         "dagger": {"session_id": "owner", "mode": "human"}},
        {"dagger_active": False, "running": False, "control_pending": False,
         "dagger": {"session_id": "owner", "mode": "hold"},
         "last_control_result": {"revision": 7, "ok": ok}},
        {"dagger_active": False, "dagger": {"session_id": "owner", "mode": "hold"}},
    ])
    service._state = lambda _: next(states)
    def call(method, url, body):
        assert body["action"] == "dagger:finish"
        return {"ok": True, "control_revision": 7}
    service.call = call
    if ok:
        assert service.dagger_handoff({"action": "finish", "session_id": "owner",
                                       "request_id": "discard-all"})["dagger_active"] is False
        assert service.mode == "inference"
    else:
        with pytest.raises(DomainError, match="未能确认"):
            service.dagger_handoff({"action": "finish", "session_id": "owner",
                                    "request_id": "discard-all"})


def test_discard_session_lost_finish_reply_is_retryable_without_upload(settings_factory, monkeypatch):
    settings = settings_factory(capture={"rollout": {"enabled": True, "min_free_bytes": 0}})
    recorder = Recorder()
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: recorder)
    app = create_app(settings, background=False)
    rollouts = app.state.rollouts
    state = {"dagger_active": True, "dagger": {"session_id": "owner", "mode": "human"}}
    monkeypatch.setattr(app.state.inference, "dagger_handoff_status", lambda: dict(state))
    def lost_reply(body):
        state["dagger_active"] = False
        state["dagger"]["mode"] = "hold"
        raise DomainError("finish reply lost", 504)
    monkeypatch.setattr(app.state.inference, "dagger_handoff", lost_reply)
    rollouts.stop_execution = lambda _: None
    row = rollouts.execute(request(), "enactive", "dagger", lambda _: dict(state))["rollout"]
    body = {"action": "discard_session", "session_id": "owner", "request_id": "discard-retry"}
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        assert http.post("/api/inference/dagger/control", json=body).status_code == 504
        assert row["discard_requested"] and row["upload_state"] == "CANCELLED"
        assert recorder.stopped == 0 and rollouts.current is row
        response = http.post("/api/inference/dagger/control", json=body)
        assert response.status_code == 200, response.text
        assert response.json()["rollout"]["state"] == "DISCARDED"
        assert recorder.stopped == 1


@pytest.mark.parametrize("failure", ["stale_binding", "executor_offline", "stale_browser"])
def test_explicit_discard_cancels_before_session_or_status_failure(settings_factory, monkeypatch, failure):
    settings = settings_factory(capture={"rollout": {"enabled": True, "min_free_bytes": 0}})
    recorder = Recorder()
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: recorder)
    app = create_app(settings, background=False)
    rollouts = app.state.rollouts
    state = {"dagger_active": True, "dagger": {"session_id": "new-owner", "mode": "policy"}}
    row = rollouts.execute(request(), "enactive", "dagger", lambda _: {
        "dagger": {"session_id": "old-owner"}})["rollout"]
    def status():
        if failure == "executor_offline":
            raise DomainError("executor offline", 503)
        return state
    monkeypatch.setattr(app.state.inference, "dagger_handoff_status", status)
    monkeypatch.setattr(app.state.inference, "dagger_handoff", lambda _: pytest.fail("unrelated owner stopped"))
    rollouts.stop_execution = lambda _: None
    body = {"action": "discard_session", "session_id": "old-browser" if failure == "stale_browser" else "new-owner",
            "rollout_id": row["id"], "request_id": "discard-explicit"}
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        assert http.post("/api/inference/dagger/control", json=body).status_code in {409, 503}
        persisted = json.loads((rollouts.root / row["id"] / "manifest.json").read_text())
        assert persisted["discard_requested"] and persisted["upload_state"] == "CANCELLED"
        # Even a later normal end cannot turn a failed stop into an upload.
        rollouts.end(row["id"])
        assert row["state"] == "DISCARDED" and row["conversion_state"] == "CANCELLED"


def test_explicit_discard_rejects_other_rollout_and_backend(settings_factory, monkeypatch):
    settings = settings_factory(capture={"rollout": {"enabled": True, "min_free_bytes": 0}})
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: Recorder())
    app = create_app(settings, background=False)
    rollouts = app.state.rollouts
    row = rollouts.execute(request(), "enactive", "dagger", lambda _: {})["rollout"]
    body = {"action": "discard_session", "session_id": "owner", "rollout_id": row["id"], "request_id": "discard-other"}
    with TestClient(app, headers={"Authorization": "Bearer " + settings.token}) as http:
        assert http.post("/api/inference/dagger/control?backend=phyai", json=body).status_code == 409
        assert not row.get("discard_requested")
        assert http.post("/api/inference/dagger/control", json={**body, "rollout_id": "0" * 32}).status_code == 404
        assert not row.get("discard_requested")


def test_async_start_through_api_binds_new_owner_then_discards_without_publication(settings_factory, monkeypatch):
    import httpx
    from test_inference_workspace import connected_app
    def configured(**kwargs):
        kwargs["capture"]["rollout"] = {"enabled": True, "min_free_bytes": 0}
        return settings_factory(**kwargs)
    recorder = Recorder()
    monkeypatch.setattr("pipeline.client.rollouts.create_provider", lambda *a: recorder)
    app, _, _ = connected_app(configured)
    service, rollouts = app.state.inference, app.state.rollouts
    native = service.http
    state = {"dagger_controls": ["finish"], "dagger_active": False, "running": False,
             "dagger": {"session_id": "old-owner", "mode": "hold"}}
    polls, actions = [], []
    def request_native(method, url, **kwargs):
        if not url.startswith("http://dagger.test"):
            return native.request(method, url, **kwargs)
        if method == "GET":
            if polls:
                state.update(polls.pop(0))
            return httpx.Response(200, json=state)
        body = kwargs["json"]
        actions.append(body["action"])
        if body["action"] == "dagger:start":
            # First read after the receipt still has the previous recorder ID.
            polls.extend([{"control_pending": True},
                          {"control_pending": False, "dagger_active": True, "running": True,
                           "dagger": {"session_id": "new-owner", "mode": "policy"},
                           "last_control_result": {"revision": 17, "ok": True}}])
            return httpx.Response(200, json={"ok": True, "control_revision": 17})
        assert body["action"] == "dagger:finish" and body["session_id"] == "new-owner"
        assert rollouts.current["discard_requested"]
        state.update(control_pending=False, dagger_active=False, running=False,
                     dagger={"session_id": "new-owner", "mode": "hold"},
                     last_control_result={"revision": 18, "ok": True})
        return httpx.Response(200, json={"ok": True, "control_revision": 18})
    service.http = SimpleNamespace(request=request_native, get=native.get, close=native.close)
    with TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token}) as http:
        response = http.post("/api/inference/dagger", json=request())
        assert response.status_code == 200, response.text
        row = response.json()["rollout"]
        assert row["dagger_session_id"] == "new-owner" and row["dagger_start_revision"] == 17
        response = http.post("/api/inference/dagger/control", json={
            "action": "discard_session", "rollout_id": row["id"], "session_id": "new-owner", "request_id": "async-discard"})
        assert response.status_code == 200, response.text
        assert response.json()["rollout"]["state"] == "DISCARDED"
        assert response.json()["rollout"]["upload_state"] == "CANCELLED"
        assert recorder.stopped == 1 and actions == ["dagger:start", "dagger:finish"]
        app.state.rollout_publication.tick()
        assert app.state.service.store.all("capture") == []
