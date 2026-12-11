import json
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from pipeline.client.app import create_app
from pipeline.client.inference_trace import InferenceTraceService
from pipeline.client.trace_sources.enactive_arx import EnactiveArxJournal


def profile():
    row = json.loads(Path("configs/arx-x5-direct-teaching.json").read_text())
    row["robot_type"] = "ARX_X5"
    return row


def config(tmp_path):
    return {
        "enabled": True,
        "provider": "enactive_arx_journal",
        "dashboard_url": "http://observer.test",
        "allowed_roots": [str(tmp_path)],
    }


def command(step=0, revision=1, stamp=10):
    return {
        "kind": "action_executed",
        "revision": revision,
        "step": step,
        "time": stamp + 0.04,
        "target": [1.0] * 14,
        "execution": {
            "executed_steps": 1,
            "published_commands": 6,
            "started_at": stamp,
            "completed_at": stamp + 0.04,
            "last_joint_target": [1.0] * 14,
            "command_start": [0.5] * 14,
            "feedback_trace": [
                {
                    "target_index": 0,
                    "positions": [0.6] * 14,
                    "timestamps": {"left": stamp - 0.01, "right": stamp - 0.01},
                },
                {
                    "target_index": 1,
                    "positions": [0.9] * 14,
                    "timestamps": {"left": stamp + 0.03, "right": stamp + 0.032},
                },
            ],
        },
    }


def prediction(revision=1):
    return {
        "kind": "student_prediction",
        "revision": revision,
        "step": 0,
        "time": 9.9,
        "request_elapsed_s": 0.2,
        "input_proprio_state": [0.4] * 14,
    }


def context(offset, path="/tmp/events.jsonl"):
    return {
        "source_id": "fixture",
        "generation": 1,
        "path": path,
        "offset": 0,
        "event_offset": offset,
        "next_offset": offset + 1,
    }


def service(settings_factory, tmp_path):
    return InferenceTraceService(
        settings_factory(capture={"inference_trace": config(tmp_path)}), profile()
    )


def test_pairing_uses_post_execution_feedback_and_does_not_claim_arrival_latency():
    sample = EnactiveArxJournal.sample(
        command(), {"state": [0.4] * 14, "id": "input-1", "elapsed_ms": 200}
    )
    assert sample["policy_state"] == [0.4] * 14
    assert sample["command_state"] == [1.0] * 14
    assert sample["measured_state"] == [0.9] * 14
    assert sample["error"] == pytest.approx([-0.1] * 14)
    assert sample["feedback_age_ms"] == pytest.approx(10)
    assert sample["execution_ms"] == pytest.approx(40)
    assert sample["arrival_latency_ms"] is None
    assert sample["policy_input_timestamp"] is None


@pytest.mark.parametrize("timestamp", [9.0, 10.0, 10.1, float("nan"), None])
def test_stale_or_future_arm_feedback_is_missing_not_zero(timestamp):
    event = command()
    event["execution"]["feedback_trace"][-1]["timestamps"]["left"] = timestamp
    sample = EnactiveArxJournal.sample(event, None)
    assert sample["measured_state"][:7] == [None] * 7
    assert sample["error"][:7] == [None] * 7
    assert sample["measured_state"][7:] == [0.9] * 7
    assert sample["policy_state"] is None
    json.dumps(sample, allow_nan=False)


def test_mismatched_execution_endpoint_is_rejected():
    event = command()
    event["target"][0] = 2
    with pytest.raises(ValueError):
        EnactiveArxJournal.sample(event, None)


def test_session_segmentation_dedup_and_readonly_export(settings_factory, tmp_path):
    trace = service(settings_factory, tmp_path)
    trace.consume(
        {
            "kind": "control",
            "action": "policy",
            "mode": "policy",
            "revision": 1,
            "time": 9,
        },
        context(0),
        {},
    )
    trace.consume(prediction(), context(10), {})
    trace.consume(command(), context(20), {})
    trace.consume(command(), context(20), {})
    first = trace.current["id"]
    assert trace.samples(first)["run"]["count"] == 1
    trace.consume(
        {
            "kind": "control",
            "action": "human",
            "mode": "human",
            "revision": 2,
            "time": 11,
        },
        context(30),
        {},
    )
    assert trace.runs[first]["state"] == "SAVED"
    assert trace.runs[first]["end_reason"] == "human"
    trace.consume(command(revision=3, stamp=12), context(40), {})
    assert trace.current["id"] != first
    assert trace.current["partial"]
    assert trace.samples(trace.current["id"])["samples"][0]["policy_state"] is None
    exported = list(trace.export(first))
    assert json.loads(exported[0])["kind"] == "manifest"
    assert json.loads(exported[1])["command_state"] == [1.0] * 14
    trace.close()


def test_disabled_trace_does_not_connect_or_create_storage(settings_factory):
    settings = settings_factory()
    trace = InferenceTraceService(settings, profile())
    trace.start()
    assert not trace.status()["enabled"]
    assert trace.thread is None and not trace.root.exists()


def test_journal_partial_writes_resume_and_restore(settings_factory, tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    journal = root / "events.jsonl"
    journal.write_text("old historical data\n")
    settings = settings_factory(capture={"inference_trace": config(tmp_path)})
    trace = InferenceTraceService(settings, profile())
    calls = []

    def observer(request):
        calls.append(request.method)
        return httpx.Response(200, json={"output": str(root), "running": False})

    trace.source.http.close()
    trace.source.http = httpx.Client(transport=httpx.MockTransport(observer))
    trace.tick()  # Attach at EOF, do not import previous motion as live.
    assert trace.current is None
    with journal.open("a") as f:
        f.write(json.dumps(prediction()) + "\n")
        raw = json.dumps(command()) + "\n"
        f.write(raw[:100])
    trace.tick()
    assert trace.current["count"] == 0
    with journal.open("a") as f:
        f.write(raw[100:])
    trace.tick()
    run_id = trace.current["id"]
    assert trace.current["count"] == 1
    trace.close()
    restored = InferenceTraceService(settings, profile())
    restored.source.http.close()
    restored.source.http = httpx.Client(transport=httpx.MockTransport(observer))
    restored.tick()
    assert restored.current["id"] == run_id and restored.current["count"] == 1
    with journal.open("a") as f:
        f.write(json.dumps(command(step=1, stamp=11)) + "\n")
    restored.tick()
    assert restored.current["count"] == 2
    assert all(method == "GET" for method in calls)
    restored.close()


def test_foreign_journal_path_and_incompatible_profile(tmp_path):
    source = EnactiveArxJournal(config(tmp_path), profile())
    source.http.close()
    source.http = httpx.Client(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, json={"output": "/etc"})
        )
    )
    with pytest.raises(ValueError, match="outside"):
        source.discover()
    wrong = profile()
    wrong["joint_names"].reverse()
    with pytest.raises(ValueError):
        EnactiveArxJournal(config(tmp_path), wrong)
    source.close()


def test_bounded_live_window_and_extreme_preserving_overview(
    settings_factory, tmp_path
):
    trace = service(settings_factory, tmp_path)
    for i in range(45):
        event = command(step=i, stamp=10 + i * 0.1)
        if i == 21:
            event["execution"]["feedback_trace"][-1]["positions"][0] = 3.0
        trace.consume(event, context(i + 1), {})
    overview = trace.overview(trace.current["id"], limit=10)
    assert overview["decimated"]
    assert len(overview["samples"]) <= 11
    assert any(row["step"] == 21 for row in overview["samples"])
    assert overview["samples"][-1]["seq"] == 45
    trace.close()


def test_http_and_websocket_auth_no_robot_actions(
    settings_factory, tmp_path, monkeypatch
):
    settings = settings_factory(
        capture_backend="arx_kinesthetic", capture={"inference_trace": config(tmp_path)}
    )
    Path(settings.profile_path).write_text(json.dumps(profile()))
    app = create_app(settings, background=False)

    def forbidden(*args, **kwargs):
        raise AssertionError("Trace must not read/control robot adapters")

    for method in ["joints", "enable", "reset", "start"]:
        monkeypatch.setattr(app.state.service.adapter, method, forbidden)
    with TestClient(app) as http:
        assert http.get("/api/inference-traces").status_code == 401
        with pytest.raises(WebSocketDisconnect):
            with http.websocket_connect("/api/inference-trace-stream"):
                pass
        assert (
            http.post("/api/login", json={"token": settings.token}).status_code == 200
        )
        with pytest.raises(WebSocketDisconnect):
            with http.websocket_connect(
                "/api/inference-trace-stream", headers={"origin": "http://evil.test"}
            ):
                pass
        trace = app.state.trace
        trace.consume(command(), context(1), {})
        run_id = trace.current["id"]
        with http.websocket_connect(
            "/api/inference-trace-stream", headers={"origin": "http://testserver"}
        ) as ws:
            row = ws.receive_json()
            assert row["samples"][0]["command_state"] == [1.0] * 14
            assert row["next"] == 1
        with http.websocket_connect(
            f"/api/inference-trace-stream?cursor_run={run_id}&after=1",
            headers={"origin": "http://testserver"},
        ) as ws:
            assert ws.receive_json()["samples"] == []
        assert http.get(f"/api/inference-traces/{run_id}/overview").json()["samples"]
        assert http.get("/api/inference-traces/not-a-run/samples").status_code == 404
        assert http.get(f"/api/inference-traces/{run_id}/download").status_code == 200
        assert http.get("/api/captures").json() == []


def test_pending_input_survives_restart_and_executor_errors_end_run(
    settings_factory, tmp_path
):
    source = tmp_path / "source"
    source.mkdir()
    journal = source / "events.jsonl"
    journal.write_text("")
    settings = settings_factory(capture={"inference_trace": config(tmp_path)})

    def attach():
        trace = InferenceTraceService(settings, profile())
        trace.source.http.close()
        trace.source.http = httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(
                    200, json={"output": str(source), "running": False}
                )
            )
        )
        return trace

    trace = attach()
    trace.tick()

    def append(row):
        with journal.open("a") as stream:
            stream.write(json.dumps(row) + "\n")

    append(prediction())
    append(command())
    trace.tick()
    next_input = prediction()
    next_input["input_proprio_state"] = [0.7] * 14
    next_input["step"] = 1
    append(next_input)
    trace.tick()
    trace.close()
    restored = attach()
    append(command(step=1, stamp=11))
    restored.tick()
    assert restored.rows[-1]["policy_state"] == [0.7] * 14
    append({"kind": "error", "time": 12, "error": "fixture timeout"})
    restored.tick()
    assert restored.current["state"] == "FAILED"
    assert restored.current["executor_error"] == "fixture timeout"
    restored.close()
