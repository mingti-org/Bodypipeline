import json
import time
from types import SimpleNamespace

import numpy as np
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from test_arx_replay import Backend
from test_arx_replay_bridge import make_control, request

from pipeline.client.app import create_app
from pipeline.client.replay_providers.arx_runner import run_replay
from pipeline.client.replay_providers.arx_trace import ArxReplayTrace, decode_trace
from pipeline.client.replay_trace import ReplayTraceService


def sample():
    observer = ArxReplayTrace()
    observer.observe([1] * 14, [0.5] * 14, True, (9.99, 9.99), 10, "aligning", 0)
    observer.observe([2] * 14, [0.8] * 14, True, (10.04, 10.04), 10.05, "replaying", 1)
    return observer.snapshot()["samples"][-1]


def replay_row(key="example"):
    return {
        "request_id": key,
        "started_at": time.time(),
        "path": "fixture.hdf5",
        "root": "test",
        "frames": 3,
        "fps": 30,
    }


def test_feedback_cannot_be_paired_with_a_future_target():
    row = sample()
    assert row["command_state"] == [1] * 14
    assert row["published_state"] == [2] * 14
    assert row["measured_state"] == [0.8] * 14
    assert row["error"] == pytest.approx([-0.2] * 14)
    assert row["arrival_latency_ms"] is None
    assert row["feedback_age_ms"] == pytest.approx(10)


def test_independent_arm_timestamps_and_missing_feedback():
    trace = ArxReplayTrace()
    trace.observe([1] * 14, [0] * 14, True, (9, 9), 10, "aligning", 0)
    assert trace.rows[-1]["measured_state"] == [None] * 14
    trace.observe([2] * 14, [0.9] * 14, True, (10.01, 9), 10.05, "replaying", 1)
    assert trace.rows[-1]["command_state"][:7] == [1] * 7
    assert trace.rows[-1]["command_state"][7:] == [None] * 7
    trace.observe([3] * 14, [1] * 14, False, (10.07, 10.07), 10.1, "replaying", 2)
    assert trace.rows[-1]["error"] == [None] * 14
    for i in range(1000):
        trace.observe(
            [1] * 14,
            [1] * 14,
            True,
            (11 + i * 0.04 - 0.001,) * 2,
            11 + i * 0.04,
            "replaying",
            2,
        )
    assert len(trace.rows) == 256 and len(trace.commands) == 512


def test_diagnostics_cannot_change_commands_or_stop_policy():
    control, transport = make_control(clock=lambda: 10)
    control.start(request())
    transport.trace = SimpleNamespace(errors=0)

    def broken(*args):
        raise OSError("fixture diagnostic failure")

    transport.record_trace = broken
    control.tick()
    assert len(transport.sent) == 1
    assert control.motion.phase == "aligning"
    assert control.motion.result is None
    assert transport.trace.errors == 1


def test_runner_emits_telemetry_once_and_preserves_progress():
    row = sample()
    row["seq"] = 4
    backend = Backend(
        [
            {"state": "replaying", "frame": 1, "trace": {"samples": [row]}},
            {
                "state": "holding",
                "frame": 2,
                "result": "completed",
                "trace": {"samples": [row]},
            },
        ]
    )
    output = []
    values = np.ones((3, 14)) * 9
    assert (
        run_replay(
            backend,
            values,
            30,
            1,
            5,
            emit=lambda line, **_: output.append(line),
            wait=lambda _: None,
        )
        == 0
    )
    traces = [decode_trace(line) for line in output if line.startswith("ARX_TRACE ")]
    assert len(traces) == 1
    assert traces[0]["reference_state"] == [9] * 14
    assert traces[0]["source_dropped"] == 3
    assert [line for line in output if line.startswith("ARX_FRAME")] == [
        "ARX_FRAME 0",
        "ARX_FRAME 1",
        "ARX_FRAME 2",
    ]
    assert not any(path == "/stop" for path, _ in backend.calls)


def test_schema_rejects_invalid_trace_only():
    assert decode_trace("ARX_FRAME 1") is None
    for change in [{"seq": -1}, {"command_state": [1]}, {"t": float("nan")}]:
        row = {**sample(), **change}
        with pytest.raises(ValueError):
            decode_trace("ARX_TRACE " + json.dumps(row))


def test_archive_async_boundaries_restart_and_export(settings_factory):
    settings = settings_factory()
    trace = ReplayTraceService(settings, settings.profile(), supported=True)
    trace.start()
    trace.begin(replay_row())
    row = sample()
    row["reference_state"] = [4] * 14
    trace.record(row)
    trace.record(row)
    trace.finish("COMPLETED")
    trace.queue.join()
    run_id = trace.current["id"]
    assert trace.current["count"] == 1
    assert trace.current["state"] == "COMPLETED"
    assert trace.samples(run_id)["samples"][0]["policy_state"] == [4] * 14
    assert trace.overview(run_id)["samples"][0]["published_state"] == [2] * 14
    assert len(list(trace.export(run_id))) == 2
    trace.close()
    again = ReplayTraceService(settings, settings.profile(), supported=True)
    assert again.current["id"] == run_id and again.current["count"] == 1
    assert again.current["state"] == "COMPLETED"
    again.close()


def test_replay_routes_are_readonly_authenticated_and_isolated(
    settings_factory, monkeypatch
):
    app = create_app(settings_factory(), background=False)

    def forbidden(*args, **kwargs):
        raise AssertionError("Visualizations must not start or poll robot control")

    for method in ["start", "stop", "status"]:
        monkeypatch.setattr(app.state.replay, method, forbidden)
    with TestClient(app) as client:
        assert client.get("/api/replay-traces").status_code == 401
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/api/replay-trace-stream"):
                pass
        client.headers["Authorization"] = "Bearer " + app.state.service.settings.token
        trace = app.state.replay_trace
        trace.supported = True
        trace.consume_event("begin", "a" * 24, replay_row())
        trace.consume_event("sample", "a" * 24, sample())
        with client.websocket_connect("/api/replay-trace-stream") as ws:
            batch = ws.receive_json()
            assert batch["run"]["backend"] == "replay"
            assert len(batch["samples"]) == 1
        assert client.get("/api/inference-traces").json()["current"] is None
        assert (
            client.get("/api/replay-traces/" + "a" * 24 + "/samples").status_code == 200
        )
        assert (
            client.get("/api/replay-traces/" + "a" * 24 + "/download").status_code
            == 200
        )
        page = client.get("/").text
        assert 'id="replay-trace-panel"' in page and 'id="trace-panel"' in page


def test_invalid_optional_telemetry_does_not_stop_replay():
    backend = Backend(
        [
            {
                "state": "replaying",
                "frame": 0,
                "trace": {"samples": [{"broken": True}]},
            },
            {"state": "holding", "result": "completed", "frame": 1},
        ]
    )
    output = []
    assert (
        run_replay(
            backend,
            np.ones((2, 14)),
            30,
            1,
            5,
            emit=lambda line, **_: output.append(line),
            wait=lambda _: None,
        )
        == 0
    )
    assert not any(path == "/stop" for path, _ in backend.calls)
    assert output[-1] == "ARX_FRAME 1"


def test_replay_service_consumes_samples_before_final_progress(settings_factory):
    import io

    from pipeline.client.replay import ReplayService
    from pipeline.client.service import CaptureService

    settings = settings_factory(replay={"enabled": True, "provider": "simulated"})
    capture = CaptureService(settings)
    replay = ReplayService(settings, capture)
    trace = ReplayTraceService(settings, settings.profile(), supported=True)
    trace.start()
    replay.trace = trace
    # A fake completed process exercises only the existing stdout consumer.
    row = sample()
    process = SimpleNamespace(
        stdout=io.StringIO("ARX_TRACE " + json.dumps(row) + "\nARX_FRAME 0\n"),
        poll=lambda: 0,
    )
    replay.provider = SimpleNamespace(
        trace=decode_trace,
        frame=lambda line: 0 if line == "ARX_FRAME 0" else None,
        error=lambda line: None,
    )
    replay.capabilities = SimpleNamespace(progress_timeout=2)
    replay.row = {
        **replay_row(),
        "state": "RUNNING",
        "frame": 0,
        "frames": 1,
        "log": [],
    }
    trace.begin(replay.row)
    replay._run(process)
    trace.queue.join()
    assert replay.row["state"] == "COMPLETED"
    assert trace.current["state"] == "COMPLETED" and trace.current["count"] == 1
    assert trace.rows[0]["command_state"] == [1] * 14
    trace.close()
    capture.adapter.close()
