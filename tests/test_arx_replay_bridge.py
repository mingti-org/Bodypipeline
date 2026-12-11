import json
import threading
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from fastapi.testclient import TestClient
from test_arx_capture import ButtonSource, settings_for

from pipeline.client.arx_bridge import create_bridge
from pipeline.client.arx_replay_bridge import (
    ArxReplayControl,
    RosReplayTransport,
    load_tool,
)
from pipeline.client.replay_providers.arx import ArxReplayProvider
from pipeline.client.replay_providers.arx_bridge_backend import (
    CaptureBridgeBackend,
    bridge_address,
)
from pipeline.client.replay_providers.arx_runner import run_replay
from pipeline.shared.core import DomainError


class Motion:
    def __init__(self):
        self.phase, self.reason, self.result = "idle", "idle", None
        self.target, self.frame = None, 0

    def begin(self, values, q, fps, speed, duration, tolerance, now):
        self.phase, self.target = "aligning", q.copy()
        self.values = values
        self.last_heartbeat = now

    def stop(self, reason, feedback=None, failed=False):
        self.phase, self.reason = "holding", reason
        self.result = "failed" if failed else "stopped"
        self.target = None if feedback is None else np.asarray(feedback).copy()

    def tick(self, now, q, fresh, seq):
        return self.target


class Transport:
    def __init__(self):
        self.q, self.fresh, self.seq = np.zeros(14), True, (1, 1)
        self.sent, self.drain_calls = [], 0
        self.ready, self.acked, self.closed = True, True, False
        self.before_drain = lambda: None

    def check(self):
        if not self.ready:
            raise DomainError("缺少驱动回放入口", 503)

    def feedback(self):
        return self.q.copy(), self.fresh, self.seq

    def publish(self, target):
        self.sent.append(np.asarray(target).copy())

    def drain(self):
        self.before_drain()
        self.drain_calls += 1
        return self.acked

    def close(self):
        self.closed = True


class Validators:
    @staticmethod
    def validate_motion(values, fps, speed, profile):
        if np.any(np.abs(values) > 5):
            raise ValueError("超出硬件执行范围")

    @staticmethod
    def validate_feedback_position(values, profile):
        if values is None or np.asarray(values).shape != (14,):
            raise ValueError("无效反馈")


def make_control(recorder=None, motion_factory=Motion, clock=lambda: 0):
    recorder = recorder or SimpleNamespace(row=None, mutex=threading.RLock())
    transport = Transport()
    profile = {"arms": [{"start_tolerance": 0.05}, {"start_tolerance": 0.05}]}
    control = ArxReplayControl(
        recorder, transport, profile, motion_factory, Validators, clock
    )
    return control, transport


def request(owner="test-owner", **changes):
    return {
        "owner": owner,
        "values": [[0.1] * 14, [0.2] * 14],
        "fps": 10,
        "speed": 1,
        "duration": 0.1,
        **changes,
    }


def test_replay_needs_driver_input_and_cannot_take_over_capture():
    control, transport = make_control()
    transport.ready = False
    assert not control.health()["ready"]
    with pytest.raises(DomainError, match="驱动"):
        control.start(request())
    transport.ready = True
    for phase in (
        "PREPARING",
        "STARTING",
        "RECORDING",
        "STOPPING",
        "RECOVERY_REQUIRED",
    ):
        control.recorder.row = {"phase": phase}
        with pytest.raises(DomainError, match="结束当前"):
            control.start(request())
    assert not transport.sent


def test_owned_stop_holds_and_release_precedes_new_capture():
    control, transport = make_control()
    control.start(request())
    first_motion = control.motion
    assert control.start(request())["state"] == "aligning"
    assert control.motion is first_motion
    with pytest.raises(DomainError, match="更换轨迹"):
        control.start(request(values=[[0.3] * 14]))
    with pytest.raises(DomainError, match="会话不匹配"):
        control.stop("somebody-else")
    with pytest.raises(DomainError, match="结束当前"):
        control.release_for_capture()
    transport.q[:] = 0.13
    assert control.stop("test-owner")["result"] == "stopped"
    control.tick()
    np.testing.assert_allclose(transport.sent[-1], transport.q)
    transport.before_drain = lambda: (
        (_ for _ in ()).throw(AssertionError("old target"))
        if control.motion.target is not None
        else None
    )
    control.release_for_capture()
    assert transport.drain_calls == 1 and control.motion.phase == "idle"
    count = len(transport.sent)
    control.stop("test-owner")  # Delayed cleanup must not reacquire position control.
    control.heartbeat("test-owner")
    control.tick()
    assert len(transport.sent) == count and control.motion.target is None
    assert not transport.closed


def test_release_failure_never_reports_capture_ready():
    control, transport = make_control()
    control.start(request())
    control.stop("test-owner")
    transport.acked = False
    with pytest.raises(DomainError, match="排空"):
        control.release_for_capture()
    assert control.motion.phase == "release_failed" and control.motion.target is None
    assert not control.health()["ready"]
    with pytest.raises(DomainError, match="排空"):
        control.start(request(owner="other"))
    transport.acked = True
    control.release_for_capture()
    assert control.motion.phase == "idle"


@pytest.mark.parametrize(
    "changes",
    [
        {"fps": 0},
        {"speed": 2},
        {"duration": 0},
        {"values": [[1] * 7]},
        {"values": [[float("nan")] * 14]},
        {"values": [[6] * 14]},
    ],
)
def test_invalid_trajectory_cannot_publish(changes):
    control, transport = make_control()
    with pytest.raises(DomainError):
        control.start(request(**changes))
    assert control.motion.target is None and not transport.sent


def test_command_message_preserves_two_grippers_and_pads_only_unused_slot():
    transport = RosReplayTransport.__new__(RosReplayTransport)
    messages = []
    transport.message = SimpleNamespace
    transport.publishers = [SimpleNamespace(publish=messages.append) for _ in range(2)]
    values = np.arange(14, dtype=float) / 100
    transport.publish(values)
    assert messages[0].joint_pos == [*values[:7], 0]
    assert messages[1].joint_pos == [*values[7:], 0]


def test_ros_transport_rejects_missing_input_wrong_feedback_and_competing_sender():
    transport = RosReplayTransport.__new__(RosReplayTransport)
    transport.error, transport.closed = None, False
    transport.nodes = ["arm_master_l", "arm_master_r"]
    transport.topics = ["/replay/l", "/replay/r"]
    transport.feedback_topics = ["/arm_master_l_status", "/arm_master_r_status"]
    subscriptions, publishers = {}, {}
    for name, command, feedback in zip(
        transport.nodes, transport.topics, transport.feedback_topics
    ):
        subscriptions[command] = [
            SimpleNamespace(node_name=name, topic_type="arm_control/msg/JointControl")
        ]
        publishers[feedback] = [
            SimpleNamespace(node_name=name, topic_type="arx5_arm_msg/msg/RobotStatus")
        ]
        publishers[command] = [SimpleNamespace(node_name="bodypipeline_arx_replay")]
    transport.node = SimpleNamespace(
        get_subscriptions_info_by_topic=lambda topic: subscriptions[topic],
        get_publishers_info_by_topic=lambda topic: publishers[topic],
        get_name=lambda: "bodypipeline_arx_replay",
    )
    transport.check()
    subscriptions["/replay/l"] = []
    with pytest.raises(DomainError, match="入口"):
        transport.check()
    subscriptions["/replay/l"] = [
        SimpleNamespace(
            node_name="arm_master_l", topic_type="arm_control/msg/JointControl"
        )
    ]
    publishers["/arm_master_r_status"][0].node_name = "command_republisher"
    with pytest.raises(DomainError, match="反馈"):
        transport.check()
    publishers["/arm_master_r_status"][0].node_name = "arm_master_r"
    publishers["/replay/r"].append(SimpleNamespace(node_name="other_replayer"))
    with pytest.raises(DomainError, match="发布者"):
        transport.check()


def test_ros_feedback_uses_both_arm_receipts_and_rejects_stale_or_nonfinite(
    monkeypatch,
):
    monkeypatch.setattr("pipeline.client.arx_replay_bridge.time.monotonic", lambda: 10)
    transport = RosReplayTransport.__new__(RosReplayTransport)
    transport.error = None
    transport.source = SimpleNamespace(
        lock=threading.Lock(),
        receipts={
            "left_arm": [(SimpleNamespace(joint_pos=list(range(7))), 9.9)],
            "right_arm": [(SimpleNamespace(joint_pos=list(range(7, 14))), 9.8)],
        },
    )
    q, fresh, seq = transport.feedback()
    assert fresh and seq == (9.9, 9.8)
    np.testing.assert_array_equal(q, np.arange(14))
    right, _ = transport.source.receipts["right_arm"][-1]
    transport.source.receipts["right_arm"][-1] = (right, 9.0)
    assert not transport.feedback()[1]
    transport.source.receipts["right_arm"][-1] = (right, 9.9)
    right.joint_pos[-1] = float("nan")
    assert not transport.feedback()[1]
    transport.source.receipts["right_arm"].clear()
    assert transport.feedback()[:2] == (None, False)


def test_installed_motion_requires_actual_feedback_then_reports_completion():
    root = Path(__file__).resolve().parents[2] / "arx-data-studio"
    if not (root / "ros_motion.py").exists():
        pytest.skip("installed ARX execution tool not available")
    motion = load_tool(root, "ros_motion")
    clock = [0.0]
    control, transport = make_control(
        motion_factory=motion.Motion, clock=lambda: clock[0]
    )
    control.start(request())
    for tick in range(1, 100):
        clock[0] = tick / 100
        transport.seq = (tick, tick)
        control.heartbeat("test-owner")
        control.tick()
        if transport.sent:
            transport.q = transport.sent[-1].copy()
        if control.status()["result"] == "completed":
            break
    assert control.status()["result"] == "completed"
    np.testing.assert_allclose(transport.q, [0.2] * 14)
    control.start(request(owner="second"))
    clock[0] += 4
    control.tick()
    assert control.status()["result"] == "failed"


def test_bridge_http_to_capture_handoff_preserves_physical_button_preparation(
    settings_factory, tmp_path
):
    settings = settings_for(
        settings_factory,
        local_roots={"default": str(tmp_path)},
        replay={"enabled": True, "backend": "capture_bridge"},
    )
    settings.capture["start_trigger"] = "arx_buttons"
    source = ButtonSource()
    controllers = []

    def factory(_settings, recorder, _source):
        control, transport = make_control(recorder)
        controllers.append((control, transport))
        return control

    app = create_bridge(
        settings, source_factory=lambda _: source, replay_factory=factory
    )
    with TestClient(app) as http:
        assert http.get("/replay/status").status_code == 401
        http.headers["Authorization"] = "Bearer " + settings.bridge_token
        assert http.get("/replay/health").json()["ready"]
        assert http.post("/replay/start", json=request()).status_code == 200
        capture = {
            "session_id": "capture-after-replay",
            "raw_root": str(tmp_path / "raw"),
            "instruction": "task",
        }
        assert http.post("/start", json=capture).status_code == 409
        assert (
            http.post("/replay/stop", json={"owner": "test-owner"}).status_code == 200
        )
        control, transport = controllers[0]
        transport.acked = False
        assert http.post("/start", json=capture).status_code == 409
        assert app.state.recorder.row["phase"] == "RECOVERY_REQUIRED"
        assert http.post("/stop", json={"session_id": capture["session_id"]}).json()[
            "cancelled"
        ]
        capture["session_id"] = "capture-retry-after-drain"
        transport.acked = True
        assert http.post("/start", json=capture).json()["pending"]
        assert control.motion.phase == "idle"
        assert not list(tmp_path.rglob("*.hdf5"))
        assert (
            http.post("/replay/start", json=request(owner="second")).status_code == 409
        )
        assert http.post("/stop", json={"session_id": capture["session_id"]}).json()[
            "cancelled"
        ]
    assert transport.closed


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com:8091",
        "https://127.0.0.1",
        "http://user:pass@localhost",
        "http://127.0.0.1/elsewhere",
    ],
)
def test_bridge_transport_does_not_send_tokens_off_host(url):
    with pytest.raises(ValueError):
        bridge_address(url)


def test_http_backend_auth_path_and_provider_use_shared_bridge(tmp_path):
    calls = []

    class Connection:
        def __init__(self, *args, **kwargs):
            pass

        def request(self, method, path, body, headers):
            calls.append((method, path, body, headers))

        def getresponse(self):
            return SimpleNamespace(
                status=200, read=lambda: json.dumps({"ready": True}).encode()
            )

        def close(self):
            pass

    backend = CaptureBridgeBackend("http://127.0.0.1:8091", "x" * 32, Connection)
    backend.start_services()
    assert calls[0][:2] == ("GET", "/replay/health")
    backend.request("/stop", {"owner": "test-owner"})
    assert calls[1][3]["Authorization"] == "Bearer " + "x" * 32
    import sys

    provider = ArxReplayProvider(
        {
            "backend": "capture_bridge",
            "python": sys.executable,
            "tool_root": str(tmp_path / "missing"),
        },
        {},
    )
    command = provider.command(tmp_path / "trajectory.hdf5")
    assert command[-4:] == [
        "--backend",
        "capture_bridge",
        "--bridge-url",
        "http://127.0.0.1:8091",
    ]
    assert "x" * 32 not in command


def test_runner_http_backend_bridge_and_existing_motion_complete_offline(
    settings_factory, tmp_path
):
    root = Path(__file__).resolve().parents[2] / "arx-data-studio"
    if not (root / "ros_motion.py").exists():
        pytest.skip("installed ARX execution tool not available")
    motion = load_tool(root, "ros_motion")
    settings = settings_for(
        settings_factory,
        local_roots={"default": str(tmp_path)},
        replay={"enabled": True, "backend": "capture_bridge"},
    )
    clock, controls, calls = [0.0], [], []

    def factory(_settings, recorder, _source):
        pair = make_control(recorder, motion.Motion, lambda: clock[0])
        controls.append(pair)
        return pair[0]

    app = create_bridge(
        settings, source_factory=lambda _: ButtonSource(), replay_factory=factory
    )
    with TestClient(app) as http:

        class Connection:
            def __init__(self, *args, **kwargs):
                pass

            def request(self, method, path, body, headers):
                calls.append(path)
                self.response = http.request(
                    method, path, content=body, headers=headers
                )

            def getresponse(self):
                return SimpleNamespace(
                    status=self.response.status_code,
                    read=lambda: self.response.content,
                )

            def close(self):
                pass

        control, transport = controls[0]
        backend = CaptureBridgeBackend(
            "http://127.0.0.1:8091", settings.bridge_token, Connection
        )

        def advance(seconds):
            for _ in range(round(seconds * 100)):
                clock[0] += 0.01
                transport.seq = (clock[0], clock[0])
                control.tick()
                if transport.sent:
                    transport.q = transport.sent[-1].copy()
            assert clock[0] < 10, "offline trajectory did not finish"

        logs = []
        assert (
            run_replay(
                backend,
                np.asarray(request()["values"]),
                10,
                1,
                0.1,
                now=lambda: clock[0],
                wait=advance,
                emit=lambda text, **_: logs.append(text),
            )
            == 0
        )
        assert control.status()["result"] == "completed"
        np.testing.assert_allclose(transport.q, [0.2] * 14)
        assert [line for line in logs if line.startswith("ARX_FRAME")] == [
            "ARX_FRAME 0",
            "ARX_FRAME 1",
        ]
        assert calls[0] == "/replay/health"
        assert calls.count("/replay/start") == 1 and "/replay/stop" not in calls
        assert not list(tmp_path.rglob("*.hdf5"))
