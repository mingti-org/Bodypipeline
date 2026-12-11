"""CAN enable/recovery checks use fake commands; never touch real adapters."""

import importlib.util
import stat
import subprocess
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipeline.client.capture_sources.arx_hardware import ArxObservationLauncher
from pipeline.shared.core import DomainError


def launcher(tmp_path):
    return ArxObservationLauncher(SimpleNamespace(root=tmp_path, capture={}))


def test_ready_can_is_reused_without_privileged_commands(tmp_path, monkeypatch):
    stack = launcher(tmp_path)
    monkeypatch.setattr(stack, "_missing_can", lambda: [])
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: pytest.fail("CAN is already ready"))
    assert stack._ensure_can() is False


def test_recovery_stops_owned_controllers_before_initializing_only_missing_can(tmp_path, monkeypatch):
    stack = launcher(tmp_path)
    checks = iter([["can1", "can6"], []])
    monkeypatch.setattr(stack, "_missing_can", lambda: next(checks))
    monkeypatch.setattr(stack, "_external_running", lambda marker: False)
    events = []
    monkeypatch.setattr(stack, "_stop_named", lambda names: events.append(("stop", names)))
    def run(args, **kwargs):
        events.append(("init", args))
        return SimpleNamespace(returncode=0, stdout="已就绪", stderr="")
    monkeypatch.setattr(subprocess, "run", run)
    assert stack._ensure_can() is True
    assert events[0] == ("stop", ("lift", "joy"))
    assert [event[1][-1] for event in events[1:]] == ["can1", "can6"]
    assert all(event[1][:3] == ["sudo", "-n", "/usr/local/libexec/bodypipeline-can-init"] for event in events[1:])


def test_can_failure_never_starts_drivers(tmp_path, monkeypatch):
    stack = launcher(tmp_path)
    monkeypatch.setattr(Path, "is_file", lambda path: True)
    monkeypatch.setattr(stack, "_missing_can", lambda: ["can1"])
    monkeypatch.setattr(stack, "_external_running", lambda marker: False)
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=1, stderr="找不到 /dev/arxcan1", stdout=""))
    monkeypatch.setattr(stack, "_spawn", lambda *a: pytest.fail("Drivers must not start when CAN initialization failed"))
    with pytest.raises(DomainError, match="找不到 /dev/arxcan1"):
        stack.start()


def test_recovery_does_not_take_over_external_controllers(tmp_path, monkeypatch):
    stack = launcher(tmp_path)
    monkeypatch.setattr(stack, "_missing_can", lambda: ["can3"])
    monkeypatch.setattr(stack, "_external_running", lambda marker: True)
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: pytest.fail("External process must not be disturbed"))
    with pytest.raises(DomainError, match="其他程序"):
        stack._ensure_can()


def helper():
    path = Path("scripts/init_arx_can.py")
    spec = importlib.util.spec_from_file_location("test_arx_can_helper", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fake_device(module, monkeypatch, *, exists=True):
    class Device:
        def __init__(self, path):
            self.path = path
        def exists(self):
            return exists
        def resolve(self):
            return self
        def stat(self):
            return SimpleNamespace(st_mode=stat.S_IFCHR)
        def __str__(self):
            return "/dev/ttyACM1"
    monkeypatch.setattr(module, "Path", Device)
    monkeypatch.setattr("builtins.open", lambda *a, **kw: nullcontext(object()))
    monkeypatch.setattr(module.fcntl, "flock", lambda *a: None)


@pytest.mark.parametrize("name", ["can0", "can10", "can1;touch /tmp/bad", "../can3"])
def test_helper_rejects_non_arx_interfaces(name, monkeypatch):
    module = helper()
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: pytest.fail("Invalid interface must never run a command"))
    with pytest.raises(ValueError):
        module.initialize(name)


def test_helper_creates_missing_interface_then_brings_it_up(monkeypatch):
    module = helper()
    fake_device(module, monkeypatch)
    states = iter([(False, False), (True, False), (True, True)])
    monkeypatch.setattr(module, "link_state", lambda name: next(states))
    commands = []
    monkeypatch.setattr(module, "command", commands.append)
    module.initialize("can1")
    assert commands == [["/usr/bin/slcand", "-o", "-f", "-s8", "/dev/ttyACM1", "can1"],
                        ["/usr/bin/ip", "link", "set", "can1", "up"]]


def test_helper_existing_down_interface_does_not_duplicate_slcand(monkeypatch):
    module = helper()
    fake_device(module, monkeypatch)
    states = iter([(True, False), (True, True)])
    monkeypatch.setattr(module, "link_state", lambda name: next(states))
    commands = []
    monkeypatch.setattr(module, "command", commands.append)
    module.initialize("can3")
    assert commands == [["/usr/bin/ip", "link", "set", "can3", "up"]]


def test_helper_reports_missing_usb_device_before_commands(monkeypatch):
    module = helper()
    fake_device(module, monkeypatch, exists=False)
    monkeypatch.setattr(module, "command", lambda args: pytest.fail("USB device is missing"))
    with pytest.raises(RuntimeError, match="找不到"):
        module.initialize("can6")


def test_fresh_ros_topics_do_not_hide_disconnected_can():
    import threading
    import time

    from pipeline.client.capture_sources.arx_ros2 import ArxRos2Source
    from pipeline.shared.arx import SOURCES

    source = ArxRos2Source.__new__(ArxRos2Source)
    source.lock = threading.Lock()
    source.closed = False
    source.executor_error = None
    source.wait_for_buttons = True
    source.seen = {name: time.monotonic() for name in SOURCES}
    source.buttons = SimpleNamespace(seen_at=time.monotonic())
    source.arm_services = {"reset_check": [SimpleNamespace(service_is_ready=lambda: False)]}
    missing = []
    source.hardware = SimpleNamespace(_missing_can=lambda: list(missing))
    assert source.health()["ready"]
    missing.append("can3")
    health = source.health()
    assert not health["ready"]
    assert health["can_interfaces"] == {"can1": True, "can3": False, "can6": True}


def test_inference_stack_uses_slave_driver_without_collection_joy(tmp_path, monkeypatch):
    stack = ArxObservationLauncher(SimpleNamespace(root=tmp_path, capture={"hardware": {"control_mode": "inference"}}))
    monkeypatch.setattr(Path, "is_file", lambda path: True)
    monkeypatch.setattr(stack, "_external_running", lambda marker: False)
    monkeypatch.setattr(stack, "_ensure_can", lambda: False)
    spawns = []
    monkeypatch.setattr(stack, "_spawn", lambda name, command, marker: spawns.append((name, command)))
    stack.start()
    assert "v2_joint_control.launch.py" in spawns[0][1]
    assert all(name != "joy" and "v2_collect.launch.py" not in command for name, command in spawns)


def test_inference_stack_refuses_concurrent_collection_driver(tmp_path, monkeypatch):
    stack = ArxObservationLauncher(SimpleNamespace(root=tmp_path, capture={"hardware": {"control_mode": "inference"}}))
    monkeypatch.setattr(Path, "is_file", lambda path: True)
    monkeypatch.setattr(stack, "_external_running", lambda marker: "v2_collect.launch.py" in marker)
    monkeypatch.setattr(stack, "_spawn", lambda *args: pytest.fail("must not start a second driver"))
    with pytest.raises(DomainError, match="另一种控制模式"):
        stack.start()


def test_own_old_control_mode_is_stopped_before_starting_selected_mode(tmp_path, monkeypatch):
    import os
    stack = launcher(tmp_path)
    events = []
    monkeypatch.setattr(stack, "_matching_launchers", lambda marker: [(12345, os.getuid())])
    monkeypatch.setattr(os, "getpgid", lambda pid: pid)
    monkeypatch.setattr(stack, "_stop_named", lambda names: events.append(tuple(names)))
    monkeypatch.setattr(stack, "_external_running", lambda marker: False)
    stack._resolve_mode_conflict("v2_joint_control.launch.py")
    assert events == [("old-mode-12345",)]


def test_repair_restarts_only_failed_camera_and_keeps_arm_controller(tmp_path, monkeypatch):
    stack = launcher(tmp_path)
    stack.processes = {"lift": SimpleNamespace(poll=lambda: None),
                       "camera_l": SimpleNamespace(poll=lambda: None)}
    events = []
    monkeypatch.setattr(stack, "_stop_named", lambda names: events.append(("stop", set(names))))
    monkeypatch.setattr(stack, "start", lambda: events.append(("start", None)))
    stack.repair_observation(["left_wrist"])
    assert events == [("stop", {"camera_l"}), ("start", None)]


def test_missing_arm_recovery_replaces_owned_launcher_without_stopping_cameras(tmp_path, monkeypatch):
    stack = launcher(tmp_path)
    stack.processes = {"lift": SimpleNamespace(poll=lambda: None),
                       "camera_l": SimpleNamespace(poll=lambda: None)}
    events = []
    monkeypatch.setattr(stack, "_stop_named", lambda names: events.append(("stop", set(names))))
    monkeypatch.setattr(stack, "start", lambda: events.append(("start", None)))
    stack.repair_observation(["right_arm"])
    assert events == [("stop", {"lift"}), ("start", None)]


def test_missing_arm_recovery_rejects_foreign_launcher(tmp_path, monkeypatch):
    stack = launcher(tmp_path)
    monkeypatch.setattr(stack, "_adopt_running", lambda *args: False)
    monkeypatch.setattr(stack, "_external_running", lambda marker: True)
    monkeypatch.setattr(stack, "_stop_named", lambda names: pytest.fail("must not stop foreign processes"))
    monkeypatch.setattr(stack, "start", lambda: pytest.fail("must not start duplicate controllers"))
    with pytest.raises(DomainError, match="其他用户"):
        stack.repair_observation(["right_arm"])


@pytest.mark.parametrize("recovered", [True, False])
def test_stale_observation_is_repaired_once_then_checked(monkeypatch, recovered):
    import threading
    import time

    from pipeline.client.capture_sources.arx_ros2 import ArxRos2Source
    source = ArxRos2Source.__new__(ArxRos2Source)
    source.lock = threading.Lock()
    source.seen = {}
    source.receipts = {}
    source.wait_for_buttons = False
    source.executor_error = None
    repaired = []
    source.hardware = SimpleNamespace(start=lambda: None,
        repair_observation=lambda missing: repaired.append(missing))
    source.health = lambda: {"ready": bool(repaired) and recovered,
        "topic_ages": {"head": None, "left_arm": .01}, "can_interfaces": {"can1": True}}
    clock = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    if recovered:
        assert source.ensure_observation(timeout=2)["ready"]
    else:
        with pytest.raises(DomainError, match="head"):
            source.ensure_observation(timeout=2)
    assert repaired == [["head"]]


def test_both_driver_profiles_use_the_same_measured_fold_reference_files(tmp_path):
    import json
    source = {}
    for mode, kind in [("capture", "master"), ("inference", "slave")]:
        source[mode] = {f"/arm_{kind}_{side}": {"ros__parameters": {"arm_can_id": can}}
                        for side, can in [("l", "can1"), ("r", "can3")]}
    for side in ["l", "r"]:
        source["capture"][f"/arm_master_{side}"]["ros__parameters"]["go_home_position"] = [0, .948, .858, -.573, 0, 0]
    profiles = tmp_path / "profiles.json"
    profiles.write_text(json.dumps(source))
    stack = ArxObservationLauncher(SimpleNamespace(root=tmp_path, capture={"hardware": {"controller_profiles_path": str(profiles)}}))
    capture = json.loads(stack._controller_params().read_text())
    stack.control_mode = "inference"
    inference = json.loads(stack._controller_params().read_text())
    for side in ["l", "r"]:
        left = capture[f"/arm_master_{side}"]["ros__parameters"]
        right = inference[f"/arm_slave_{side}"]["ros__parameters"]
        assert left["fold_reference_file"] == right["fold_reference_file"]
        assert right["fold_reference_home"] == [0, .948, .858, -.573, 0, 0]
        assert "folded_position" not in right
