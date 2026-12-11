from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from pipeline.client.capture_sources.arx_ros2 import ArxRos2Source
from pipeline.shared.core import DomainError


class Controller:
    def __init__(self, success=True, message="enabled", ready=True):
        self.ready = ready
        self.response = SimpleNamespace(success=success, message=message)
        self.calls = 0

    def service_is_ready(self):
        return self.ready

    def call_async(self, _):
        self.calls += 1
        future = Future()
        future.set_result(self.response)
        return future


def source(left, right, checks=None):
    result = object.__new__(ArxRos2Source)
    result.hardware = SimpleNamespace(resident_control=False)
    result.trigger_type = SimpleNamespace(Request=lambda: object())
    result.arm_services = {"enable": [left, right],
                           "health_check": checks or [Controller(), Controller()]}
    return result


def test_enable_requires_both_controllers_to_confirm():
    left, right = Controller(), Controller(False, "right: motor 2 offline")
    with pytest.raises(DomainError, match="right: motor 2 offline"):
        source(left, right).enable_arm()
    assert left.calls == right.calls == 1


def test_enable_cannot_succeed_from_command_ack_with_later_fault():
    checks = [Controller(), Controller(False, "right: current limit")]
    with pytest.raises(DomainError, match="right: current limit"):
        source(Controller(), Controller(), checks).enable_arm()


def test_enable_checks_controller_capability_before_any_command():
    left, right = Controller(), Controller(ready=False)
    with pytest.raises(DomainError, match="使能接口未就绪"):
        source(left, right).enable_arm()
    assert left.calls == right.calls == 0


def test_enable_only_reports_success_after_motor_checks():
    left, right = Controller(message="left enabled"), Controller(message="right enabled")
    checks = [Controller(), Controller()]
    result = source(left, right, checks).enable_arm()
    assert result["enabled"]
    assert result["controllers"] == ["left enabled", "right enabled"]
    assert all(c.calls == 1 for c in [left, right, *checks])


@pytest.fixture
def control_startup(monkeypatch):
    from pipeline.client.capture_sources import arx_ros2

    clock = [0.0]
    monkeypatch.setattr(arx_ros2.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(arx_ros2.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    left, right = Controller(), Controller()
    result = source(left, right)
    events = []
    result.hardware.start = lambda: events.append("start")
    result.hardware.repair_observation = lambda missing: events.append(missing)
    return result, left, right, events


def test_enable_reuses_ready_controllers_without_restarting(control_startup):
    result, left, right, events = control_startup
    assert result.prepare_control(timeout=1) == {"control_ready": True, "controllers_recovered": False}
    assert events == ["start"]
    assert left.calls == right.calls == 0


@pytest.mark.parametrize("failed", [(False, True), (True, False), (False, False)])
def test_enable_recovers_missing_child_even_when_launcher_is_alive(control_startup, failed):
    result, left, right, events = control_startup
    left.ready, right.ready = failed
    def repair(missing):
        events.append(missing)
        left.ready = right.ready = True
    result.hardware.repair_observation = repair
    expected = [name for name, ready in zip(("left_arm", "right_arm"), failed) if not ready]
    assert result.prepare_control(timeout=1)["controllers_recovered"]
    assert events == ["start", expected]
    assert left.calls == right.calls == 0
    assert result.enable_arm()["enabled"]
    assert left.calls == right.calls == 1


def test_unpowered_arm_fails_after_one_recovery_without_enabling(control_startup):
    result, left, right, events = control_startup
    right.ready = False
    with pytest.raises(DomainError, match="恢复控制器后.*右臂.*供电"):
        result.prepare_control(timeout=1)
    assert events == ["start", ["right_arm"]]
    assert left.calls == right.calls == 0


def test_control_recovery_refuses_foreign_launcher_without_sending_commands(control_startup):
    result, left, right, events = control_startup
    right.ready = False
    def repair(_):
        raise DomainError("驱动属于其他用户，无法自动重启", 503)
    result.hardware.repair_observation = repair
    with pytest.raises(DomainError, match="其他用户"):
        result.prepare_control(timeout=1)
    assert left.calls == right.calls == 0


def test_bad_service_configuration_is_not_repaired_by_restarting(control_startup):
    result, left, right, events = control_startup
    result.arm_services["enable"] = [left]
    with pytest.raises(DomainError, match="配置不完整"):
        result.prepare_control(timeout=1)
    assert events == ["start"]
