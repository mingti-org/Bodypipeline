from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from pipeline.client.agilex_devices import AgilexDeviceStartup
from pipeline.shared.core import DomainError


def make_devices():
    device = AgilexDeviceStartup.__new__(AgilexDeviceStartup)
    device.camera_topics, device.arm_topics = ["camera"], ["arm"]
    device.node = Mock()
    device.node.get_node_names.return_value = list(device.PIPER_NODES)
    device.node.count_publishers.return_value = 1
    device.clients = {arm: Mock() for arm in device.ARMS}
    device.health = lambda: {"ready": True, "service_ready": True, "topic_ages": {"camera": 0, "arm": 0}}
    device._check_can = Mock()
    device._start = Mock()
    device._driver_enabled = Mock(return_value=True)
    device._enable = Mock()

    def wait(check, seconds, message=None):
        ok = check()
        if not ok and message:
            raise DomainError(message, 503)
        return ok

    device._wait = wait
    return device


def test_reuses_live_camera_piper_and_recorder():
    device = make_devices()
    assert device.run()["enabled"]
    device._start.assert_not_called()
    assert device._enable.call_args_list == [call("left"), call("right")]


def test_starts_only_missing_piper_then_confirms():
    device = make_devices()
    device.node.get_node_names.return_value = []
    device.node.count_publishers.return_value = 0

    def start(component):
        device.node.get_node_names.return_value = list(device.PIPER_NODES)
        device.node.count_publishers.return_value = 1

    device._start.side_effect = start
    assert device.run()["enabled"]
    device._start.assert_called_once_with("piper")
    device._enable.assert_not_called()


def test_rejects_incomplete_or_duplicate_driver_graph():
    device = make_devices()
    device.node.get_node_names.return_value = ["piper_left_ctrl_node"]
    with pytest.raises(DomainError, match="不完整或重复"):
        device.run()
    device._start.assert_not_called()
    device._enable.assert_not_called()


def test_failed_motor_confirmation_is_returned_to_the_web():
    device = make_devices()
    device._driver_enabled.side_effect = lambda arm: arm == "left"
    device._enable.side_effect = [None, DomainError("右臂驱动未确认电机使能。", 503)]
    with pytest.raises(DomainError, match="右臂驱动未确认"):
        device.run()
    assert device._enable.call_args_list == [call("left"), call("right")]


def test_driver_enable_requires_affirmative_ros_receipt():
    device = make_devices()
    del device._enable
    device.pending = {}
    device.request_type = SimpleNamespace
    future = device.clients["right"].call_async.return_value
    future.add_done_callback.side_effect = lambda callback: callback(future)
    future.result.return_value = SimpleNamespace(enable_response=False)
    with pytest.raises(DomainError, match="右臂驱动未确认"):
        device._enable("right")
    assert device.clients["right"].call_async.call_args.args[0].enable_request is True
