from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from pipeline.client.capture_sources.arx_ros2 import ArxRos2Source
from pipeline.shared.core import DomainError


class Client:
    def __init__(self, ready_after=0):
        self.ready_after = ready_after
        self.checks = 0
        self.sent = 0

    def service_is_ready(self):
        self.checks += 1
        return self.checks > self.ready_after

    def call_async(self, request):
        self.sent += 1
        future = Future()
        future.set_result(SimpleNamespace(success=True, message='ok'))
        return future


def source(clients):
    row = ArxRos2Source.__new__(ArxRos2Source)
    row.arm_services = {'select_inference': clients}
    row.trigger_type = SimpleNamespace(Request=object)
    return row


def test_cold_start_waits_for_each_service_before_sending_once():
    clients = [Client(2), Client(3)]
    assert source(clients)._arm_service_calls('select_inference', timeout=1) == ['ok', 'ok']
    assert [c.sent for c in clients] == [1, 1]


def test_partial_discovery_never_sends_one_sided_switch():
    clients = [Client(), Client(1000)]
    with pytest.raises(DomainError, match='控制模式切换接口未就绪'):
        source(clients)._arm_service_calls('select_inference', timeout=.01)
    assert [c.sent for c in clients] == [0, 0]


def test_rpc_timeout_is_not_retried_after_service_discovery():
    clients = [Client(), Client()]

    def lost_reply(request):
        clients[1].sent += 1
        return Future()

    clients[1].call_async = lost_reply
    with pytest.raises(DomainError, match='不会自动重发'):
        source(clients)._arm_service_calls('select_inference', timeout=.01)
    assert [c.sent for c in clients] == [1, 1]
