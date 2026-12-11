import threading
from types import SimpleNamespace

import numpy as np
import pytest
from test_control_modes import mode_app, client
from test_arx_replay_bridge import make_control, request

from pipeline.client.control_modes import ControlModeService
from pipeline.client.replay_providers.arx_resident_backend import ResidentReplayTransport, ResidentRosBackend
from pipeline.shared.core import DomainError


def configured(settings_factory):
    app, commands, states = mode_app(settings_factory)
    app.state.replay.enabled = True
    app.state.replay.provider = SimpleNamespace()
    return app, commands, states


def test_replay_mode_quiesces_and_excludes_capture_and_inference(settings_factory):
    app, commands, _ = configured(settings_factory)
    with client(app) as http:
        result = http.post('/api/control-mode', json={'mode': 'replay'})
        assert result.status_code == 200, result.text
        row = result.json()
        assert row['mode'] == 'replay' and not row['switching']
        assert app.state.service.adapter.control_mode == 'inference'
        assert commands[-1][2] == {'action': 'robot_quiesce'}
        modes = app.state.service.control_modes
        for mode in ['capture', 'inference']:
            with pytest.raises(DomainError):
                modes.require(mode)
        modes.require('replay')
        assert http.get('/api/replay/status').json()['control_mode']['mode'] == 'replay'
        assert http.post('/api/control-mode', json={'mode': 'capture'}).json()['mode'] == 'capture'
        with pytest.raises(DomainError):
            modes.require('replay')


def test_same_driver_inference_selection_relinquishes_replay(settings_factory):
    app, _, _ = configured(settings_factory)
    with client(app) as http:
        http.post('/api/control-mode', json={'mode': 'replay'}).raise_for_status()
        row = http.post('/api/control-mode', json={'mode': 'inference'}).json()
        assert row['mode'] == 'inference' and not row['switching']
        assert not app.state.service.control_modes.replay_selected


def test_disabled_replay_cannot_be_selected(settings_factory):
    app, commands, _ = mode_app(settings_factory)
    with client(app) as http:
        assert http.post('/api/control-mode', json={'mode': 'replay'}).status_code == 409
        assert app.state.service.adapter.control_mode == 'capture'
        assert not commands


def test_busy_or_unconfirmed_switch_cannot_grant_replay(settings_factory, monkeypatch):
    app, _, states = configured(settings_factory)
    modes = app.state.service.control_modes
    states['inference.test']['control_pending'] = True
    with client(app) as http:
        assert http.post('/api/control-mode', json={'mode': 'replay'}).status_code == 409
        assert not modes.replay_selected
        states['inference.test']['control_pending'] = False
        monkeypatch.setattr(app.state.service.adapter, 'set_control_mode',
                            lambda mode: {'mode': mode, 'switching': True})
        assert http.post('/api/control-mode', json={'mode': 'replay'}).status_code == 503
        assert not modes.replay_selected


def test_replay_ownership_survives_client_restart_only_with_matching_driver(settings_factory):
    app, _, _ = configured(settings_factory)
    modes = app.state.service.control_modes
    modes.switch('replay')
    app.state.service.settings.capture['switch_control_modes'] = True
    restored = ControlModeService(app.state.service.settings, app.state.service, app.state.inference, app.state.replay)
    assert restored.status()['mode'] == 'replay'
    app.state.service.adapter.control_mode = 'capture'
    assert restored.status()['mode'] == 'capture'


def test_start_requires_replay_mode_before_probe_or_motion(settings_factory):
    app, _, _ = configured(settings_factory)
    with pytest.raises(DomainError, match='数据回放模式'):
        app.state.replay.start('default', 'nonexistent.hdf5', 'no-motion')


def test_capture_reset_cannot_interrupt_replay(settings_factory):
    app, _, _ = configured(settings_factory)
    app.state.replay.row['state'] = 'RUNNING'
    with pytest.raises(DomainError, match='停止当前回放'):
        app.state.service.reset_arm()
    app.state.replay.row['state'] = 'IDLE'


def test_resident_graph_requires_controller_and_only_configured_observers():
    transport = ResidentReplayTransport.__new__(ResidentReplayTransport)
    transport.closed, transport.error = False, None
    transport.nodes, transport.topics, transport.feedback_topics = ['left'], ['/command'], ['/feedback']
    transport.observers = ['recorder']
    entry = lambda name: SimpleNamespace(node_name=name, topic_type='arx5_arm_msg/msg/RobotStatus')
    targets = [entry('left'), entry('recorder')]
    transport.node = SimpleNamespace(get_subscriptions_info_by_topic=lambda topic: targets,
                                    get_publishers_info_by_topic=lambda topic: [entry('left')])
    transport.check()
    targets.append(entry('another_controller'))
    with pytest.raises(DomainError):
        transport.check()


def test_resident_publication_preserves_grippers_and_sets_fresh_stamps():
    transport = ResidentReplayTransport.__new__(ResidentReplayTransport)
    sent = []
    stamp = object()
    transport.message = lambda: SimpleNamespace(header=SimpleNamespace())
    transport.node = SimpleNamespace(get_clock=lambda: SimpleNamespace(now=lambda: SimpleNamespace(to_msg=lambda: stamp)))
    transport.publishers = [SimpleNamespace(publish=sent.append), SimpleNamespace(publish=sent.append)]
    values = np.arange(14) * .1 - .5
    transport.publish(values)
    assert sent[0].joint_pos == values[:7].tolist()
    assert sent[1].joint_pos == values[7:].tolist()
    assert all(msg.header.stamp is stamp for msg in sent)


def test_no_publication_before_both_controller_gates_acknowledge():
    backend = ResidentRosBackend.__new__(ResidentRosBackend)
    backend.control, backend.transport = make_control()
    attempts = []
    def service(action):
        def attempt():
            acquired = backend.control.mutex.acquire(blocking=False)
            attempts.append(acquired)
            if acquired:
                backend.control.mutex.release()
        thread = threading.Thread(target=attempt)
        thread.start()
        thread.join()
        assert not backend.transport.sent
    backend.transport.service = service
    backend.request('/start', request())
    assert attempts == [False]
    backend.control.tick()
    assert len(backend.transport.sent) == 1


def test_partial_controller_gate_failure_cannot_publish():
    backend = ResidentRosBackend.__new__(ResidentRosBackend)
    backend.control, backend.transport = make_control()
    calls = []
    def fail(action):
        calls.append(action)
        if action == 'remember_fold':
            raise DomainError('right controller refused')
    backend.transport.service = fail
    with pytest.raises(DomainError):
        backend.request('/start', request())
    backend.control.tick()
    assert backend.control.motion.target is None and not backend.transport.sent
    assert backend.control.motion.phase == 'holding'
    assert calls == ['remember_fold', 'select_inference']


def test_ros_timer_never_blocks_service_reply_executor_on_replay_lock():
    backend = ResidentRosBackend.__new__(ResidentRosBackend)
    backend.control, backend.transport = make_control()
    completed = threading.Event()
    with backend.control.mutex:
        thread = threading.Thread(target=lambda: (backend._tick(), completed.set()), daemon=True)
        thread.start()
        assert completed.wait(.3), 'timer blocked ROS service reply processing'
        assert not backend.transport.sent
    thread.join(timeout=1)


def test_alignment_uses_feedback_and_clock_after_control_acknowledgement():
    from test_arx_replay_bridge import Motion
    class TimedMotion(Motion):
        def begin(self, *args):
            self.begun_at = args[-1]
            super().begin(*args)
    clock = [0.0]
    control, transport = make_control(motion_factory=TimedMotion, clock=lambda: clock[0])
    def acknowledge():
        assert control.motion.phase == 'idle'
        clock[0] = 2.0
        transport.q[:] = .15
    control.start(request(), before_motion=acknowledge)
    assert control.motion.begun_at == 2.0
    np.testing.assert_array_equal(control.motion.target, transport.q)


def test_invalid_trajectory_never_opens_controller_gates():
    control, _ = make_control()
    calls = []
    with pytest.raises(DomainError):
        control.start(request(values=[[6] * 14]), before_motion=lambda: calls.append(True))
    assert not calls and control.motion.target is None


def test_stale_feedback_after_acknowledgement_cannot_start_motion():
    control, transport = make_control()
    def acknowledge():
        transport.fresh = False
    with pytest.raises(DomainError, match='反馈不新鲜'):
        control.start(request(), before_motion=acknowledge)
    assert control.motion.phase == 'idle' and control.motion.target is None


def test_failed_handshake_cleanup_never_creates_a_hold_target():
    backend = ResidentRosBackend.__new__(ResidentRosBackend)
    backend.control, backend.transport = make_control()
    def service(action):
        if action == 'remember_fold':
            raise DomainError('controller acknowledgement failed')
    backend.transport.service = service
    with pytest.raises(DomainError):
        backend.request('/start', request())
    backend.request('/stop', {'owner': 'failed-start'})
    backend._tick()
    assert backend.control.motion.target is None and not backend.transport.sent


def test_service_timeout_identifies_stage_and_unconfirmed_arm(monkeypatch):
    import pipeline.client.replay_providers.arx_resident_backend as module
    transport = ResidentReplayTransport.__new__(ResidentReplayTransport)
    transport.nodes = ['arm_slave_l', 'arm_slave_r']
    transport.trigger = SimpleNamespace(Request=SimpleNamespace)
    cancelled = []
    left = SimpleNamespace(done=lambda: True)
    right = SimpleNamespace(done=lambda: False, cancel=lambda: cancelled.append('right'))
    transport.clients = {'remember_fold': [
        SimpleNamespace(wait_for_service=lambda **kwargs: True, call_async=lambda _: left),
        SimpleNamespace(wait_for_service=lambda **kwargs: True, call_async=lambda _: right),
    ]}
    times = iter([0.0, 6.0])
    monkeypatch.setattr(module.time, 'monotonic', lambda: next(times))
    with pytest.raises(DomainError, match='回放控制权接管.*arm_slave_r'):
        transport.service('remember_fold')
    assert cancelled == ['right']
