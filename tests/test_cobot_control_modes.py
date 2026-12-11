import json
import socketserver
import threading
import time

import pytest

from pipeline.client.cobot_control_modes import CobotControlModes
from pipeline.shared.core import DomainError, atomic_json


@pytest.fixture
def console(tmp_path):
    commands = []
    path = tmp_path / "status.json"

    def write(phase="infer", settling=False, at=None, pid=100):
        atomic_json(path, {"phase": phase, "settling": settling,
                           "updated_at": time.time() if at is None else at, "pid": pid})

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            command = json.loads(self.rfile.readline())
            commands.append(command)
            write(command["arg"], settling=True)
            self.wfile.write(b'{"ok":true}\n')
            time.sleep(.2)
            write(command["arg"])

    with socketserver.UnixStreamServer(str(tmp_path / "control.sock"), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        write()
        adapter = CobotControlModes({"runtime_dir": str(tmp_path)}, lambda: True)
        try:
            yield adapter, write, commands
        finally:
            server.shutdown()
            thread.join()


def test_capture_waits_for_console_alignment_before_returning(console):
    modes, _, commands = console
    assert modes.status()["mode"] == "inference"
    assert not commands
    result = modes.switch("capture")
    assert result["mode"] == "capture" and not result["switching"]
    assert commands == [{"cmd": "phase", "arg": "capture"}]
    modes.switch("capture")
    assert len(commands) == 1


def test_inference_leaves_dagger_via_ordinary_infer_phase(console):
    modes, write, commands = console
    write("dagger")
    assert modes.status()["transition_required"]
    assert modes.switch("inference")["phase"] == "infer"
    assert commands == [{"cmd": "phase", "arg": "infer"}]


def test_stale_console_and_missing_feedback_do_not_send_commands(console):
    modes, write, commands = console
    write(at=time.time() - 5)
    with pytest.raises(DomainError, match="状态已过期"):
        modes.switch("capture")
    write()
    modes.feedback_ready = lambda: False
    assert modes.status()["switch_blocked_reason"]
    with pytest.raises(DomainError, match="双臂反馈未就绪"):
        modes.switch("capture")
    assert not commands


def test_reset_waits_for_matching_owner_feedback(console, monkeypatch):
    modes, _, commands = console
    before = {'phase': 'capture', 'settling': False, 'pid': 100}
    sent = []

    class Channel:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def settimeout(self, value): pass
        def connect(self, value): pass
        def sendall(self, data): sent.append(json.loads(data))
        def makefile(self, mode):
            import io
            return io.BytesIO(b'{"ok": true}\n')

    monkeypatch.setattr('pipeline.client.cobot_control_modes.socket.socket', lambda *args: Channel())
    count = [0]

    def snapshot():
        count[0] += 1
        if count[0] == 1: return before
        return {**before, 'home': {'id': sent[0]['request_id'], 'state': 'SUCCEEDED'}}

    monkeypatch.setattr(modes, '_snapshot', snapshot)
    assert modes.reset()['reset']
    assert sent[0]['cmd'] == 'home'
    assert not commands


def test_reset_rejects_active_inference_before_command(console):
    modes, _, commands = console
    with pytest.raises(DomainError, match='采集模式'):
        modes.reset()
    assert not commands


def test_home_keeps_capture_mode_and_terminal_result_requires_resume(console, monkeypatch):
    modes, _, commands = console
    row = {'phase': 'capture', 'settling': False, 'pid': 100,
           'home': {'id': 'one', 'state': 'RUNNING'}}
    monkeypatch.setattr(modes, '_snapshot', lambda: row)
    assert modes.status()['mode'] == 'capture'
    assert modes.status()['switching']
    with pytest.raises(DomainError, match='正在回零'):
        modes.switch('capture')
    assert not commands
    row['home']['state'] = 'FAILED'
    assert modes.status()['mode'] == 'capture'
    assert not modes.status()['switching']
    assert modes.status()['transition_required']
    sent = []
    monkeypatch.setattr(modes, '_request_phase', lambda target: sent.append(target))
    monkeypatch.setattr(modes, '_wait_for_phase', lambda *args: row.update(home=None))
    modes.switch('capture')
    assert sent == ['capture']
    assert not modes.status()['transition_required']
