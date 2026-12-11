import json
import os
import signal
import subprocess
import sys

import pytest

from pipeline.client.policy_process import OwnedPolicyProcess
from pipeline.shared.core import DomainError


def test_live_policy_wins_over_previous_executor_session(settings_factory):
    from test_inference_workspace import connected_app

    app, commands, states = connected_app(settings_factory)
    service = app.state.inference
    states['inference.test']['checkpoint'] = '/old/checkpoint-7299'
    # The fixture policy reports /weights/one independently of native /state.
    status = service.status()
    assert status['checkpoint_path'] == '/weights/one'
    assert status['executor_checkpoint_path'] == '/old/checkpoint-7299'
    assert status['policy_connected']
    service._verify_checkpoint('inference', states['inference.test'], '/weights/one')
    with pytest.raises(DomainError, match='输入路径不同'):
        service._verify_checkpoint('inference', states['inference.test'], '/old/checkpoint-7299')
    assert not commands


def test_offline_model_does_not_display_previous_model_as_loaded(settings_factory, monkeypatch):
    from test_inference_workspace import connected_app

    app, _, states = connected_app(settings_factory)
    service = app.state.inference
    status = service._status({'inference': states['inference.test']}, {}, policy={})
    assert status['checkpoint_path'] is None
    assert not status['policy_connected']
    monkeypatch.setattr(service, '_policy_health', lambda: None)
    with pytest.raises(DomainError, match='模型服务未连接'):
        service._verify_checkpoint('inference', states['inference.test'], '/weights/one')


def test_managed_training_uses_its_own_model_not_standalone(settings_factory):
    from test_inference_workspace import connected_app

    app, _, states = connected_app(settings_factory)
    states['stage2.test'].update(checkpoint='/training/checkpoint', rl_training={'session_active': True})
    service = app.state.inference
    status = service._status({'inference': states['inference.test'], 'stage2': states['stage2.test']}, {},
                             policy={'checkpoint': '/different/standalone'})
    assert status['checkpoint_path'] == '/training/checkpoint'
    service._verify_checkpoint('stage2', states['stage2.test'], '/training/checkpoint')


def test_owned_model_can_be_adopted_without_restart_and_stale_pid_is_rejected(tmp_path):
    process = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], start_new_session=True)
    record = tmp_path / 'policy.json'
    try:
        OwnedPolicyProcess.remember(str(record), process.pid)
        restored = OwnedPolicyProcess.restore(record)
        assert restored.pid == process.pid and restored.poll() is None
        data = json.loads(record.read_text())
        data['start_ticks'] = 'wrong'
        record.write_text(json.dumps(data))
        assert OwnedPolicyProcess.restore(record) is None
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=5)
        assert restored.wait(timeout=1) == 0
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
