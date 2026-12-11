import threading
from types import SimpleNamespace

import pytest

from pipeline.client.inference_backends import InferenceBackends
from pipeline.shared.core import DomainError


@pytest.fixture
def engines(tmp_path, monkeypatch):
    state = {'connected': True, 'policy_connected': True, 'inference_active': False, 'preparing': False}
    calls = []
    class Provider:
        def __init__(self, *args):
            pass

        def status(self):
            return dict(state)

        def _policy_health(self):
            return {'compute_engine': self.compute_engine} if state['policy_connected'] else None

        def stop_strategy(self):
            # Status must remain available and a concurrent mutation must be rejected.
            assert router.status()['preparing']
            with pytest.raises(DomainError):
                router.invoke('set_training_rtc', True, '/weights/new')
            calls.append('stop')
            state['policy_connected'] = False

        def set_training_rtc(self, *args):
            calls.append(('rtc', args))
            return self.status()

        def action(self, *args):
            calls.append(args)
            return self.status()

        def close(self):
            calls.append('close')

    import pipeline.client.inference_backends as module
    monkeypatch.setattr(module, 'InferenceService', Provider)
    monkeypatch.setattr(module, 'PhyaiInferenceService', lambda *a: pytest.fail('second executor created'))
    settings = SimpleNamespace(root=tmp_path, capture={'inference': {
        'backends': {'enactive': {}, 'phyai': {}}, 'phyai_engine_command': ['worker']}})
    capture = SimpleNamespace(lock=threading.RLock(), sync_continuous=lambda: None,
                              recording_blocks=lambda owner: False)
    router = InferenceBackends(settings, capture, SimpleNamespace(row={'state': 'IDLE'}))
    return SimpleNamespace(router=router, state=state, calls=calls)


def test_switch_preserves_single_executor_dagger_and_training_rtc(engines):
    r = engines.router
    assert r.providers['enactive'] is r.providers['phyai'] is r.providers['auto']
    result = r.select_backend('phyai', 'enactive')
    assert result['supports_dagger'] and result['supports_stage2'] and result['unified_engine']
    assert result['execution_provider'] == 'enactive'
    assert result['backend'] == 'phyai' and not result['preparing']
    assert r.episode_backend.compute_engine == 'phyai'
    r.invoke('set_training_rtc', True, '/weights/any-new-checkpoint', expected='phyai')
    r.invoke('action', 'dagger', {'prompt': 'Task'}, expected='phyai')
    assert engines.calls == ['stop', ('rtc', (True, '/weights/any-new-checkpoint')), ('dagger', {'prompt': 'Task'})]
    r.close()
    assert engines.calls.count('close') == 1


def test_switch_failure_releases_reservation_and_keeps_selection(engines):
    r = engines.router
    def fail():
        raise DomainError('unload timeout', 504)
    r.episode_backend.stop_strategy = fail
    with pytest.raises(DomainError):
        r.select_backend('phyai', 'enactive')
    assert r.operation is None and r.selected == 'enactive'
    engines.state['policy_connected'] = False
    assert r.select_backend('phyai')['backend'] == 'phyai'
    with pytest.raises(DomainError):
        r.invoke('action', 'start', {}, expected='enactive')
    assert r.operation is None


def test_guidance_rtc_uses_native_or_auto_without_losing_training_rtc(engines):
    r = engines.router
    r.episode_backend.inference_rtc = True
    with pytest.raises(DomainError, match='Inference RTC'):
        r.select_backend('phyai')
    assert r.selected == 'enactive' and engines.calls == [] and r.operation is None
    assert r.select_backend('auto')['inference_rtc']['guidance_supported']
    r.episode_backend.inference_rtc = False
    assert not r.select_backend('phyai')['inference_rtc']['guidance_supported']


@pytest.mark.parametrize('flag', ['inference_active', 'dagger_active', 'stage2_active', 'preparing', 'model_loading'])
def test_switch_refuses_active_owner_then_recovers_without_restart(engines, flag):
    r = engines.router
    engines.state[flag] = True
    with pytest.raises(DomainError):
        r.select_backend('phyai')
    assert engines.calls == []
    engines.state[flag] = False
    assert r.select_backend('phyai')['backend'] == 'phyai'
