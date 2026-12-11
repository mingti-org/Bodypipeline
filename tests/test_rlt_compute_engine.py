import json
from types import SimpleNamespace

import pytest
import yaml

from test_paper_warmup import configured
from test_unified_compute import engines
from pipeline.client.training import run_job
from pipeline.shared.core import DomainError


@pytest.mark.parametrize('engine', ['enactive', 'phyai', 'auto'])
def test_rlt_job_persists_selected_engine_and_deduplicates(settings_factory, tmp_path, monkeypatch, engine):
    _, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: None)
    runtime = {'engine': engine, 'phyai_command': ['/trusted/python', '-m', 'worker']}
    options = dict(request_id='engine-job', standby=True, vla_rtc_mode='training_prefix', vla_runtime=runtime)
    job = service.create('task', 'warmup', **options)
    assert service.create('task', 'warmup', **options)['id'] == job['id']
    other = 'enactive' if engine == 'phyai' else 'phyai'
    with pytest.raises(DomainError, match='另一任务'):
        service.create('task', 'warmup', **{**options, 'vla_runtime': {'engine': other}})
    directory = service.directory(job['id'])
    assert json.loads((directory/'job.json').read_text())['vla_runtime'] == runtime
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen',
                        lambda *a, **kw: SimpleNamespace(poll=lambda: 0, returncode=0))
    run_job(directory/'job.json')
    cfg = yaml.safe_load((directory/'online.yaml').read_text())
    assert cfg['training']['vla_runtime'] == runtime
    assert cfg['env']['example']['vla_rtc_mode'] == 'training_prefix'
    assert cfg['training']['replay_scope'] == 'insertion_v1'


def test_backend_switch_stops_resident_training_even_without_ordinary_model(engines):
    router = engines.router
    engines.state['policy_connected'] = False
    router.episode_backend.rlt_session = SimpleNamespace(active=lambda: True)
    router.select_backend('phyai')
    assert engines.calls == ['stop']
    assert router.operation is None


def test_prepare_passes_current_engine_instead_of_resume_origin(settings_factory, tmp_path, monkeypatch):
    from pipeline.client.rlt_session import RLTSession
    settings, service = configured(settings_factory, tmp_path)
    settings.root.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr('pipeline.client.rlt_session.threading.Thread',
                        lambda **kw: SimpleNamespace(start=lambda: None))
    provider = SimpleNamespace(_state=lambda mode: {'execution_horizon': 10}, compute_engine='phyai',
                               config={'phyai_engine_command': ['/trusted/worker']})
    session = RLTSession(settings, service, provider)
    session.prepare(service.profiles['task']['checkpoint'], 'task', 'paper_warmup', vla_rtc_mode='off')
    assert session.record['vla_runtime'] == {'engine': 'phyai', 'phyai_command': ['/trusted/worker']}


def test_failed_preparation_clears_pending_even_if_cancel_request_fails():
    import threading
    from pipeline.client.rlt_session import RLTSession
    session = object.__new__(RLTSession)
    session.cancelled = threading.Event()
    session.record = {'launch_request': 'load', 'selection': 'paper_warmup', 'phase': 'loading'}
    session.training = SimpleNamespace(create=lambda *a, **k: {'id': 'job'},
        get=lambda _: {'state': 'FAILED'}, cancel=lambda _: (_ for _ in ()).throw(RuntimeError('cancel failed')))
    session.provider = SimpleNamespace(urls={})
    session._restore_execution_horizon = lambda: None
    session._save = lambda **kw: session.record.update(kw)
    session._prepare('task', {'dashboard_url': 'http://unused'}, {'kind': 'warmup'})
    assert session.record['phase'] == 'failed'
    assert 'cancel failed' in session.record['message']
