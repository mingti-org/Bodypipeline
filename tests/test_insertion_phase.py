import json

import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app
from test_paper_warmup import configured

from pipeline.shared.core import DomainError


def setup(settings_factory):
    app, calls, states = connected_app(settings_factory)
    training = states['stage2.test']['rl_training']
    training.update(run_id='run-one', session_active=True, running=True, phase='running',
        control_actions=['start_insertion', 'discard', 'actor'],
        insertion_phase={'supported': True, 'required': True, 'started': False, 'pending': False})
    http = TestClient(app, headers={'Authorization': 'Bearer '+app.state.service.settings.token})
    body = {'action': 'start_insertion', 'run_id': 'run-one', 'session_id': '42', 'request_id': 'insertion-001'}
    return http, calls, training, body


def test_insertion_api_forwards_only_bound_phase_control(settings_factory):
    http, calls, training, body = setup(settings_factory)
    response = http.post('/api/inference/rlt/control', json=body)
    assert response.status_code == 200, response.text
    assert calls == [('stage2.test', '/control', {'action': 'start_insertion', 'run_id': 'run-one',
        'episode_id': 42, 'request_id': 'insertion-001'})]


@pytest.mark.parametrize('change', [
    {'running': False}, {'awaiting_label': True}, {'human_control': True}, {'training_paused': True},
    {'control_pending': True}, {'control_actions': []}, {'episode_id': 43}, {'run_id': 'new-run'},
    {'insertion_phase': {}}, {'insertion_phase': {'supported': True, 'started': True}},
    {'insertion_phase': {'supported': True, 'pending': True}},
])
def test_invalid_boundary_never_sends_control(settings_factory, change):
    http, calls, training, body = setup(settings_factory)
    training.update(change)
    response = http.post('/api/inference/rlt/control', json=body)
    assert response.status_code == 409, response.text
    assert not calls


@pytest.mark.parametrize('result', ['success', 'failed', 'discard'])
def test_no_insertion_cannot_be_labeled_success_or_failure(settings_factory, result):
    http, calls, training, body = setup(settings_factory)
    body.pop('action')
    response = http.post('/api/inference/feedback', json={**body, 'result': result})
    assert response.status_code == (200 if result == 'discard' else 409), response.text
    assert len(calls) == (1 if result == 'discard' else 0)


def test_old_whole_task_replay_is_not_silently_reused(settings_factory, tmp_path, monkeypatch):
    _, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: None)
    job = service.create('task', 'warmup', request_id='scope-new-job')
    path = service.directory(job['id'])/'job.json'
    spec = json.loads(path.read_text())
    assert spec['profile']['replay_scope'] == 'insertion_v1'
    del spec['profile']['replay_scope']
    path.write_text(json.dumps(spec))
    before = path.read_bytes()
    with pytest.raises(DomainError, match='旧整流程'):
        service.runtime_profile('task', 'resume', job['id'])
    assert path.read_bytes() == before
