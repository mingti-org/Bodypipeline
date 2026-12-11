from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from pipeline.client.app import create_app
from pipeline.client.rollouts import RolloutService
from pipeline.shared.core import DomainError, file_hash
from test_rollout_publication import publication, publish, make_raw
from test_rollouts import Recorder, request


def test_generated_directory_uses_shanghai_date_and_survives_toggle_restart(publication, monkeypatch):
    p = publication
    class Clock:
        @staticmethod
        def now(zone):
            return datetime(2026, 11, 20, 16, 30, tzinfo=timezone.utc).astimezone(zone)
    monkeypatch.setattr('pipeline.client.rollout_publication.datetime', Clock)
    value = p.rollouts.generate_path('  螺丝装配  ')
    output = value['output']
    assert output['date'] == '20261121'
    assert output['data_path'] == str(p.capture._capture_root() / 'rollout_螺丝装配_20261121')
    assert not Path(output['data_path']).exists()  # No empty task directory from previewing.
    p.rollouts.settings(False)
    restored = RolloutService(p.settings, p.capture.profile, SimpleNamespace(status=lambda: {}))
    assert restored.output == output and not restored.auto_record


@pytest.mark.parametrize('name', ['', '../outside', 'a/b', 'a\\b', '..', 'x\x00y', 'x'*65, '😀'*64])
def test_invalid_task_cannot_change_saved_destination(publication, name):
    p = publication
    saved = p.rollouts.generate_path('valid')['output']
    with pytest.raises(DomainError):
        p.rollouts.generate_path(name)
    assert p.rollouts.output == saved


def test_symlink_destination_rejected(publication, tmp_path):
    p = publication
    output = p.rollouts.generate_path('safe')['output']
    Path(output['data_path']).symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(DomainError, match='符号链接'):
        p.rollouts.generate_path('safe')


def test_new_path_publishes_raw_and_hdf5_without_overwriting(publication):
    p = publication
    output = p.rollouts.generate_path('装配')['output']
    p.row['output'] = output
    p.row['dataset_name'] = output['dataset_name']
    p.rollouts._save(p.row)
    first = publish(p)
    directory = Path(output['data_path'])
    assert Path(first['published_path']) == directory/'episode1.hdf5'
    assert Path(first['published_raw_path']) == directory/'episode1.raw'
    assert first['dataset_name'] == output['dataset_name']
    before = file_hash(Path(first['published_path']))
    second = deepcopy(p.row)
    second['id'] = 'b'*32
    second.pop('capture_id', None)
    for field in ['conversion_state', 'published_path', 'published_raw_path']:
        second.pop(field, None)
    source = p.rollouts.root / second['id']
    source.mkdir()
    make_raw(source/'observations.raw', {'episode_id':second['id'], 'profile':p.capture.profile})
    p.rollouts._save(second)
    p.row = second
    result = publish(p)
    assert Path(result['published_path']) == directory/'episode2.hdf5'
    assert file_hash(Path(first['published_path'])) == before


def test_generated_path_is_fixed_during_recording_and_dagger_keeps_own_name(publication, monkeypatch):
    p = publication
    p.rollouts.rows.clear()
    recorder = Recorder()
    monkeypatch.setattr('pipeline.client.rollouts.create_provider', lambda *a: recorder)
    output = p.rollouts.generate_path('装配')['output']
    with pytest.raises(DomainError, match='路径已变化'):
        p.rollouts.begin(request(rollout_path='/different'), 'enactive', 'start')
    assert recorder.started == 0
    row, _ = p.rollouts.begin(request(rollout_path=output['data_path']), 'enactive', 'start')
    assert row['output'] == output
    with pytest.raises(DomainError, match='尚未结束'):
        p.rollouts.generate_path('different')
    resumed, created = p.rollouts.begin(request(request_id='resume-one', rollout_path=output['data_path']), 'enactive', 'start')
    assert resumed is row and not created
    p.rollouts.current = None
    dagger, _ = p.rollouts.begin(request(request_id='dagger-one', dataset_name='示教数据'), 'enactive', 'dagger')
    assert 'output' not in dagger and dagger['dataset_name'] == '示教数据'
    task, collector, directory = p.pub._destination(dagger)
    assert task == '示教数据' and collector == '' and directory.parent.name == '示教数据'


def test_path_api_is_authenticated_and_never_starts_hardware(settings_factory, tmp_path, monkeypatch):
    settings = settings_factory(local_roots={'default':str(tmp_path/'data')},
        capture={'data_root':str(tmp_path/'data'), 'rollout':{'enabled':True, 'min_free_bytes':0}})
    app = create_app(settings, background=False)
    calls = []
    monkeypatch.setattr(app.state.inference, 'action', lambda *a: calls.append(a))
    with TestClient(app) as client:
        assert client.post('/api/inference/rollouts/path', json={'task_name':'装配'}).status_code == 401
        client.headers['Authorization'] = 'Bearer '+settings.token
        assert client.post('/api/inference/rollouts/path', json={'task_name':'../outside'}).status_code == 400
        assert client.post('/api/inference/rollouts/path', json={'task_name':'x','data_path':'/tmp'}).status_code == 422
        response = client.post('/api/inference/rollouts/path', json={'task_name':'装配'})
        assert response.status_code == 200
        assert Path(response.json()['output']['data_path']).parent == tmp_path/'data'
        assert calls == [] and app.state.rollouts.current is None
