from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app
from test_inference_rlt_switch import FakeRLT
from test_paper_warmup import configured
from pipeline.client.rlt_session import RLTSession
from pipeline.shared.core import DomainError


@pytest.mark.parametrize('rtc', ['off', 'inference', 'training'])
def test_warmup_status_allows_segment_before_actor_ready_except_rtc(settings_factory, rtc):
    app, _, states = connected_app(settings_factory)
    provider = app.state.inference
    automatic = FakeRLT()
    automatic.snapshot = lambda: {'paper_warmup': True}
    automatic.owns_ready = lambda training: True
    provider.rlt_session = automatic
    provider.rlt_enabled = True
    provider.inference_rtc = rtc == 'inference'
    provider.training_rtc = rtc == 'training'
    native = states['stage2.test']['rl_training']
    native.update(standby=True, session_active=True, warmup_actor_ready=False)
    result = provider.status()
    assert result['stage2_ready']
    assert result['capabilities']['stage2'] is (rtc == 'off')
    native.update(phase='running', running=True, standby=False, source='vla')
    assert provider.status()['capabilities']['stage2'] is (rtc == 'off')


def test_warmup_enter_sends_segment_start_without_actor_handoff(settings_factory, tmp_path):
    settings, service = configured(settings_factory, tmp_path)
    settings.root.mkdir(parents=True, exist_ok=True)
    calls = []
    native = {'run_output_dir': str(tmp_path/'one'/'runs'), 'run_id': 'run', 'episode_id': 7,
              'session_active': True, 'running': True, 'phase': 'running', 'source': 'vla',
              'warmup_actor_ready': False, 'control_actions': ['stage2_start']}
    provider = SimpleNamespace(_state=lambda mode: {'rl_training': native},
        rlt_control=lambda body: calls.append(body) or {'ok': True})
    session = RLTSession(settings, service, provider)
    session._save(job_id='one', profile='task', phase='running', paper_warmup=True)
    service.get = lambda identity: {'state': 'RUNNING'}
    service.directory = lambda identity: tmp_path/'one'
    body = {'checkpoint_path': service.profiles['task']['checkpoint'], 'prompt': 'task',
            'run_id': 'run', 'session_id': '7', 'request_id': 'warmup-segment'}
    assert session.enter(body) == {'ok': True}
    assert calls == [{'action': 'stage2_start', 'run_id': 'run', 'session_id': '7',
                      'request_id': 'warmup-segment'}]
    assert native['source'] == 'vla'
    with pytest.raises(DomainError, match='请先开始 VLA'):
        session._start_actor({**native, 'phase': 'ready'}, 'early-actor')
    with pytest.raises(DomainError, match='回合已变化'):
        session.enter({**body, 'session_id': '6'})
    assert len(calls) == 1


@pytest.mark.parametrize('segment', [0, 1])
@pytest.mark.parametrize('active', [False, True])
@pytest.mark.parametrize('result', ['success', 'failed', 'discard'])
def test_segment_feedback_before_during_and_after_interval(settings_factory, segment, active, result):
    app, calls, states = connected_app(settings_factory)
    native = states['stage2.test']['rl_training']
    native.update(run_id='run', session_active=True, running=True, phase='running',
                  stage2_active=active, stage2_segment_id=segment, source='vla',
                  control_actions=['stage2_start', 'stage2_end', 'discard'],
                  insertion_phase={'required': True, 'started': False})
    with TestClient(app, headers={'Authorization': 'Bearer '+app.state.service.settings.token}) as http:
        response = http.post('/api/inference/feedback', json={
            'result': result, 'run_id': 'run', 'session_id': '42', 'request_id': 'segment-label'})
    allowed = active or segment > 0 or result == 'discard'
    assert response.status_code == (200 if allowed else 409), response.text
    if allowed:
        expected = 'failure' if result == 'failed' else result
        if active and result != 'discard':
            expected = 'stage2_' + expected
        assert calls[0][2]['action'] == expected
    else:
        assert not calls


@pytest.mark.parametrize('records,updates', [(59, 2999), (60, 2999), (60, 3000), (60, 8000)])
def test_versioned_progress_separates_replay_eligibility_and_actual_control(settings_factory, tmp_path, records, updates):
    from test_paper_warmup import WARMUP_POLICY
    from pipeline.client.training_policy import SCHEMA
    settings, service = configured(settings_factory, tmp_path)
    session = RLTSession(settings, service, None)
    session._save(job_id='one', phase='standby', paper_warmup=True, schema=SCHEMA,
                  contract_digest='native-digest', warmup_criteria=WARMUP_POLICY)
    service.get = lambda identity: {'state': 'RUNNING'}
    service.directory = lambda identity: tmp_path/'one'
    native = {'run_output_dir': str(tmp_path/'one/runs'),
        'training_contract': {'schema': SCHEMA, 'digest': 'native-digest'},
        'replay_readiness': {'trainable_records': records, 'ready': records >= 60, 'replay_seeded': records >= 60,
            'vla_warmup': {'schema': SCHEMA, 'critic_updates': updates, 'actor_updates': 17,
                           'actor_eligible': updates >= 3000, 'completed_episodes': 4}},
        'actor_weight_schedule': {'step': updates, 'ramp_updates': 8000, 'progress': updates/8000},
        'actor_control': {'eligible': updates >= 3000, 'active': False, 'source': 'vla'},
        'manual_acceptance': {'policy_version': 99999}}
    progress = session.warmup_progress(native)
    assert progress['replay_records'] == records
    assert progress['replay_ready'] == (records >= 60)
    assert progress['actor_eligible'] == (updates >= 3000)
    assert progress['actor_updates'] == 17  # Never infer this from Critic cadence.
    assert progress['weight_schedule']['step'] == updates
    assert not progress['actor_control']['active']
    for stale in ({**native, 'run_output_dir': str(tmp_path/'other')},
                  {**native, 'training_contract': {'schema': SCHEMA, 'digest': 'wrong'}},
                  {**native, 'training_contract': {'schema': 'loss_threshold_warmup_v2', 'digest': 'native-digest'}}):
        assert not session.owns_ready(stale)
        unknown = session.warmup_progress(stale)
        assert not unknown['ready']
        assert unknown['replay_records'] is None and unknown['critic_updates'] is None
        assert unknown['actor_updates'] is None and unknown['completed_episodes'] is None
        assert unknown['weight_schedule']['step'] is None


@pytest.mark.parametrize('action', ['actor_preview_start', 'actor_preview_accept', 'actor_preview_resume', 'actor'])
@pytest.mark.parametrize('advertised', [False, True])
def test_new_schema_api_rejects_preview_and_premature_actor(settings_factory, action, advertised):
    from pipeline.client.training_policy import SCHEMA
    app, calls, states = connected_app(settings_factory)
    native = states['stage2.test']['rl_training']
    native.update(run_id='run', session_active=True, running=True, phase='running',
                  training_contract={'schema': SCHEMA, 'digest': 'native'},
                  replay_readiness={'vla_warmup': {'schema': SCHEMA, 'critic_updates': 2999, 'actor_eligible': False}},
                  control_actions=[action] if advertised else [])
    with TestClient(app, headers={'Authorization': 'Bearer '+app.state.service.settings.token}) as http:
        result = http.post('/api/inference/rlt/control', json={
            'action': action, 'run_id': 'run', 'session_id': '42', 'request_id': 'rejected-control'})
    assert result.status_code == 400, result.text
    assert not calls


@pytest.mark.parametrize('updates', [2999, 3000])
def test_new_schema_allows_stage2_recording_independently_of_actor(settings_factory, updates):
    from pipeline.client.training_policy import SCHEMA
    app, calls, states = connected_app(settings_factory)
    native = states['stage2.test']['rl_training']
    native.update(run_id='run', session_active=True, running=True, phase='running', source='vla',
                  training_contract={'schema': SCHEMA, 'digest': 'native'},
                  replay_readiness={'vla_warmup': {'critic_updates': updates, 'actor_eligible': updates >= 3000}},
                  control_actions=['stage2_start', 'stage2_end'])
    with TestClient(app, headers={'Authorization': 'Bearer '+app.state.service.settings.token}) as http:
        for action in ['stage2_start', 'stage2_end']:
            if action == 'stage2_end':
                native.update(stage2_active=True, running=True)
                assert app.state.inference.status()['rlt_stage'] == 'stage2'
            result = http.post('/api/inference/rlt/control', json={
                'action': action, 'run_id': 'run', 'session_id': '42', 'request_id': 'record-'+action})
            assert result.status_code == 200, result.text
    assert [call[2]['action'] for call in calls] == ['stage2_start', 'stage2_end']


@pytest.mark.parametrize('advertised', [False, True])
def test_eligible_actor_requires_explicit_control_capability(settings_factory, advertised):
    from pipeline.client.training_policy import SCHEMA
    app, calls, states = connected_app(settings_factory)
    native = states['stage2.test']['rl_training']
    native.update(run_id='run', session_active=True, running=True, phase='running',
        training_contract={'schema': SCHEMA, 'digest': 'native'},
        replay_readiness={'vla_warmup': {'critic_updates': 3000, 'actor_eligible': True}},
        control_actions=['actor'] if advertised else [])
    with TestClient(app, headers={'Authorization':'Bearer '+app.state.service.settings.token}) as http:
        response = http.post('/api/inference/rlt/control', json={
            'action':'actor','run_id':'run','session_id':'42','request_id':'eligible-actor'})
    assert response.status_code == (200 if advertised else 409), response.text
    assert len(calls) == int(advertised)


@pytest.mark.parametrize('eligible', [False, True])
def test_start_actor_cannot_use_legacy_manual_acceptance(settings_factory, tmp_path, eligible):
    from pipeline.client.training_policy import SCHEMA
    from test_paper_warmup import WARMUP_POLICY
    settings, service = configured(settings_factory, tmp_path)
    calls = []
    provider = SimpleNamespace(urls={'stage2':'http://worker'},call=lambda *a:calls.append(a))
    session = RLTSession(settings, service, provider)
    session._save(job_id='one',phase='standby',paper_warmup=True,schema=SCHEMA,
                  contract_digest='native',warmup_criteria=WARMUP_POLICY)
    service.get = lambda identity: {'state':'RUNNING'}
    service.directory = lambda identity: tmp_path/'one'
    status = {'phase':'ready','run_id':'run','episode_id':1,'run_output_dir':str(tmp_path/'one/runs'),
        'training_contract':{'schema':SCHEMA,'digest':'native'},
        'warmup_actor_ready':True,'manual_acceptance':{'policy_version':99},
        'replay_readiness':{'vla_warmup':{'actor_eligible':eligible}},'control_actions':['start_actor']}
    if eligible:
        session._start_actor(status,'explicit-start')
        assert calls[0][2]['action']=='start_actor'
    else:
        with pytest.raises(DomainError, match='尚无接管资格'):
            session._start_actor(status,'early-start')
        assert not calls
