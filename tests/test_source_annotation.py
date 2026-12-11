from fastapi.testclient import TestClient
from test_inference_workspace import connected_app


def test_success_first_requests_stop_then_source_is_separate(settings_factory):
    app,calls,states=connected_app(settings_factory)
    state=states['stage2.test']['rl_training']
    state.update(run_id='run',session_active=True,running=True,phase='running',source='vla',
        phase_rtc_supported=True,vla_rtc_mode='training_prefix',effective_rtc_mode='training_prefix',
        stage2_active=True,stage2_segment_id=1,result_annotation_supported=True,
        control_actions=['stage2_result','label_source'])
    with TestClient(app,headers={'Authorization':'Bearer '+app.state.service.settings.token}) as http:
        result=http.post('/api/inference/feedback',json=dict(result='success',session_id='42',run_id='run',request_id='stop-test'))
        assert result.status_code==200,result.text
        assert calls[-1][2]['action']=='stage2_result' and calls[-1][2]['result']=='success'
        state.update(running=False,awaiting_label=True,phase='awaiting_source',source_annotation={
            'state':'awaiting_source','stop_confirmed':True,'outcome':'success','execution_source':'vla'})
        result=http.post('/api/inference/rlt/control',json=dict(action='label_source',source='human',session_id='42',run_id='run',request_id='label-test'))
        assert result.status_code==200,result.text
        assert calls[-1][2]['source']=='human' and calls[-1][2]['episode_id']==42
        assert [c[2]['action'] for c in calls]==['stage2_result','label_source']
        result=http.post('/api/inference/rlt/control',json=dict(action='label_source',source='human',session_id='41',run_id='run',request_id='stale-test'))
        assert result.status_code==409 and len(calls)==2


def test_source_enum_is_validated_before_control(settings_factory):
    app,calls,_=connected_app(settings_factory)
    with TestClient(app,headers={'Authorization':'Bearer '+app.state.service.settings.token}) as http:
        result=http.post('/api/inference/rlt/control',json=dict(action='label_source',source='unknown',session_id='42',run_id='run',request_id='bad-source'))
        assert result.status_code==422 and calls==[]


import pytest


@pytest.mark.parametrize('outcome', ['success', 'failed'])
@pytest.mark.parametrize('source', ['vla', 'actor', 'human'])
def test_new_contract_result_end_episode_source_flow(settings_factory, outcome, source):
    from pipeline.client.training_policy import SCHEMA
    app, calls, states = connected_app(settings_factory)
    native = states['stage2.test']['rl_training']
    native.update(run_id='run', session_active=True, running=True, phase='running', source='vla',
        training_contract={'schema': SCHEMA, 'digest': 'native'}, stage2_active=True, stage2_segment_id=1,
        direct_intervention_supported=True, result_annotation_supported=True,
        control_actions=['stage2_result', 'episode_end', 'label_source'])
    with TestClient(app, headers={'Authorization':'Bearer '+app.state.service.settings.token}) as http:
        identity = {'session_id':'42','run_id':'run','request_id':'result-new-contract'}
        response = http.post('/api/inference/feedback', json={**identity, 'result':outcome})
        assert response.status_code == 200, response.text
        native.update(stage2_active=False, awaiting_label=True)
        response = http.post('/api/inference/rlt/control', json={**identity,'request_id':'end-new-contract','action':'episode_end'})
        assert response.status_code == 200, response.text
        native.update(running=False, phase='awaiting_source', source_annotation={
            'state':'awaiting_source','stop_confirmed':True,'outcome':outcome,'execution_source':'vla'})
        response = http.post('/api/inference/rlt/control', json={**identity,'request_id':'source-new-contract','action':'label_source','source':source})
        assert response.status_code == 200, response.text
        assert [c[2]['action'] for c in calls] == ['stage2_result', 'episode_end', 'label_source']
        assert calls[-1][2]['source'] == source


@pytest.mark.parametrize(('result', 'outcome'), [('success', 'success'), ('failed', 'failure')])
def test_stage2_result_not_recorded_until_native_handoff(settings_factory, monkeypatch, result, outcome):
    app, calls, states = connected_app(settings_factory)
    state = states['stage2.test']['rl_training']
    state.update(run_id='run', session_active=True, running=True, phase='running',
                 source='actor', stage2_active=True, stage2_segment_id=1,
                 result_annotation_supported=True)
    original_call = app.state.inference.call

    def call(method, url, body=None):
        if method == 'POST' and url == 'http://stage2.test/control':
            calls.append((method, url, body))
            state.update(control_pending=True, phase_handoff_pending=True)
            return {'ok': True, 'pending': True}
        return original_call(method, url, body)

    monkeypatch.setattr(app.state.inference, 'call', call)
    with TestClient(app, headers={'Authorization': 'Bearer ' + app.state.service.settings.token}) as http:
        reply = http.post('/api/inference/feedback', json={
            'result': result, 'session_id': '42', 'run_id': 'run', 'request_id': 'result-test'})
        assert reply.status_code == 200, reply.text
        assert calls[-1][2]['result'] == outcome
        assert reply.json()['feedback_recorded'] is False and reply.json()['last_feedback'] is None
        state.update(control_pending=False, phase_handoff_pending=False,
                     stage2_active=False, stage2_outcome=outcome, source='vla')
        done = http.get('/api/inference/status').json()
        assert done['feedback_recorded'] is True and done['last_feedback'] == result
        assert done['rl_training']['source'] == 'vla'


def test_stopped_actor_guard_episode_only_accepts_discard(settings_factory):
    app, calls, states = connected_app(settings_factory)
    states['stage2.test']['rl_training'].update(
        run_id='run', session_active=True, running=False, awaiting_label=True, phase='awaiting_label',
        source='actor', actor_guard_fallback=True, stage2_active=True, stage2_segment_id=1,
        result_annotation_supported=True)
    with TestClient(app, headers={'Authorization': 'Bearer ' + app.state.service.settings.token}) as http:
        identity = {'session_id': '42', 'run_id': 'run'}
        for decision in ('success', 'failed'):
            reply = http.post('/api/inference/feedback', json={
                **identity, 'result': decision, 'request_id': 'label-' + decision})
            assert reply.status_code == 409 and '弃用' in reply.text
        assert calls == []
        reply = http.post('/api/inference/feedback', json={
            **identity, 'result': 'discard', 'request_id': 'discard-test'})
        assert reply.status_code == 200, reply.text
        assert [c[2]['action'] for c in calls] == ['discard']
