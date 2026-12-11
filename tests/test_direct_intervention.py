from fastapi.testclient import TestClient
from test_inference_workspace import connected_app


def test_mark_api_passes_identity_and_does_not_send_takeover(settings_factory):
    app,calls,states=connected_app(settings_factory)
    state=states['stage2.test']['rl_training']
    state.update(training_contract={"schema":"replay_chunks_critic_updates_v1","digest":"native"},run_id="run",session_active=True,running=True,phase="running",source="vla",
        phase_rtc_supported=True,vla_rtc_mode="training_prefix",effective_rtc_mode="off",
        stage2_active=True,stage2_segment_id=1,direct_intervention_supported=True,control_actions=["mark_intervention"])
    body=dict(action="mark_intervention",session_id="42",run_id="run",request_id="mark-test")
    with TestClient(app,headers={'Authorization':'Bearer '+app.state.service.settings.token}) as http:
        assert http.post('/api/inference/rlt/control',json={**body,'session_id':'41'}).status_code==409
        assert not calls
        response=http.post('/api/inference/rlt/control',json=body)
        assert response.status_code==200,response.text
        assert [c[2]['action'] for c in calls]==['mark_intervention']
        assert calls[0][2]['episode_id']==42 and calls[0][2]['run_id']=='run'
        state.update(running=True,human_control=True)
        assert http.post('/api/inference/rlt/control',json={**body,'request_id':'mark-next'}).status_code==409
        assert len(calls)==1
