import json
from types import SimpleNamespace
import pytest
import yaml
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app
from test_inference_rlt_switch import FakeRLT
from test_paper_warmup import configured
from pipeline.client.training import run_job
from pipeline.shared.core import DomainError


@pytest.mark.parametrize("phase,source,expected", [(False,"vla","training_prefix"),(True,"actor","off"),(True,"vla","training_prefix")])
def test_native_phase_modes_keep_preference_and_allow_stage2(settings_factory,phase,source,expected):
    app,calls,states=connected_app(settings_factory)
    provider=app.state.inference
    automatic=FakeRLT(); automatic.snapshot=lambda:{"paper_warmup":True}
    automatic.owns_ready=lambda training:True
    provider.rlt_session=automatic; provider.rlt_enabled=True
    provider.training_rtc=True; provider.inference_rtc=False
    state=states['stage2.test']['rl_training']
    state.update(session_active=True, running=True, phase="running", source=source,
        phase_rtc_supported=True,vla_rtc_mode="training_prefix",effective_rtc_mode=expected,
        stage2_active=phase,stage2_segment_id=int(phase))
    status=provider.status()
    assert status['capabilities']['stage2']
    assert status['inference_rtc']['training_enabled']
    assert status['inference_rtc']['effective_mode']==expected
    assert status['inference_rtc']['active'] is (expected == 'training_prefix')
    provider.inference_rtc=True
    assert not provider.status()['capabilities']['stage2']


def test_old_worker_cannot_silently_accept_training_rtc(settings_factory):
    app,calls,states=connected_app(settings_factory)
    provider=app.state.inference; provider.training_rtc=True
    with pytest.raises(DomainError,match="分阶段"):
        provider.rlt_control(dict(action="stage2_start",session_id="42",request_id="phase-test"))
    assert not calls


def test_stage2_control_and_success_are_forwarded_with_current_identity(settings_factory):
    app,calls,states=connected_app(settings_factory)
    provider=app.state.inference; provider.training_rtc=True
    state=states['stage2.test']['rl_training']
    state.update(run_id="run",session_active=True,running=True,phase="running",source="vla",
        phase_rtc_supported=True,vla_rtc_mode="training_prefix",effective_rtc_mode="training_prefix",
        stage2_active=False,stage2_segment_id=0,control_actions=["stage2_start","stage2_success"])
    provider.rlt_control(dict(action="stage2_start",session_id="42",run_id="run",request_id="phase-start"))
    assert calls[-1][2]['action']=="stage2_start"
    state.update(stage2_active=True,stage2_segment_id=1,source="actor",effective_rtc_mode="off",running=True,label=None)
    with TestClient(app,headers={'Authorization':'Bearer '+app.state.service.settings.token}) as http:
        response=http.post('/api/inference/feedback',json=dict(result="success",session_id="42",run_id="run",request_id="phase-success"))
    assert response.status_code==200,response.text
    assert calls[-1][2]['action']=="stage2_success"
    assert provider.training_rtc  # persistent preference is not switched off


def test_job_records_phase_rtc_and_deduplicates_mode(settings_factory,tmp_path,monkeypatch):
    _,service=configured(settings_factory,tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen',lambda *a,**kw:None)
    options=dict(request_id="phase-job",standby=True,vla_rtc_mode="training_prefix")
    job=service.create('task','warmup',**options)
    assert service.create('task','warmup',**options)['id']==job['id']
    with pytest.raises(DomainError,match="另一任务"):
        service.create('task','warmup',**{**options,'vla_rtc_mode':'off'})
    root=service.directory(job['id'])
    assert json.loads((root/'job.json').read_text())['vla_rtc_mode']=='training_prefix'
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen',
        lambda *a,**kw:SimpleNamespace(poll=lambda:0,returncode=0))
    run_job(root/'job.json')
    cfg=yaml.safe_load((root/'online.yaml').read_text())
    assert cfg['env']['example']['vla_rtc_mode']=='training_prefix'
    assert cfg['training']['replay_scope']=='insertion_v1'


@pytest.mark.parametrize('mode,kind,standby', [('inference_guidance','warmup',True),('training_prefix','initialize',True),('training_prefix','warmup',False)])
def test_no_phase_rtc_for_offline_jobs(settings_factory,tmp_path,mode,kind,standby):
    _,service=configured(settings_factory,tmp_path)
    with pytest.raises(DomainError):
        service.create('task',kind,request_id='bad-phase',vla_rtc_mode=mode,standby=standby)
