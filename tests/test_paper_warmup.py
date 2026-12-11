import json
from types import SimpleNamespace
from pathlib import Path

from pipeline.client.training_policy import SCHEMA, resolve_training_policy, policy_digest, verify_training_status

import pytest
import yaml
from test_training_jobs import training

from pipeline.client.rlt_session import RLTSession
from pipeline.client.training import run_job, validate_warmup, write_json
from pipeline.shared.core import DomainError

LEGACY_POLICY = {
    'critic_loss_threshold': 0.02,
    'actor_bc_loss_threshold': 0.01,
    'consecutive_joint_updates': 5,
    'min_critic_updates': 100,
}


WARMUP_POLICY = {'schema': SCHEMA, 'min_replay_records': 1000,
                 'actor_enable_after_critic_updates': 3000, 'warmup_post_collect_updates': 3000}


def new_config():
    value = yaml.safe_load(Path('configs/arx-rlt-paper-warmup.yaml').read_text())
    value['env'] = {'backend': 'example', 'example': {'instruction': 'old'}}
    value['rollout']['chunk_size'] = 10
    return value


def test_warmup_preserves_legacy_evidence():
    legacy = {**LEGACY_POLICY, 'max_critic_updates': 2000, 'ema_decay': .9}
    assert validate_warmup(legacy) == legacy


def configured(settings_factory, tmp_path):
    settings, service = training(settings_factory, tmp_path)
    config = tmp_path / 'paper.yaml'
    config.write_text(yaml.safe_dump(new_config()))
    service.profiles['task']['paper_warmup'] = {'cwd': str(tmp_path / 'paper-code'),
        'config': str(config), 'dashboard_url': 'http://paper.test'}
    service.profiles['task']['actor_init_dir'] = '/old/actor'
    return settings, service


@pytest.mark.parametrize('measured', [None, True])
def test_new_warmup_builds_fresh_replay_and_uses_isolated_runtime(settings_factory, tmp_path, monkeypatch, measured):
    _, service = configured(settings_factory, tmp_path)
    path = tmp_path/'paper.yaml'
    config = yaml.safe_load(path.read_text())
    config['env'] = {'backend': 'arx', 'arx': {'instruction': 'old'}}
    path.write_text(yaml.safe_dump(config))
    calls = []
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: calls.append((a, kw)))
    options = {'request_id': 'paper-001', 'standby': True, 'critic_use_measured_positions': measured}
    job = service.create('task', 'warmup', **options)
    assert service.create('task', 'warmup', **options)['id'] == job['id']
    assert len(calls) == 1
    with pytest.raises(DomainError):
        service.create('task', 'train', request_id='paper-001')
    root = service.directory(job['id'])
    spec = json.loads((root/'job.json').read_text())
    assert spec['fresh'] and spec['standby'] and spec['profile']['paper_warmup_run']
    assert spec['profile']['cwd'] == str(tmp_path/'paper-code')
    assert 'actor_init_dir' not in spec['profile']
    assert service.profiles['task']['actor_init_dir'] == '/old/actor'
    assert spec['dataset']['id'] == job['id']
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen',
        lambda *a, **kw: (calls.append((a, kw)) or SimpleNamespace(poll=lambda: 0, returncode=0)))
    run_job(root/'job.json')
    result = yaml.safe_load((root/'online.yaml').read_text())
    assert result['training']['vla_warmup'] == WARMUP_POLICY
    assert result['training']['replay_scope'] == 'insertion_v1'
    assert result['training']['replay_mode'] == 'mixed'
    assert result['training'].get('critic_use_measured_positions') is measured
    assert spec['profile']['replay_scope'] == 'insertion_v1'
    assert 'vla_warmup_steps' not in result['training']
    assert result['training']['critic_actor_ratio'] == 2
    assert result['algorithm']['reference_dropout_prob'] == .5
    assert result['model']['model_path'] == spec['profile']['checkpoint']
    assert result['env']['arx']['instruction'] == 'task'
    assert result['training']['defer_environment_claim'] is True
    assert result['training']['journal_dir'] == str(root/'dataset'/'episode_journal')
    assert 'actor_init_dir' not in result['training'] and result['training']['resume_dir'] is None
    assert calls[-1][1]['cwd'] == str(tmp_path/'paper-code')
    assert calls[-1][0][0][3:5] == ['rl', 'train']


@pytest.mark.parametrize('setting', ['actor_init_dir', 'require_actor_init', 'candidate_guard', 'replay_import'])
def test_conflicting_warmup_config_fails_before_worker_launch(settings_factory, tmp_path, monkeypatch, setting):
    _, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: None)
    job = service.create('task', 'warmup', request_id='paper-conflict')
    path = tmp_path/'paper.yaml'
    config = yaml.safe_load(path.read_text())
    config['training'][setting] = True
    path.write_text(yaml.safe_dump(config))
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: pytest.fail('worker launched'))
    run_job(service.directory(job['id'])/'job.json')
    assert service.get(job['id'])['state'] == 'FAILED'


def test_resume_keeps_saved_paper_runtime_and_dataset(settings_factory, tmp_path, monkeypatch):
    _, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: None)
    job = service.create('task', 'warmup', request_id='paper-new')
    root = service.directory(job['id'])
    write_json(root/'status.json', {'state': 'CANCELLED'})
    snapshot = root/'runs'/'checkpoints'/'round-000001'
    service.artifacts = lambda identity: [{'id': 'snapshot', 'kind': 'snapshot', 'path': str(snapshot)}]
    # Changing the default runtime cannot redirect a saved paper learner to legacy code.
    service.profiles['task']['paper_warmup']['cwd'] = '/another/code'
    resumed = service.create('task', 'resume', source_job=job['id'], artifact='snapshot', request_id='paper-resume')
    spec = json.loads((service.directory(resumed['id'])/'job.json').read_text())
    assert spec['profile']['cwd'] == str(tmp_path/'paper-code')
    assert spec['profile']['paper_warmup_run'] and spec['dataset']['id'] == job['id']


def test_progress_is_bound_to_current_job_and_survives_client_restart(settings_factory, tmp_path):
    settings, service = configured(settings_factory, tmp_path)
    settings.root.mkdir(parents=True, exist_ok=True)
    session = RLTSession(settings, service, None)
    record = {'job_id': 'one', 'phase': 'standby', 'paper_warmup': True, 'warmup_criteria': LEGACY_POLICY}
    session._save(**record)
    service.get = lambda identity: {'state': 'RUNNING'}
    service.directory = lambda identity: tmp_path/'one'
    native = {'run_output_dir': str(tmp_path/'one'/'runs'), 'phase': 'ready',
        'replay_readiness': {'vla_warmup_collected': 1200, 'vla_warmup': {
            'completed_episodes': 3, 'successful_episodes': 1,
            'critic_loss_threshold': .02, 'actor_bc_loss_threshold': .01,
            'joint_critic_loss': .015, 'joint_actor_bc_loss': .006,
            'consecutive_joint_updates': 3, 'consecutive_joint_updates_target': 5,
            'min_critic_updates': 100,
            'critic_updates': 120, 'converged': False, 'failed': False,
            'ready': False}},
        'warmup_actor_ready': False, 'warmup_failed': False}
    progress = session.warmup_progress(native)
    assert progress['collected_steps'] == 1200
    assert progress['joint_critic_loss'] == .015
    assert progress['joint_actor_bc_loss'] == .006
    assert progress['consecutive_joint_updates'] == 3
    assert progress['consecutive_joint_updates_target'] == 5
    assert progress['completed_episodes'] == 3
    assert progress['successful_episodes'] == 1
    assert 'min_episodes' not in progress
    assert 'min_successes' not in progress
    assert 'collection_target_met' not in progress
    assert 'max_critic_updates' not in progress
    restored = RLTSession(settings, service, None)
    assert restored.warmup_progress(native) == session.warmup_progress(native)
    stale = {**native, 'run_output_dir': str(tmp_path/'another'), 'warmup_actor_ready': True}
    assert restored.warmup_progress(stale)['collected_steps'] is None
    assert not restored.warmup_progress(stale)['actor_ready']
    service.get = lambda identity: {'state': 'FAILED', 'message': 'learner failed'}
    assert restored.warmup_progress(native)['phase'] == 'failed'
    assert not restored.warmup_progress(native)['actor_ready']
    service.get = lambda identity: {'state': 'RUNNING'}
    assert restored.warmup_progress({**native, 'warmup_failed': True, 'warmup_actor_ready': False})['phase'] == 'failed'


def test_begin_base_uses_learner_and_blocks_early_actor_handoff(settings_factory, tmp_path):
    settings, service = configured(settings_factory, tmp_path)
    settings.root.mkdir(parents=True, exist_ok=True)
    calls = []
    native = {'checkpoint_path': service.profiles['task']['checkpoint'], 'instruction': 'task',
        'rl_training': {'run_output_dir': str(tmp_path/'one'/'runs'), 'run_id': 'run', 'episode_id': 0,
                'phase': 'ready', 'standby': True, 'control_actions': ['start_vla', 'start_actor'], 'warmup_actor_ready': False,
                'insertion_phase': {'supported': True, 'started': False}}}
    provider = SimpleNamespace(_state=lambda mode: native, _verify_checkpoint=lambda *a: None,
        call=lambda *a: calls.append(a), urls={'stage2': 'http://paper.test'}, status=lambda: {})
    session = RLTSession(settings, service, provider)
    session._save(job_id='one', profile='task', phase='standby', paper_warmup=True)
    service.get = lambda identity: {'state': 'RUNNING'}
    service.directory = lambda identity: tmp_path/'one'
    body = {'checkpoint_path': service.profiles['task']['checkpoint'], 'prompt': 'task',
        'run_id': 'run', 'session_id': '0', 'request_id': 'step-one'}
    with pytest.raises(DomainError, match='请先开始推理'):
        session.enter(body)
    assert not calls
    session.begin_base(body)
    assert calls[0][2]['action'] == 'start_vla' and provider.mode == 'stage2'
    assert calls[0][2]['run_id'] == 'run'


def test_normal_start_routes_first_paper_episode_to_resident_learner(settings_factory, monkeypatch):
    from test_inference_workspace import connected_app
    app, commands, _ = connected_app(settings_factory)
    provider = app.state.inference
    calls = []
    provider.rlt_session = SimpleNamespace(enabled=True, active=lambda: True,
        snapshot=lambda: {'paper_warmup': True}, begin_base=lambda body: calls.append(body) or {'ok': True})
    monkeypatch.setattr(provider, '_resident_training_state', lambda: {'session_active': False, 'standby': True})
    body = {'checkpoint_path': '/new/weights', 'prompt': 'task', 'run_id': 'paper-run', 'session_id': '0'}
    assert provider.action('start', body) == {'ok': True}
    assert calls == [body] and not commands


def test_prepare_warmup_only_schedules_an_isolated_standby_job(settings_factory, tmp_path, monkeypatch):
    settings, service = configured(settings_factory, tmp_path)
    settings.root.mkdir(parents=True, exist_ok=True)
    threads = []
    monkeypatch.setattr('pipeline.client.rlt_session.threading.Thread',
        lambda **kw: threads.append(kw) or SimpleNamespace(start=lambda: None))
    provider = SimpleNamespace(_state=lambda mode: {'execution_horizon': 10})
    session = RLTSession(settings, service, provider)
    session._save(job_id='old', profile='task', phase='closed')
    checkpoint = service.profiles['task']['checkpoint']
    session.prepare(checkpoint, 'task', 'paper_warmup', critic_use_measured_positions=True)
    assert len(threads) == 1
    identity, profile, source = threads[0]['args']
    assert identity == 'task' and source == {'kind': 'warmup'}
    assert profile['cwd'] == str(tmp_path/'paper-code')
    assert session.record['paper_warmup'] and session.record['previous_job_id'] is None
    assert session.record['warmup_criteria'] == WARMUP_POLICY
    assert session.record['critic_use_measured_positions'] is True
    assert not service.jobs()


def test_sources_offer_paper_mode_without_requiring_offline_actor(settings_factory, tmp_path):
    settings, service = configured(settings_factory, tmp_path)
    settings.root.mkdir(parents=True, exist_ok=True)
    session = RLTSession(settings, service, None)
    checkpoint = service.profiles['task']['checkpoint']
    result = session.sources(checkpoint, 'task')
    assert result['initialization_required'] is True
    assert result['paper_warmup'] == {
        'enabled': True, 'criteria': SCHEMA}
    session.validate_selection(checkpoint, 'task', 'paper_warmup')
    session._save(profile='task', checkpoint=checkpoint, instruction='task', paper_warmup=True, phase='closed')
    assert session.sources(checkpoint, 'task')['default_selection'] == 'paper_warmup'


@pytest.mark.parametrize('changes', [
    {'min_episodes': 1},
    {'min_successes': 0},
    {'critic_loss_threshold': -1},
    {'consecutive_joint_updates': 0},
])
def test_warmup_policy_rejects_episode_targets_and_invalid_loss_contract(
        settings_factory, tmp_path, monkeypatch, changes):
    _, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: pytest.fail('launch'))
    path = tmp_path/'paper.yaml'
    config = yaml.safe_load(path.read_text())
    config['training']['vla_warmup'] = {**WARMUP_POLICY, **changes}
    path.write_text(yaml.safe_dump(config))
    with pytest.raises(DomainError):
        service.create('task', 'warmup', request_id='invalid-policy')
    assert not service.jobs()


def test_legacy_step_snapshot_requires_new_job_without_rewriting_evidence(settings_factory, tmp_path, monkeypatch):
    _, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: None)
    job = service.create('task', 'warmup', request_id='legacy-step')
    path = service.directory(job['id'])/'job.json'
    spec = json.loads(path.read_text())
    del spec['profile']['vla_warmup']
    spec['profile']['vla_warmup_steps'] = 3000
    write_json(path, spec)
    before = path.read_bytes()
    with pytest.raises(DomainError, match='旧步数'):
        service.runtime_profile('task', 'resume', job['id'])
    assert path.read_bytes() == before


def test_api_warmup_has_no_episode_criteria_and_starts_without_extra_arguments(settings_factory, monkeypatch):
    from fastapi.testclient import TestClient
    from test_inference_workspace import connected_app
    app, commands, _ = connected_app(settings_factory)
    provider = app.state.inference
    calls = []
    monkeypatch.setattr(provider, 'start_strategy', lambda *args: calls.append(args) or {'ok': True})
    client = TestClient(app, headers={"Authorization": "Bearer " + app.state.service.settings.token})
    payload = {'checkpoint_path': '/weights', 'prompt': 'task', 'execution_horizon': 10,
               'rlt_source': 'paper_warmup'}
    response = client.post('/api/inference/strategy', json=payload)
    assert response.status_code == 200, response.text
    assert len(calls[0]) == 4 and not commands
    response = client.post('/api/inference/strategy', json={**payload, 'critic_use_measured_positions': True})
    assert response.status_code == 200, response.text
    assert calls[1][-2:] == (None, True)
    response = client.post('/api/inference/strategy', json={
        **payload, 'warmup': {'min_episodes': 4, 'min_successes': 2}})
    assert response.status_code == 422
    assert len(calls) == 2


def test_missing_loss_policy_fails_before_loading_policy_or_executor(settings_factory, tmp_path, monkeypatch):
    from test_inference_workspace import connected_app
    settings, service = configured(settings_factory, tmp_path)
    settings.root.mkdir(parents=True, exist_ok=True)
    app, commands, _ = connected_app(settings_factory)
    provider = app.state.inference
    provider.rlt_enabled = True
    provider.rlt_session = RLTSession(settings, service, provider)
    path = tmp_path/'paper.yaml'
    config = yaml.safe_load(path.read_text())
    config['training'].pop('vla_warmup')
    path.write_text(yaml.safe_dump(config))
    monkeypatch.setattr(provider, '_ensure_executor', lambda: pytest.fail('executor startup'))
    with pytest.raises(DomainError, match='预热'):
        provider.start_strategy(service.profiles['task']['checkpoint'], 'task', 'paper_warmup', 10)
    assert not commands and not service.jobs()


@pytest.mark.parametrize('key,value', [
    ('min_replay_records', True), ('min_replay_records', 0), ('min_replay_records', 60.0),
    ('actor_enable_after_critic_updates', 0), ('actor_enable_after_critic_updates', False),
    ('warmup_post_collect_updates', -1), ('warmup_post_collect_updates', 3),
    ('critic_loss_threshold', .1), ('actor_bc_loss_threshold', .1), ('ema_decay', .9),
    ('actor_lr', .0001), ('max_critic_updates', 3000), ('min_critic_updates', 1),
    ('consecutive_joint_updates', 5), ('vla_warmup_steps', 10),
])
def test_replay_policy_rejects_mixed_and_invalid_warmup(key, value):
    config = new_config()
    config['training']['vla_warmup'][key] = value
    with pytest.raises(DomainError):
        resolve_training_policy(config)


@pytest.mark.parametrize('records,updates,ramp', [(60, 3000, 8000), (1000, 12, 50000), (1, 1, 1)])
def test_replay_policy_accepts_deployment_defined_thresholds(records, updates, ramp):
    config = new_config()
    config['training']['vla_warmup'].update(min_replay_records=records, actor_enable_after_critic_updates=updates)
    config['algorithm']['actor_weight_schedule']['ramp_updates'] = ramp
    assert resolve_training_policy(config)['training']['vla_warmup']['min_replay_records'] == records


@pytest.mark.parametrize('block,key,value', [
    ('algorithm', 'td_mode', 'step'), ('algorithm', 'actor_mlp', [True]),
    ('algorithm', 'critic_mlp', []), ('algorithm', 'mlp_activation', 'unknown'),
    ('algorithm', 'actor_lr', 0), ('algorithm', 'critic_lr', float('nan')),
    ('algorithm', 'critic_lr_schedule', {'type': 'cosine'}),
    ('algorithm', 'clip_grad', float('inf')), ('algorithm', 'reference_dropout_prob', 1.1),
    ('training', 'critic_actor_ratio', True), ('training', 'updates_per_episode', 0),
    ('training', 'online_q_warmup_updates', 0), ('training', 'vla_warmup_steps', 0),
])
def test_full_stage2_policy_validation(block, key, value):
    config = new_config()
    config[block][key] = value
    with pytest.raises(DomainError):
        resolve_training_policy(config)


def test_policy_freeze_detects_post_creation_algorithm_drift(settings_factory, tmp_path, monkeypatch):
    _, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: None)
    job = service.create('task', 'warmup', request_id='freeze-policy')
    root = service.directory(job['id'])
    spec = json.loads((root/'job.json').read_text())
    assert spec['schema'] == SCHEMA
    assert policy_digest(spec['training_policy']) == spec['training_policy_digest']
    path = tmp_path/'paper.yaml'
    config = yaml.safe_load(path.read_text())
    config['algorithm']['critic_lr'] *= 2
    path.write_text(yaml.safe_dump(config))
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: pytest.fail('worker launched'))
    run_job(root/'job.json')
    assert service.get(job['id'])['state'] == 'FAILED'
    assert '完整策略不一致' in service.get(job['id'])['message']


@pytest.mark.parametrize('schema', ['loss_threshold_warmup_v1', 'loss_threshold_warmup_v2'])
def test_historical_snapshot_is_read_only(settings_factory, tmp_path, monkeypatch, schema):
    settings, service = configured(settings_factory, tmp_path)
    monkeypatch.setattr('pipeline.client.training.subprocess.Popen', lambda *a, **kw: None)
    job = service.create('task', 'warmup', request_id='historical')
    root = service.directory(job['id'])
    spec = json.loads((root/'job.json').read_text())
    spec['profile']['vla_warmup'] = {**LEGACY_POLICY, 'schema': schema}
    for key in ('schema', 'training_policy', 'training_policy_digest'):
        spec.pop(key, None)
    write_json(root/'job.json', spec)
    write_json(root/'status.json', {'state': 'CANCELLED'})
    before = (root/'job.json').read_bytes()
    with pytest.raises(DomainError, match='历史 Loss 预热协议快照，请新建任务'):
        service.runtime_profile('task', 'resume', job['id'])
    assert service.metrics_snapshot(job['id'])['schema'] == schema
    assert 'thresholds' in service.metrics_snapshot(job['id'])
    assert (root/'job.json').read_bytes() == before
    artifact = {'id': 'runs/round-000001', 'kind': 'snapshot', 'path': str(root/'runs/round-000001')}
    service.artifacts = lambda identity: [artifact]
    service.snapshot_summaries = lambda *args: {}
    session = RLTSession(settings, service, None)
    options = session.sources(service.profiles['task']['checkpoint'], 'task')['options']
    option = next(o for o in options if o['kind'] == 'resume')
    assert option['compatible'] is False and '历史 Loss' in option['reason']
    session._save(profile='task', checkpoint=service.profiles['task']['checkpoint'], instruction='task',
                  paper_warmup=True, phase='closed', job_id=job['id'])
    with pytest.raises(DomainError, match='历史 Loss'):
        session._source('task', service.profiles['task'])


def test_standby_handshake_checks_all_effective_policy_fields():
    policy = resolve_training_policy(new_config())
    a, t = policy['algorithm'], policy['training']
    contract = {key: a[key] for key in ('td_mode','actor_mlp','critic_mlp','mlp_activation',
        'actor_lr','critic_lr','clip_grad','reference_dropout_prob')}
    contract.update(schema=SCHEMA,digest='native',output_activation='identity',
                    critic_lr_scheduler='constant',critic_actor_ratio=t['critic_actor_ratio'])
    native = {'training_contract': contract, 'actor_weight_schedule': a['actor_weight_schedule'],
              'replay_readiness': {'unit':'chunk_transition','min_records':1000,'vla_warmup':WARMUP_POLICY}}
    assert verify_training_status(policy, native)
    assert verify_training_status(policy, native, 'native')
    assert not verify_training_status(policy, native, 'stale')
    for key in contract:
        broken = {**native,'training_contract':{k:v for k,v in contract.items() if k != key}}
        assert not verify_training_status(policy, broken), key
    assert not verify_training_status(policy, {**native,'actor_weight_schedule':{}})
    changed_schedule = {**a['actor_weight_schedule'], 'warmup_updates': 0}
    assert not verify_training_status(policy, {**native, 'actor_weight_schedule': changed_schedule})
    assert not verify_training_status(policy, {**native,'replay_readiness':{}})


def test_weight_schedule_rejects_zero_q_and_legacy_schedule_mixing():
    for change in ('zero_q','unit','warmup','ramp','output'):
        config = new_config()
        schedule = config['algorithm']['actor_weight_schedule']
        if change == 'zero_q':
            schedule['warmup_q_weight'] = 0
        elif change == 'unit':
            schedule['update_unit'] = 'actor_updates'
        elif change == 'warmup':
            schedule['warmup_updates'] = -1
        elif change == 'ramp':
            schedule['ramp_updates'] = True
        else:
            config['algorithm']['action_encoding']['output_activation'] = 'relu'
        with pytest.raises(DomainError):
            resolve_training_policy(config)


@pytest.mark.parametrize('hold', [0, 10, 3000])
def test_weight_hold_is_frozen_in_policy_identity(hold):
    config = new_config()
    config['algorithm']['actor_weight_schedule']['warmup_updates'] = hold
    policy = resolve_training_policy(config)
    assert policy['algorithm']['actor_weight_schedule']['warmup_updates'] == hold
    config['algorithm']['actor_weight_schedule']['warmup_updates'] = hold + 1
    assert policy_digest(resolve_training_policy(config)) != policy_digest(policy)
    assert policy['algorithm']['actor_weight_schedule']['warmup_updates'] == hold


@pytest.mark.parametrize('hold', [-1, True, 1.5, '3000', None, float('nan')])
def test_weight_hold_rejects_invalid_counts(hold):
    config = new_config()
    config['algorithm']['actor_weight_schedule']['warmup_updates'] = hold
    with pytest.raises(DomainError, match='warmup_updates'):
        resolve_training_policy(config)


def test_standby_contract_mismatch_cancels_without_robot_control(settings_factory, tmp_path):
    settings, service = configured(settings_factory, tmp_path)
    cancelled = []
    profile = service.runtime_profile('task','warmup')
    service.create = lambda *a, **kw: {'id':'one'}
    service.directory = lambda identity: tmp_path/'one'
    service.get = lambda identity: {'state':'RUNNING'}
    service.cancel = lambda identity: cancelled.append(identity)
    provider = SimpleNamespace(urls={},_state=lambda mode:{'rl_training':{
        'run_output_dir':str(tmp_path/'one/runs'),'phase':'ready','standby':True,
        'training_contract':{'schema':SCHEMA,'digest':'native'}}})
    session = RLTSession(settings,service,provider)
    session._save(launch_request='handshake',phase='starting',paper_warmup=True)
    session._prepare('task',profile,{'kind':'warmup'})
    assert cancelled == ['one']
    assert session.record['phase']=='failed'
    assert '契约不匹配' in session.record['message']
    assert not session.owns_ready({'run_output_dir':str(tmp_path/'one/runs')})
