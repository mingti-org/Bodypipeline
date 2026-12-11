"""Adapt the native Cobot executor and RLT supervisor to the inference workspace."""

import json
import os
import signal
import subprocess
import time
import uuid
import re
from collections import OrderedDict
from pathlib import Path

import yaml

from pipeline.shared.core import DomainError, atomic_json

from .inference import InferenceService
from .rlt_supervisor import RLTControl, RLTService, RLTShutdown
from .training_metrics import TrainingMetricHistory


class CobotInferenceService(InferenceService):
    def __init__(self, settings, capture, replay):
        super().__init__(settings, capture, replay)
        self.profile = self.config['cobot']
        self.robot_type = settings.profile().get('robot_type')
        if not self.robot_type:
            raise ValueError('机器人 profile 缺少 robot_type')
        self.supervisor = RLTService(self.profile['rlt'], capture, replay)
        self.executor_unit = self.profile['executor_unit']
        self.rlt_session = None
        self.metric_history = TrainingMetricHistory(journal='training_updates.jsonl')
        self.execution_path = settings.root / "cobot-execution-settings.json"
        self.execution = {"execution_horizon": self.profile["default_horizon"],
                          "model_hz": 30.0, "publish_hz": 200.0}
        if self.execution_path.is_file():
            self.execution.update(json.loads(self.execution_path.read_text()))
        self.control_receipts = OrderedDict()
        self.dagger_path = settings.root / "cobot-dagger-owner.json"
        try:
            self.dagger = json.loads(self.dagger_path.read_text())
        except FileNotFoundError:
            self.dagger = {}

    def _checkpoint(self, value):
        path = Path(value).expanduser().resolve()
        roots = [Path(value).resolve() for value in self.profile['checkpoint_roots']]
        if not any(path.is_relative_to(root) for root in roots):
            raise DomainError('请选择已配置目录下的本机 Cobot 权重。', 400)
        try:
            metadata = json.loads((path / 'vla_metadata.json').read_text())
            manifest = json.loads((path / 'checkpoint_manifest.json').read_text())
            valid = any(row.get('robot_type') in {self.robot_type, 'cobot_magic'}
                        for row in metadata.values())
            valid = valid and manifest['runtime']['valid_action_dim'] == 14
        except (OSError, ValueError, KeyError, TypeError):
            valid = False
        if not valid:
            raise DomainError('权重缺少有效的 Cobot 模型或动作契约。', 400)
        return str(path)

    def _binding(self, checkpoint, prompt):
        return (str(Path(checkpoint or '').expanduser().resolve()) == self.profile['checkpoint']
                and (prompt or '').strip() == self.profile['instruction'])

    def _training_runs(self):
        configuration = yaml.safe_load(self.supervisor.config.read_text())
        root = Path(configuration['training']['output_dir']).resolve()
        experiment = configuration['training']['experiment_name']
        for run in root.glob(f'[0-9]*/{experiment}_*'):
            if (run.resolve() == run and run.is_dir() and re.fullmatch(r'[0-9]{8}', run.parent.name)
                    and re.fullmatch(re.escape(experiment) + r'_[0-9]{6}(?:_[A-Za-z0-9-]+)?', run.name)):
                yield run

    @staticmethod
    def _run_id(run):
        return f'cobot-{run.parent.name}-{run.name}'

    def native_training_jobs(self):
        return sorted(({'id': self._run_id(run), 'profile': 'cobot', 'instruction': self.profile['instruction'],
                        'created_at': run.stat().st_mtime} for run in self._training_runs()),
                      key=lambda row: row['created_at'], reverse=True)

    def native_training_metrics(self, identity, *, history=False, cursor=None):
        run = next((run for run in self._training_runs() if self._run_id(run) == identity), None)
        if run is None:
            raise DomainError('Cobot 训练记录不存在。', 404)
        data = self.metric_history.read_page(run, cursor) if history else self.metric_history.read(run)
        return {**data, 'schema': 'replay_chunks_critic_updates_v1'}

    def _snapshots(self):
        snapshots = {}
        for run in self._training_runs():
            for path in run.glob('checkpoints/round-*'):
                if (path.resolve() != path or not re.fullmatch(r'round-[0-9]+', path.name)
                        or not all((path / name).is_file() and not (path / name).is_symlink()
                                   for name in ('complete', 'runner.pt', 'env.pt', 'rollout.pt'))):
                    continue
                identity = f'resume:{run.parent.name}/{run.name}/{path.name}'
                snapshots[identity] = path
        return dict(sorted(snapshots.items(), reverse=True))

    def training_sources(self, checkpoint, prompt):
        if not self._binding(checkpoint, prompt):
            return {'enabled': False, 'options': [], 'message': '预热配置绑定本机蓝绿方块权重及任务指令。'}
        options = [{'id': 'paper_warmup', 'kind': 'warmup', 'label': '新建 Cobot VLA 预热'}]
        snapshots = self._snapshots()
        options.extend({'id': key, 'kind': 'resume', 'compatible': True,
                        'label': f'续训 {path.parents[1].parent.name} {path.parents[1].name.rsplit("_", 1)[-1]} · {path.name}'}
                       for key, path in list(snapshots.items())[:50])
        return {'enabled': True, 'options': options, 'default_selection': next(iter(snapshots), 'paper_warmup')}

    def _resume_config(self, source):
        path = self._snapshots().get(source)
        if path is None:
            raise DomainError('续训快照不存在或尚未保存完整。', 409)
        configuration = yaml.safe_load(self.supervisor.config.read_text())
        configuration['training']['resume_dir'] = str(path)
        output = self.execution_path.with_name('cobot-rlt-resume.json')
        atomic_json(output, configuration)
        return output

    def set_rlt_enabled(self, enabled):
        with self.lock:
            if enabled and self.compute_engine != 'enactive':
                raise DomainError('Cobot RLT 需要 Enactive 原生引擎；请切换推理引擎后再启用。', 409)
            if self.occupied():
                raise DomainError('请先关闭正在运行的策略，再切换 RLT。', 409)
            atomic_json(self.rlt_settings_path, {'enabled': enabled})
            self.rlt_enabled = enabled
        return self.status()

    def _native_executor(self):
        result = self.supervisor._command(
            ['systemctl', '--user', 'is-active', self.executor_unit])
        state = result.stdout.strip()
        if result.returncode and state not in {'inactive', 'failed', 'unknown'}:
            raise DomainError('无法确认 Cobot 执行器服务状态。', 503)
        return state not in {'inactive', 'failed', 'unknown'}

    def occupied(self):
        try:
            return self.supervisor.occupied() or self._native_executor()
        except DomainError:
            return True

    def _idle(self):
        with self.capture.lock:
            if self.capture.recording_blocks():
                raise DomainError('请先结束当前采集。', 409)
            if self.replay.row['state'] in {'PREPARING', 'RUNNING', 'STOPPING', 'RECOVERY_REQUIRED'}:
                raise DomainError('请先结束当前回放。', 409)

    def status(self):
        native = self.supervisor.status()
        state = super().status()
        state.update(backend='enactive', backend_label='Enactive 原生',
                     backends=[{'id': 'enactive', 'label': 'Enactive 原生'}],
                     supports_stage2=True, supports_dagger=True, stage2_requires_ready=True,
                     default_checkpoint_path=self.profile['checkpoint'],
                     prompt=state.get('prompt') or self.profile['instruction'],
                     **self.execution, execution_horizon_supported=not self._native_executor() and not native['active'],
                     control_rates_supported=not self._native_executor() and not native['active'],
                     strategy_start_supported=True, policy_start_supported=True,
                     measured_critic_supported=False, whole_episode_rlt=True, execution_horizon_max=50,
                     arm_prepare_supported=False, arm_prepare_required=False)
        rtc = state['inference_rtc']
        rtc.update(supported=True, training_supported=True, phase_rtc_available=False,
                   dagger_supported=False, editable=not native['active'] and rtc['editable'])
        if state.get('standalone_policy_connected'):
            rtc.update(executor_enabled=self.rtc_enabled, executor_mode=self.rtc_mode,
                       active=self.rtc_enabled and rtc.get('model_mode') == self.rtc_mode)
        if state['executor_connected'] and self._native_executor():
            feedback = state.get('robot_enabled') or self.capture.adapter.joints().get('ready')
            if self.control_modes.enabled and state.get('control_mode') != 'inference':
                reason = '请先切换到推理模式。'
            else:
                reason = None if feedback else '请先点击「机械臂使能」，等待双臂反馈。'
            state.update(connected=True, start_blocked_reason=reason,
                         episode_reset_supported=False,
                         policy_stop_supported=True, execution_horizon_supported=False)
            if not state['inference_active'] and state.get('policy_connected'):
                state['message'] = reason or '策略服务已启动，可以开始推理。'
            state['capabilities']['dagger'] = bool(state.get('policy_connected'))
            state['dagger_controls'] = ['takeover', 'resume', 'finish']
            if self.dagger:
                state.update(dagger_active=self.dagger.get('action') != 'finish', dagger=dict(self.dagger))

        if not native['active']:
            if self._native_executor() and not state['executor_connected']:
                state.update(preparing=True, model_loading=True, policy_stop_supported=True)
            state['rlt'] = {'available': True, 'enabled': self.rlt_enabled,
                            'editable': not self._native_executor()}
            if native.get('phase') == 'failed':
                state['stage2_message'] = native.get('message')
            return state

        raw = native.get('training') or {}
        training = dict(raw)
        output = training.get('run_output_dir')
        job = self._run_id(Path(output)) if output and output != 'None' else None
        phase = native.get('phase')
        counts = (training.get('replay_readiness') or {}).get('vla_warmup') or {}
        can_control = native['connected'] and not native['observer_mode'] and bool(training.get('intent_context'))
        human = training.get('source') == 'human' or training.get('control_state') == 'human'
        eligible = training.get('warmup_actor_ready') is True
        training.update(run_id=native['invocation'], phase=phase, human_control=human,
                        control_actions=['actor', 'stop', 'discard', 'episode_reset'] if can_control else [])
        state['capabilities'] = {'inference': False, 'stage1': can_control, 'stage2': can_control and eligible,
                                 'dagger': False}
        state['rlt'] = {'available': True, 'enabled': True, 'editable': False}
        controls = training.get('actor_control') or {}
        warmup = {
            'enabled': True, 'schema': 'replay_chunks_critic_updates_v1',
            'phase': {'ready': 'waiting', 'running': 'collecting', 'initializing': 'loading'}.get(phase, phase),
            'replay_records': counts.get('trainable_records'),
            'min_replay_records': counts.get('min_replay_records'),
            'replay_ready': counts.get('replay_seeded'), 'replay_seeded': counts.get('replay_seeded'),
            'critic_updates': training.get('critic_updates'), 'actor_updates': training.get('actor_updates'),
            'actor_enable_after_critic_updates': counts.get('actor_enable_after_critic_updates'),
            'actor_eligible': eligible, 'actor_ready': eligible, 'ready': eligible,
            'actor_control': {**controls, 'eligible': eligible, 'source': training.get('source')},
            'weight_schedule': training.get('actor_weight_schedule') or {},
            'message': native.get('message'),
        }
        return {**state, 'connected': native['connected'], 'executor_connected': native['connected'],
                'rl_training': training, 'rlt_warmup': warmup, 'rlt_job_id': job, 'rlt_source': 'paper_warmup',
                'actor_control': warmup['actor_control'],
                'checkpoint_path': self.profile['checkpoint'], 'prompt': self.profile['instruction'],
                'session_id': str(training['episode_id']) if 'episode_id' in training else None,
                'policy_connected': can_control, 'policy_stop_supported': True,
                'rlt_session_active': True, 'automatic_rlt': True, 'stage2_active': True,
                'stage2_ready': can_control and phase == 'ready', 'stage2_warming': not can_control,
                'rlt_stage': 'stage2' if training.get('source') == 'actor' else 'stage1' if training.get('running') else phase,
                'inference_active': False, 'dagger_active': False,
                'feedback_allowed': can_control and not human and bool(training.get('running') or training.get('awaiting_label')),
                'start_blocked_reason': None if can_control else '正在等待 Cobot 训练会话就绪。',
                'message': native.get('message') or 'Cobot RLT 会话已启动。'}

    def set_execution_settings(self, horizon=None, model_hz=None, publish_hz=None):
        with self.lock:
            if self.occupied():
                raise DomainError('请关闭当前策略后应用执行参数。', 409)
            updated = dict(self.execution)
            if horizon is not None:
                if isinstance(horizon, bool) or not 1 <= int(horizon) <= 50:
                    raise DomainError('执行步长须在 Cobot 模型当前支持的 1–50 步内。', 400)
                updated['execution_horizon'] = int(horizon)
            if model_hz is not None or publish_hz is not None:
                model = updated['model_hz'] if model_hz is None else float(model_hz)
                publish = updated['publish_hz'] if publish_hz is None else float(publish_hz)
                if not 1 <= model <= 30 or not model <= publish <= 200:
                    raise DomainError('Cobot 频率需满足 model_hz ≤ 30、publish_hz ≤ 200，且发布频率不低于模型频率。', 400)
                updated.update(model_hz=model, publish_hz=publish)
            if updated != self.execution:
                atomic_json(self.execution_path, updated)
                self.execution = updated
        return self.status()

    def start_strategy(self, checkpoint, prompt=None, rlt_source='continue', execution_horizon=None,
                       warmup=None, critic_use_measured_positions=None, model_hz=None, publish_hz=None):
        with self.lock, self.capture.lock:
            self._idle()
            checkpoint = self._checkpoint(checkpoint)
            if not (prompt or '').strip():
                raise DomainError('请填写任务指令。', 400)
            resume = rlt_source.startswith('resume:')
            if self.rlt_enabled and rlt_source not in {'continue', 'paper_warmup'} and not resume:
                raise DomainError('请选择 Cobot 的 VLA 预热或本机续训快照。', 409)
            if rlt_source == 'paper_warmup' or resume:
                self.control_modes.require('inference')
                if self.compute_engine != 'enactive':
                    raise DomainError('Cobot RLT 需要 Enactive 原生引擎；请切换推理引擎后再启动。', 409)
                if not self.rlt_enabled or not self._binding(checkpoint, prompt):
                    raise DomainError('请启用 RLT 并使用预热配置绑定的权重和指令。', 409)
                if self.rtc_enabled or critic_use_measured_positions is not None:
                    raise DomainError('当前 Cobot RLT 使用执行回执和普通动作块。', 409)
                if self._native_executor() or self._policy_health():
                    raise DomainError('请先关闭普通推理策略。', 409)
                self.supervisor.start(self._resume_config(rlt_source) if resume else None)
                return self.status()
            if self.supervisor.occupied():
                raise DomainError('请先结束当前 RLT 会话。', 409)
            if self._native_executor():
                self._verify_checkpoint('inference', {}, checkpoint)
                return self.status()
            self.set_execution_settings(execution_horizon, model_hz, publish_hz)
            horizon = self.execution['execution_horizon']
            self._ensure_policy_server(checkpoint)
            runtime_robot = Path(self.profile['robot_config'])
            if (self.execution['model_hz'], self.execution['publish_hz']) != (30.0, 200.0):
                robot = yaml.safe_load(runtime_robot.read_text())
                robot['control'].update(model_hz=self.execution['model_hz'], publish_hz=self.execution['publish_hz'])
                runtime_robot = self.execution_path.with_name("cobot-executor-runtime.yaml")
                runtime_robot.write_text(yaml.safe_dump(robot, sort_keys=False))
            executor_runtime = Path(self.profile['executor_runtime']).resolve()
            executor_entrypoint = executor_runtime / 'scripts/entrypoints/realworld/deploy_client.py'
            command = [
                'systemd-run', '--user', f'--unit={self.executor_unit}', '--collect',
                '--service-type=exec', '--property=KillMode=mixed', '--property=TimeoutStopSec=45',
                f'--working-directory={executor_runtime}',
                '--setenv=PYTHONDONTWRITEBYTECODE=1', str(self.profile['executor_python']),
                str(executor_entrypoint),
                '--backend', 'agx_cobot', '--server-url', self.config['policy_url'] + '/act',
                '--env-config', str(runtime_robot), '--instruction', prompt,
                '--dashboard', '--dashboard-port', str(self.profile['executor_port']),
                '--action-execute-horizon', str(horizon),
                '--action-chunking', 'rtc' if self.rtc_enabled else 'sync',
                '--output', str(Path(self.profile['inference_output']) / uuid.uuid4().hex),
            ]
            result = self.supervisor._command(command)
            if result.returncode:
                raise DomainError('Cobot 推理执行器启动失败。', 503)
            self.mode = 'inference'
            return {**self.status(), 'message': '模型已加载，正在等待执行器就绪。'}

    def _control(self, action, body=None):
        state = self.supervisor.status()
        training = state.get('training') or {}
        if not state['connected'] or state['observer_mode'] or not training.get('intent_context'):
            raise DomainError('Cobot RLT 操作通道尚未就绪。', 409)
        body = body or {}
        if body.get('run_id') not in (None, state['invocation']):
            raise DomainError('训练任务已变化，请刷新。', 409)
        if body.get('session_id') not in (None, str(training.get('episode_id'))):
            raise DomainError('训练回合已变化，请刷新。', 409)
        identity = body.get('request_id')
        if identity is not None and (state['invocation'], identity) in self.control_receipts:
            if self.control_receipts[(state['invocation'], identity)] != action:
                raise DomainError('请求标识已经用于其他操作。', 409)
            return self.status()
        self.supervisor.control(RLTControl(action=action, episode_id=training['episode_id'],
            intent_context=training['intent_context'], request_id=identity or uuid.uuid4().hex))
        if identity is not None:
            self.control_receipts[(state['invocation'], identity)] = action
            if len(self.control_receipts) > 256:
                self.control_receipts.popitem(last=False)
        return self.status()

    def action(self, operation, body):
        with self.lock:
            if operation in {'start', 'dagger', 'stage1', 'stage2'}:
                self.control_modes.require('inference')
            if operation in {'stage1', 'stage2', 'feedback'} and self.supervisor.occupied():
                if operation == 'stage1' and not self._binding(body['checkpoint_path'], body['prompt']):
                    raise DomainError('权重或指令与当前训练会话不同。', 409)
                action = {'stage1': 'start', 'stage2': 'actor'}.get(operation)
                if operation == 'feedback':
                    action = 'failure' if body['result'] == 'failed' else body['result']
                return self._control(action, body)
            if operation not in {'start', 'dagger'}:
                raise DomainError('当前 Cobot 执行器未提供此操作。', 409)
            self._idle()
            if self.supervisor.occupied():
                raise DomainError('当前由 Cobot RLT 会话持有控制权。', 409)
            self._verify_checkpoint('inference', {}, self._checkpoint(body['checkpoint_path']))
            if self.dagger and self.dagger.get('action') != 'finish':
                raise DomainError('请先结束当前 DAgger 会话。', 409)
            native = self._state('inference')
            if not native.get('robot_enabled') and not self.capture.adapter.joints().get('ready'):
                raise DomainError('请先点击「机械臂使能」，等待双臂反馈。', 409)
            if operation == 'dagger':
                if self.rtc_enabled:
                    raise DomainError('当前 Cobot DAgger 使用普通推理，请关闭 RTC。', 409)
                self._sync_phase('dagger')
                self.dagger = {'session_id': uuid.uuid4().hex, 'mode': 'hold', 'prompt': body['prompt']}
                atomic_json(self.dagger_path, self.dagger)
                if native.get('robot_enable_supported'):
                    self._ack_control('robot_enable')
                self.dagger['mode'] = 'policy'
                atomic_json(self.dagger_path, self.dagger)
            elif not native.get('robot_enabled') and native.get('robot_enable_supported'):
                self._ack_control('robot_enable')
            self.call('POST', self.urls['inference'] + '/instruction', {'instruction': body['prompt']})
            return self.status()

    def _sync_phase(self, action):
        result = self.supervisor._command([self.profile['sync_command'], action])
        if result.returncode:
            raise DomainError((result.stderr or result.stdout).strip() or 'Cobot 同步控制切换失败。', 409)

    def _ack_control(self, action):
        native = self.urls['inference']
        answer = self.call('POST', native + '/control', {'action': action})
        revision = answer.get('control_revision')
        if type(revision) is int:
            until = time.monotonic() + 20
            while time.monotonic() < until:
                state = self._state('inference')
                receipt = state.get('last_control_result') or {}
                if receipt.get('revision') == revision and receipt.get('action') == action:
                    if receipt.get('ok') is True:
                        self.preparation_required = action != 'robot_enable'
                        return
                    raise DomainError(state.get('message') or 'Cobot 执行器未确认操作。', 409)
                time.sleep(.1)
            raise DomainError('等待 Cobot 执行器确认超时。', 504)
        if action == 'robot_enable':
            until = time.monotonic() + 30
            while time.monotonic() < until:
                state = self._state('inference')
                message = str(state.get('message') or '')
                if state.get('robot_enabled') is True and not state.get('control_pending'):
                    self.preparation_required = False
                    return
                if not state.get('control_pending') and message.startswith('机械臂使能失败：'):
                    raise DomainError(message, 409)
                time.sleep(.1)
            raise DomainError('等待机械臂使能确认超时。', 504)
        if action == 'robot_quiesce':
            paused = self.call('POST', native + '/control', {'action': 'pause'})
            if paused.get('ok') is False:
                raise DomainError(paused.get('error') or '执行器拒绝暂停。', 409)
            until = time.monotonic() + 20
            while time.monotonic() < until:
                state = self._state('inference')
                if not state.get('running') and not state.get('control_pending'):
                    return
                time.sleep(.1)
            raise DomainError('等待执行器暂停确认超时。', 504)
        raise DomainError('未收到 Cobot 执行器控制回执。', 409)

    def dagger_handoff_status(self):
        return self.status()

    def dagger_handoff(self, body):
        return self.dagger_control(body)

    def dagger_control(self, body):
        with self.lock:
            if body.get('session_id') != self.dagger.get('session_id') or not self.dagger:
                raise DomainError('DAgger 会话已变化，请刷新。', 409)
            if body.get('request_id') == self.dagger.get('request_id'):
                if body['action'] != self.dagger.get('action'):
                    raise DomainError('请求标识已经用于其他操作。', 409)
                return self.status()
            action = body['action']
            if action == 'takeover' and self.dagger['mode'] == 'policy':
                self._ack_control('robot_quiesce')
                self._sync_phase('take')
                self.dagger['mode'] = 'human'
            elif action == 'resume' and self.dagger['mode'] == 'human':
                self._sync_phase('model')
                self._ack_control('robot_enable')
                self.call('POST', self.urls['inference'] + '/instruction', {'instruction': self.dagger['prompt']})
                self.dagger['mode'] = 'policy'
            elif action == 'finish':
                self._ack_control('robot_quiesce')
                self._sync_phase('infer')
                self.dagger['mode'] = 'hold'
            else:
                raise DomainError('当前 DAgger 控制状态不支持此操作。', 409)
            self.dagger.update(request_id=body.get('request_id'), action=action)
            atomic_json(self.dagger_path, self.dagger)
            return self.status()

    def control(self, operation):
        if self.supervisor.occupied():
            if operation in {'pause', 'reset'}:
                return self._control('stop' if operation == 'pause' else 'episode_reset')
            raise DomainError('当前由 Cobot RLT 会话持有控制权。', 409)
        self._idle()
        if operation == 'prepare':
            raise DomainError('当前设备无需机械臂预备。', 409)
        if operation == 'enable':
            self._ack_control('robot_enable')
        else:
            action = {'pause': 'pause', 'reset': 'episode_reset'}[operation]
            self.call('POST', self.urls['inference'] + '/control', {'action': action})
        return self.status()

    def rlt_control(self, body):
        action = body['action']
        if action == 'finish':
            return self.stop_strategy()
        if action not in {'actor', 'stop', 'discard', 'episode_reset'}:
            raise DomainError('Cobot 训练使用整回合标注和本机同步链的人工接管。', 409)
        return self._control(action, body)

    def quiesce(self):
        if self.supervisor.occupied():
            raise DomainError('请先结束 Cobot RLT，确认控制权已释放。', 409)
        if self._native_executor():
            # New executor pause receipt compatibility.
            self._ack_control("robot_quiesce")
            if self.dagger and self.dagger.get('mode') != 'hold':
                self._sync_phase('infer')
            self.supervisor._command(['systemctl', '--user', 'kill', '--kill-who=main',
                                      '--signal=SIGINT', self.executor_unit])
            deadline = time.monotonic() + 10
            while self._native_executor() and time.monotonic() < deadline:
                time.sleep(.1)
            if self._native_executor():
                raise DomainError('执行器尚未释放控制。', 504)


    def stop_strategy(self):
        with self.lock:
            native = self.supervisor.status()
            if native['active']:
                self.supervisor.shutdown(RLTShutdown(invocation=native['invocation']))
                return {**self.status(), 'message': '正在结束 RLT 会话，等待保存和释放控制。'}
            if self._native_executor():
                self._ack_control('robot_quiesce')
                if self.dagger:
                    self._sync_phase('infer')
                self.supervisor._command(['systemctl', '--user', 'kill', '--kill-who=main',
                                           '--signal=SIGINT', self.executor_unit])
                for _ in range(50):
                    if not self._native_executor():
                        break
                    time.sleep(.1)
                else:
                    raise DomainError('等待 Cobot 执行器停止，请稍后重试。', 504)
            process = self.policy_process
            if process and process.poll() is None and os.getpgid(process.pid) == process.pid:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired as exc:
                    raise DomainError('等待模型退出超时。', 504) from exc
            self.dagger = {}
            self.dagger_path.unlink(missing_ok=True)
            self.policy_process = None
            self.policy_owner_path.unlink(missing_ok=True)
            if self.policy_log:
                self.policy_log.close()
                self.policy_log = None
            return {**self.status(), 'message': '策略已关闭。'}
