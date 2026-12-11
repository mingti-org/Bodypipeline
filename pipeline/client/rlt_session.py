"""Own automatic Stage 2 startup; learning and robot I/O remain in Enactive."""
from __future__ import annotations

import json
import re
import threading
import time
import uuid
from pathlib import Path

import yaml

from pipeline.shared.core import DomainError, atomic_json

from .training import training_stamp
from .training_policy import SCHEMA, LEGACY_SCHEMAS, LEGACY_REASON, warmup_schema, verify_training_status

ACTIVE = {"STARTING", "RUNNING", "STOPPING"}


def _training_chunk_size(profile):
    config = yaml.safe_load(Path(profile["config"]).read_text()) or {}
    chunk_size = config.get("rollout", {}).get("chunk_size")
    if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
        raise DomainError("强化学习训练配置缺少有效的动作块长度。", 409)
    return chunk_size


class RLTSession:
    def __init__(self, settings, training, provider):
        self.training, self.provider = training, provider
        self.path = settings.root/"automatic-rlt.json"
        self.lock = threading.RLock()
        self.cancelled = threading.Event()
        self.thread = None
        try:
            self.record = json.loads(self.path.read_text())
        except (OSError, ValueError):
            self.record = {}
        # A supervised launch can outlive Client before create() returns its ID.
        if self.record.get("launch_request") and not self.record.get("job_id"):
            for job in self.training.jobs():
                if (job.get("request_id") == self.record["launch_request"]
                        and job.get("profile") == self.record.get("profile")):
                    self.record["job_id"] = job["id"]
                    atomic_json(self.path, self.record)
                    break
        if self.record.get("phase") in {"starting", "loading", "handoff"}:
            self.record.update(phase="interrupted", message="强化学习策略启动中断，未自动恢复执行。")
            atomic_json(self.path, self.record)

    @property
    def enabled(self):
        return bool(self.training.profiles or getattr(self.training, "runtime_template", None))

    def profile(self, checkpoint, prompt):
        if getattr(self.training, "runtime_template", None):
            return self.training.resolve_task(checkpoint, prompt)
        for identity, profile in self.training.profiles.items():
            if (checkpoint and Path(profile["checkpoint"]).resolve() == Path(checkpoint).resolve()
                    and profile.get("instruction", "").strip() == (prompt or "").strip()):
                return identity, profile
        raise DomainError("当前权重或任务指令未配置兼容的强化学习策略。", 409)

    def supports(self, checkpoint, prompt):
        try:
            self.profile(checkpoint, prompt)
            return True
        except DomainError:
            return False

    def snapshot(self):
        with self.lock:
            record = dict(self.record)
            job_id = record.get("job_id")
            phase = record.get("phase")
            if job_id and phase not in {"closed", "cancelled", "failed", "interrupted"}:
                try:
                    job = self.training.get(job_id)
                except DomainError:
                    state = "MISSING"
                    message = "强化学习训练任务记录不存在，策略会话已失效。"
                else:
                    state = job.get("state")
                    message = job.get("message") or ""
                if state not in ACTIVE:
                    if state == "FAILED":
                        message = "强化学习策略后台任务失败：" + (message or "请检查训练日志。")
                        next_phase = "failed"
                    elif state == "CANCELLED":
                        message = "强化学习策略后台任务已取消：" + (message or "策略会话已结束。")
                        next_phase = "cancelled"
                    elif state == "MISSING":
                        next_phase = "failed"
                    else:
                        message = message or "强化学习策略后台任务已结束，但未报告就绪。"
                        next_phase = "failed"
                    record.update(phase=next_phase, message=message, prepare_error=message,
                                  pending=False)
                    self.record.update(phase=next_phase, message=message, prepare_error=message)
                    atomic_json(self.path, self.record)
        record["pending"] = record.get("phase") in {"starting", "loading", "handoff"}
        return record

    def active(self):
        record = self.snapshot()
        if record['pending']:
            return True
        try:
            return bool(record.get('job_id')) and self.training.get(record['job_id'])['state'] in ACTIVE
        except DomainError:
            return False

    def _save(self, **values):
        with self.lock:
            self.record.update(values)
            atomic_json(self.path, self.record)

    def owns_ready(self, status):
        saved = self.snapshot()
        if (saved.get('pending') or saved.get('phase') in {'closed', 'cancelled', 'failed'}
                or not saved.get('job_id') or not status.get('run_output_dir')):
            return False
        if (saved.get('schema') == SCHEMA or warmup_schema(saved.get('warmup_criteria')) == SCHEMA
                or (status.get('training_contract') or {}).get('schema') == SCHEMA):
            contract = status.get('training_contract') or {}
            if ((saved.get('schema') or warmup_schema(saved.get('warmup_criteria'))) != SCHEMA
                    or contract.get('schema') != SCHEMA or not saved.get('contract_digest')
                    or contract.get('digest') != saved['contract_digest']):
                return False
        try:
            return (self._accepting_control()
                    and Path(status['run_output_dir']).resolve().is_relative_to(
                        self.training.directory(saved['job_id']).resolve()))
        except DomainError:
            return False

    def _accepting_control(self):
        job_id = self.snapshot().get('job_id')
        return (not self.cancelled.is_set() and bool(job_id)
                and self.training.get(job_id)['state'] in {'STARTING', 'RUNNING'})

    def can_prepare_after_discard(self, status, native):
        dagger = native.get('dagger') or {}
        return bool(self.snapshot().get('prepare_only') and self.owns_ready(status)
            and status.get('phase') == 'awaiting_label' and status.get('awaiting_label')
            and status.get('session_active') and status.get('lease_claimed')
            and not status.get('running') and not status.get('human_control')
            and not status.get('control_pending') and status.get('label') is None
            and 'discard' in status.get('control_actions', [])
            and native.get('robot_enable_supported') and not native.get('running')
            and not native.get('control_pending') and not native.get('rlt_teaching')
            and dagger.get('mode') != 'human' and not dagger.get('segment_id'))

    def discard_paused_for_preparation(self):
        status = self.provider._state('stage2').get('rl_training') or {}
        if not self.can_prepare_after_discard(status, self.provider._state('inference')):
            raise DomainError('当前回合尚不能弃用并预备，请先暂停并结束人工接管。', 409)
        run, episode = status['run_id'], status['episode_id']
        self.provider.rlt_control({'action':'discard', 'run_id':run, 'session_id':str(episode),
                                   'request_id':'prepare-discard-'+uuid.uuid4().hex})
        deadline = time.monotonic()+30
        while time.monotonic() < deadline:
            current = self.provider._state('stage2').get('rl_training') or {}
            if current.get('run_id') != run or current.get('episode_id') != episode:
                raise DomainError('训练回合已变化，未执行机械臂预备。', 409)
            if (current.get('phase') == 'ready' and current.get('standby')
                    and not current.get('session_active') and not current.get('lease_claimed')):
                native = self.provider._state('inference')
                if not any(native.get(key) for key in ('rlt_leased', 'rlt_teaching', 'running', 'control_pending')):
                    self._save(phase='standby', message='未标注回合已弃用，训练策略保持常驻。')
                    return {'run_id':run, 'episode_id':episode}
            if current.get('phase') == 'failed' or not self.active():
                raise DomainError('回合结束异常，未执行机械臂预备。', 409)
            time.sleep(.1)
        raise DomainError('等待回合弃用及控制权释放超时，未执行机械臂预备。', 504)

    def _source(self, identity, profile, selection='continue'):
        if selection == 'paper_warmup':
            self.training.runtime_profile(identity, "warmup")
            return {"kind": "warmup"}
        if selection == 'initial':
            return self._initial_source(identity, profile)
        if selection.startswith('snapshot:'):
            parts = selection.split(':', 2)
            if len(parts) != 3:
                raise DomainError('训练快照选择无效。', 400)
            return self._snapshot_source(identity, profile, parts[1], parts[2])
        if selection != 'continue':
            raise DomainError('在线训练起点无效。', 400)
        saved = self.snapshot()
        if (saved.get('profile') == identity
                and saved.get('checkpoint') == str(Path(profile['checkpoint']).resolve())
                and saved.get('instruction') == profile.get('instruction', '').strip()):
            # A preload cancelled before its first round retains its source.
            for job_id in (saved.get('job_id'), saved.get('previous_job_id')):
                if not job_id:
                    continue
                previous = self.training.get(job_id)
                if previous['state'] in ACTIVE:
                    continue
                snapshots = [a for a in self.training.artifacts(previous['id']) if a['kind'] == 'snapshot'
                             and re.fullmatch(r'round-\d+', Path(a['id']).name)]
                if snapshots:
                    latest = max(snapshots, key=lambda a: int(Path(a['id']).name.removeprefix('round-')))
                    return self._snapshot_source(identity, profile, previous['id'], latest['id'])
            if saved.get('paper_warmup'):
                self.training.runtime_profile(identity, 'warmup')
                return {'kind':'warmup'}
        return self._initial_source(identity, profile)

    def _snapshot_source(self, identity, profile, job_id, artifact):
        job = self.training.get(job_id)
        if (job['profile'] != identity or job['state'] in ACTIVE
                or not job.get('checkpoint') or Path(job['checkpoint']).resolve() != Path(profile['checkpoint']).resolve()
                or job.get('instruction', '').strip() != profile.get('instruction', '').strip()):
            raise DomainError('该训练快照与当前权重、指令不匹配，或任务仍在运行。', 409)
        found = next((a for a in self.training.artifacts(job_id) if a['id'] == artifact and a['kind'] == 'snapshot'
                      and re.fullmatch(r'round-\d+', Path(a['id']).name)), None)
        if found is None:
            raise DomainError('请选择已登记的完整回合快照。', 409)
        self.training.runtime_profile(identity, 'resume', job_id)
        return {'kind':'resume', 'source_job':job_id, 'artifact':artifact}

    def _initial_source(self, identity, profile):
        configured = profile.get("actor_init_dir")
        if configured:
            root = Path(configured)
            try:
                if (root/"actor_init.json").is_file() and json.loads((root/"validation.json").read_text()).get("passed") is True:
                    return {}
            except (OSError, ValueError):
                pass
        for job in self.training.jobs():
            if job["profile"] == identity and job["kind"] == "initialize" and job["state"] == "SUCCEEDED":
                actor = next((a for a in reversed(self.training.artifacts(job["id"])) if a["kind"] == "actor_init"), None)
                if actor:
                    return {"source_job": job["id"], "artifact": actor["id"]}
        raise DomainError("当前权重与任务指令需要独立的 Actor 初始化；不会复用其他任务的 Actor 或特征缓存。", 409)

    def sources(self, checkpoint, prompt):
        try:
            identity, profile = self.profile(checkpoint, prompt)
        except DomainError:
            return {'enabled':False, 'options':[]}
        options = [{'id':'initial', 'label':'从初始 Actor 重新训练', 'kind':'initial'}]
        warmup = profile.get("paper_warmup") or {}
        if warmup:
            options.append({"id":"paper_warmup", "label":"新建论文式预热", "kind":"warmup"})
        try:
            source = self._initial_source(identity, profile)
            initial = self._origin(profile, source)['path']
        except DomainError:
            initial = None
        for job in self.training.jobs():
            if (job['profile'] != identity or not job.get('checkpoint')
                    or Path(job['checkpoint']).resolve() != Path(profile['checkpoint']).resolve()
                    or job.get('instruction', '').strip() != profile.get('instruction', '').strip()):
                continue
            artifacts = [a for a in self.training.artifacts(job['id']) if a['kind'] == 'snapshot'
                         and re.fullmatch(r'round-\d+', Path(a['id']).name)]
            resolve = getattr(self.training, 'dataset', None)
            dataset = resolve(job['id']) if artifacts and resolve else None
            compatible, reason, schema = True, None, None
            if artifacts and hasattr(self.training, 'runtime_profile'):
                try:
                    spec_path = self.training.directory(job['id']) / 'job.json'
                    if spec_path.is_file():
                        spec = json.loads(spec_path.read_text())
                        schema = warmup_schema(spec.get('profile', {}).get('vla_warmup'))
                    resumed = self.training.runtime_profile(identity, 'resume', job['id'])
                    schema = warmup_schema(resumed.get('vla_warmup'))
                except DomainError as error:
                    compatible, reason = False, str(error)
            for artifact in sorted(artifacts, key=lambda a: int(Path(a['id']).name.removeprefix('round-')), reverse=True):
                options.append({'id':f"snapshot:{job['id']}:{artifact['id']}", 'kind':'resume',
                    'label':training_stamp(artifact['path'], job.get('created_at', 0)),
                    'path':artifact['path'], 'dataset':dataset, 'job_active':job['state'] in ACTIVE,
                    'compatible':compatible, 'reason':reason, 'schema':schema})
        resolve = getattr(self.training, 'snapshot_summaries', None)
        summaries = resolve(identity, [o['path'] for o in options if o['kind'] == 'resume']) if resolve else {}
        for option in options:
            if option['kind'] != 'resume':
                continue
            summary = summaries.get(option['path'], {})
            option['summary'] = summary
            if summary.get('schema') in LEGACY_SCHEMAS:
                option.update(schema=summary['schema'], compatible=False, reason=LEGACY_REASON)
            episodes, chunks = summary.get('qualified_episodes'), summary.get('accepted_chunks')
            stats = f' · {episodes} 回合 / {chunks} 动作块' if episodes is not None and chunks is not None else ''
            number = int(Path(option['path']).name.removeprefix('round-'))
            option['label'] += f'{stats} · 快照 {number:02d}'
        saved = self.snapshot()
        selection = saved.get('selection', 'continue')
        if self.active():
            default = selection
            if not any(o['id'] == selection for o in options) and saved.get('origin', {}).get('path'):
                options.append({'id':selection, 'label':'当前训练起点', 'path':saved['origin']['path'], 'kind':'current'})
        else:
            try:
                source = self._source(identity, profile)
            except DomainError:
                source = {}
            default = (f"snapshot:{source['source_job']}:{source['artifact']}" if source.get('kind') == 'resume'
                       else 'paper_warmup' if source.get('kind') == 'warmup' else 'initial')
        return {'enabled':True, 'options':options, 'initial_actor':initial,
                'paper_warmup': {
                    'enabled': bool(warmup),
                    'criteria': SCHEMA,
                },
                'initialization_required':initial is None,
                'message':('可选择论文式预热，先采集 VLA 回放。' if initial is None and warmup else
                           '当前权重与指令需要独立的 Actor 初始化，普通推理可正常启动。' if initial is None else ''),
                'checkpoint':profile['checkpoint'], 'instruction':profile.get('instruction', ''),
                'active':self.active(), 'selection':selection, 'default_selection':default,
                'origin':saved.get('origin')}

    def warmup_progress(self, status):
        saved = self.snapshot()
        if not saved.get("paper_warmup"):
            return None
        owned = self.owns_ready(status)
        readiness = status.get("replay_readiness", {}) if owned else {}
        if saved.get('schema') == SCHEMA or warmup_schema(saved.get('warmup_criteria')) == SCHEMA:
            counts = readiness.get('vla_warmup') or {}
            criteria = saved.get('warmup_criteria') or {}
            failed = bool(saved.get('phase') in {'failed', 'interrupted', 'cancelled'}
                          or owned and (status.get('warmup_failed') or counts.get('failed')))
            eligible = bool(owned and not failed and counts.get('actor_eligible') is True)
            schedule_keys = ('enable', 'update_unit', 'step', 'warmup_updates', 'ramp_updates', 'progress',
                             'bc_weight', 'q_weight', 'warmup_bc_weight', 'online_bc_weight',
                             'warmup_q_weight', 'online_q_weight')
            configured = (saved.get('training_policy') or {}).get('algorithm', {}).get('actor_weight_schedule', {})
            actual = (status.get('actor_weight_schedule') or {}) if owned else {}
            schedule = {key: actual.get(key, configured.get(key)) for key in schedule_keys}
            control = (status.get('actor_control') or {}) if owned else {}
            actor_control = {key: control.get(key) for key in ('eligible', 'stage2_segment_active',
                'route_selected', 'policy_synced', 'policy_version', 'gate', 'active', 'source')}
            actor_control['eligible'] = eligible
            if not owned or failed:
                actor_control['active'] = False
            phase = saved.get('phase')
            if owned:
                phase = ('failed' if failed else 'updating' if status.get('phase') == 'updating'
                         else 'awaiting_label' if status.get('awaiting_label')
                         else 'collecting' if status.get('running') else 'waiting')
            return {'enabled': True, 'job_id': saved.get('job_id'), 'phase': phase, 'schema': SCHEMA,
                'contract_digest': saved.get('contract_digest'), 'replay_unit': 'chunk_transition',
                'replay_records': readiness.get('trainable_records'),
                'min_replay_records': criteria.get('min_replay_records'),
                'replay_ready': bool(owned and readiness.get('ready')),
                'replay_seeded': bool(owned and readiness.get('replay_seeded')),
                'critic_updates': counts.get('critic_updates', status.get('critic_updates') if owned else None),
                'actor_updates': counts.get('actor_updates', status.get('actor_updates') if owned else None),
                'actor_enable_after_critic_updates': criteria.get('actor_enable_after_critic_updates'),
                'warmup_post_collect_updates': criteria.get('warmup_post_collect_updates', 0),
                'actor_eligible': eligible, 'ready': eligible, 'actor_ready': eligible, 'failed': failed,
                'completed_episodes': counts.get('completed_episodes'),
                'successful_episodes': counts.get('successful_episodes'),
                'joint_critic_loss': counts.get('joint_critic_loss'),
                'joint_actor_bc_loss': counts.get('joint_actor_bc_loss'),
                'weight_schedule': schedule, 'actor_control': actor_control,
                'message': saved.get('prepare_error') or saved.get('message') or ''}
        collected = readiness.get("vla_warmup_collected")
        counts = readiness.get("vla_warmup") or {}
        ready = owned and status.get("warmup_actor_ready") is True
        warmup_failed = owned and (
            status.get("warmup_failed") is True or counts.get("failed") is True)
        phase = saved.get("phase")
        if owned:
            phase = ("failed" if warmup_failed else
                     "ready" if ready else "updating" if status.get("phase") == "updating"
                     else "awaiting_label" if status.get("awaiting_label")
                     else "collecting" if status.get("running") else "waiting")
        return {"schema": warmup_schema(saved.get('warmup_criteria')), "job_id": saved.get("job_id"), "phase": phase,
                "collected_steps": collected, "actor_ready": bool(ready),
                "replay_scope": saved.get("replay_scope"),
                "completed_episodes": counts.get("completed_episodes"),
                "successful_episodes": counts.get("successful_episodes"),
                "critic_loss_threshold": counts.get("critic_loss_threshold"),
                "actor_bc_loss_threshold": counts.get("actor_bc_loss_threshold"),
                "joint_critic_loss": counts.get("joint_critic_loss"),
                "joint_actor_bc_loss": counts.get("joint_actor_bc_loss"),
                "consecutive_joint_updates": counts.get("consecutive_joint_updates"),
                "consecutive_joint_updates_target": counts.get("consecutive_joint_updates_target"),
                "min_critic_updates": counts.get("min_critic_updates"),
                "converged": counts.get("converged"),
                **({"manual_acceptance": counts["manual_acceptance"]} if counts.get("manual_acceptance") else {}),
                "failed": warmup_failed,
                "critic_updates": status.get("critic_updates") if owned else None,
                "actor_updates": status.get("actor_updates") if owned else None,
                "message": saved.get("prepare_error") or saved.get("message") or ""}

    def dataset(self, status):
        saved = self.snapshot()
        if not saved.get('job_id'):
            return None
        resolve = getattr(self.training, 'dataset', None)
        if resolve:
            return resolve(saved['job_id'], run_output_dir=status.get('run_output_dir'))
        return None

    def _origin(self, profile, source):
        if source.get('kind') == 'warmup':
            return {'kind':'paper_warmup', 'path':None}
        if source.get('source_job'):
            artifact = next(a for a in self.training.artifacts(source['source_job']) if a['id'] == source['artifact'])
            path = artifact['path']
        else:
            path = profile.get('actor_init_dir')
        return {'kind':'resume' if source.get('kind') == 'resume' else 'initial', 'path':str(path),
                'source_job':source.get('source_job'), 'artifact':source.get('artifact')}

    def validate_selection(self, checkpoint, prompt, selection):
        identity, profile = self.profile(checkpoint, prompt)
        if self.active():
            if (self.record.get('profile') != identity
                    or self.record.get('selection', 'continue') != selection):
                raise DomainError('请先关闭当前策略，再更换在线训练起点。', 409)
            return
        self._source(identity, profile, selection)

    def validate_warmup_selection(self, checkpoint, prompt, selection):
        identity, profile = self.profile(checkpoint, prompt)
        if self.active():
            return
        try:
            source = self._source(identity, profile, selection)
        except DomainError:
            if selection == 'paper_warmup':
                raise
            return  # Ordinary VLA loading retains its existing Stage 2 warning path.
        kind = source.get("kind", "train")
        if kind == "warmup":
            self.training.runtime_profile(identity, "warmup")
        elif kind == "resume" and source.get("source_job"):
            self.training.runtime_profile(identity, "resume", source["source_job"])

    def prepare(self, checkpoint, prompt, selection='continue',
                critic_use_measured_positions=None, vla_rtc_mode="off"):
        """Load the learner without pausing, claiming or starting the robot."""
        if vla_rtc_mode not in {"off", "training_prefix"}:
            raise DomainError("RLT 只支持分阶段 Training RTC。", 400)
        self.validate_warmup_selection(checkpoint, prompt, selection)
        identity, profile = self.profile(checkpoint, prompt)
        if getattr(self.training, "runtime_template", None):
            identity, profile = self.training.resolve_task(checkpoint, prompt, persist=True)
        with self.lock:
            active = self.active()
            if critic_use_measured_positions is not None and (active or selection != "paper_warmup"):
                raise DomainError("请在新建论文式预热时设置 Critic 动作来源。", 409)
            runtime = {"engine": getattr(self.provider, "compute_engine", "enactive")}
            command = getattr(self.provider, "config", {}).get("phyai_engine_command")
            if command:
                runtime["phyai_command"] = list(command)
            if active:
                if self.record.get("vla_runtime", {"engine": "enactive"}) != runtime:
                    raise DomainError("训练 VLA 引擎已变化，请先关闭策略再重新加载。", 409)
                if (self.record.get("profile") != identity or self.record.get('selection', 'continue') != selection):
                    raise DomainError("请先关闭当前策略，再更换在线训练起点。", 409)
                if self.record.get("vla_rtc_mode", "off") != vla_rtc_mode:
                    raise DomainError("当前策略 RTC 配置不同，请先关闭策略。", 409)
                return
            source = self._source(identity, profile, selection)
            kind = source.get('kind', 'train')
            if kind in {'warmup', 'resume'} and hasattr(self.training, 'runtime_profile'):
                profile = self.training.runtime_profile(identity, kind, source.get('source_job'))
                ready = self.training.readiness(identity, kind=kind, source_job=source.get('source_job'))
            else:
                ready = self.training.readiness(identity)
            if not ready["ready"]:
                raise DomainError("；".join(ready["reasons"]), 409)
            if any(j["state"] in ACTIVE for j in self.training.jobs()):
                raise DomainError("已有后台训练任务运行，无法准备强化学习策略。", 409)
            native = self.provider._state("inference")
            restore_horizon = int(native.get("execution_horizon") or 0)
            training_horizon = _training_chunk_size(profile)
            if restore_horizon and restore_horizon != training_horizon:
                # RLT chunks are fixed by the initialized Actor. The executor
                # may keep a larger VLA horizon, but its preflight handshake
                # currently requires equality while the learner attaches.
                self.provider.set_execution_horizon(training_horizon)
            self.cancelled = threading.Event()
            previous = None if selection in {'initial', 'paper_warmup'} else source.get("source_job") if source.get("kind") == "resume" else self.record.get("job_id")
            self.record = {"phase":"starting", "profile":identity, "prepare_only":True,
                           'selection':selection, 'origin':self._origin(profile, source),
                           "vla_rtc_mode": vla_rtc_mode, "vla_runtime": runtime,
                           "paper_warmup": bool(profile.get('paper_warmup_run')),
                           "warmup_criteria": profile.get('vla_warmup'),
                           "schema": warmup_schema(profile.get('vla_warmup')),
                           "training_policy": profile.get('training_policy'),
                           "training_policy_digest": profile.get('training_policy_digest'),
                           "replay_scope": profile.get('replay_scope'),
                           "restore_execution_horizon":restore_horizon or None,
                           "checkpoint":str(Path(profile['checkpoint']).resolve()),
                           "instruction":profile.get('instruction','').strip(),
                           "launch_request":uuid.uuid4().hex, "job_id":None,
                           "previous_job_id":previous,
                           "message":"强化学习策略准备中，基础推理可正常使用。"}
            if critic_use_measured_positions is not None:
                self.record["critic_use_measured_positions"] = critic_use_measured_positions
            atomic_json(self.path, self.record)
            self.thread = threading.Thread(target=self._prepare, args=(identity, profile, source),
                                           daemon=True, name="rlt-prewarm")
            self.thread.start()

    def enter(self, body):
        identity, _ = self.profile(body["checkpoint_path"], body["prompt"])
        saved = self.snapshot()
        if saved.get("profile") != identity or not saved.get("job_id") or not self.active():
            raise DomainError("请先启动策略，等待强化学习策略准备完成。", 409)
        if saved["pending"]:
            raise DomainError("强化学习策略准备中，请稍候。", 409)
        state = self.provider._state("stage2")
        current = state.get("rl_training") or {}
        if getattr(self.provider, "training_rtc", False):
            self.provider._require_phase_rtc(current)
        if not current.get("run_output_dir") or not Path(current["run_output_dir"]).resolve().is_relative_to(
                self.training.directory(saved["job_id"]).resolve()):
            raise DomainError("强化学习执行会话不属于当前策略。", 409)
        if (current.get("run_id") != body.get("run_id")
                or str(current.get("episode_id")) != body.get("session_id")):
            raise DomainError("执行回合已变化，请刷新后重试。", 409)
        if not self.owns_ready(current):
            raise DomainError("训练任务或协议尚未确认一致。", 409)
        if current.get("session_active") and current.get("running"):
            result = self.provider.rlt_control({"action":"stage2_start", "session_id":body.get("session_id"),
                "run_id":body.get("run_id"), "request_id":body["request_id"]})
            self._save(phase="running", message="")
            return result
        if not self.owns_ready(current):
            raise DomainError("强化学习策略正在关闭或尚未准备完成。", 409)
        if current.get("phase") != "ready" or current.get("training_paused"):
            raise DomainError("请等待当前回合标注及更新完成。", 409)
        native = self.provider._state("inference")
        if not native.get("running") or native.get("observer_mode") or native.get("control_pending"):
            raise DomainError("请先开始推理，再进入 Stage 2。", 409)
        if (native.get("dagger") or {}).get("mode") == "human":
            raise DomainError("请先结束人工接管并接回策略。", 409)
        if native.get("instruction", "").strip() != body["prompt"].strip():
            raise DomainError("当前执行指令与强化学习任务不一致。", 409)
        self.provider._verify_checkpoint("inference", native, body["checkpoint_path"])
        health = self.provider.call("GET", str(self.provider.urls["inference"]).rstrip("/")+"/rlt/health")
        if not health.get("continuation_supported") or not health.get("motion_enabled"):
            raise DomainError("当前执行端不支持 Stage 2 当前位置交接。", 409)
        # No worker creation or model loading is permitted on this path.
        with self.lock:
            if self.snapshot()["pending"] or not self._accepting_control():
                raise DomainError("强化学习策略正在切换或已关闭。", 409)
            self._save(phase="handoff", message="正在交接 Stage 2 控制权。")
            try:
                self.provider.quiesce(for_stage2=True)
                self._start_actor(current, body["request_id"])
            except Exception as error:
                self._save(phase="standby", message=str(error))
                raise
        return self.provider.status()

    def _start_actor(self, status, request_id):
        if status.get("phase") != "ready" or status.get("training_paused"):
            raise DomainError("强化学习策略尚未就绪。", 409)
        progress = self.warmup_progress(status)
        if ((status.get('training_contract') or {}).get('schema') == SCHEMA
                or self.snapshot().get('schema') == SCHEMA
                or progress and progress.get('schema') == SCHEMA):
            if not progress or progress.get('schema') != SCHEMA or not progress.get('actor_eligible'):
                raise DomainError("Actor 尚无接管资格，请先开始 VLA 推理并采集 Stage 2。", 400)
        elif self.snapshot().get("paper_warmup") and status.get("warmup_actor_ready") is not True:
            raise DomainError("请先开始 VLA 推理，再在当前回合进入 Stage 2 区间。", 409)
        if "start_actor" not in status.get("control_actions", []):
            raise DomainError("训练服务不支持从当前位置进入 Stage 2。", 409)
        with self.lock:
            if not self._accepting_control():
                raise DomainError("Stage 2 交接已取消。", 409)
            self.provider.call("POST", str(self.provider.urls["stage2"]).rstrip("/")+"/control",
                {"action":"start_actor", "run_id":status["run_id"], "episode_id":status["episode_id"],
                 "request_id":request_id})
            self._save(phase="running", message="Stage 2 执行中。")
        self.provider.mode = "stage2"

    def begin_base(self, body):
        state = self.provider._state('stage2')
        status = state.get('rl_training') or {}
        if getattr(self.provider, "training_rtc", False):
            self.provider._require_phase_rtc(status)
        if not self.owns_ready(status):
            raise DomainError('预热或训练会话尚未就绪，请等待模型准备完成。', 409)
        if (status.get('run_id') != body.get('run_id')
                or str(status.get('episode_id')) != body.get('session_id')):
            raise DomainError('执行回合已变化，请刷新后重试。', 409)
        if status.get('phase') != 'ready' or status.get('training_paused'):
            raise DomainError('请等待当前回合标注及更新完成。', 409)
        if state.get('observer_mode') or status.get('control_pending'):
            raise DomainError('当前执行服务不可开始推理。', 409)
        self.provider._verify_checkpoint('stage2', state, body['checkpoint_path'])
        if state.get('instruction', '').strip() != body['prompt'].strip():
            raise DomainError('任务指令与当前策略不一致。', 409)
        if 'start_vla' not in status.get('control_actions', []):
            raise DomainError('训练执行端不支持基础策略回合。', 409)
        self.provider.call('POST', str(self.provider.urls['stage2']).rstrip('/')+'/control', {
            'action':'start_vla', 'run_id':status['run_id'], 'episode_id':status['episode_id'],
            'request_id':body['request_id']})
        self.provider.mode = 'stage2'
        self._save(phase='running', message='')
        return self.provider.status()

    def _prepare(self, identity, profile, source):
        job = None
        try:
            if self.cancelled.is_set():
                raise RuntimeError("Stage 2 启动已取消")
            measured = self.record.get("critic_use_measured_positions")
            job = self.training.create(identity, source.get('kind', 'train'), request_id=self.record["launch_request"], standby=True,
                                       fresh=self.record.get('selection') == 'initial',
                                       **({"vla_runtime": self.record["vla_runtime"]}
                                          if "vla_runtime" in self.record else {}),
                                       **({"vla_rtc_mode": self.record["vla_rtc_mode"]}
                                          if "vla_rtc_mode" in self.record else {}),
                                       **({"critic_use_measured_positions": measured} if measured is not None else {}),
                                       **{k:v for k,v in source.items() if k != 'kind'})
            frozen = profile
            spec_path = self.training.directory(job['id']) / 'job.json'
            if spec_path.is_file():
                frozen = json.loads(spec_path.read_text()).get('profile', profile)
            self._save(job_id=job["id"], phase="loading", schema=warmup_schema(frozen.get('vla_warmup')),
                       warmup_criteria=frozen.get('vla_warmup'),
                       training_policy=frozen.get('training_policy'),
                       training_policy_digest=frozen.get('training_policy_digest'))
            self.provider.urls["stage2"] = profile["dashboard_url"]
            deadline = time.monotonic()+float(profile.get("startup_timeout", 600))
            while not self.cancelled.is_set() and time.monotonic() < deadline:
                if self.training.get(job["id"])["state"] not in ACTIVE:
                    raise RuntimeError("强化学习策略加载失败，请检查后台训练日志。")
                try:
                    status = self.provider._state("stage2").get("rl_training") or {}
                except DomainError as error:
                    if error.code != 503:
                        raise
                    status = {}
                if status and status.get("run_output_dir"):
                    if not Path(status["run_output_dir"]).resolve().is_relative_to(self.training.directory(job["id"]).resolve()):
                        raise RuntimeError("训练执行服务所属任务不一致。")
                    if status.get("phase") == "ready":
                        if not status.get("standby") or status.get("session_active"):
                            raise RuntimeError("训练执行端不支持独立预加载，请升级后重试。")
                        if measured and status.get("critic_action") != "measured_position_normalized_v1":
                            raise RuntimeError("训练服务未确认实测 Critic 动作模式，请检查配套 Enactive 版本。")
                        runtime = self.record.get("vla_runtime")
                        if runtime:
                            actual = status.get("vla_compute_engine")
                            if (status.get("vla_inference_core") != "shared_vla_v1" or not actual
                                    or runtime["engine"] != "auto" and actual != runtime["engine"]):
                                raise RuntimeError("训练 VLA 未确认所选推理引擎，任务已取消。")
                        if self.record.get('schema') == SCHEMA:
                            policy = self.record.get('training_policy')
                            if not policy or not verify_training_status(policy, status):
                                raise RuntimeError("训练执行端的 schema / 完整训练策略契约不匹配，请检查配套 Enactive 版本。")
                            self._save(contract_digest=status['training_contract']['digest'])
                        self._restore_execution_horizon()
                        self._save(phase="standby", message="强化学习策略已就绪。")
                        return
                    if status.get("phase") == "failed":
                        raise RuntimeError(status.get("message") or "强化学习执行服务启动失败。")
                self.cancelled.wait(.25)
            raise RuntimeError("Stage 2 启动已取消" if self.cancelled.is_set() else "强化学习策略加载超时。")
        except Exception as error:
            try:
                self._restore_execution_horizon()
            except Exception:
                pass
            message = str(error)
            try:
                if job:
                    self.training.cancel(job["id"])
            except Exception as cancel_error:
                message += f"；训练退出请求失败：{cancel_error}"
            finally:
                self._save(phase="cancelled" if self.cancelled.is_set() else "failed", message=message)

    def _restore_execution_horizon(self):
        desired = self.snapshot().get("restore_execution_horizon")
        if not desired:
            return
        current = self.provider._state("inference").get("execution_horizon")
        if int(current or 0) != int(desired):
            self.provider.set_execution_horizon(int(desired))
        self._save(restore_execution_horizon=None)

    def finish(self, *, wait=False):
        with self.lock:
            self.cancelled.set()
            job_id = self.record.get("job_id")
            if job_id and self.training.get(job_id)["state"] in ACTIVE:
                self.training.cancel(job_id)
        if wait:
            deadline = time.monotonic()+150
            while time.monotonic() < deadline:
                thread = self.thread
                current = self.snapshot().get("job_id")
                if (not thread or not thread.is_alive()) and (not current or self.training.get(current)["state"] not in ACTIVE):
                    self._save(phase="closed", message="")
                    return
                time.sleep(.1)
            raise DomainError("等待强化学习策略保存并退出超时。", 504)
