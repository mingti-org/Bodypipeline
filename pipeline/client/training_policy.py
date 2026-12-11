"""Versioned, robot-independent learner policy validation and identity."""
from __future__ import annotations

import copy
import hashlib
import json
import math

from pipeline.shared.core import DomainError

SCHEMA = 'replay_chunks_critic_updates_v1'
LEGACY_SCHEMAS = {'loss_threshold_warmup_v1', 'loss_threshold_warmup_v2'}
LEGACY_REASON = '历史 Loss 预热协议快照，请新建任务'


def warmup_schema(value):
    if not isinstance(value, dict):
        return None
    return value.get('schema') or ('loss_threshold_warmup_v2' if 'critic_loss_threshold' in value else None)


def integer(value, name, minimum=1):
    if type(value) is not int or value < minimum:
        raise DomainError(f'{name} must be an integer >= {minimum}', 400)
    return value


def number(value, name, minimum=0, positive=False):
    if (type(value) not in (int, float) or not math.isfinite(value)
            or value < minimum or positive and value == minimum):
        raise DomainError(f'{name} must be a finite {"positive" if positive else "non-negative"} number', 400)
    return value


def replay_warmup(value, ratio=None):
    required = {'schema', 'min_replay_records', 'actor_enable_after_critic_updates'}
    if not required <= value.keys() or value.keys() - required - {'warmup_post_collect_updates'}:
        raise DomainError('新训练协议不允许混用旧 Loss / EMA / actor_lr / 步数预热字段。', 400)
    result = copy.deepcopy(value)
    for key in required - {'schema'}:
        integer(result[key], key)
    post = integer(result.setdefault('warmup_post_collect_updates', 0), 'warmup_post_collect_updates', 0)
    if ratio is not None and post % integer(ratio, 'critic_actor_ratio'):
        raise DomainError('warmup_post_collect_updates 必须是 critic_actor_ratio 的整数倍。', 400)
    return result


def policy_digest(policy):
    return hashlib.sha256(json.dumps(policy, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def resolve_training_policy(config):
    """Freeze all algorithm settings and training semantics, excluding run-local paths."""
    if not isinstance(config, dict):
        raise DomainError('训练配置必须是映射。', 400)
    training, algorithm = config.get('training', {}), config.get('algorithm', {})
    if not isinstance(training, dict) or not isinstance(algorithm, dict):
        raise DomainError('training / algorithm 必须是映射。', 400)
    warmup = training.get('vla_warmup')
    if warmup_schema(warmup) != SCHEMA:
        raise DomainError(LEGACY_REASON, 409)
    for key in ('vla_warmup_steps', 'online_ramp_updates', 'online_q_warmup_updates'):
        if key in training or key in algorithm:
            raise DomainError(f'{SCHEMA} 不允许 {key}', 400)
    if algorithm.get('name') != 'rlt_ac' or algorithm.get('td_mode') != 'chunk':
        raise DomainError('新训练协议要求 rlt_ac 与 chunk TD。', 400)
    for key in ('actor_mlp', 'critic_mlp'):
        layers = algorithm.get(key)
        if not isinstance(layers, (list, tuple)) or not layers:
            raise DomainError(f'{key} must be a non-empty list of positive integers', 400)
        for width in layers:
            integer(width, key)
    if not isinstance(algorithm.get('mlp_activation'), str) or algorithm['mlp_activation'] not in {'relu', 'tanh'}:
        raise DomainError('mlp_activation must be relu or tanh', 400)
    encoding = algorithm.get('action_encoding', {})
    if not isinstance(encoding, dict) or encoding.get('output_activation') != 'identity':
        raise DomainError('action_encoding.output_activation must be identity', 400)
    if algorithm.get('critic_lr_schedule') != {'type': 'constant'}:
        raise DomainError('critic_lr_schedule must be {type: constant}', 400)
    for key in ('lr', 'actor_lr', 'critic_lr', 'clip_grad', 'bc_weight', 'q_weight'):
        number(algorithm.get(key), key, positive=True)
    for key in ('gamma', 'tau', 'reference_dropout_prob'):
        if number(algorithm.get(key), key) > 1:
            raise DomainError(f'{key} must be <= 1', 400)
    for key in ('critic_actor_ratio', 'updates_per_episode', 'min_replay_episodes', 'replay_episodes', 'batch_size'):
        integer(training.get(key), key)
    limits = replay_warmup(warmup, training['critic_actor_ratio'])
    if training.get('replay_mode') != 'mixed' or training.get('replay_scope') != 'insertion_v1':
        raise DomainError('新训练协议要求 mixed Replay 与 insertion_v1。', 400)
    schedule = algorithm.get('actor_weight_schedule')
    keys = {'enable', 'update_unit', 'warmup_updates', 'ramp_updates', 'warmup_bc_weight',
            'online_bc_weight', 'warmup_q_weight', 'online_q_weight'}
    if not isinstance(schedule, dict) or set(schedule) != keys:
        raise DomainError('actor_weight_schedule 缺少或包含不支持的字段。', 400)
    if schedule['enable'] is not True or schedule['update_unit'] != 'critic_updates':
        raise DomainError('权重调度必须启用并以 critic_updates 为单位。', 400)
    integer(schedule['warmup_updates'], 'warmup_updates', 0)
    integer(schedule['ramp_updates'], 'ramp_updates')
    for key in ('warmup_bc_weight', 'online_bc_weight', 'warmup_q_weight', 'online_q_weight'):
        number(schedule[key], key, positive=True)
    if (algorithm['bc_weight'] != schedule['warmup_bc_weight']
            or algorithm['q_weight'] != schedule['warmup_q_weight']):
        raise DomainError('初始 BC / Q 权重必须与 actor_weight_schedule 一致。', 400)
    # Keep future semantic training fields in the freeze; only execution locations vary.
    excluded = {'output_dir', 'journal_dir', 'resume_dir', 'resume_config', 'vla_runtime', 'defer_environment_claim'}
    resolved = {k: copy.deepcopy(v) for k, v in training.items() if k not in excluded}
    resolved['vla_warmup'] = limits
    return {'schema': SCHEMA, 'algorithm': copy.deepcopy(algorithm), 'training': resolved,
            'rollout': {k: copy.deepcopy(v) for k, v in config.get('rollout', {}).items() if k != 'mode'}}


def verify_training_status(policy, status, digest=None):
    """Check reported effective settings before pinning the native full-contract digest.

    Native identity also covers model/robot manifests, unavailable to the Client.
    It is distinct from the frozen Client policy digest.
    """
    contract = status.get('training_contract') or {}
    if (contract.get('schema') != SCHEMA or not isinstance(contract.get('digest'), str)
            or not contract['digest'] or digest is not None and contract['digest'] != digest):
        return False
    algorithm, training = policy['algorithm'], policy['training']
    expected = {key: algorithm[key] for key in ('td_mode', 'actor_mlp', 'critic_mlp', 'mlp_activation',
        'actor_lr', 'critic_lr', 'clip_grad', 'reference_dropout_prob')}
    expected.update(output_activation=algorithm['action_encoding']['output_activation'],
                    critic_lr_scheduler=algorithm['critic_lr_schedule']['type'],
                    critic_actor_ratio=training['critic_actor_ratio'])
    readiness = status.get('replay_readiness') or {}
    limits = readiness.get('vla_warmup') or {}
    schedule = status.get('actor_weight_schedule') or {}
    return (all(contract.get(k) == v for k, v in expected.items())
            and readiness.get('unit') == 'chunk_transition'
            and readiness.get('min_records') == training['vla_warmup']['min_replay_records']
            and all(limits.get(k) == v for k, v in training['vla_warmup'].items())
            and all(schedule.get(k) == v for k, v in algorithm['actor_weight_schedule'].items()))
