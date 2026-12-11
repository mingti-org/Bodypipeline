"""Durable local training jobs using trusted CLI profiles, independent of browser lifetime."""
from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path

import httpx
import yaml

from pipeline.shared.core import DomainError
from .training_metrics import TrainingMetricHistory
from .training_policy import (SCHEMA, LEGACY_SCHEMAS, LEGACY_REASON, warmup_schema,
    replay_warmup, resolve_training_policy, policy_digest)


def training_stamp(path, created_at=0):
    for parent in (Path(path), *Path(path).parents):
        if re.fullmatch(r'online_\d{6}', parent.name) and re.fullmatch(r'\d{8}', parent.parent.name):
            stamp = datetime.strptime(parent.parent.name+parent.name[7:], '%Y%m%d%H%M%S')
            return stamp.strftime('%m-%d %H:%M:%S')
    return time.strftime('%m-%d %H:%M:%S', time.localtime(created_at))


def write_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def process_identity(pid):
    try:
        return Path(f"/proc/{int(pid)}/stat").read_text().rsplit(")", 1)[1].split()[19]
    except (OSError, ValueError, IndexError, TypeError):
        return None


class TrainingService:
    def __init__(self, settings):
        self.config = settings.capture.get("inference", {}).get("training", {})
        self.profiles = dict(self.config.get("profiles", {}))
        self.root = Path(self.config.get("root", settings.root/"training")).expanduser().resolve()
        self.lock = threading.Lock()
        self.metric_history = TrainingMetricHistory()
        self.runtime_template = self.config.get("runtime_template")
        self.bindings = {}
        bindings_path = self.root / "task-bindings.json"
        if self.runtime_template and bindings_path.is_file():
            for row in json.loads(bindings_path.read_text()).values():
                identity, _ = self.resolve_task(row["checkpoint"], row["instruction"])
                self.bindings[identity] = row

    def resolve_task(self, checkpoint, instruction, *, persist=False):
        """Bind user task inputs to trusted runtime settings, never old task assets."""
        checkpoint = str(Path(checkpoint).expanduser().resolve()) if checkpoint else ""
        instruction = (instruction or "").strip()
        if not checkpoint or not instruction:
            raise DomainError("请填写权重路径和任务指令。", 400)
        # Preserve explicit historical jobs and their compatible artifacts.
        for identity, profile in list(self.profiles.items()):
            if (str(Path(profile["checkpoint"]).expanduser().resolve()) == checkpoint
                    and profile.get("instruction", "").strip() == instruction):
                if persist and identity in self.bindings:
                    with self.lock:
                        self.root.mkdir(parents=True, exist_ok=True)
                        write_json(self.root / "task-bindings.json", self.bindings)
                return identity, profile
        if not self.runtime_template:
            raise DomainError("尚未配置在线训练运行环境。", 409)
        signature = json.dumps([checkpoint, instruction], ensure_ascii=False, separators=(",", ":"))
        identity = "task-" + hashlib.sha256(signature.encode()).hexdigest()[:24]
        assets = self.root / "task-assets" / identity
        profile = copy.deepcopy(self.runtime_template)
        # Task-specific initialization/data cannot be inherited from a template.
        for key in ("actor_init_dir", "data_config", "imitation_config", "checkpoint", "instruction"):
            profile.pop(key, None)
        profile.update(checkpoint=checkpoint, instruction=instruction,
                       label=Path(checkpoint).name + " · " + instruction,
                       actor_init_dir=str(assets / "actor_init"), feature_dir=str(assets / "features"),
                       dynamic_task=True)
        # Initialization inputs are explicitly scoped to this task, not the old
        # template's dataset. Jobs retain an immutable copy of this profile.
        for key, filename in (("data_config", "data.yaml"), ("imitation_config", "imitation.yaml")):
            if (assets / filename).is_file():
                profile[key] = str(assets / filename)
        with self.lock:
            self.profiles[identity] = profile
            self.bindings[identity] = {"checkpoint": checkpoint, "instruction": instruction}
            if persist:
                self.root.mkdir(parents=True, exist_ok=True)
                write_json(self.root / "task-bindings.json", self.bindings)
        return identity, profile

    def runtime_profile(self, profile_id, kind, source_job=None):
        profile = copy.deepcopy(self.profiles[profile_id])
        if kind == "resume" and source_job:
            spec = json.loads((self.directory(source_job)/"job.json").read_text())
            if (spec["profile_id"] != profile_id
                    or Path(spec['profile']['checkpoint']).resolve() != Path(profile['checkpoint']).resolve()
                    or spec['profile'].get('instruction', '').strip() != profile.get('instruction', '').strip()):
                raise DomainError("训练快照与任务不一致。", 409)
            saved_schema = spec.get('schema') or warmup_schema(spec['profile'].get('vla_warmup'))
            generated = self.directory(source_job)/'online.yaml'
            if saved_schema is None and generated.is_file():
                source_config = yaml.safe_load(generated.read_text()) or {}
                saved_schema = warmup_schema(source_config.get('training', {}).get('vla_warmup'))
            if saved_schema in LEGACY_SCHEMAS:
                raise DomainError(LEGACY_REASON, 409)
            if (spec["profile"].get("paper_warmup_run")
                    or warmup_schema(spec["profile"].get("vla_warmup")) is not None):
                saved = copy.deepcopy(spec["profile"])
                if saved.get("vla_warmup_steps") is not None and "vla_warmup" not in saved:
                    raise DomainError("旧步数预热请新建预热任务。", 409)
                if warmup_schema(saved.get("vla_warmup")) != SCHEMA:
                    raise DomainError(LEGACY_REASON, 409)
                if not spec.get("training_policy") or not spec.get("training_policy_digest"):
                    raise DomainError("快照缺少完整训练协议，请新建任务。", 409)
                saved["vla_warmup"] = validate_warmup(saved.get("vla_warmup"))
                saved["training_policy"] = copy.deepcopy(spec["training_policy"])
                saved["training_policy_digest"] = spec["training_policy_digest"]
                if policy_digest(saved["training_policy"]) != saved["training_policy_digest"]:
                    raise DomainError("快照训练协议摘要不匹配，请新建任务。", 409)
                if saved.get("replay_scope") != "insertion_v1":
                    raise DomainError(
                        "旧整流程回放不能作为插入阶段预热恢复，请新建预热；历史数据保留。",
                        409,
                    )
                return saved
        if kind != "warmup":
            return profile
        runtime = profile.get("paper_warmup") or {}
        if not all(runtime.get(k) for k in ("cwd", "config")):
            raise DomainError("尚未配置论文式预热运行环境。", 409)
        # Only trusted deployment settings select executable code/configuration.
        for key in ("cwd", "config", "python", "dashboard_url", "environment", "minimum_free_gpu_mib", "gpu_index"):
            if key in runtime:
                profile[key] = copy.deepcopy(runtime[key])
        profile.pop("vla_warmup_steps", None)
        profile.update(paper_warmup_run=True, replay_scope="insertion_v1")
        profile["vla_warmup"] = load_warmup_policy(profile)
        profile["training_policy"] = resolve_training_policy(yaml.safe_load(Path(profile["config"]).read_text()))
        profile["training_policy_digest"] = policy_digest(profile["training_policy"])
        for key in ("actor_init_dir", "feature_dir", "data_config", "imitation_config"):
            profile.pop(key, None)
        return profile

    def describe(self):
        return {"enabled": bool(self.profiles or self.runtime_template), "profiles": [
            {"id": key, "label": value.get("label", key), "checkpoint": value.get("checkpoint"),
             "instruction": value.get("instruction", ""), "dashboard_url": value.get("dashboard_url"),
             "readiness": self.readiness(key), "export_readiness": self.readiness(key, kind="export")}
            for key, value in self.profiles.items()], "jobs": self.jobs()}

    def readiness(self, profile_id, *, kind=None, source_job=None):
        profile = self.runtime_profile(profile_id, kind, source_job)
        reasons = []
        for name in ("python", "config", "checkpoint"):
            if not Path(profile.get(name, "")).exists():
                reasons.append(f"缺少 {name}：{profile.get(name, '')}")
        minimum = 0 if kind == "export" else int(profile.get("minimum_free_gpu_mib", 0))
        available = None
        if minimum:
            try:
                result = subprocess.run(["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits",
                    "--id=" + str(profile.get("gpu_index", 0))], capture_output=True, text=True, timeout=5, check=True)
                available = int(result.stdout.strip())
                if available < minimum:
                    reasons.append(f"GPU 可用显存 {available} MiB，启动需要至少 {minimum} MiB")
            except (OSError, ValueError, subprocess.SubprocessError):
                reasons.append("无法读取训练 GPU 的可用显存")
        return {"ready": not reasons, "reasons": reasons, "free_gpu_mib": available}

    def jobs(self):
        if not self.root.exists():
            return []
        return sorted((self.get(p.parent.name) for p in self.root.glob("*/job.json")),
                      key=lambda row: row["created_at"], reverse=True)

    def directory(self, identity):
        if not isinstance(identity, str) or len(identity) != 32 or any(c not in "0123456789abcdef" for c in identity):
            raise DomainError("无效训练任务 ID", 400)
        path = self.root/identity
        if not (path/"job.json").is_file():
            raise DomainError("训练任务不存在", 404)
        return path

    def get(self, identity):
        root = self.directory(identity)
        spec = json.loads((root/"job.json").read_text())
        state = json.loads((root/"status.json").read_text()) if (root/"status.json").exists() else {"state": "STARTING"}
        if state.get("state") == "STARTING" and (root/"launch.json").exists():
            launch = json.loads((root/"launch.json").read_text())
            current = process_identity(launch["pid"])
            if current is None or current != launch["start_ticks"]:
                state = {"state": "INTERRUPTED", "message": "任务启动进程已退出，请检查 supervisor.log"}
        if state.get("state") in {"RUNNING", "STOPPING"} and (
                process_identity(state.get("pid")) is None or process_identity(state.get("pid")) != state.get("start_ticks")):
            state = {**state, "state": "INTERRUPTED", "message": "训练进程已退出，请从完整快照恢复"}
        if (root/"cancel.request").exists() and state.get("state") in {"STARTING", "RUNNING"}:
            state = {**state, "state": "STOPPING"}
        return {"id": identity, "profile": spec["profile_id"], "kind": spec["kind"],
                "created_at": spec["created_at"], "request_id": spec["request_id"],
                "checkpoint": spec["profile"].get("checkpoint"), "instruction": spec["profile"].get("instruction", ""),
                "output_dir": str(root), **state}

    def logs(self, identity):
        path = self.directory(identity)/"training.log"
        if not path.exists():
            return ""
        with path.open("rb") as stream:
            stream.seek(max(0, path.stat().st_size-65536))
            return stream.read().decode(errors="replace")

    def dataset(self, identity, *, run_output_dir=None, _seen=None):
        """Resolve durable data separately from the output of a resumed job."""
        seen = set() if _seen is None else _seen
        if identity in seen:
            raise DomainError('训练数据集来源存在循环。', 409)
        seen.add(identity)
        root = self.directory(identity)
        spec = json.loads((root/'job.json').read_text())
        saved = spec.get('dataset')
        if saved:
            return {'journal_path':str(Path(saved['path'])/'episode_journal'),
                    'human_raw_path':str(Path(saved['path'])/'human_raw'),
                    'name':'RLT '+training_stamp(saved['path'], spec.get('created_at', 0)), **saved}
        if spec['kind'] == 'resume' and spec.get('source'):
            source = Path(spec['source']['path']).resolve()
            try:
                source_id = source.relative_to(self.root).parts[0]
            except (ValueError, IndexError) as error:
                raise DomainError('训练数据集来源不属于已登记任务。', 409) from error
            return self.dataset(source_id, _seen=seen)
        config = root/'online.yaml'
        journal = (yaml.safe_load(config.read_text()) or {}).get('training', {}).get('journal_dir') if config.is_file() else None
        if journal:
            base = Path(journal).resolve().parent
        elif run_output_dir and Path(run_output_dir).resolve().is_relative_to(root):
            base = Path(run_output_dir).resolve()
        else:
            runs = sorted((root/'runs').glob('*/*'))
            base = next((p for p in reversed(runs) if (p/'episode_journal').is_dir() or (p/'human_raw').is_dir()), root/'dataset')
        return {'id':identity, 'name':'RLT '+training_stamp(base, spec.get('created_at', 0)),
                'path':str(base), 'journal_path':str(Path(journal).resolve() if journal else base/'episode_journal'),
                'human_raw_path':str(base/'human_raw')}

    def snapshot_summaries(self, profile_id, paths):
        """Cache immutable snapshot counters; never load model weights in Client."""
        with self.lock:
            cache_path = self.root/'.snapshot-summaries.json'
            try:
                cache = json.loads(cache_path.read_text())
            except (OSError, ValueError):
                cache = {}
            missing, fingerprints, result = [], {}, {}
            for value in paths:
                path = Path(value).resolve()
                if not path.is_relative_to(self.root) or not (path/'complete').is_file():
                    continue
                try:
                    stat = (path/'actor/native_state.pt').stat()
                except OSError:
                    continue
                fingerprint = [stat.st_mtime_ns, stat.st_size]
                fingerprints[value] = fingerprint
                entry = cache.get(value, {})
                if entry.get('fingerprint') == fingerprint:
                    result[value] = entry['summary']
                else:
                    missing.append(value)
            if missing:
                try:
                    response = subprocess.run([self.profiles[profile_id]['python'],
                        str(Path(__file__).with_name('snapshot_summary.py'))],
                        input=json.dumps(missing), text=True, capture_output=True, check=True, timeout=15)
                    summaries = json.loads(response.stdout)
                    for value in missing:
                        summary = summaries.get(value, {})
                        result[value] = summary
                        cache[value] = {'fingerprint':fingerprints[value], 'summary':summary}
                    write_json(cache_path, cache)
                except (OSError, ValueError, subprocess.SubprocessError):
                    pass
            return result

    def metrics(self, identity):
        return self.metrics_snapshot(identity)["rows"]

    def metrics_snapshot(self, identity, *, history=False, cursor=None):
        root = self.directory(identity)
        spec = json.loads((root / "job.json").read_text())
        policy = spec.get("profile", {}).get("vla_warmup", {})
        policy = policy if isinstance(policy, dict) else {}
        thresholds = {key: policy[key] for key in (
            "critic_loss_threshold", "actor_bc_loss_threshold", "consecutive_joint_updates")
            if type(policy.get(key)) in (int, float) and math.isfinite(policy[key]) and policy[key] >= 0}
        schema = spec.get("schema") or warmup_schema(policy)
        data = self.metric_history.read_page(root, cursor) if history else self.metric_history.read(root)
        result = {**data, "schema": schema,
                  "training_policy": spec.get("training_policy"),
                  "training_policy_digest": spec.get("training_policy_digest")}
        if schema in LEGACY_SCHEMAS:
            result["thresholds"] = thresholds
        if schema == SCHEMA:
            result["milestones"] = {
                "replay_seeded": {"metric": "warmup/replay_seeded", "value": 1},
                "actor_eligible": {"metric": "warmup/actor_eligible", "value": 1},
                "weight_schedule_complete": {"metric": "schedule/progress", "value": 1},
            }
        return result

    def artifacts(self, identity):
        root = self.directory(identity)
        result = []
        for marker, kind in (("actor_init.json", "actor_init"), ("accepted_actor.json", "snapshot"),
                             ("rl_export.json", "policy")):
            for path in sorted(root.rglob(marker)):
                if any(part.endswith(".incomplete") or ".exporting-" in part for part in path.relative_to(root).parts):
                    continue
                if not path.parent.resolve().is_relative_to(root.resolve()):
                    continue
                if kind == "snapshot" and not (path.parent/"complete").is_file():
                    continue
                if kind == "actor_init":
                    report = path.parent/"validation.json"
                    if not report.is_file() or not json.loads(report.read_text()).get("passed"):
                        continue
                if kind == "policy" and not (path.parent/"checkpoint_manifest.json").is_file():
                    continue
                result.append({"id": str(path.parent.relative_to(root)), "kind": kind, "path": str(path.parent)})
        return result

    def create(self, profile_id, kind, *, source_job=None, artifact=None, request_id, standby=False,
               fresh=False, critic_use_measured_positions=None, vla_rtc_mode=None, vla_runtime=None):
        if profile_id not in self.profiles or kind not in {"initialize", "train", "resume", "export", "warmup"}:
            raise DomainError("请选择已配置的训练任务类型", 400)
        if kind == "warmup":
            if source_job or artifact:
                raise DomainError("新预热任务不能指定已有 Actor 或快照。", 400)
            fresh = True
        if vla_rtc_mode is not None and (vla_rtc_mode not in {"off", "training_prefix"}
                or not standby or kind not in {"train", "warmup", "resume"}):
            raise DomainError("分阶段 RTC 仅用于在线训练会话。", 400)
        if vla_runtime is not None:
            if (not standby or kind not in {"train", "warmup", "resume"}
                    or vla_runtime.get("engine") not in {"enactive", "phyai", "auto"}):
                raise DomainError("无效的 VLA 推理引擎配置。", 400)
            command = vla_runtime.get("phyai_command")
            if command is not None and (not isinstance(command, list) or not command
                    or not all(isinstance(arg, str) and arg for arg in command)):
                raise DomainError("无效的 PhyAI 执行配置。", 400)
        signature = [profile_id, kind, source_job, artifact]
        if vla_runtime is not None:
            signature.append({"vla_runtime": vla_runtime})
        if vla_rtc_mode is not None:
            signature.append({"vla_rtc_mode": vla_rtc_mode})
        if standby:
            signature.append("standby")
        if fresh:
            if kind not in {'train', 'warmup'}:
                raise DomainError('重新训练只能从已验证的初始 Actor 开始。', 400)
            signature.append('fresh')
        if critic_use_measured_positions is not None:
            if type(critic_use_measured_positions) is not bool or kind != "warmup":
                raise DomainError("请在新建论文式预热时设置 Critic 动作来源。", 400)
            signature.append({"critic_use_measured_positions": critic_use_measured_positions})
        with self.lock:
            for row in self.jobs():
                previous = json.loads((self.directory(row["id"])/"job.json").read_text())
                if previous["request_id"] == request_id:
                    if previous["signature"] != signature:
                        raise DomainError("请求 ID 已用于另一任务", 409)
                    return row
                if row["state"] in {"STARTING", "RUNNING", "STOPPING"}:
                    raise DomainError("已有训练任务运行，请先结束或等待完成", 409)
            readiness = self.readiness(profile_id, kind=kind, source_job=source_job)
            if not readiness["ready"]:
                raise DomainError("；".join(readiness["reasons"]), 409)
            profile = self.runtime_profile(profile_id, kind, source_job)
            if not profile.get('training_policy') and kind in {'train', 'resume'}:
                config_path = self.directory(source_job)/'online.yaml' if kind == 'resume' else Path(profile['config'])
                config = yaml.safe_load(config_path.read_text())
                schema = warmup_schema(config.get('training', {}).get('vla_warmup'))
                if schema in LEGACY_SCHEMAS:
                    raise DomainError(LEGACY_REASON, 409)
                if schema == SCHEMA:
                    profile['training_policy'] = resolve_training_policy(config)
                    profile['training_policy_digest'] = policy_digest(profile['training_policy'])
                    profile['vla_warmup'] = profile['training_policy']['training']['vla_warmup']
                    profile['replay_scope'] = config['training']['replay_scope']
                    profile['paper_warmup_run'] = True
            if critic_use_measured_positions:
                config = yaml.safe_load(Path(profile["config"]).read_text())
                if config.get("env", {}).get("backend") != "arx":
                    raise DomainError("实测动作需要 ARX 论文式预热配置。", 409)
            if profile.get('training_policy') and critic_use_measured_positions is not None:
                profile['training_policy']['training']['critic_use_measured_positions'] = critic_use_measured_positions
                profile['training_policy_digest'] = policy_digest(profile['training_policy'])
            if profile_id in self.bindings:
                self.root.mkdir(parents=True, exist_ok=True)
                write_json(self.root / "task-bindings.json", self.bindings)
            selected = None
            if source_job:
                source = self.get(source_job)
                if source["profile"] != profile_id:
                    raise DomainError("训练产物与任务配置不一致", 409)
                selected = next((a for a in self.artifacts(source_job) if a["id"] == artifact), None)
                expected = "actor_init" if kind == "train" else "snapshot"
                if selected is None or selected["kind"] != expected:
                    raise DomainError("请选择完整且通过验证的训练产物", 409)
            if profile.get("dynamic_task") and selected and kind == "train":
                profile["actor_init_dir"] = selected["path"]
                profile["feature_dir"] = str(self.directory(source_job) / "features")
            if kind in {"resume", "export"} and selected is None:
                raise DomainError("恢复或导出需要指定完整快照", 400)
            if kind == "train" and selected is None and not profile.get("actor_init_dir"):
                raise DomainError("请先完成 Actor 初始化并选择其产物", 409)
            if kind == "initialize" and not all(profile.get(k) for k in ("data_config", "imitation_config")):
                raise DomainError("此任务尚未配置初始化数据与验证阈值", 409)
            identity = uuid.uuid4().hex
            root = self.root/identity
            root.mkdir(parents=True, exist_ok=False)
            spec = {"id": identity, "profile_id": profile_id, "profile": profile, "kind": kind,
                    "signature": signature, "request_id": request_id, "source": selected,
                    "created_at": time.time(), "output_dir": str(root), "standby": standby, "fresh": fresh}
            if profile.get("training_policy"):
                spec.update(schema=SCHEMA, training_policy=copy.deepcopy(profile["training_policy"]),
                            training_policy_digest=profile["training_policy_digest"])
            if vla_runtime is not None:
                spec["vla_runtime"] = vla_runtime
            if vla_rtc_mode is not None:
                spec["vla_rtc_mode"] = vla_rtc_mode
            if critic_use_measured_positions is not None:
                spec["critic_use_measured_positions"] = critic_use_measured_positions
            if fresh:
                dataset = root/'dataset'
                dataset.mkdir()
                spec['dataset'] = {'id':identity, 'path':str(dataset), 'name':'RLT '+training_stamp(dataset, spec['created_at'])}
                write_json(dataset/'dataset.json', {**spec['dataset'], 'data_route':'rlt',
                    'checkpoint':profile['checkpoint'], 'instruction':profile.get('instruction', ''),
                    'created_at':spec['created_at']})
            if kind == "resume":
                spec["source_config"] = str(self.directory(source_job)/"online.yaml")
                spec['dataset'] = self.dataset(source_job)
            write_json(root/"job.json", spec)
            write_json(root/"status.json", {"state": "STARTING"})
            try:
                command = [sys.executable, "-m", "pipeline.client.training", str(root/"job.json")]
                if self.config.get("supervisor") == "systemd_user":
                    subprocess.run(["systemd-run", "--user", "--collect", "--quiet",
                        "--unit=bodypipeline-training-" + identity,
                        "--working-directory=" + str(Path(__file__).resolve().parents[2]),
                        "--property=StandardOutput=append:" + str(root/"supervisor.log"),
                        "--property=StandardError=append:" + str(root/"supervisor.log"), *command],
                        capture_output=True, text=True, timeout=10, check=True)
                else:
                    with (root/"supervisor.log").open("ab") as log:
                        worker = subprocess.Popen(command,
                            cwd=Path(__file__).resolve().parents[2], stdout=log, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL, start_new_session=True)
                    if worker is not None:
                        write_json(root/"launch.json", {"pid": worker.pid, "start_ticks": process_identity(worker.pid)})
            except (OSError, subprocess.SubprocessError) as error:
                write_json(root/"status.json", {"state": "FAILED", "message": str(error)})
                raise DomainError("无法启动训练任务", 503) from error
            return self.get(identity)

    def cancel(self, identity):
        root = self.directory(identity)
        (root/"cancel.request").touch(exist_ok=True)
        return {"ok": True, "message": "已请求保存并结束；当前回合将丢弃，完整快照保留"}


def run_job(spec_path):
    spec = json.loads(Path(spec_path).read_text())
    root, profile = Path(spec["output_dir"]), spec["profile"]
    state = {"state": "RUNNING", "pid": os.getpid(), "start_ticks": process_identity(os.getpid()), "phase": "preparing"}
    write_json(root/"status.json", state)
    executable, cwd = profile["python"], profile["cwd"]
    environment = {**os.environ, **profile.get("environment", {})}
    environment.pop("PYTHONPATH", None)
    environment["PYTHONUNBUFFERED"] = "1"

    def command(arguments, phase):
        if (root/"cancel.request").exists():
            raise InterruptedError("任务在启动前已取消")
        state.update(phase=phase)
        write_json(root/"status.json", state)
        with (root/"training.log").open("ab") as log:
            child = subprocess.Popen([executable, "-m", "cli", *arguments], cwd=cwd, env=environment,
                stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
            stop_started, sent = None, False
            while child.poll() is None:
                if (root/"cancel.request").exists():
                    stop_started = stop_started or time.monotonic()
                    state.update(state="STOPPING")
                    write_json(root/"status.json", state)
                    if phase == "online" and not sent:
                        try:
                            with httpx.Client(timeout=3., trust_env=False) as client:
                                dashboard = profile["dashboard_url"].rstrip("/")
                                response = client.get(dashboard+"/state")
                                response.raise_for_status()
                                status = response.json()["rl_training"]
                                if not Path(status["run_output_dir"]).resolve().is_relative_to(root.resolve()):
                                    raise ValueError("Dashboard belongs to a different training job")
                                episode = status["episode_id"]
                                response = client.post(dashboard+"/control", json={"action": "finish", "episode_id": episode,
                                    "run_id": status["run_id"], "request_id": spec["id"]+"-finish"})
                                response.raise_for_status()
                                sent = True
                        except (httpx.HTTPError, KeyError, ValueError):
                            pass
                    if phase != "online" or time.monotonic()-stop_started > 120:
                        os.killpg(child.pid, signal.SIGTERM)
                        try:
                            child.wait(timeout=20)
                        except subprocess.TimeoutExpired:
                            os.killpg(child.pid, signal.SIGKILL)
                            child.wait()
                        break
                time.sleep(.25)
            if child.returncode and not (root/"cancel.request").exists():
                raise RuntimeError(f"{phase} exited with {child.returncode}; see training.log")
        if (root/"cancel.request").exists():
            raise InterruptedError("训练已结束；可从完整快照恢复")

    try:
        config = yaml.safe_load(Path(spec.get("source_config", profile["config"])).read_text())
        config["model"]["model_path"] = profile["checkpoint"]
        backend = config.get("env", {}).get("backend")
        if backend:
            config["env"][backend]["instruction"] = profile.get("instruction", "")
        training = config.setdefault("training", {})
        if spec.get("vla_runtime") is not None:
            training["vla_runtime"] = spec["vla_runtime"]
        if "vla_rtc_mode" in spec:
            if not backend:
                raise ValueError("Phase RTC requires the insertion-scoped executor adapter")
            config["env"][backend]["vla_rtc_mode"] = spec["vla_rtc_mode"]
        if "critic_use_measured_positions" in spec:
            training["critic_use_measured_positions"] = spec["critic_use_measured_positions"]
        if spec["kind"] == "resume" and profile.get("paper_warmup_run"):
            if (training.get("replay_scope") != "insertion_v1"
                    or profile.get("replay_scope") != "insertion_v1"):
                raise ValueError("Resume requires an insertion-scoped replay snapshot")
            saved = validate_warmup(profile.get("vla_warmup"))
            if validate_warmup(training.get("vla_warmup")) != saved:
                raise ValueError("Resume configuration differs from the saved versioned training policy")
            training["vla_warmup"] = saved
        if profile.get("dynamic_task") and spec["kind"] not in {"resume", "warmup"}:
            training["actor_init_dir"] = profile["actor_init_dir"]
            # Guard references belong to the same features as the selected actor.
            actor = json.loads((Path(profile["actor_init_dir"])/"actor_init.json").read_text()) if spec["kind"] not in {"initialize", "export"} else {}
            feature_dir = profile["feature_dir"]
            if spec["kind"] == "initialize":
                data_config = Path(profile["data_config"])
                manifest_path = data_config.with_name("initialization-episodes.json")
                if manifest_path.is_file():
                    manifest = json.loads(manifest_path.read_text())
                    if manifest["data_config_sha256"] != hashlib.sha256(data_config.read_bytes()).hexdigest():
                        raise ValueError("Initialization episode manifest belongs to a different data config")
                    episodes = manifest["episode_ids"]
                    validation = yaml.safe_load(Path(profile["imitation_config"]).read_text())["validation_episodes"]
                    all_ids, held_out = set(episodes), set(validation)
                    if len(all_ids) != len(episodes) or len(held_out) != len(validation) or not held_out or not held_out < all_ids:
                        raise ValueError("Initialization requires unique episode IDs and a complete disjoint holdout")
                    actor = {"training_episodes": sorted(all_ids - held_out), "validation_episodes": validation}
                    feature_dir = str(root / "features")
            elif spec["kind"] == "train":
                validation = json.loads((Path(profile["actor_init_dir"])/"validation.json").read_text())
                if validation.get("passed") is not True:
                    raise ValueError("Selected Actor initialization did not pass validation")
                guard = training.get("candidate_guard")
                threshold_keys = (
                    "max_joint_mae_rad", "max_joint_error_rad", "max_second_diff_ratio",
                    "min_reference_response_gain", "max_gripper_mae_rad",
                )
                validated_thresholds = validation.get("thresholds", {})
                missing = set(threshold_keys).difference(validated_thresholds)
                if guard is not None and missing:
                    raise ValueError("Actor validation is missing candidate guard thresholds: " + ", ".join(sorted(missing)))
                if guard is not None:
                    # Admission must use the same limits that accepted this Actor.
                    guard.setdefault("thresholds", {}).update(
                        {key: validated_thresholds[key] for key in threshold_keys})
            bound = training.get("actor_update_bound")
            if bound:
                bound.update(features=feature_dir, episode_ids=actor.get("training_episodes", []))
            for dataset in training.get("candidate_guard", {}).get("datasets", []):
                if dataset.get("kind") == "features":
                    dataset.update(path=feature_dir, episode_ids=actor.get("validation_episodes", []))

        if spec["kind"] == "warmup":
            # A dedicated config declares the action contract and collection backend.
            # Reject conflicting initialization instead of silently stripping guard settings.
            if any(training.get(k) for k in ("actor_init_dir", "require_actor_init", "replay_import",
                    "replay_import_manifest", "candidate_guard", "actor_update_bound",
                    "online_ramp_updates", "online_q_warmup_updates")):
                raise ValueError("Paper warmup config contains offline initialization or incompatible guards/schedules")
            if "vla_warmup_steps" in training:
                raise ValueError("新训练协议不允许 vla_warmup_steps")
            saved = validate_warmup(profile.get("vla_warmup"))
            if validate_warmup(training.get("vla_warmup")) != saved:
                raise ValueError("Warmup configuration differs from the saved versioned training policy")
            training['vla_warmup'] = saved
        training["output_dir"] = str(root/"runs")
        training["resume_dir"] = None
        if spec.get('fresh'):
            for key in ('journal_dir', 'replay_import', 'replay_import_manifest', 'resume_config'):
                training.pop(key, None)
            training['journal_dir'] = str(Path(spec.get('dataset', {'path':str(root/'dataset')})['path'])/'episode_journal')
        if spec.get("standby"):
            training["defer_environment_claim"] = True
            # Apply the current recording conversion only to future retained
            # human clips, also when the learner resumes an older config.
            current = yaml.safe_load(Path(profile['config']).read_text())
            backend = config.get('env', {}).get('backend')
            recording = current.get('env', {}).get(backend, {}).get('human_recording')
            if recording is not None and backend:
                config['env'][backend]['human_recording'] = recording
            closure = current.get('training', {}).get('human_bc', {}).get('gripper_closure')
            if closure is not None:
                training.setdefault('human_bc', {})['gripper_closure'] = closure
        source = spec.get("source")
        config_path = root/"online.yaml"
        if spec["kind"] == "initialize":
            config["rollout"]["mode"] = "observe"
            training["human_bc"] = {"enabled": False}
            config_path.write_text(yaml.safe_dump(config, sort_keys=False))
            command(["rl", "actor-init", "prepare", str(config_path), "--data", profile["data_config"],
                     "--output", str(root/"features"), "--stride", str(config["rollout"]["chunk_size"]),
                     "--device", profile.get("device", "cuda:0")], "features")
            imitation = yaml.safe_load(Path(profile["imitation_config"]).read_text())
            imitation.update(features=str(root/"features"), output_dir=str(root/"actor_init"))
            path = root/"imitation.yaml"
            path.write_text(yaml.safe_dump(imitation, sort_keys=False))
            command(["rl", "actor-init", "train", str(path)], "actor_init")
        elif spec["kind"] == "export":
            command(["rl", "export", source["path"], str(root/"policy"), "--base-model", profile["checkpoint"]], "export")
        else:
            if spec["kind"] == "resume":
                training["resume_dir"] = source["path"]
            elif source:
                training["actor_init_dir"] = source["path"]
            elif spec["kind"] != "warmup":
                training["actor_init_dir"] = profile["actor_init_dir"]
            config["rollout"]["mode"] = "train"
            if profile.get("paper_warmup_run") or warmup_schema(training.get("vla_warmup")) == SCHEMA:
                resolved = resolve_training_policy(config)
                if (resolved != spec.get("training_policy")
                        or policy_digest(resolved) != spec.get("training_policy_digest")):
                    raise ValueError("训练配置与创建任务时冻结的完整策略不一致，请新建任务。")
            config_path.write_text(yaml.safe_dump(config, sort_keys=False))
            command(["rl", "train", str(config_path), "--python", executable], "online")
        state.update(state="SUCCEEDED", message="任务完成")
    except InterruptedError as error:
        state.update(state="CANCELLED", message=str(error))
    except Exception as error:
        state.update(state="FAILED", message=str(error))
    finally:
        state["finished_at"] = time.time()
        write_json(root/"status.json", state)


WARMUP_POLICY_KEYS = {
    "critic_loss_threshold",
    "actor_bc_loss_threshold",
    "consecutive_joint_updates",
    "min_critic_updates",
}
WARMUP_POLICY_OPTIONAL_KEYS = {"actor_lr", "max_critic_updates"}


def validate_warmup(value):
    if warmup_schema(value) == SCHEMA:
        return replay_warmup(value)
    if not isinstance(value, dict):
        raise DomainError(
            "预热配置必须符合服务端版本化训练协议；"
            "旧步数或回合数预热请新建任务。",
            400,
        )
    keys = set(value)
    allowed = WARMUP_POLICY_KEYS | WARMUP_POLICY_OPTIONAL_KEYS | {"ema_decay", "schema"}
    if value.get("schema") is not None and value["schema"] not in LEGACY_SCHEMAS:
        raise DomainError("未知训练协议。", 400)
    if not WARMUP_POLICY_KEYS.issubset(keys) or not keys.issubset(allowed):
        raise DomainError(
            "预热配置必须符合服务端版本化训练协议；"
            "旧步数或回合数预热请新建任务。",
            400,
        )
    config = dict(value)
    for key in ("critic_loss_threshold", "actor_bc_loss_threshold"):
        number = config[key]
        if (type(number) not in {int, float} or not math.isfinite(float(number))
                or number < 0):
            raise DomainError(f"Warmup {key} must be a finite non-negative number", 400)
    if "ema_decay" in config:
        decay = config["ema_decay"]
        if type(decay) not in {int, float} or not 0 <= decay < 1:
            raise DomainError("Legacy warmup ema_decay must satisfy 0 <= ema_decay < 1", 400)
    if "max_critic_updates" in config:
        legacy_limit = config["max_critic_updates"]
        if type(legacy_limit) is not int or legacy_limit < 1:
            raise DomainError("Legacy warmup max_critic_updates must be a positive integer", 400)
    for key in ("consecutive_joint_updates", "min_critic_updates"):
        if type(config[key]) is not int or config[key] < 1:
            raise DomainError(f"Warmup {key} must be a positive integer", 400)
    if "actor_lr" in config:
        number = config["actor_lr"]
        if (type(number) not in {int, float} or not math.isfinite(float(number))
                or number <= 0):
            raise DomainError("Warmup actor_lr must be a positive finite number", 400)
    return config


def load_warmup_policy(profile):
    path = Path(str(profile.get("config", "")))
    try:
        config = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as error:
        raise DomainError(f"无法读取预热配置：{error}", 409) from error
    training = config.get("training") if isinstance(config, dict) else None
    value = training.get("vla_warmup") if isinstance(training, dict) else None
    if warmup_schema(value) == SCHEMA:
        return resolve_training_policy(config)['training']['vla_warmup']
    return validate_warmup(value)


if __name__ == "__main__":
    run_job(sys.argv[1])
