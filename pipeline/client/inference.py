"""Native Enactive dashboard control; robot/model runtimes remain separate.

Uses Enactive's real /state, /instruction and /control contracts. RLT labels
are bound to the reported episode_id. Checkpoint paths are verified against
policy-server metadata instead of silently ignoring the requested weights.
"""
from __future__ import annotations

import json
import math
import os
import signal
import subprocess
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from pipeline.shared.collections import dataset_name
from pipeline.shared.core import DomainError, atomic_json

from .inference_hardware import arm_snapshot
from .policy_process import OwnedPolicyProcess
from .service import BUSY


class InferenceService:
    def __init__(self, settings, capture, replay):
        self.capture, self.replay = capture, replay
        self.config = settings.capture.get("inference", {})
        self.compute_engine = 'enactive'
        self.urls = {
            "inference": self.config.get("dashboard_url", "http://127.0.0.1:8080"),
            "stage2": self.config.get("stage2_dashboard_url", ""),
            "dagger": self.config.get("dagger_dashboard_url", ""),
        }
        for value in self.urls.values():
            if value and urlsplit(value).scheme not in {"http", "https"}:
                raise ValueError("Enactive dashboard 地址必须为 HTTP(S)")
        self.http = httpx.Client(timeout=2, trust_env=False)
        self.mode = "inference"
        self.lock = threading.RLock()
        self.hardware_enabled = False
        self.preparation_required = True
        self.preparation_requested = False
        self.dataset_names, self.dagger_named_at = self._load_dataset_names()
        self.policy_owner_path = settings.root / "enactive-policy-process.json"
        self.policy_process = OwnedPolicyProcess.restore(self.policy_owner_path)
        self.policy_log = None
        self.arm_operation = None
        self.rtc_settings_path = settings.root / "inference-rtc.json"
        self.training_rtc = False
        try:
            saved_rtc = json.loads(self.rtc_settings_path.read_text())
            saved_mode = saved_rtc.get("mode", "inference_guidance" if saved_rtc.get("enabled") is True else "off")
            if saved_mode not in {"off", "inference_guidance", "training_prefix"}:
                raise ValueError("Unknown saved RTC mode")
            self.inference_rtc = saved_mode == "inference_guidance"
            self.training_rtc = saved_mode == "training_prefix"
        except FileNotFoundError:
            self.inference_rtc = False
        self.rlt_settings_path = settings.root / "inference-rlt.json"
        try:
            saved_rlt = json.loads(self.rlt_settings_path.read_text())
            self.rlt_enabled = saved_rlt.get("enabled") is True
        except (FileNotFoundError, OSError, ValueError):
            self.rlt_enabled = False

    @property
    def rtc_enabled(self):
        return self.inference_rtc or self.training_rtc

    @property
    def rtc_mode(self):
        return "training_prefix" if self.training_rtc else "inference_guidance" if self.inference_rtc else "off"

    def _load_dataset_names(self):
        try:
            row = self.capture.store.get("inference", "dataset_names")
        except DomainError as exc:
            if exc.code != 404:
                raise
            row = {}
        names = {
            kind: row.get(kind) if isinstance(row.get(kind), str) and row.get(kind) else None
            for kind in ("rollout", "dagger")
        }
        since = row.get("dagger_since")
        return names, float(since) if isinstance(since, (int, float)) else None

    def _save_dataset_names(self):
        payload = {kind: name for kind, name in self.dataset_names.items() if name}
        if self.dagger_named_at:
            payload["dagger_since"] = self.dagger_named_at
        self.capture.store.put("inference", "dataset_names", payload)

    def remember_dataset_name(self, kind, value):
        """Persist the operator name that Rollout/DAgger publication must use."""
        if kind not in {"rollout", "dagger"}:
            raise DomainError("未知的数据集名称类型", 400)
        requested = str(value or "").strip()
        name = dataset_name(requested) if requested else None
        with self.lock:
            if self.dataset_names.get(kind) == name:
                return
            self.dataset_names[kind] = name
            if kind == "dagger":
                # Earlier imports keep their original automatic name; only
                # episodes starting after this point adopt the custom one.
                self.dagger_named_at = time.time() if name else None
            self._save_dataset_names()

    def dagger_dataset_name(self, started_at=None):
        name = self.dataset_names.get("dagger")
        if not name:
            return None
        if started_at is None or self.dagger_named_at is None:
            return name
        try:
            started = float(started_at)
        except (TypeError, ValueError):
            return name
        return name if started + 2 >= self.dagger_named_at else None

    @staticmethod
    def _executor_rtc_mode(state):
        return state.get("rtc_mode", "inference_guidance" if state.get("inference_rtc_enabled") else "off")

    @staticmethod
    def _training_checkpoint(checkpoint):
        root = Path((checkpoint or "").strip()).expanduser()
        if not root.is_absolute():
            raise DomainError("Training RTC 需要完整的模型权重绝对路径。", 400)
        try:
            config = json.loads((root / "config.json").read_text())
        except (OSError, ValueError) as exc:
            raise DomainError(f"无法读取模型配置：{root / 'config.json'}", 400) from exc
        if not isinstance(config, dict) or not isinstance(config.get("dit_config"), dict):
            raise DomainError("当前权重没有可识别的 Training RTC 模型配置。", 400)
        flow = config["dit_config"].get("generator_cfg") or {}
        if not isinstance(flow, dict):
            raise DomainError("Training RTC 模型训练配置无效。", 400)
        delay = flow.get("rtc_train_max_delay", flow.get("rtc_training_max_delay_steps"))
        if type(delay) is not int or delay <= 0:
            raise DomainError("当前权重未声明有效的 Training RTC 训练配置，请选择 training-time RTC 权重。", 400)
        return {"max_delay_steps": delay, "checkpoint_path": str(root)}

    def call(self, method, url, body=None):
        try:
            response = self.http.request(method, url, json=body, timeout=2 if method == "GET" else 20)
            result = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise DomainError("Enactive 执行服务未连接，请检查模型服务和机器人客户端。", 503) from exc
        if not isinstance(result, dict):
            raise DomainError("Enactive 返回了无效状态", 502)
        if response.status_code >= 400 or result.get("ok") is False:
            raise DomainError(str(result.get("error") or result.get("detail") or "Enactive 拒绝本次操作"),
                              response.status_code if response.status_code >= 400 else 409)
        return result

    def _state(self, mode):
        url = str(self.urls.get(mode, "")).rstrip("/")
        if not url:
            raise DomainError("尚未配置 Enactive " + ("RLT Stage 2" if mode == "stage2" else "DAgger") + " 运行服务。", 503)
        return self.call("GET", url + "/state")

    def _policy_start_config(self):
        value = self.config.get("policy_start")
        return value if isinstance(value, dict) and value.get("command") else None

    def _executor_start_config(self):
        value = self.config.get("executor_start")
        return value if isinstance(value, dict) and value.get("command") else None

    def supports_control_recovery(self):
        return self._executor_start_config() is not None

    def recover_control_connection(self):
        """Reconnect the paused control runtime, without loading/starting policy."""
        self._ensure_executor()

    def _ensure_executor(self):
        """Start a configured supervisor service; never submit robot commands."""
        try:
            return self._state("inference")
        except DomainError as exc:
            if exc.code != 503:
                raise
        config = self._executor_start_config()
        if config is None:
            raise DomainError("执行服务未连接，且未配置自动启动命令，请联系管理员。", 503)
        timeout = float(config.get("startup_timeout_s", 60))
        if not math.isfinite(timeout) or timeout <= 0:
            raise DomainError("执行服务启动超时配置无效。", 503)
        deadline = time.monotonic() + timeout
        try:
            # This is a short supervisor command (e.g. systemctl start), not
            # the runtime itself. The supervisor owns and deduplicates it.
            launched = subprocess.run(config["command"], cwd=config.get("cwd"),
                                      capture_output=True, text=True, timeout=timeout, check=False)
        except subprocess.TimeoutExpired as exc:
            raise DomainError("执行服务启动命令超时，请检查服务状态后重试。", 504) from exc
        except OSError as exc:
            raise DomainError(f"执行服务启动失败：{exc}", 503) from exc
        if launched.returncode:
            detail = (launched.stderr or launched.stdout).strip()[-2000:]
            raise DomainError("执行服务启动失败：" + (detail or f"exit={launched.returncode}"), 503)
        while time.monotonic() < deadline:
            try:
                return self._state("inference")
            except DomainError as exc:
                if exc.code != 503:
                    raise
            time.sleep(.25)
        raise DomainError("等待执行服务就绪超时，请检查执行服务日志后重试。", 504)

    def _policy_health(self):
        url = str(self.config.get("policy_url", "http://127.0.0.1:9998")).rstrip("/")
        try:
            response = self.http.get(url + "/health", timeout=2)
            payload = response.json()
            return payload if response.status_code < 400 and isinstance(payload, dict) else None
        except (httpx.HTTPError, ValueError):
            return None

    def _ensure_policy_server(self, checkpoint):
        config = self._policy_start_config()
        if config is None:
            raise DomainError("尚未配置策略服务启动命令。", 503)
        if self.training_rtc:
            self._training_checkpoint(checkpoint)
        current = self._policy_health()
        if current:
            actual = current.get('compute_engine', 'enactive')
            if self.compute_engine != 'auto' and actual != self.compute_engine:
                raise DomainError('当前模型使用另一推理引擎，请先关闭策略再加载。', 409)
            loaded = current.get("checkpoint") or current.get("checkpoint_path")
            if loaded and Path(str(loaded)).expanduser() != Path(str(checkpoint)).expanduser():
                raise DomainError(f"策略服务已加载其他权重：{loaded}。请先停止策略服务再切换。", 409)
            self._verify_rtc_policy(current)
            return current
        command = [str(part).replace("{checkpoint}", str(checkpoint)) for part in config["command"]]
        if self.rtc_enabled:
            command = [part for part in command if part != "--disable-rtc"]
        if "{checkpoint}" not in " ".join(config["command"]):
            command.extend([str(checkpoint)])
        cwd = str(config.get("cwd") or "/home/gzq/Enactive")
        log_path = Path(config.get("log_path") or "/tmp/bodypipeline-policy-server.log")
        log_path.parent.mkdir(parents=True, exist_ok=True)
        if self.policy_process is None or self.policy_process.poll() is not None:
            if self.policy_log:
                self.policy_log.close()
            self.policy_log = log_path.open("ab")
            env = os.environ.copy()
            env.setdefault("PYTHONNOUSERSITE", "1")
            env["ENACTIVE_MANIPULATION_USE_RTC"] = "1" if self.rtc_enabled else "0"
            env["ENACTIVE_MANIPULATION_RTC_MODE"] = self.rtc_mode
            env['ENACTIVE_COMPUTE_ENGINE'] = self.compute_engine
            if self.config.get('phyai_engine_command'):
                env['ENACTIVE_PHYAI_COMMAND'] = json.dumps(self.config['phyai_engine_command'])
            try:
                self.policy_process = subprocess.Popen(command, cwd=cwd, env=env,
                                                       stdout=self.policy_log, stderr=subprocess.STDOUT,
                                                       start_new_session=True)
                OwnedPolicyProcess.remember(self.policy_owner_path, self.policy_process.pid)
            except OSError as exc:
                raise DomainError(f"策略服务启动失败：{exc}", 503) from exc
        deadline = time.monotonic() + float(config.get("startup_timeout_s", 120))
        while time.monotonic() < deadline:
            healthy = self._policy_health()
            if healthy:
                loaded = healthy.get("checkpoint") or healthy.get("checkpoint_path")
                if loaded and Path(str(loaded)).expanduser() != Path(str(checkpoint)).expanduser():
                    raise DomainError(f"策略服务加载的权重为 {loaded}，与输入路径不同。", 409)
                self._verify_rtc_policy(healthy)
                return healthy
            if self.policy_process.poll() is not None:
                detail = ""
                try:
                    detail = log_path.read_text(errors="replace")[-2000:]
                except OSError:
                    pass
                raise DomainError("策略服务启动失败：" + (detail or f"exit={self.policy_process.returncode}"), 503)
            time.sleep(.5)
        raise DomainError("等待策略服务启动超时，请检查 GPU、权重路径和策略服务日志。", 504)

    def _arm_snapshot(self):
        return arm_snapshot(self.capture, self.config)

    @staticmethod
    def _arm_controls_busy(states):
        for state in states.values():
            training = state.get("rl_training") or {}
            dagger = state.get('dagger') or {}
            paused_dagger = dagger.get('mode') == 'hold' and not dagger.get('segment_id')
            if (state.get("running") or state.get("control_pending")
                    or (state.get("dagger_active") and not paused_dagger)
                    or dagger.get('mode') == 'human' or state.get('rlt_teaching') or state.get("rlt_leased")
                    or training.get("session_active")
                    or training.get("running") or training.get("awaiting_label")):
                return True
        return False

    def _status(self, states, errors, policy=None):
        policy = policy or {}
        current = states.get(self.mode, {})
        native_training = states.get("stage2", {}).get("rl_training", {})
        automatic = getattr(self, "rlt_session", None)
        active = getattr(automatic, "active", None)
        rlt_active = bool(active()) if callable(active) else False
        rlt_available = bool(automatic and (
            automatic.enabled or native_training.get("session_active") or rlt_active))
        rlt_enabled = bool(rlt_available and (
            self.rlt_enabled or native_training.get("session_active") or rlt_active))
        rlt_visible = bool(not rlt_available or rlt_enabled)
        training = native_training if rlt_visible else {}
        managed = bool(training.get("session_active"))
        if training.get("standby") and self.mode == "stage2":
            self.mode = "inference"
            current = states.get("inference", {})
        if managed:
            current = states["stage2"]
        automatic_state = automatic.snapshot() if rlt_enabled else {}
        warming = bool(automatic_state.get("pending") and automatic_state.get("prepare_only")
                       and automatic_state.get("phase") != "handoff")
        automatic_pending = bool(automatic_state.get("pending") and not warming)
        stage2_ready = bool(training.get("phase") == "ready" and training.get("standby")
                            and not training.get("training_paused") and not training.get("control_pending"))
        if rlt_enabled:
            stage2_ready = stage2_ready and automatic.owns_ready(training)
            warming = warming or bool(automatic_state.get("prepare_only") and not managed and rlt_active
                and (training.get("phase") == "initializing" or
                     (not training and automatic_state.get("phase") == "interrupted")))
        model_loaded = managed and training.get("phase") in {"ready", "running", "human", "awaiting_label", "updating"}
        stage = ("stage2" if training.get("stage2_active") else
                 "human" if training.get("human_control") else
                 "stage2" if training.get("running") and training.get("source") == "actor" else
                 "stage1" if training.get("running") else training.get("phase", ""))
        if (self.preparation_requested and not current.get("control_pending")
                and current.get("robot_enabled")):
            self.preparation_required = False
            self.preparation_requested = False
        capabilities = {
            "inference": bool(states.get("inference")) and bool(policy) and not states["inference"].get("observer_mode", False),
            "stage2": bool(training) and not states.get("stage2", {}).get("observer_mode", False),
            "stage1": bool(training) and not states.get("stage2", {}).get("observer_mode", False),
            "dagger": bool(states.get("dagger")) and not states["dagger"].get("observer_mode", False),
        }
        if rlt_available and not rlt_enabled:
            capabilities["stage1"] = False
            capabilities["stage2"] = False
        checkpoint = (current.get("checkpoint_path") or current.get("checkpoint")) if managed else (
            policy.get("checkpoint") or policy.get("checkpoint_path"))
        prompt = current.get("instruction") or current.get("episode_instruction") or ""
        if rlt_enabled and automatic.supports(checkpoint, prompt) and not current.get("observer_mode"):
            capabilities["stage2"] = True
        if self.inference_rtc or (self.training_rtc and training and not (
                training.get("phase_rtc_supported") and training.get("vla_rtc_mode") == "training_prefix")):
            capabilities["stage2"] = False
        episode = training.get("episode_id")
        dagger = states.get("dagger", {}).get("dagger", {})
        dagger_controls = states.get("dagger", {}).get("dagger_controls", [])
        if managed:
            dagger_controls = [action for action in ("takeover", "resume") if action in training.get("control_actions", [])]
            capabilities["dagger"] = bool(dagger_controls) and not current.get("observer_mode", False)
            dagger = {"session_id": str(episode), "run_id": training.get("run_id"),
                      "mode": "human" if training.get("human_control") else "policy" if training.get("running") else "hold"}
        message = (current.get("server_error") or errors.get(self.mode)
                   or current.get("message") or training.get("message"))
        if managed:
            messages = {"ready": "策略已就绪。",
                        "stage1": "基础策略执行中。",
                        "stage2": "Stage 2 训练策略执行中。", "human": "人工接管中。",
                        "awaiting_label": "回合已暂停，请标记结果。", "updating": "正在更新训练策略，请等待。",
                        "initializing": "正在加载训练模型，请等待。"}
            message = training.get("message") or messages.get(stage) or current.get("server_error")
        if automatic_pending or automatic_state.get("phase") in {"failed", "interrupted"}:
            message = automatic_state.get("message") or message
        preparing = bool(automatic_pending or current.get("control_pending") or (managed and training.get("control_pending")))
        running = bool(training.get("running")) if managed else bool(current.get("running"))
        warmup = automatic.warmup_progress(training) if rlt_enabled and hasattr(automatic, "warmup_progress") else None
        return {
            "provider": "enactive", "connected": bool(states),
            "chunk_latency": None if managed or current.get("rlt_leased") else current.get("chunk_latency"),
            "handoff": current.get("handoff"),
            "rlt": {
                "available": rlt_available,
                "enabled": rlt_enabled,
                "editable": bool(rlt_available and not preparing
                                 and not self._arm_controls_busy(states)),
            },
            "inference_rtc": {
                "capabilities_reported": "inference_rtc_supported" in states.get("inference", {}),
                "supported": bool(states.get("inference", {}).get("inference_rtc_supported")),
                "training_supported": "training_prefix" in states.get("inference", {}).get("rtc_modes", []),
                "dagger_supported": states.get("dagger", {}).get("dagger_rtc_supported") is True,
                "enabled": self.rtc_enabled, "inference_enabled": self.inference_rtc,
                "training_enabled": self.training_rtc, "mode": self.rtc_mode,
                "phase_rtc_available": True,
                "phase_managed": bool(managed and training.get("phase_rtc_supported") and self.training_rtc),
                "effective_mode": training.get("effective_rtc_mode", "off") if managed else self._policy_rtc_mode(policy),
                "handoff_pending": bool(training.get("phase_handoff_pending")),
                "active": bool(training.get("running") and training.get("effective_rtc_mode") == "training_prefix") if managed and self.training_rtc
                    else bool(self.rtc_enabled and self._policy_rtc_mode(policy) == self.rtc_mode
                               and self._executor_rtc_mode(states.get("inference", {})) == self.rtc_mode),
                "editable": not policy and not preparing and not self._arm_controls_busy(states),
                "switch_blocked_reason": "模型已加载；请先关闭策略，再选择 RTC 模式。" if policy
                    else "当前任务或操作尚未结束，暂不能切换 RTC 模式。" if preparing or self._arm_controls_busy(states)
                    else None,
                "model_mode": self._policy_rtc_mode(policy),
                "executor_enabled": bool(states.get("inference", {}).get("inference_rtc_enabled")),
                "executor_mode": self._executor_rtc_mode(states.get("inference", {})),
                "train_max_delay_steps": policy.get(
                    "rtc_train_max_delay", policy.get("rtc_training_max_delay_steps")
                ),
                "trained_checkpoint": policy.get("supports_training_rtc"),
                "model_hz": states.get("inference", {}).get("model_hz"),
                "metrics": states.get("inference", {}).get("rtc_metrics", {}),
            },
            "execution_horizon": states.get("inference", {}).get("execution_horizon"),
            "execution_horizon_supported": bool(states.get("inference", {}).get("execution_horizon_supported")),
            "execution_horizon_max": policy.get("policy_action_horizon") or policy.get("model_action_horizon"),
            "model_hz": states.get("inference", {}).get("model_hz"),
            "publish_hz": states.get("inference", {}).get("publish_hz"),
            "default_model_hz": float(states.get("inference", {}).get("default_model_hz")
                                      if states.get("inference", {}).get("default_model_hz") is not None
                                      else self.config.get("default_model_hz", 30.0)),
            "default_publish_hz": float(states.get("inference", {}).get("default_publish_hz")
                                        if states.get("inference", {}).get("default_publish_hz") is not None
                                        else self.config.get("default_publish_hz", 200.0)),
            "control_rates_supported": bool(states.get("inference", {}).get("control_rates_supported")),
            "executor_connected": "inference" in states,
            "preparing": preparing,
            "state": "PREPARING" if preparing else "RUNNING" if running else "READY" if model_loaded or capabilities.get(self.mode) else "UNAVAILABLE",
            "mode": self.mode, "capabilities": capabilities,
            "rl_training": training,
            "rlt_session_active": managed, "rlt_stage": stage if managed or training.get("stage2_active") else None,
            "actor_control": (warmup or {}).get("actor_control", training.get("actor_control") or {}),
            "automatic_rlt": bool(rlt_enabled and rlt_active),
            "rlt_job_id": automatic_state.get("job_id"),
            "stage2_preparing": automatic_pending,
            "stage2_warming": warming,
            "stage2_ready": stage2_ready,
            "stage2_requires_ready": rlt_enabled,
            "rlt_source": automatic_state.get('selection', 'continue'),
            "rlt_origin": automatic_state.get('origin'),
            "rlt_warmup": warmup,
            "rlt_dataset": automatic.dataset(training) if rlt_enabled else None,
            "stage2_message": automatic_state.get("prepare_error") or
                              ("强化学习策略已就绪。" if stage2_ready else automatic_state.get("message"))
                              or ("RLT 未启用。" if rlt_available and not rlt_enabled else ""),
            "arm_controls_blocked": self._arm_controls_busy(states),
            "arm_prepare_supported": bool(states.get('inference', {}).get('robot_enable_supported')
                                          or (self.config.get('prepare_pose') and self._executor_start_config())),
            "arm_prepare_after_discard": bool(rlt_enabled and
                automatic.can_prepare_after_discard(training, states.get('inference', {}))),
            "inference_active": not managed and self.mode in {"inference", "dagger"} and bool(current.get("running")),
            "stage2_active": bool(rlt_visible and (automatic_pending or training.get("session_active")
                               or training.get("running") or training.get("awaiting_label"))),
            "stage2_segment_active": bool(training.get("stage2_active")),
            "dagger_active": bool(training.get("running") or training.get("human_control")) if managed else self.mode == "dagger" and bool(current.get("running")),
            "dagger": dagger,
            "dagger_controls": dagger_controls,
            "session_id": str(episode) if episode is not None else current.get("episode_id"),
            "dataset_name": self.dataset_names.get("dagger" if self.mode == "dagger" else "rollout"),
            "dataset_names": dict(self.dataset_names),
            "feedback_allowed": bool(training.get("running") or training.get("awaiting_label"))
                and not training.get("phase_handoff_pending") and not training.get("stage2_outcome"),
            "feedback_recorded": (training.get("stage2_outcome") or training.get("label")) is not None,
            "last_feedback": "failed" if (training.get("stage2_outcome") or training.get("label")) == "failure"
                else (training.get("stage2_outcome") or training.get("label")),
            "checkpoint_path": checkpoint,
            "executor_checkpoint_path": current.get("checkpoint_path") or current.get("checkpoint"),
            "prompt": current.get("instruction") or current.get("episode_instruction") or "",
            "model_family": policy.get("model_family"),
            "policy_connected": bool(policy) or model_loaded,
            "standalone_policy_connected": bool(policy),
            "policy_start_supported": self._policy_start_config() is not None,
            "executor_start_supported": self._executor_start_config() is not None,
            "strategy_start_supported": ("inference" in states or self._executor_start_config() is not None)
                                        and (bool(policy) or self._policy_start_config() is not None),
            "policy_stop_supported": (self.policy_process is not None and self.policy_process.poll() is None) or rlt_active,
            "robot_enable_supported": bool(current.get("robot_enable_supported")),
            "robot_enabled": bool(current.get("robot_enabled")) and not self.preparation_required,
            "hardware_enabled": self.hardware_enabled,
            "hardware_enable_required": bool(self.config.get("prepare_hardware")),
            "episode_reset_supported": bool(current.get("episode_reset_supported")),
            "run_status": current.get("run_status"),
            "execution_phase": current.get("execution_phase"),
            "message": message or "Enactive 已连接。",
            "feature_messages": errors,
        }

    def status(self):
        states, errors = {}, {}
        # Only probe configured endpoints. Nothing is launched by opening the page.
        for mode, url in self.urls.items():
            if not url:
                errors[mode] = "尚未配置 Enactive " + ("RLT Stage 2" if mode == "stage2" else "DAgger") + " 运行服务。"
                continue
            try:
                states[mode] = self._state(mode)
            except DomainError as exc:
                errors[mode] = exc.message
        policy = {}
        try:
            policy = self.call("GET", str(self.config.get("policy_url", "http://127.0.0.1:9998")).rstrip("/") + "/health")
        except DomainError:
            if "inference" in states and not states.get("stage2", {}).get("rl_training", {}).get("session_active"):
                errors["inference"] = "Enactive 模型服务未连接，请检查当前权重是否已加载。"
        arm = self._arm_snapshot()
        if self.config.get("prepare_hardware"):
            # Read live feedback on every poll, including after a Client restart.
            # A previous click on Enable is not a prerequisite for arm controls.
            self.hardware_enabled = arm.get("ready", False)
            if not self.hardware_enabled:
                self.preparation_required = True
                self.preparation_requested = False
                errors["inference"] = "双臂反馈未就绪，请检查设备连接或使用机械臂使能恢复。"
        result = self._status(states, errors, policy)
        result['compute_engine'] = policy.get('compute_engine') if policy else None
        result['engine_fallback_reason'] = policy.get('engine_fallback_reason') if policy else None
        training_runtime = result.get('rl_training') or {}
        result['rlt_compute_engine'] = training_runtime.get('vla_compute_engine')
        result['rlt_engine_fallback_reason'] = training_runtime.get('vla_engine_fallback_reason')
        result['rlt_inference_core'] = training_runtime.get('vla_inference_core')
        result["arm_state"] = arm.get("state")
        result["arm_max_error"] = arm.get("max_error")
        result["arm_all_max_error"] = arm.get("all_max_error")
        result["arm_checked_indices"] = arm.get("checked_indices")
        result["arm_operation"] = self.arm_operation
        # The measured pose is authoritative across Client restarts. A live
        # prepared pose is sufficient to authorize policy start even when the
        # transient hardware_enabled flag was reset.
        if arm.get("state") == "prepared":
            result["robot_enabled"] = True
        native_dagger = states.get("dagger", {})
        if "dagger_active" in native_dagger and not result["rlt_session_active"]:
            result["dagger_active"] = bool(native_dagger["dagger_active"])
        if getattr(self, "control_modes", None) and self.control_modes.enabled:
            # Folded reset belongs to the capture adapter, independently of
            # Enactive's episode-reset capability or model availability.
            result["arm_reset_supported"] = callable(getattr(self.capture.adapter, "reset", None))
            control = self.control_modes.status()
            result["control_mode"] = control.get("mode")
            result["mode_switching_enabled"] = True
            if control.get("mode") != "inference":
                result.update(hardware_enabled=False, robot_enabled=False, inference_active=False)
        blocked = None
        if result.get("control_mode") not in {None, "inference"}:
            blocked = "请先切换到推理模式。"
        elif result["preparing"] or result["arm_operation"] or (result["arm_controls_blocked"] and not result["rlt_session_active"]):
            blocked = "请等待当前机械臂或采集操作完成。"
        elif result["rlt_session_active"] and result["rl_training"].get("phase") != "ready":
            blocked = "请完成当前回合的标注和更新，再开始 Stage 1。"
        elif result["rlt_session_active"] and result["rl_training"].get("training_paused"):
            blocked = "训练已暂停，请先检查候选验收结果。"
        elif self.config.get("prepare_hardware") and not arm.get("ready"):
            blocked = arm.get("error") or "双臂反馈未就绪，请检查设备连接。"
        elif (self.config.get("prepare_pose") and arm.get("state") != "prepared"
              and not (result["rlt_session_active"] and result.get("automatic_rlt"))):
            blocked = "机械臂尚未到达预备位，请先点击机械臂预备。"
        elif not result["connected"]:
            blocked = "执行服务未连接。"
        elif not result["policy_connected"] and not result["policy_start_supported"]:
            blocked = "请先启动策略服务。"
        result["start_blocked_reason"] = blocked
        if (not result["rlt_session_active"] and policy and self.mode == "inference" and not errors.get(self.mode)
                and not states.get(self.mode, {}).get("server_error")
                and not states.get(self.mode, {}).get("error")
                and not result["preparing"] and not result["inference_active"] and not result["dagger_active"]):
            result["message"] = "策略服务已启动，" + (blocked or "机械臂已到达预备位，可以开始推理。")
        return result

    def _verify_checkpoint(self, mode, state, requested):
        checkpoint = state.get("checkpoint_path") or state.get("checkpoint")
        if mode in {"inference", "dagger"} and not state.get("rlt_leased") and not state.get("rl_training", {}).get("session_active"):
            # Native /state identifies the previous execution/recording session.
            # The policy endpoint identifies the weights that will answer /act.
            policy = self._policy_health()
            if not policy:
                raise DomainError("模型服务未连接，无法核对当前加载权重。", 503)
            checkpoint = policy.get("checkpoint") or policy.get("checkpoint_path")
        if not checkpoint:
            policy = self.config.get("policy_url", "http://127.0.0.1:9998")
            runtime = self.call("GET", str(policy).rstrip("/") + "/")
            checkpoint = runtime.get("checkpoint")
        if not checkpoint:
            raise DomainError("Enactive 未报告当前权重路径，无法核对选定模型。", 409)
        if Path(str(checkpoint)).expanduser() != Path(requested).expanduser():
            raise DomainError(f"Enactive 当前加载的权重为 {checkpoint}，与输入路径不同；请在 Enactive 切换模型后重试。", 409)

    def training_sources(self, checkpoint, prompt):
        automatic = getattr(self, 'rlt_session', None)
        if not self._rlt_is_enabled(automatic):
            return {"enabled": False, "options": [],
                    "message": "请先启用 RLT，再读取训练起点。"}
        return automatic.sources(checkpoint, prompt)

    def _rlt_is_enabled(self, automatic=None):
        automatic = automatic or getattr(self, "rlt_session", None)
        active = getattr(automatic, "active", None)
        return bool(automatic and automatic.enabled and (
            self.rlt_enabled or (callable(active) and active())))

    def set_rlt_enabled(self, enabled):
        if type(enabled) is not bool:
            raise DomainError("RLT 开关必须为布尔值。", 400)
        with self.lock:
            automatic = getattr(self, "rlt_session", None)
            if not automatic or not automatic.enabled:
                raise DomainError("当前部署未配置 RLT。", 409)
            if self._rlt_is_enabled(automatic) == enabled:
                return self.status()
            state = self.status()
            if any(state.get(key) for key in (
                        "inference_active", "dagger_active", "stage2_active", "preparing",
                        "arm_operation", "arm_controls_blocked")):
                raise DomainError("请先暂停推理并结束当前回合与录制，再切换在线 RLT。", 409)
            finish_training = not enabled and automatic.active()
        # An idle training worker is separate from the loaded VLA. Let it save
        # and release ownership without holding the provider lock across callbacks.
        if finish_training:
            automatic.finish(wait=True)
        with self.lock:
            state = self.status()
            if not enabled and (automatic.active() or any(state.get(key) for key in (
                    "inference_active", "dagger_active", "stage2_active", "preparing",
                    "arm_operation", "arm_controls_blocked"))):
                raise DomainError("在线 RLT 尚未完全退出，请等待任务结束后重试。", 409)
            atomic_json(self.rlt_settings_path, {"enabled": enabled})
            self.rlt_enabled = enabled
            return {**self.status(),
                    "message": "RLT 已启用，启动策略后可准备训练。" if enabled
                    else "在线 RLT 已关闭，当前权重和 RTC 设置保留，可继续普通推理。"}

    def _policy_rtc_mode(self, policy):
        reported = policy.get("rtc_mode")
        if reported is not None:
            return reported
        modes = policy.get("action_chunking_modes") or []
        strategies = policy.get("rtc_strategies") or []
        if "rtc" not in modes:
            return "off"
        if self.training_rtc and "trained_prefix" in strategies:
            return "training_prefix"
        if self.inference_rtc and strategies:
            return "inference_guidance"
        return "off"

    def _verify_rtc_policy(self, policy):
        expected = self.rtc_mode
        reported = policy.get("rtc_mode")
        if reported is not None and reported != expected:
            raise DomainError("模型 RTC 模式与开关不一致，请关闭策略后重新启动。", 409)
        if self.rtc_enabled and policy.get("supports_rtc") is False:
            raise DomainError("当前模型不支持 RTC。", 409)
        if reported is None and self.rtc_enabled and self._policy_rtc_mode(policy) != expected:
            raise DomainError("模型服务未声明所选 RTC 模式所需的动作块能力。", 409)
        if self.training_rtc:
            delay = policy.get("rtc_train_max_delay", policy.get("rtc_training_max_delay_steps"))
            if type(delay) is not int or delay <= 0:
                raise DomainError("模型服务尚未确认 Training RTC 训练配置，请使用匹配权重与服务。", 409)

    def set_inference_rtc(self, enabled):
        if enabled and self.compute_engine == 'phyai':
            raise DomainError('Inference RTC 请使用自动选择或 Enactive 原生；PhyAI 加速支持 Training RTC。', 409)
        return self._set_rtc("inference_guidance", enabled)

    def set_training_rtc(self, enabled, checkpoint=None):
        if enabled and self.compute_engine == 'phyai':
            raise DomainError('当前 PhyAI 版本仅支持普通推理；Training RTC 请使用 Enactive 原生引擎。', 409)
        return self._set_rtc("training_prefix", enabled, checkpoint)

    def _set_rtc(self, selected_mode, enabled, checkpoint=None):
        if type(enabled) is not bool:
            raise DomainError("RTC 开关必须为布尔值。", 400)
        with self.lock:
            target = selected_mode if enabled else "off" if self.rtc_mode == selected_mode else self.rtc_mode
            if target == self.rtc_mode:
                return self.status()
            state = self.status()
            if not state.get("inference_rtc", {}).get("supported"):
                raise DomainError("当前执行器尚未接入 inference RTC。", 409)
            if target == "training_prefix" and not state["inference_rtc"].get("training_supported"):
                raise DomainError("当前执行器尚未接入 Training RTC。", 409)
            if self._policy_health() or any(state.get(k) for k in (
                    "inference_active", "dagger_active", "stage2_active", "preparing", "arm_operation", "arm_controls_blocked")):
                raise DomainError("请先结束当前任务并关闭策略，再切换 RTC 模式。", 409)
            if target == "training_prefix":
                self._training_checkpoint(checkpoint)
            atomic_json(self.rtc_settings_path, {"enabled": target == "inference_guidance", "mode": target})
            self.inference_rtc = target == "inference_guidance"
            self.training_rtc = target == "training_prefix"
            label = {"off": "普通推理", "inference_guidance": "Inference RTC", "training_prefix": "Training RTC"}[target]
            return {**self.status(), "message": f"已选择 {label}，启动策略后生效。"}

    def _require_executor_settings(self):
        state = self._state("inference")
        if not state.get("execution_horizon_supported"):
            raise DomainError("当前执行器尚未加载执行步长接口，请先更新执行器；未启动模型。", 409)
        if self.rtc_enabled and not state.get("inference_rtc_supported"):
            raise DomainError("当前执行器尚未加载 RTC 接口，请先更新执行器；未启动模型。", 409)
        if self.training_rtc and "training_prefix" not in state.get("rtc_modes", []):
            raise DomainError("当前执行器尚未接入 Training RTC；未启动模型。", 409)

    def set_execution_horizon(self, horizon):
        return self.set_execution_settings(horizon=horizon)

    def set_execution_settings(self, horizon=None, model_hz=None, publish_hz=None):
        if horizon is None and model_hz is None and publish_hz is None:
            raise DomainError("至少需要提供执行步长、model_hz 或 publish_hz 之一。", 400)
        if horizon is not None and (type(horizon) is not int or not 1 <= horizon <= 1000):
            raise DomainError("执行步长必须是 1 到 1000 之间的整数。", 400)
        if model_hz is not None:
            if isinstance(model_hz, bool) or not isinstance(model_hz, (int, float)) or not math.isfinite(model_hz) or not 1.0 <= float(model_hz) <= 200.0:
                raise DomainError("model_hz 必须是 1 到 200 之间的有效数值。", 400)
            model_hz = float(model_hz)
        if publish_hz is not None:
            if isinstance(publish_hz, bool) or not isinstance(publish_hz, (int, float)) or not math.isfinite(publish_hz) or not 1.0 <= float(publish_hz) <= 1000.0:
                raise DomainError("publish_hz 必须是 1 到 1000 之间的有效数值。", 400)
            publish_hz = float(publish_hz)
        with self.lock:
            state = self._state("inference")
            policy = self._policy_health() or {}
            target_horizon = horizon if horizon is not None else state.get("execution_horizon")
            maximum = policy.get("policy_action_horizon") or policy.get("model_action_horizon")
            if horizon is not None:
                if maximum and horizon > int(maximum):
                    raise DomainError(f"执行步长不能超过当前模型的动作块长度 {maximum}。", 400)
                if self.rtc_enabled:
                    # Settings can be staged while the policy is offline. Startup
                    # validates the loaded checkpoint before applying/executing.
                    if policy:
                        self._verify_rtc_policy(policy)
                        if not maximum or horizon >= int(maximum):
                            raise DomainError("RTC 执行步长必须小于模型动作块长度，为重叠执行保留余量。", 400)
                    if not state.get("inference_rtc_supported"):
                        raise DomainError("当前执行器尚未接入 inference RTC。", 409)
                if self.training_rtc and "training_prefix" not in state.get("rtc_modes", []):
                    raise DomainError("当前执行器尚未接入 Training RTC。", 409)
            current_model_hz = state.get("model_hz")
            current_publish_hz = state.get("publish_hz")
            target_model_hz = model_hz if model_hz is not None else (float(current_model_hz) if current_model_hz is not None else None)
            target_publish_hz = publish_hz if publish_hz is not None else (float(current_publish_hz) if current_publish_hz is not None else None)
            if target_model_hz is not None and target_publish_hz is not None and target_publish_hz < target_model_hz:
                raise DomainError("publish_hz 不能小于 model_hz。", 400)
            rtc_matches = self._executor_rtc_mode(state) == self.rtc_mode
            horizon_matches = horizon is None or state.get("execution_horizon") == horizon
            model_matches = model_hz is None or (current_model_hz is not None and math.isclose(float(current_model_hz), model_hz, rel_tol=1e-6, abs_tol=1e-6))
            publish_matches = publish_hz is None or (current_publish_hz is not None and math.isclose(float(current_publish_hz), publish_hz, rel_tol=1e-6, abs_tol=1e-6))
            rates_requested = model_hz is not None or publish_hz is not None

            def _success_message():
                if not rates_requested and horizon is not None:
                    return f"执行步长已生效：{horizon} 步。"
                parts = []
                if horizon is not None:
                    parts.append(f"执行步长 {horizon} 步")
                if model_hz is not None:
                    parts.append(f"model_hz {model_hz:g} Hz")
                if publish_hz is not None:
                    parts.append(f"publish_hz {publish_hz:g} Hz")
                return "推理参数已生效：" + " · ".join(parts) + "。"

            if horizon_matches and model_matches and publish_matches and (horizon is None or rtc_matches):
                return {**self.status(), "message": _success_message()}
            if (state.get("running") or state.get("control_pending") or state.get("rlt_leased")
                    or state.get("rlt_teaching") or state.get("dagger_active")
                    or state.get("dagger", {}).get("mode") == "human"):
                raise DomainError("请先暂停推理并结束 DAgger 或 RLT，再修改执行参数。", 409)
            if horizon is not None and not state.get("execution_horizon_supported"):
                raise DomainError("当前执行服务尚不支持修改执行步长，请更新执行客户端。", 409)
            if rates_requested and not state.get("control_rates_supported"):
                raise DomainError("当前执行服务尚不支持修改推理频率，请更新执行客户端。", 409)
            payload = {}
            if target_horizon is not None:
                payload["execution_horizon"] = int(target_horizon)
            if state.get("rtc_modes"):
                payload["rtc_mode"] = self.rtc_mode
            elif state.get("inference_rtc_supported"):
                payload["inference_rtc"] = self.rtc_enabled
            if model_hz is not None:
                payload["model_hz"] = model_hz
            if publish_hz is not None:
                payload["publish_hz"] = publish_hz
            reply = self.call("POST", str(self.urls["inference"]).rstrip("/") + "/settings", payload)
            revision = reply.get("control_revision")
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                state = self._state("inference")
                result = state.get("last_control_result") or {}
                if result.get("revision") == revision and result.get("ok") is False:
                    raise DomainError(state.get("error") or "执行参数修改失败。", 409)
                ok_horizon = target_horizon is None or state.get("execution_horizon") == int(target_horizon)
                ok_model = model_hz is None or (state.get("model_hz") is not None and math.isclose(float(state["model_hz"]), model_hz, rel_tol=1e-6, abs_tol=1e-6))
                ok_publish = publish_hz is None or (state.get("publish_hz") is not None and math.isclose(float(state["publish_hz"]), publish_hz, rel_tol=1e-6, abs_tol=1e-6))
                if (ok_horizon and ok_model and ok_publish and not state.get("control_pending")
                        and self._executor_rtc_mode(state) == self.rtc_mode
                        and (revision is None or result.get("revision") == revision)):
                    return {**self.status(), "message": _success_message()}
                time.sleep(.05)
            raise DomainError("等待执行参数生效超时，请刷新确认当前值后重试。", 504)

    def start_strategy(self, checkpoint, prompt=None, rlt_source='continue', execution_horizon=None,
                       warmup=None, critic_use_measured_positions=None, model_hz=None, publish_hz=None):
        automatic = getattr(self, "rlt_session", None)
        rlt_enabled = self._rlt_is_enabled(automatic)
        if not rlt_enabled:
            # A remembered training source must not turn a plain VLA load into
            # a warmup request after the operator has disabled online learning.
            rlt_source = 'continue'
        if critic_use_measured_positions is not None:
            if not rlt_enabled or self.inference_rtc or rlt_source != "paper_warmup":
                raise DomainError("设置 Critic 动作来源需要开启 RLT、关闭 Inference RTC，并新建论文式预热。", 409)
            if automatic.active():
                raise DomainError("请先关闭当前策略，再设置新任务的 Critic 动作来源。", 409)
        if warmup is not None:
            raise DomainError("训练条件由服务端版本化训练配置决定，客户端不再传入预热门槛。", 400)
        if rlt_enabled and not self.inference_rtc and hasattr(automatic, "validate_warmup_selection"):
            automatic.validate_warmup_selection(checkpoint, prompt, rlt_source)
        if rlt_enabled and automatic.active():
            automatic.validate_selection(checkpoint, prompt, rlt_source)
        if rlt_source == 'paper_warmup':
            if not rlt_enabled or self.inference_rtc:
                raise DomainError("论文式预热需要启用 RLT 并关闭 Inference RTC；可使用分阶段 Training RTC。", 409)
            automatic.validate_selection(checkpoint, prompt, rlt_source)
            status = self.status()
            if any(status.get(k) for k in ('inference_active', 'dagger_active', 'stage2_active', 'preparing', 'arm_operation')):
                raise DomainError("请先结束当前执行会话，再准备论文式预热。", 409)
        with self.lock:
            self._ensure_executor()
            self._require_executor_settings()
            if self._policy_start_config() is not None:
                self._ensure_policy_server(str(checkpoint).strip())
            else:
                self._verify_checkpoint("inference", self._state("inference"), str(checkpoint).strip())
            if execution_horizon is not None or model_hz is not None or publish_hz is not None:
                self.set_execution_settings(execution_horizon, model_hz, publish_hz)
            result = self.status()
            if not result["executor_connected"] or not result["policy_connected"]:
                raise DomainError("启动后服务连接中断，请检查执行服务和策略服务状态后重试。", 503)
        warning = None
        if rlt_enabled and not self.inference_rtc:
            try:
                automatic.validate_selection(checkpoint, prompt, rlt_source)
                options = ({"critic_use_measured_positions": critic_use_measured_positions}
                           if critic_use_measured_positions is not None else {})
                if self.training_rtc:
                    options["vla_rtc_mode"] = "training_prefix"
                automatic.prepare(checkpoint, prompt, rlt_source, **options)
                automatic._save(prepare_error=None)
            except DomainError as error:
                warning = str(error)
                automatic._save(prepare_error=warning)
            result = self.status()
        return {**result, "strategy_started": True,
                "message": "基础策略已就绪。" + ("强化学习策略未就绪：" + warning if warning else
                           "强化学习策略正在后台准备。" if result.get("stage2_warming") else "")}

    def stop_strategy(self):
        """Stop our model process only after the executor acknowledges quiescence."""
        # Quiescence may synchronously close an executor-owned recording via
        # Client's internal API. Never hold the capture lock across that wait.
        automatic = getattr(self, "rlt_session", None)
        if automatic and automatic.active():
            automatic.finish(wait=True)
        with self.lock:
            process = self.policy_process
            if process is None or process.poll() is not None:
                if self._policy_health():
                    raise DomainError("当前策略服务不是由此工作台启动，无法关闭；请通过原启动方式停止。", 409)
            primary = str(self.urls["inference"]).rstrip("/")
            for mode in ("stage2", "dagger"):
                url = str(self.urls.get(mode) or "").rstrip("/")
                if url and url != primary:
                    try:
                        state = self._state(mode)
                    except DomainError as error:
                        if error.code != 503:
                            raise
                        # An optional, stopped training dashboard must not trap a loaded policy.
                        # The resident executor is the authority if that dashboard disappeared.
                        if mode != "stage2" or self._state("inference").get("rlt_leased"):
                            raise
                        continue
                    if self._arm_controls_busy({mode: state}):
                        raise DomainError("请先结束独立的 RLT/DAgger 执行会话，再关闭策略。", 409)
            self.control_modes.quiesce_inference()
            if process is not None and process.poll() is None:
                # Popen uses start_new_session=True. Never signal an unrelated
                # or shared group, even if the model launch command changes.
                try:
                    if os.getpgid(process.pid) != process.pid:
                        raise DomainError("策略进程不在独立进程组，未执行关闭。", 409)
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired as exc:
                        raise DomainError("等待策略进程退出超时，推理已暂停，请重试关闭。", 504) from exc
                deadline = time.monotonic() + 3
                while self._policy_health():
                    if time.monotonic() >= deadline:
                        raise DomainError("策略进程已退出，但模型服务仍在线，请检查是否有其他策略实例。", 409)
                    time.sleep(.1)
            self.policy_process = None
            self.policy_owner_path.unlink(missing_ok=True)
            if self.policy_log:
                self.policy_log.close()
                self.policy_log = None
            self.mode = "inference"
        return {**self.status(), "strategy_stopped": True,
                "message": "策略已关闭，推理已停止；可重新启动策略或选择其他权重。"}

    def action(self, operation, body):
        start_revision = None
        stage2_feedback = False
        if self.inference_rtc and operation in {"stage1", "stage2"}:
            raise DomainError("当前开启 Inference RTC，不能进入 RLT 执行；可使用分阶段 Training RTC。", 409)
        if self.rtc_enabled and operation == "dagger" and not self._state("dagger").get("dagger_rtc_supported"):
            raise DomainError("当前执行器尚未报告 DAgger 与 RTC 联用能力。", 409)
        if getattr(self, "control_modes", None) and self.control_modes.enabled:
            self.control_modes.require("inference")
        if operation in {"start", "dagger"} and "dataset_name" in body:
            # Rollout rows carry the name themselves; DAgger episodes are read
            # from Enactive, so the client keeps the name with its start time.
            self.remember_dataset_name("dagger" if operation == "dagger" else "rollout",
                                       body.get("dataset_name"))
        if self.rtc_enabled and operation in {"start", "dagger"} and not self._policy_health():
            # Preserve the existing cold-start path: RTC settings can only be
            # acknowledged after the selected model has reported its real mode.
            with self.lock:
                self._require_executor_settings()
                self._ensure_policy_server(body["checkpoint_path"])
        automatic = getattr(self, "rlt_session", None)
        if operation == "stage2":
            # Stage 2 uses the fixed Actor chunk size. The ordinary inference
            # horizon belongs to Stage 1 and must not be changed during handoff.
            if automatic and automatic.enabled:
                if not self._rlt_is_enabled(automatic):
                    raise DomainError("请先启用 RLT，再进入 Stage 2。", 409)
                return automatic.enter(body)
            native_training = self._state("stage2").get("rl_training") or {}
            self._require_phase_rtc(native_training)
            return self.rlt_control({"action": "actor", "session_id": body.get("session_id") or str(native_training.get("episode_id")),
                                     "run_id": body.get("run_id") or native_training.get("run_id"),
                                     "request_id": body["request_id"]})
        if body.get("model_hz") is not None or body.get("publish_hz") is not None:
            self.set_execution_settings(body.get("execution_horizon"), body.get("model_hz"), body.get("publish_hz"))
        elif body.get("execution_horizon") is not None:
            self.set_execution_horizon(body["execution_horizon"])
        if operation in {"start", "stage1"} and automatic and automatic.enabled and automatic.active():
            training = self._resident_training_state()
            if training.get("session_active") or automatic.snapshot().get("paper_warmup"):
                return automatic.begin_base(body)
            if operation == "stage1":
                operation = "start"
        with self.lock:
            mode = "inference" if operation == "start" else "stage2" if operation in {"feedback", "stage1"} else operation
            with self.capture.lock:
                if operation != "feedback":
                    self.capture.sync_continuous()
                    if any(row["state"] in BUSY for row in self.capture.store.all("capture")):
                        raise DomainError("请先结束当前采集，再切换模型控制模式", 409)
                    if self.replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                        raise DomainError("请先结束当前回放", 409)
                if operation == "start" and self._policy_start_config() is not None:
                    self._ensure_policy_server(body["checkpoint_path"])
                state = self._state(mode)
                url = str(self.urls[mode]).rstrip("/")
                if state.get("observer_mode"):
                    raise DomainError("Enactive 当前为只观测模式，不能执行控制操作。", 409)
                if operation == "feedback":
                    training = state.get("rl_training", {})
                    if training.get("run_id") and training["run_id"] != body.get("run_id"):
                        raise DomainError("训练任务已经变化，请刷新后标记结果", 409)
                    if str(training.get("episode_id")) != body["session_id"]:
                        raise DomainError("回合已经变化，请刷新后为当前回合标记结果。", 409)
                    if not (training.get("running") or training.get("awaiting_label")):
                        raise DomainError("当前没有等待结果的 RLT 回合。", 409)
                    if body["result"] != "discard" and (
                        training.get("execution_error") or
                        (training.get("actor_guard_fallback") and not training.get("running"))
                    ):
                        raise DomainError("本回合已因执行异常停止。请弃用本回合。", 409)
                    if training.get("human_control"):
                        raise DomainError("请先保留纠偏并接回策略，再标注整回合结果。", 409)
                    insertion = training.get("insertion_phase") or {}
                    segment_protocol = "stage2_segment_id" in training or "stage2_start" in training.get("control_actions", [])
                    segment_started = bool(training.get("stage2_active") or training.get("stage2_segment_id", 0) > 0)
                    if segment_protocol and not segment_started and body["result"] != "discard":
                        raise DomainError("尚未进入 Stage 2 区间，不能计为成功或失败；可以弃用本回合。", 409)
                    if (not segment_protocol and insertion.get("required") and not insertion.get("started")
                            and not training.get("stage2_active") and body["result"] != "discard"):
                        raise DomainError("尚未开始插入阶段，不能计为成功或失败；可以弃用本回合。", 409)
                    action = ("stage2_failure" if body["result"] == "failed" else "stage2_success") \
                        if training.get("stage2_active") and body["result"] != "discard" else ("failure" if body["result"] == "failed" else body["result"])
                    preview = training.get("actor_preview")
                    if preview and not training.get("stage2_active") and body["result"] != "discard":
                        raise DomainError("Actor 试跑区间已结束，请确认结束预热或恢复预热。", 409)
                    annotate = training.get('result_annotation_supported') and not preview and body['result'] != 'discard'
                    if annotate:
                        if not training.get("running"):
                            raise DomainError("本回合已停止，无法标记 Stage 2 并切回 VLA。", 409)
                        action = 'stage2_result'
                    stage2_feedback = action in {"stage2_result", "stage2_success", "stage2_failure"} and not preview
                    self.call("POST", url + "/control", {
                        "action": action,
                        **({'result':'failure' if body['result'] == 'failed' else 'success'} if annotate else {}),
                        "episode_id": training["episode_id"], "request_id": body["request_id"],
                        **({"run_id": training["run_id"]} if training.get("run_id") else {}),
                    })
                else:
                    self._verify_checkpoint(mode, state, body["checkpoint_path"])
                    if operation == "start" and state.get("dagger_active"):
                        raise DomainError("请先结束 DAgger，或使用 DAgger 的接回策略按钮。", 409)
                    arm = self._arm_snapshot()
                    if self.config.get("prepare_pose") and arm.get("state") != "prepared":
                        raise DomainError("机械臂实测关节角不在推理预备位，不能开始推理。请先完成机械臂预备。", 409)
                    if (not self.config.get("prepare_pose") and
                            (state.get("control_pending") or (state.get("robot_enable_supported") and (not state.get("robot_enabled") or self.preparation_required)))):
                        raise DomainError("请先点击机械臂预备，等待到达推理准备位姿。", 409)
                    if (operation in {"start", "dagger"} and getattr(self, "control_modes", None)
                            and self.control_modes.enabled):
                        # A mode round-trip closes the policy input gate even
                        # when the measured pose remains prepared. Re-authorize
                        # only this explicit, validated start, preserving the
                        # existing folded reference and rejecting old commands.
                        self.capture.adapter.remember_fold()
                    if operation == "stage1":
                        training = state.get("rl_training", {})
                        if training.get("run_id") and training["run_id"] != body.get("run_id"):
                            raise DomainError("训练任务已经变化，请刷新后开始 Stage 1", 409)
                        if not training:
                            raise DomainError("此 Enactive 服务不是 RLT Stage 2 运行服务。", 409)
                        if training.get("running") or training.get("awaiting_label") or training.get("phase") != "ready":
                            raise DomainError("请等待当前回合标注和更新完成，再开始 Stage 1。", 409)
                        if body.get("session_id") is not None and str(training.get("episode_id")) != body["session_id"]:
                            raise DomainError("回合已经变化，请刷新后开始 Stage 1。", 409)
                        if state.get("instruction", "").strip() != body["prompt"].strip():
                            raise DomainError("任务指令与当前训练任务不一致，请核对任务配置。", 409)
                        self.call("POST", url + "/control", {"action": "start", "episode_id": training["episode_id"],
                                                              **({"run_id": training["run_id"]} if training.get("run_id") else {}),
                                                              "request_id": body["request_id"]})
                    elif operation == "dagger" and state.get("dagger_controls"):
                        previous_session = (state.get("dagger") or {}).get("session_id")
                        reply = self.call("POST", url + "/control", {"action": "dagger:start",
                                   "instruction": body["prompt"], "request_id": body["request_id"]})
                        start_revision = reply.get("control_revision")
                        if not reply.get("ok") or type(start_revision) is not int:
                            raise DomainError("执行端未提供 DAgger 开始回执，录制保留待确认", 409)
                    else:
                        # /instruction starts the native Enactive live loop. Do
                        # not issue a second RUN that could repeat a transition.
                        self.call("POST", url + "/instruction", {"instruction": body["prompt"]})
                self.mode = mode
        if start_revision is not None:
            # The control HTTP receipt precedes creation of the new session.
            # Wait outside capture.lock so recording boundary callbacks can run.
            deadline = time.monotonic() + 35
            while time.monotonic() < deadline:
                state = self._state("dagger")
                applied = state.get("last_control_result") or {}
                session = (state.get("dagger") or {}).get("session_id")
                if applied.get("revision") == start_revision:
                    if not applied.get("ok"):
                        raise DomainError("执行端未能确认新的 DAgger 会话，录制保留待确认", 409)
                    if (state.get("dagger_active") and session
                            and session != previous_session and not state.get("control_pending")):
                        break
                if (state.get("control_revision") or 0) > start_revision:
                    raise DomainError("DAgger 开始已被其他操作替代，录制保留待确认", 409)
                time.sleep(.1)
            else:
                raise DomainError("等待新 DAgger 会话确认超时，录制保留待确认", 504)
        result = self.status()
        if start_revision is not None:
            # Use the acknowledged identity, not a second possibly stale read.
            result.update(dagger_start_revision=start_revision,
                          dagger_active=True,
                          dagger={**(result.get("dagger") or {}), **state["dagger"]})
        if operation == "feedback":
            annotation = (result.get('rl_training') or {}).get('source_annotation') or {}
            waiting_source = annotation.get('state') in {'stopping','awaiting_source','stop_failed'}
            if stage2_feedback:
                native = result.get('rl_training') or {}
                expected = 'failure' if body['result'] == 'failed' else 'success'
                if (native.get('stage2_outcome') != expected or native.get('stage2_active') is not False
                        or native.get('phase_handoff_pending') or native.get('control_pending')):
                    result.update(last_feedback=None, feedback_recorded=False,
                                  message="结果请求已提交，等待 Stage 2 动作边界确认。")
                else:
                    result.update(last_feedback=body["result"], feedback_recorded=True,
                                  message="Stage 2 结果已封存。")
            else:
                result.update(last_feedback=body["result"], feedback_recorded=not waiting_source,
                    message="本回合已弃用，不参与训练；历史回合保留。" if body['result'] == 'discard' else "当前回合结果已提交到 Enactive。")
            if waiting_source:
                result['message'] = '机械臂已停止，请选择本段来源。' if annotation.get('stop_confirmed') else '正在确认机械臂停止。'
        return result

    def correction_owner(self, body):
        """Map bound RLT controls to the independent recorder's episode owner."""
        if body.get('run_id') and self.urls.get('stage2'):
            training = self._state('stage2').get('rl_training') or {}
            if (training.get('session_active') and training.get('run_id') == body['run_id']
                    and str(training.get('episode_id')) == body.get('session_id')):
                return training.get('human_recording_owner') or body['session_id']
        return body.get('session_id')

    def dagger_control(self, body):
        """Forward the common correction contract; robot details stay in the runtime."""
        if getattr(self, "control_modes", None) and self.control_modes.enabled:
            self.control_modes.require("inference")
        with self.lock:
            with self.capture.lock:
                self.capture.sync_continuous()
                if self.capture.recording_blocks(self.correction_owner(body)):
                    raise DomainError("请先结束当前采集", 409)
                if self.replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                    raise DomainError("请先结束当前回放", 409)
            # RLT takeover/resume synchronously calls back into the independent
            # recorder. Retaining capture.lock here would deadlock that callback.
            if self.urls.get("stage2"):
                try:
                    training = self._state("stage2").get("rl_training") or {}
                except DomainError:
                    training = {}
                if training.get("session_active"):
                    if body["action"] not in {"takeover", "resume"}:
                        raise DomainError("训练回合通过接回策略保留纠偏，通过回合结果决定训练用途。", 409)
                    return self.rlt_control(body)
            with self.capture.lock:
                self.capture.sync_continuous()
                if self.capture.recording_blocks(body['session_id']):
                    raise DomainError('请先结束当前采集', 409)
                if self.replay.row['state'] in {'PREPARING','RUNNING','STOPPING','RECOVERY_REQUIRED'}:
                    raise DomainError('请先结束当前回放', 409)
                state = self._state("dagger")
                if state.get("observer_mode"):
                    raise DomainError("当前为只观测模式", 409)
                if state.get("control_pending"):
                    raise DomainError("正在处理上一项操作，请等待完成", 409)
                if body["action"] not in state.get("dagger_controls", []):
                    raise DomainError("当前执行服务不支持此纠偏操作", 409)
                if not state.get("dagger_active"):
                    raise DomainError("请先进入 DAgger", 409)
                if body["session_id"] != state.get("dagger", {}).get("session_id"):
                    raise DomainError("DAgger 会话已经变化，请刷新页面", 409)
                url = str(self.urls["dagger"]).rstrip("/")
                self.call("POST", url + "/control", {"action": "dagger:" + body["action"],
                          "session_id": body["session_id"], "request_id": body["request_id"]})
                self.mode = "inference" if body["action"] == "finish" else "dagger"
        return self.status()

    def dagger_handoff_status(self):
        """Small native authority snapshot; no archive scans or model health RPC."""
        state = self._state("dagger")
        dagger = state.get("dagger") or {}
        return {"connected": True, "executor_connected": True,
                "dagger": dagger, "dagger_active": bool(state.get("dagger_active")),
                "dagger_controls": state.get("dagger_controls", []),
                "inference_active": bool(state.get("running")),
                "preparing": bool(state.get("control_pending")),
                "arm_controls_blocked": bool(state.get("running") or state.get("control_pending") or dagger.get("mode") == "human"),
                "control_revision": state.get("control_revision"),
                "last_control_result": state.get("last_control_result"),
                "handoff": state.get("handoff"), "message": state.get("error") or state.get("server_error") or ""}

    def dagger_handoff(self, body):
        """The resident executor owns an already-established DAgger lease.

        Its API validates the exact session, controls, pending state and RLT lease.
        Capture/replay acquisition must quiesce this owner first. Do not delay a
        handoff with historical capture synchronization or unrelated endpoints.
        """
        if body.get("run_id") or body["action"] not in {"takeover", "resume", "save", "discard", "finish"}:
            return self.dagger_control(body)
        started = time.monotonic()
        state = self._state("dagger")
        if state.get("rlt_leased") or (state.get("rl_training") or {}).get("session_active"):
            raise DomainError("当前执行器由 RLT 占用，请使用绑定训练回合的接管入口。", 409)
        if (state.get("observer_mode") or not state.get("dagger_active")
                or body["action"] not in state.get("dagger_controls", [])
                or body["session_id"] != (state.get("dagger") or {}).get("session_id")):
            raise DomainError("DAgger 会话已变化或当前不支持此接管操作，请刷新状态。", 409)
        if state.get("control_pending"):
            raise DomainError("上一项控制切换尚未确认，请等待完成。", 409)
        reply = self.call("POST", str(self.urls["dagger"]).rstrip("/") + "/control", {
            "action": "dagger:" + body["action"], "session_id": body["session_id"],
            "request_id": body["request_id"],
        })
        if body["action"] == "finish":
            revision = reply.get("control_revision")
            if not reply.get("ok") or not isinstance(revision, int):
                raise DomainError("执行端未提供 DAgger 结束确认", 409)
            deadline = time.monotonic() + 35
            while time.monotonic() < deadline:
                state = self._state("dagger")
                if (state.get("dagger") or {}).get("session_id") != body["session_id"]:
                    raise DomainError("等待结束时 DAgger 会话已经变化", 409)
                result = state.get("last_control_result") or {}
                if result.get("revision") == revision:
                    if (result.get("ok") and not state.get("dagger_active")
                            and not state.get("running") and not state.get("control_pending")
                            and (state.get("dagger") or {}).get("mode") == "hold"):
                        break
                    raise DomainError("执行端未能确认 DAgger 已结束", 409)
                time.sleep(.1)
            else:
                raise DomainError("等待 DAgger 结束确认超时，原始数据和丢弃标记保留", 504)
        self.mode = "inference" if body["action"] == "finish" else "dagger"
        return {**self.dagger_handoff_status(), "requested_revision": reply.get("control_revision"),
                "handoff_request_ms": (time.monotonic() - started) * 1000}

    def _require_phase_rtc(self, training):
        if self.training_rtc and not (training.get("phase_rtc_supported") is True
                and training.get("vla_rtc_mode") == "training_prefix"):
            raise DomainError("训练执行端尚未加载分阶段 Training RTC 配置，请先重新准备策略。", 409)

    def rlt_control(self, body):
        if self.inference_rtc and body["action"] not in {"stop", "finish"}:
            raise DomainError("当前开启 Inference RTC，不能进入 RLT 执行；可使用分阶段 Training RTC。", 409)
        automatic = getattr(self, "rlt_session", None)
        if (automatic and automatic.enabled and not self._rlt_is_enabled(automatic)
                and body["action"] not in {"stop", "finish"}):
            raise DomainError("请先启用 RLT，再执行强化学习操作。", 409)
        if getattr(self, "control_modes", None) and self.control_modes.enabled:
            self.control_modes.require("inference")
        if body["action"] in {"stop", "finish"} and automatic and automatic.snapshot().get("pending"):
            automatic.finish()
            return self.status()
        with self.lock:
            state = self._state("stage2")
            training = state.get("rl_training") or {}
            from .training_policy import SCHEMA, warmup_schema
            saved = automatic.snapshot() if automatic else {}
            saved_schema = saved.get('schema') or warmup_schema(saved.get('warmup_criteria'))
            replay_contract = ((training.get('training_contract') or {}).get('schema') == SCHEMA
                               or saved_schema == SCHEMA
                               or warmup_schema((training.get('replay_readiness') or {}).get('vla_warmup')) == SCHEMA)
            if replay_contract:
                if body['action'] in {'actor_preview_start', 'actor_preview_accept', 'actor_preview_resume'}:
                    raise DomainError('新训练协议不支持 Actor Preview 或人工验收预热。', 400)
                if body['action'] == 'actor':
                    counts = (training.get('replay_readiness') or {}).get('vla_warmup') or {}
                    eligible = counts.get('actor_eligible') is True and not counts.get('failed')
                    if automatic and automatic.enabled and hasattr(automatic, 'warmup_progress'):
                        eligible = eligible and bool((automatic.warmup_progress(training) or {}).get('actor_eligible'))
                    if not eligible:
                        raise DomainError('Actor 尚无接管资格，请等待服务端训练更新达标。', 400)
            if body["action"] not in {"stop", "finish"}:
                self._require_phase_rtc(training)
            if state.get("observer_mode") or training.get("control_pending"):
                raise DomainError("当前为只观测模式或正在处理上一项操作，请等待。", 409)
            if training.get("run_id") and training["run_id"] != body.get("run_id"):
                raise DomainError("训练任务已经变化，请刷新后操作", 409)
            if str(training.get("episode_id")) != body["session_id"]:
                raise DomainError("回合已经变化，请刷新后操作", 409)
            if not replay_contract and not training.get("control_actions") and body["action"] == "actor":
                self.call("POST", str(self.urls["stage2"]).rstrip("/") + "/control", {
                    "action": "actor", "episode_id": training["episode_id"],
                    "request_id": body["request_id"]})
                self.mode = "stage2"
                return self.status()
            if body["action"] not in training.get("control_actions", []):
                raise DomainError("当前训练服务不支持此操作", 409)
            if body["action"] == "start_insertion":
                phase = training.get("insertion_phase") or {}
                if (not phase.get("supported") or not training.get("running")
                        or training.get("awaiting_label") or training.get("human_control")
                        or training.get("training_paused") or phase.get("started") or phase.get("pending")):
                    raise DomainError("只能在正在执行的回合中开始一次插入阶段。", 409)
            if body["action"] in {"actor", "vla", "stage2_start"} and (not training.get("running") or training.get("human_control") or training.get("awaiting_label")):
                raise DomainError("请先开始 Stage 1；策略切换只适用于正在执行的回合。", 409)
            if body["action"] in {"stage2_end", "stage2_success", "stage2_failure"} and (
                    not training.get("running") or not training.get("stage2_active") or training.get("human_control")):
                raise DomainError("当前没有正在执行的 Stage 2 区间。", 409)
            if body["action"] == "episode_end" and (
                    not (training.get("running") or training.get("awaiting_label")
                         or (training.get("source_annotation") or {}).get("state") in {"stopping", "stop_failed"})
                    or training.get("stage2_active") or training.get("human_control")):
                raise DomainError("请先结束 Stage 2，且当前必须存在可结束的 RLT Episode。", 409)
            if body["action"] == "mark_intervention" and (
                    not training.get("direct_intervention_supported") or not training.get("running")
                    or not training.get("stage2_segment_id") or training.get("human_control")
                    or training.get("phase_handoff_pending")):
                raise DomainError("请在本轮 Stage 2 执行后、结束 Episode 前标记；DAgger 接管单独记录。", 409)
            if body["action"] == "takeover" and (not training.get("running") or training.get("human_control") or training.get("awaiting_label")):
                raise DomainError("请先开始回合；当前不能重复人工接管。", 409)
            if body["action"] == "resume" and not training.get("human_control"):
                raise DomainError("当前没有等待接回的人工纠偏。", 409)
            self.call("POST", str(self.urls["stage2"]).rstrip("/")+"/control", {
                **({"run_id": training["run_id"]} if training.get("run_id") else {}),
                **{k:body[k] for k in ('source','result') if body.get(k) is not None},
                "action": body["action"], "episode_id": training["episode_id"], "request_id": body["request_id"]})
            self.mode = "stage2"
        return self.status()

    def control(self, operation):
        """Hardware enable, policy preparation and folded reset are separate."""
        if operation not in {"enable", "prepare", "reset", "pause"}:
            raise DomainError("未知推理控制操作", 400)
        if operation == "prepare":
            self._ensure_executor()
        automatic = getattr(self, "rlt_session", None)
        if operation == "pause" and automatic and automatic.snapshot().get("phase") == "handoff":
            automatic.finish()
        hardware_result = None
        if getattr(self, "control_modes", None) and self.control_modes.enabled and operation != "pause":
            self.control_modes.require("inference")
        discarded = None
        if operation == 'prepare' and automatic and automatic.enabled and automatic.active():
            training = self._resident_training_state()
            native = self._state('inference')
            if automatic.can_prepare_after_discard(training, native):
                with self.capture.lock:
                    self.capture.sync_continuous()
                    if any(row['state'] in BUSY for row in self.capture.store.all('capture')):
                        raise DomainError('请先结束当前采集，再操作机械臂。', 409)
                    if self.replay.row['state'] in {'PREPARING','RUNNING','STOPPING','RECOVERY_REQUIRED'}:
                        raise DomainError('请先结束当前回放。', 409)
                # Runner/capture cleanup may call Client. Do not retain the
                # capture lock while waiting for the episode to be discarded.
                discarded = automatic.discard_paused_for_preparation()
        with self.lock:
            with self.capture.lock:
                # Hardware startup must also work while the model runtime is offline.
                try:
                    state = self._state("inference")
                except DomainError:
                    if operation != "enable":
                        raise
                    state = None
                if state and state.get("observer_mode"):
                    raise DomainError("Enactive 当前为只观测模式，不能执行控制操作。", 409)
                if operation != "pause":
                    states = {"inference": state or {}}
                    for mode in ("stage2", "dagger"):
                        if self.urls.get(mode):
                            try:
                                states[mode] = self._state(mode)
                            except DomainError:
                                pass
                    if self._arm_controls_busy(states):
                        raise DomainError("请先暂停推理、结束 RLT/DAgger 或等待当前动作完成，再操作机械臂。", 409)
                    self.capture.sync_continuous()
                    if any(row["state"] in BUSY for row in self.capture.store.all("capture")):
                        raise DomainError("请先结束当前采集，再切换模型控制模式", 409)
                    if self.replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                        raise DomainError("请先结束当前回放", 409)
                    if state and state.get("control_pending"):
                        raise DomainError("Enactive 正在执行准备或复位，请等待完成。", 409)
                url = str(self.urls["inference"]).rstrip("/")
                coordinated = getattr(self, "control_modes", None) and self.control_modes.enabled
                if state is not None and coordinated and operation in {"enable", "prepare", "reset"}:
                    self.control_modes.quiesce_inference()
                if operation == "enable":
                    if state is not None and not coordinated:
                        self.call("POST", url + "/control", {"action": "pause"})
                    self.preparation_required = True
                    self.preparation_requested = False
                    self.hardware_enabled = False
                    hardware_result = self.capture.enable_arm()
                    self.hardware_enabled = bool(hardware_result.get("enabled"))
                else:
                    if operation == "prepare":
                        if self._arm_snapshot().get("state") == "prepared":
                            if coordinated:
                                self.capture.adapter.remember_fold()
                            self.preparation_required = False
                            self.preparation_requested = False
                            return {**self.status(), "robot_enabled": True, "message": "机械臂已在实测推理预备位，不重复发送动作。"}
                        if not state.get("robot_enable_supported"):
                            raise DomainError("当前 Enactive 执行客户端不支持机械臂预备。", 409)
                        if self.config.get("prepare_hardware") and not self._arm_snapshot().get("ready"):
                            raise DomainError("双臂反馈未就绪，请检查设备连接或使用机械臂使能恢复。", 409)
                        if not coordinated:
                            self.call("POST", url + "/control", {"action": "pause"})
                        if coordinated:
                            self.capture.adapter.remember_fold()
                        action = "robot_enable"
                    elif operation == "reset":
                        if getattr(self, "control_modes", None) and self.control_modes.enabled:
                            self.preparation_required = True
                            self.preparation_requested = False
                            return {**self.status(), **self.capture.reset_arm(), "robot_enabled": False}
                        if not state.get("episode_reset_supported"):
                            raise DomainError("当前 Enactive 执行客户端不支持复位。", 409)
                        action = "episode_reset"
                    else:
                        action = "pause"
                    if operation in {"prepare", "reset"}:
                        self.preparation_required = True
                        self.preparation_requested = False
                    self.call("POST", url + "/control", {"action": action})
                    if operation == "prepare":
                        self.preparation_requested = True
                self.mode = "inference"
        result = self.status()
        if discarded:
            result.update(discarded_rlt_episode=discarded,
                          message='未标注回合已弃用，正在进行机械臂预备；历史训练数据保留。')
        if hardware_result is not None:
            result.update(hardware_enabled=bool(hardware_result.get("enabled")),
                          robot_enabled=False, hardware=hardware_result,
                          message="CAN、相机和双臂控制器已就绪。保持当前姿态；点击机械臂预备后进入推理准备位姿。")
        return result

    def quiesce(self, *, for_stage2=False):
        """Wait for the executor acknowledgement, not just the dashboard flag."""
        automatic = getattr(self, "rlt_session", None)
        if not for_stage2 and automatic and automatic.active():
            saved = automatic.snapshot()
            if not saved.get("prepare_only") or saved.get("phase") == "handoff":
                automatic.finish(wait=True)
            else:
                training = self._resident_training_state()
                if training.get("session_active"):
                    automatic.finish(wait=True)
        url = str(self.urls["inference"]).rstrip("/") + "/control"
        reply = self.call("POST", url, {"action": "robot_quiesce"})
        revision = reply.get("control_revision")
        if not reply.get("ok") or not isinstance(revision, int):
            raise DomainError("Enactive 未提供执行暂停确认，不能交接机械臂控制权", 409)
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            state = self._state("inference")
            result = state.get("last_control_result") or {}
            if result.get("action") == "robot_quiesce" and result.get("revision") == revision:
                if result.get("ok") and not state.get("running") and not state.get("control_pending"):
                    return
                raise DomainError("Enactive 动作执行未能安全暂停", 409)
            time.sleep(.1)
        raise DomainError("等待 Enactive 动作执行暂停超时，未切换控制权", 504)

    def _resident_training_state(self):
        try:
            return self._state("stage2").get("rl_training") or {}
        except DomainError as error:
            automatic = getattr(self, "rlt_session", None)
            if error.code != 503 or not automatic or not automatic.snapshot().get("prepare_only"):
                raise
            health = self.call("GET", str(self.urls["inference"]).rstrip("/")+"/rlt/health")
            # An offline learner does not block base controls only when the
            # resident executor explicitly confirms that no lease is held.
            if not all(health.get(key) is False for key in ("leased", "active", "teaching")):
                raise error
            return {}


    def close(self):
        self.http.close()
