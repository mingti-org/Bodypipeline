"""Backend selection and command ownership; robot details live in providers."""
from __future__ import annotations

import json
import threading

from pipeline.shared.core import DomainError, atomic_json

from .inference import InferenceService
from .inference_phyai import PhyaiInferenceService


def create_inference(settings, capture, replay):
    config = settings.capture.get("inference", {})
    if config.get("backends"):
        return InferenceBackends(settings, capture, replay)
    if config.get("provider") == "cobot":
        from .inference_cobot import CobotInferenceService
        return CobotInferenceService(settings, capture, replay)
    return InferenceService(settings, capture, replay)


def active(row):
    return any(row.get(key) for key in ("inference_active", "dagger_active", "stage2_active",
                                       "preparing", "arm_operation", "model_loading", "arm_controls_blocked"))


class InferenceBackends:
    unified_engine = False
    def __init__(self, settings, capture, replay):
        self.capture, self.replay = capture, replay
        self.config = settings.capture["inference"]
        self.lock = threading.RLock()
        self.operation = None
        if self.config.get("provider") == "cobot":
            from .inference_cobot import CobotInferenceService
            primary = CobotInferenceService(settings, capture, replay)
        else:
            primary = InferenceService(settings, capture, replay)
        self.providers = {"enactive": primary}
        self.unified_engine = bool(self.config.get('phyai_engine_command'))
        for name, config in self.config["backends"].items():
            if name == "enactive":
                continue
            if name != "phyai":
                raise ValueError(f"Unknown inference backend: {name}")
            self.providers[name] = (self.providers['enactive'] if self.unified_engine
                                    else PhyaiInferenceService(settings, capture, replay, config))
        if self.unified_engine:
            self.providers['auto'] = self.providers['enactive']
        self.episode_backend = self.providers["enactive"]
        self.activity_path = settings.root / "inference-activity.json"
        try:
            self.last_active = json.loads(self.activity_path.read_text())
            if not isinstance(self.last_active, dict) or any(type(v) is not bool for v in self.last_active.values()):
                raise ValueError("Invalid inference activity state")
        except FileNotFoundError:
            self.last_active = {}
        except (OSError, ValueError):
            self.last_active = dict.fromkeys(self.providers, True)
        self.selection_path = settings.root / "inference-backend.json"
        self.selected = self.config.get("default_backend", "enactive")
        try:
            selection = json.loads(self.selection_path.read_text())
            saved = selection.get("backend") if isinstance(selection, dict) else None
            if saved in self.providers:
                self.selected = saved
        except (OSError, ValueError):
            pass
        if self.selected not in self.providers:
            raise ValueError("Default inference backend is not configured")
        if self.unified_engine:
            self.episode_backend.compute_engine = self.selected

    @property
    def control_modes(self):
        return self._control_modes

    @control_modes.setter
    def control_modes(self, value):
        self._control_modes = value
        for provider in self.providers.values():
            provider.control_modes = value

    def _check_tasks(self, owner=None):
        self.capture.sync_continuous()
        if self.capture.recording_blocks(owner):
            raise DomainError("请先结束当前采集，再操作或切换推理后端。", 409)
        if self.replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
            raise DomainError("请先结束当前回放。", 409)

    def _check_activity(self, *, include_selected, allow_paused_correction=False, prepare_after_discard=False):
        for name, provider in self.providers.items():
            if self.unified_engine and name != self.selected:
                continue
            if include_selected or name != self.selected:
                row = self.provider_status(name)
                if (name == self.selected and prepare_after_discard and row.get('arm_prepare_after_discard')
                        and not any(row.get(key) for key in ('inference_active','preparing','arm_operation','model_loading'))):
                    continue
                if (name == self.selected and allow_paused_correction and row.get('dagger_active')
                        and row.get('arm_controls_blocked') is False
                        and not any(row.get(key) for key in ('inference_active','stage2_active','preparing','arm_operation','model_loading'))):
                    continue
                if active(row):
                    raise DomainError(f"{name} 正在执行、预备或加载模型，请先完成或暂停。", 409)

    def remember_activity(self, name, value):
        with self.lock:
            if self.last_active.get(name) != value:
                self.last_active[name] = value
                atomic_json(self.activity_path, self.last_active)

    def provider_status(self, name):
        row = {**self.providers[name].status(), "activity_uncertain": False, "control_recovery_supported": False}
        if row.get("connected"):
            self.remember_activity(name, active(row))
        elif self.last_active.get(name) or active(row):
            supported = getattr(self.providers[name], "supports_control_recovery", lambda: False)()
            row = {**row, "inference_active": True, "activity_uncertain": True,
                   "control_recovery_supported": bool(supported),
                   "message": "执行服务失联，尚未确认停止。"}
        return row

    def describe(self, row, selected=None):
        selected = selected or self.selected
        if self.unified_engine:
            labels = {'enactive': 'Enactive 原生', 'phyai': 'PhyAI 加速', 'auto': '自动选择'}
            return {**row, 'backend': selected, 'backend_label': labels[selected],
                    'execution_provider': 'enactive', 'unified_engine': True,
                    'inference_rtc': {**(row.get('inference_rtc') or {}),
                                      'guidance_supported': selected != 'phyai'},
                    'backends': [{'id': name, 'label': labels[name]} for name in self.providers],
                    'supports_dagger': True, 'supports_stage2': True,
                    'checkpoint_hint': '选择 Enactive 权重目录，按模型配置自动适配。'}
        return {**row, "backend": selected, "backend_label": {"enactive": "Enactive", "phyai": "PhyAI"}[selected],
                "backends": [{"id": name, "label": {"enactive": "Enactive", "phyai": "PhyAI"}[name]}
                             for name in self.providers],
                "supports_dagger": selected == "enactive", "supports_stage2": selected == "enactive",
                "checkpoint_hint": ("选择已转换的 PhyAI 权重目录，包含模型和预处理文件。" if selected == "phyai"
                                    else "选择 Enactive 权重目录。更换权重前请先关闭策略。")}

    def status(self):
        with self.lock:
            selected, operation = self.selected, self.operation
        row = self.provider_status(selected)
        if operation:
            row = {**row, "preparing": True, "model_loading": operation == "start_strategy"}
        return self.describe(row, selected)

    def select_backend(self, name, expected=None):
        with self.capture.lock, self.lock:
            if name not in self.providers:
                raise DomainError("未配置此推理后端。", 400)
            if expected is not None and expected != self.selected:
                raise DomainError("推理后端已在其他页面切换，请刷新状态后重试。", 409)
            if name != self.selected:
                if self.operation:
                    raise DomainError("正在处理推理操作，请稍候再切换。", 409)
                self._check_tasks()
                self._check_activity(include_selected=True)
                if (self.unified_engine and name == 'phyai'
                        and getattr(self.episode_backend, 'rlt_enabled', False)):
                    raise DomainError('PhyAI 当前用于普通 Cobot 推理；请先关闭 RLT 再切换。', 409)
                if self.unified_engine and name == 'phyai' and getattr(self.episode_backend, 'inference_rtc', False):
                    raise DomainError('Inference RTC 请使用自动选择或 Enactive 原生；PhyAI 加速支持 Training RTC。', 409)
                self.operation = 'select_backend'
            else:
                return self.status()
        try:
            # Keep polling responsive while unloading an idle model. The operation
            # reservation prevents concurrent commands from taking ownership.
            if self.unified_engine and (self.episode_backend._policy_health() or
                    getattr(self.episode_backend, 'rlt_session', None) and self.episode_backend.rlt_session.active()):
                self.episode_backend.stop_strategy()
            with self.lock:
                atomic_json(self.selection_path, {"backend": name})
                if self.unified_engine:
                    self.episode_backend.compute_engine = name
                    self.remember_activity(name, False)
                self.selected = name
        finally:
            with self.lock:
                self.operation = None
        return {**self.status(), "message": "已切换推理引擎，请启动策略加载当前权重。"}

    def training_sources(self, checkpoint, prompt, expected=None):
        with self.lock:
            if expected is not None and expected != self.selected:
                raise DomainError('推理后端已变化，请刷新后重试。', 409)
            provider = self.providers[self.selected]
        method = getattr(provider, 'training_sources', None)
        return method(checkpoint, prompt) if method else {'enabled':False, 'options':[]}

    def invoke(self, method, *args, expected=None):
        # Match the control-mode lock order: capture before provider locks.
        with self.capture.lock, self.lock:
            if self.operation:
                raise DomainError("正在处理推理操作，请等待完成。", 409)
            if expected is not None and expected != self.selected:
                raise DomainError("推理后端已变化，本次操作未执行，请刷新后重试。", 409)
            pause = method == "control" and args[0] == "pause"
            if not pause:
                owner = args[0].get("session_id") if method == "dagger_control" else None
                if method == 'dagger_control' and hasattr(self.providers[self.selected], 'correction_owner'):
                    owner = self.providers[self.selected].correction_owner(args[0])
                if method in {"stop_strategy", "quiesce"} and (self.unified_engine or self.selected == "enactive"):
                    provider = self.providers[self.selected]
                    if getattr(provider, "supervisor", None) is not None:
                        owner = (getattr(provider, "dagger", None) or {}).get("session_id")
                    else:
                        native = provider._state("dagger")
                        owner = native.get("dagger", {}).get("session_id")
                        if method == "quiesce" and native.get("rlt_leased"):
                            training = provider._resident_training_state()
                            owner = training.get("human_recording_owner") or owner
                self._check_tasks(owner)
                # Stage controls operate inside the selected runtime's existing lease.
                exclusive = (method == "action" and args[0] in {"start", "dagger"}) or method == "control"
                self._check_activity(include_selected=exclusive,
                    allow_paused_correction=method == 'control' and args[0] in {'enable','prepare','reset'},
                    prepare_after_discard=method == 'control' and args[0] == 'prepare')
            selected = self.selected
            if not callable(getattr(self.providers[selected], method, None)):
                raise DomainError("当前推理后端不支持此设置。", 409)
            self.operation = method
            if (method == "action" and args[0] in {"start", "stage1", "stage2", "dagger"}) or (method == "control" and args[0] == "prepare"):
                # A lost HTTP reply does not prove the command was rejected.
                self.remember_activity(selected, True)
        try:
            row = getattr(self.providers[selected], method)(*args)
            return self.describe(row if row is not None else self.providers[selected].status(), selected)
        finally:
            with self.lock:
                self.operation = None

    def mode_switch_snapshot(self):
        rows = [self.provider_status(name) for name in ([self.selected] if self.unified_engine else self.providers)]
        return {"control_pending": bool(self.operation) or any(row.get("preparing") or row.get("arm_operation") for row in rows)}

    def handoff(self, body=None, expected=None):
        # No capture.lock: a heartbeat/archive sync may hold it for seconds.
        # Reserve router ownership so backend/mode mutations cannot race this RPC.
        with self.lock:
            if expected is not None and expected != self.selected:
                raise DomainError("推理后端已变化，请刷新后重试。", 409)
            provider = self.providers[self.selected]
            method = getattr(provider, "dagger_handoff" if body is not None else "dagger_handoff_status", None)
            if method is None:
                raise DomainError("当前后端不支持人工接管。", 409)
            if body is not None:
                if self.operation:
                    raise DomainError("执行服务正在处理另一项操作，请等待确认。", 409)
                self.operation = "dagger_handoff"
            selected = self.selected
        try:
            row = method(body) if body is not None else method()
            return {**row, "backend": selected}
        finally:
            if body is not None:
                with self.lock:
                    self.operation = None

    def quiesce(self):
        # Check all configured runtimes, including a backend left loaded after selection.
        for name, provider in self.providers.items():
            if self.unified_engine and name != self.selected:
                continue
            state = self.provider_status(name)
            if state.get("connected"):
                provider.quiesce()
                self.remember_activity(name, False)
            elif active(state):
                raise DomainError("执行服务失联，尚未确认暂停，不能交接控制权。", 503)

    def quiesce_for_enable(self):
        """Recover disconnected owners and acknowledge stop BEFORE hardware enable.

        An uncertain activity marker stays a blocker for every other action. Only
        this explicit recovery path may start a configured control supervisor.
        """
        with self.lock:
            if self.operation:
                raise DomainError("正在处理执行服务操作，请等待完成。", 409)
            self.operation = "recover_control"
        try:
            for name, provider in self.providers.items():
                if self.unified_engine and name != self.selected:
                    continue
                state = provider.status()
                uncertain = not state.get("connected") and (self.last_active.get(name) or active(state))
                if uncertain:
                    if not getattr(provider, "supports_control_recovery", lambda: False)():
                        raise DomainError(f"{name} 执行状态未确认，且未配置控制服务恢复入口。", 503)
                    provider.recover_control_connection()
                    state = provider.status()
                    if not state.get("connected"):
                        raise DomainError(f"{name} 控制服务恢复后仍未连接，未执行机械臂使能。", 503)
                if state.get("connected"):
                    provider.quiesce()
                    self.remember_activity(name, False)
                elif active(state) or self.last_active.get(name):
                    raise DomainError(f"{name} 尚未确认停止，未执行机械臂使能。", 503)
        finally:
            with self.lock:
                self.operation = None

    def invalidate_preparation(self):
        for provider in self.providers.values():
            provider.hardware_enabled = False
            provider.preparation_required = True
            provider.preparation_requested = False

    def close(self):
        for provider in set(self.providers.values()):
            provider.close()
