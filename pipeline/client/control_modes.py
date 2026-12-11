"""Exclusive capture/inference mode coordination over the common adapter API."""
from __future__ import annotations

import json
import threading
import time

from pipeline.shared.core import DomainError, atomic_json

from .service import BUSY


class ControlModeService:
    def __init__(self, settings, capture, inference, replay):
        self.enabled = bool(settings.capture.get("switch_control_modes"))
        self.capture, self.inference, self.replay = capture, inference, replay
        self.lock = threading.RLock()
        self.coordinating = False
        self.mode_path = settings.root / "replay-mode.json"
        self.replay_selected = False
        if self.mode_path.exists():
            self.replay_selected = json.loads(self.mode_path.read_text()).get("selected") is True

    def _replay_available(self):
        return self.replay.enabled and self.replay.provider is not None

    def status(self):
        if not self.enabled:
            return {"mode": "capture", "supported_modes": ["capture"], "switching": False}
        try:
            state = self.capture.adapter.control_state()
            if self._replay_available():
                state = {**state, "supported_modes": [*dict.fromkeys([*state.get("supported_modes", []), "replay"])]}
                if self.replay_selected and state.get("mode") == "inference":
                    state = {**state, "mode": "replay", "driver_mode": "inference"}
            if self.coordinating:
                state = {**state, "switching": True}
            return state
        except DomainError as exc:
            return {"mode": None, "supported_modes": ["capture", "inference"],
                    "switching": False, "error": exc.message}

    def require(self, mode):
        if not self.enabled:
            return
        state = self.status()
        if state.get("switching") or state.get("error") or state.get("mode") != mode:
            raise DomainError("请先切换到" + {"capture": "采集模式", "inference": "推理模式", "replay": "数据回放模式"}[mode], 409)

    def quiesce_inference(self):
        return self.inference.quiesce()

    def switch(self, mode):
        if mode not in {"capture", "inference", "replay"}:
            raise DomainError("未知控制模式", 400)
        if mode == "replay" and not self._replay_available():
            raise DomainError("当前部署尚未启用回放执行", 409)
        if not self.enabled:
            raise DomainError("当前部署未启用控制模式切换", 409)
        with self.lock:
            current = self.status()
            if current.get("switching"):
                raise DomainError("控制模式正在切换，请等待完成。", 409)
            same_mode = current.get("mode") == mode and not current.get("transition_required")
            if same_mode and not current.get("error"):
                return {**current, "message": "当前已处于" + {"capture": "采集模式", "inference": "推理模式", "replay": "数据回放模式"}[mode]}
            if current.get("error"):
                raise DomainError(current["error"], 503)
            if current.get("switch_blocked_reason"):
                raise DomainError(current["switch_blocked_reason"], 409)
            if not current.get("hot_switch_supported", False):
                raise DomainError("已阻止通过重启电机驱动切换模式，避免控制中断引起抖动。当前驱动需要升级为连续控制版本。", 409)
            if self.replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                raise DomainError("请先结束当前回放", 409)
            with self.capture.lock:
                if self.replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                    raise DomainError("请先结束当前回放", 409)
                self.coordinating = True
            try:
                # A boolean pause does not prove the executor finished an action chunk.
                try:
                    native = (self.inference.mode_switch_snapshot() if hasattr(self.inference, "mode_switch_snapshot")
                              else self.inference._state("inference"))
                except DomainError as exc:
                    if exc.code != 503:
                        raise
                    native = None
                if native is not None:
                    if native.get("control_pending"):
                        raise DomainError("机械臂正在预备或复位，请等待动作完成再切换模式", 409)
                    self.quiesce_inference()
                with self.capture.lock:
                    self.capture.sync_continuous()
                    rows = [row for row in self.capture.store.all("capture") if row["state"] in BUSY]
                    for row in rows:
                        stopped = self.capture.stop(row["id"])
                        deadline = time.monotonic() + 60
                        while stopped["state"] == "STOPPING" and time.monotonic() < deadline:
                            self.capture.sync_continuous()
                            self.capture.sync_recording_stops()
                            stopped = self.capture.store.get("capture", row["id"])
                            if stopped["state"] == "STOPPING":
                                time.sleep(.1)
                        if stopped["state"] not in {"SAVED", "DISCARDED"}:
                            raise DomainError("当前 Episode 尚未确认保存，暂不切换驱动", 409)
                    if hasattr(self.inference, "invalidate_preparation"):
                        self.inference.invalidate_preparation()
                    else:
                        self.inference.hardware_enabled = False
                        self.inference.preparation_required = True
                        self.inference.preparation_requested = False
                    driver_mode = "inference" if mode == "replay" else mode
                    result = self.capture.adapter.set_control_mode(driver_mode)
                    if result.get("mode") != driver_mode or result.get("switching") or result.get("error"):
                        raise DomainError("驱动尚未确认切换完成", 503)
                    atomic_json(self.mode_path, {"selected": mode == "replay"})
                    self.replay_selected = mode == "replay"
                    self.capture.sync_continuous()
                    return {**self.status(), "switching": False, "message": "已切换到" + {"capture": "采集模式", "inference": "推理模式", "replay": "数据回放模式"}[mode]}
            finally:
                self.coordinating = False
