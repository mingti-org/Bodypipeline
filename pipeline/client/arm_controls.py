"""One robot-control contract for every workspace; no robot-specific branches."""

from __future__ import annotations

import hashlib
import subprocess
import threading
import time
import uuid
from copy import deepcopy

from pipeline.shared.core import DomainError

from .service import BUSY

REPLAY_BUSY = {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}


class ArmControlService:
    def __init__(self, capture, inference, replay, modes, rollouts):
        self.capture, self.inference, self.replay = capture, inference, replay
        self.modes, self.rollouts = modes, rollouts
        settings = getattr(capture, "settings", None)
        config = settings.capture.get("arm_controls", {}) if settings else {}
        self.prepare_supported = config.get("prepare", True)
        self.reset_supported = config.get("reset", True)
        self.sync_supported = bool(self.modes.enabled)
        self.sync_unit = config.get("sync_unit", "bodypipeline-cobot-sync.service")
        self.inference_configured = not hasattr(inference, "config") or bool(inference.config)
        self.lock = threading.RLock()
        self.owner = None
        self.operation = None
        self.last_operation = None
        self.cached = None
        self.prepare_timeout = 150
        for row in capture.store.all("arm_operation"):
            if row.get("state") == "RUNNING":
                row.update(state="INTERRUPTED", error="Client 重启，操作结果需以当前设备反馈为准。")
                capture.store.put("arm_operation", row["id"], row)
            if not self.last_operation or row.get("started_at", 0) > self.last_operation.get("started_at", 0):
                self.last_operation = row

    def require_idle(self):
        with self.lock:
            if self.operation and self.owner != threading.get_ident():
                raise DomainError("机械臂公共控制正在执行，请等待完成。", 409)

    def _backend(self):
        return getattr(self.inference, "selected", "enactive")

    def _runtime(self):
        if not self.inference_configured:
            return {"connected": False, "arm_prepare_supported": False}
        try:
            row = self.inference.status()
            for name in getattr(self.inference, "providers", {}):
                if name == self._backend() or getattr(self.inference, "unified_engine", False):
                    continue
                other = self.inference.provider_status(name)
                if any(other.get(k) for k in ("inference_active", "stage2_active", "dagger_active", "preparing", "arm_operation", "arm_controls_blocked")):
                    if other.get("activity_uncertain") and other.get("control_recovery_supported"):
                        row = {**row, "other_backend_recovery": [*row.get("other_backend_recovery", []), name]}
                    else:
                        row = {**row, "other_backend_busy": name, "arm_controls_blocked": True}
            return row
        except Exception as exc:
            return {"connected": False, "message": str(exc)}

    def _captures(self):
        return [r for r in self.capture.store.all("capture") if r["state"] in BUSY]

    def status(self):
        with self.lock:
            operation = deepcopy(self.operation)
            if operation and self.cached:
                return {**deepcopy(self.cached), "operation": operation,
                        "actions": {name: {"enabled": False, "reason": "机械臂操作正在执行。"}
                                    for name in ("sync", "enable", "prepare", "reset")},
                        "mode_switch_enabled": False}
        runtime = self._runtime()
        mode = self.modes.status()
        captures = self._captures()
        waiting = bool(captures) and all(r["state"] == "STARTING" and r.get("start_pending") for r in captures)
        try:
            feedback = self.capture.adapter.joints()
        except Exception:
            feedback = {}
        replay_busy = self.replay.row["state"] in REPLAY_BUSY
        rollout_busy = self.rollouts.current is not None
        pending = bool(runtime.get("preparing") or runtime.get("arm_operation") or mode.get("switching"))
        human = (runtime.get("dagger") or {}).get("mode") == "human" or (runtime.get("rl_training") or {}).get("human_control")
        recoverable = bool(runtime.get("activity_uncertain") and runtime.get("control_recovery_supported"))
        stale_idle_activity = bool(
            runtime.get("activity_uncertain")
            and mode.get("mode") is None
            and mode.get("phase") == "idle"
        )
        other_executing = bool(runtime.get("stage2_active") or human or runtime.get("arm_controls_blocked")
                               or (runtime.get("dagger_active") and runtime.get("arm_controls_blocked") is not False))
        executing = bool(runtime.get("inference_active") or other_executing)
        base_reason = ("请先结束当前 Rollout。" if rollout_busy else
                       "请先停止当前回放。" if replay_busy else
                       "其他执行后端仍占用机械臂，请先结束该任务。" if runtime.get("other_backend_busy") else
                       "请等待机械臂预备、复位或模式切换完成。" if pending else
                       "控制模式尚未确认，请先恢复连接。" if mode.get("error")
                       or (mode.get("mode") is None and mode.get("phase") != "idle") else "")
        actions = {}
        for action in ("enable", "prepare", "reset"):
            reason = base_reason
            if action == "prepare" and not self.prepare_supported:
                reason = "此工作台无需机械臂预备。"
            if action == "reset" and not self.reset_supported:
                reason = "当前设备启动服务未提供机械臂复位。"
            recovery_entry = action == "enable" and recoverable and not other_executing
            if not reason and executing and not recovery_entry and not (action == "prepare" and runtime.get("arm_prepare_after_discard")):
                reason = ("执行服务离线，请先通过机械臂使能恢复并确认停止。" if recoverable else
                          "请先暂停推理并结束人工接管或当前训练回合。")
            if not reason and action != "enable" and runtime.get("other_backend_recovery"):
                reason = "其他执行后端离线，请先通过机械臂使能恢复并确认停止。"
            if not reason and captures and not waiting and action != "reset":
                reason = "请先结束当前采集。"
            if not reason and action == "prepare":
                if not (runtime.get("arm_prepare_supported") or runtime.get("robot_enable_supported")):
                    reason = "当前执行后端尚未提供机械臂预备能力。"
                elif not feedback.get("ready"):
                    reason = "双臂反馈未就绪，请先使能或恢复设备。"
            if not reason and action == "reset" and not feedback.get("ready"):
                reason = "双臂反馈未就绪，请先使能或恢复设备。"
            if not reason and action in {"enable", "reset"} and not callable(getattr(self.capture.adapter, action, None)):
                reason = "当前机器人未提供此控制能力。"
            actions[action] = {"enabled": not reason, "reason": reason}
        sync_reason = ("当前工作台不需要 Cobot 同步。" if not self.sync_supported else
                       "请先结束当前 Rollout。" if rollout_busy else
                       "请先停止当前回放。" if replay_busy else
                       "请先结束当前采集。" if captures and not waiting else
                       "请等待机械臂操作完成。" if pending else
                       "同步服务已连接。" if not mode.get("error") and not stale_idle_activity else "")
        actions["sync"] = {"enabled": not sync_reason, "reason": sync_reason}
        result = {"mode": mode, "backend": self._backend(), "actions": actions,
                  "feedback_ready": bool(feedback.get("ready")), "arm_state": runtime.get("arm_state", "unknown"),
                  "prepare_supported": self.prepare_supported,
                  "sync_supported": self.sync_supported,
                  "capture_waiting": waiting, "capture_active": bool(captures),
                  "rollout_active": rollout_busy, "replay_active": replay_busy,
                  "enable_recovery": bool(recoverable or runtime.get("other_backend_recovery")),
                  "operation": operation, "last_operation": deepcopy(self.last_operation),
                  "mode_switch_enabled": self.modes.enabled and not rollout_busy and not replay_busy and not pending
                  and not mode.get("error") and not mode.get("switch_blocked_reason"),
                  "updated_at": time.time()}
        with self.lock:
            self.cached = deepcopy(result)
        return result

    def _phase(self, phase):
        mode = self.modes.status()
        with self.lock:
            self.operation["phase"] = phase
            if self.cached:
                self.cached["mode"] = mode
            self.capture.store.put("arm_operation", self.operation["id"], self.operation)

    def _invalidate(self):
        if hasattr(self.inference, "invalidate_preparation"):
            self.inference.invalidate_preparation()
        else:
            self.inference.hardware_enabled = False
            self.inference.preparation_required = True
            self.inference.preparation_requested = False

    def _restart_sync_service(self):
        try:
            completed = subprocess.run(
                ["systemctl", "--user", "restart", self.sync_unit],
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise DomainError(f"Cobot 同步服务启动失败：{exc}", 503) from exc
        if completed.returncode:
            detail = (completed.stderr or completed.stdout or "").strip()[-600:]
            raise DomainError(
                f"Cobot 同步服务启动失败：{detail or f'systemctl 退出码 {completed.returncode}'}",
                503,
            )

    def _clear_inference_activity(self):
        remember_activity = getattr(self.inference, "remember_activity", None)
        if callable(remember_activity):
            remember_activity(self._backend(), False)

    def start_sync(self):
        key = uuid.uuid4().hex
        with self.lock:
            self.require_idle()
            if self.operation:
                raise DomainError("机械臂公共控制正在执行，请等待完成。", 409)
            self.owner = threading.get_ident()
            self.operation = {
                "id": key,
                "request_id": key,
                "action": "sync",
                "state": "RUNNING",
                "phase": "starting_sync",
                "started_at": time.time(),
            }
        try:
            with self.rollouts.lock:
                with self.lock:
                    operation = self.operation
                    self.operation = None
                    try:
                        state = self.status()
                    finally:
                        self.operation = operation
                if not state["mode"].get("error"):
                    self._clear_inference_activity()
                    return {
                        "message": "Cobot 同步服务已连接。",
                        "mode": state["mode"],
                    }
                if not state["actions"]["sync"]["enabled"]:
                    raise DomainError(state["actions"]["sync"]["reason"], 409)
                self.capture.store.put("arm_operation", key, self.operation)
                self._restart_sync_service()
                with self.lock:
                    self.operation["phase"] = "waiting_sync"
                    self.capture.store.put("arm_operation", key, self.operation)
                deadline = time.monotonic() + 30
                last_error = None
                while time.monotonic() < deadline:
                    try:
                        mode = self.modes.status()
                    except Exception as exc:
                        last_error = str(exc)
                    else:
                        if not mode.get("error"):
                            self._clear_inference_activity()
                            result = {
                                "message": "Cobot 同步服务已启动，控制模式已恢复。",
                                "mode": mode,
                            }
                            with self.lock:
                                self.operation.update(
                                    state="SUCCEEDED",
                                    phase="done",
                                    result=result,
                                    ended_at=time.time(),
                                )
                                self.capture.store.put(
                                    "arm_operation", key, self.operation
                                )
                            return result
                        last_error = mode["error"]
                    time.sleep(.2)
                detail = f"：{last_error}" if last_error else ""
                raise DomainError(f"等待 Cobot 同步服务就绪超时{detail}", 504)
        except Exception as exc:
            with self.lock:
                self.operation.update(
                    state="FAILED", error=str(exc), ended_at=time.time()
                )
                self.capture.store.put("arm_operation", key, self.operation)
            raise
        finally:
            with self.lock:
                self.last_operation = deepcopy(self.operation)
                self.operation = None
                self.owner = None

    def _quiesce(self, *, for_enable=False):
        if not self.inference_configured:
            return
        if for_enable and callable(getattr(self.inference, "quiesce_for_enable", None)):
            self.inference.quiesce_for_enable()
        elif hasattr(self.inference, "providers"):
            self.inference.quiesce()
        else:
            state = self._runtime()
            if state.get("connected"):
                self.inference.quiesce()
            elif state.get("inference_active") or state.get("dagger_active"):
                raise DomainError("执行服务失联，尚未确认停止。", 503)

    def _prepare(self, mode, request_id):
        waiting = [deepcopy(r) for r in self._captures() if r["state"] == "STARTING" and r.get("start_pending")]
        if self.modes.enabled and mode != "inference":
            self._phase("switching_for_prepare")
            self.modes.switch("inference")
        self._phase("preparing")
        backend = self._backend()
        if hasattr(self.inference, "invoke"):
            state = self.inference.invoke("control", "prepare", expected=backend)
        else:
            state = self.inference.control("prepare")
        deadline = time.monotonic() + self.prepare_timeout
        while state.get("preparing") or state.get("arm_operation") or state.get("arm_state") != "prepared":
            if not state.get("preparing") and not state.get("arm_operation"):
                raise DomainError(state.get("message") or "机械臂未确认到达预备位。", 409)
            if time.monotonic() >= deadline:
                raise DomainError("等待预备完成超时；保留当前控制模式，请根据设备状态处理。", 504)
            time.sleep(.2)
            state = self._runtime()
        if self.modes.enabled and mode != "inference":
            self._phase("restoring_mode")
            self.modes.switch(mode)
        restored = None
        if waiting and mode == "capture":
            self._phase("restoring_capture_wait")
            # Switching modes closes an empty button-wait, not a recorded episode.
            # Re-arm the same destination only if it was already armed beforehand.
            old = waiting[0]
            payload = {"dataset_name": old.get("task_name") or old["dataset_name"],
                       "collector_name": old.get("collector_name", ""), "instruction": old.get("instruction", ""),
                       "data_path": old.get("data_path"), "continuous": old.get("continuous", False),
                       "local_root": old.get("local_root", "default"), "local_prefix": old.get("local_prefix", ""),
                       "idempotency_key": "arm-prepare-" + hashlib.sha256(request_id.encode()).hexdigest()[:32]}
            restored = self.capture.create_and_start({k: v for k, v in payload.items() if v is not None})
            if restored.get("state") != "STARTING" or not restored.get("start_pending"):
                if restored.get("state") in BUSY:
                    self.capture.stop(restored["id"])
                raise DomainError("预备已完成，但采集器未确认进入按键等待；请重新准备采集。", 409)
        return {"prepared": True, "capture": restored,
                "message": "机械臂已到预备位，原运行模式已保留。" + ("采集按键等待已恢复。" if restored else "")}

    def _reset(self, mode):
        restore_mode = mode if self.modes.enabled and mode != "capture" else None
        if restore_mode is not None:
            self._phase("switching_for_reset")
            self.modes.switch("capture")
        self._phase("resetting")
        try:
            result = self.capture.reset_arm()
        except Exception as exc:
            if restore_mode is not None:
                try:
                    self._phase("restoring_mode")
                    self.modes.switch(restore_mode)
                except Exception as restore_exc:
                    message = f"{exc}；回零失败后恢复 {restore_mode} 模式也失败：{restore_exc}"
                    raise DomainError(message, getattr(exc, "code", 409)) from exc
            raise
        message = result.get("message") or "机械臂已确认回到零位。"
        if restore_mode is not None:
            self._phase("restoring_mode")
            self.modes.switch(restore_mode)
            message = "四臂已确认回到零位，已恢复推理模式。"
        return {**result, "mode_restored": restore_mode, "message": message}

    def run(self, action, body=None):
        if action not in {"enable", "prepare", "reset"}:
            raise DomainError("未知机械臂动作", 400)
        body = body or {}
        request_id = body.get("request_id") or uuid.uuid4().hex
        key = hashlib.sha256(request_id.encode()).hexdigest()
        with self.lock:
            self.require_idle()
            try:
                previous = self.capture.store.get("arm_operation", key)
            except DomainError as exc:
                if exc.code != 404:
                    raise
            else:
                if (previous["action"] != action
                        or previous.get("expected_mode") != body.get("expected_mode")
                        or previous.get("expected_backend") != body.get("expected_backend")):
                    raise DomainError("同一请求不能用于不同的机械臂操作。", 409)
                if previous["state"] == "SUCCEEDED":
                    return {**previous.get("result", {}), "duplicate": True}
                raise DomainError(previous.get("error") or "该操作已提交，请查询设备状态，不能重复发送。", 409)
            # Reserve before taking the shared command lock. Other callers fail
            # immediately rather than queuing a second physical action.
            self.owner = threading.get_ident()
            self.operation = {"id": key, "request_id": request_id, "action": action,
                              "expected_mode": body.get("expected_mode"), "expected_backend": body.get("expected_backend"),
                              "state": "RUNNING", "phase": "checking", "started_at": time.time()}
        try:
            with self.rollouts.lock:
                # Temporarily obtain a fresh snapshot without the cached busy view.
                with self.lock:
                    operation = self.operation
                    self.operation = None
                    try:
                        state = self.status()
                    finally:
                        self.operation = operation
                if body.get("expected_mode") is not None and body["expected_mode"] != state["mode"].get("mode"):
                    raise DomainError("运行模式已在其他页面改变，请刷新状态后重试。", 409)
                if body.get("expected_backend") is not None and body["expected_backend"] != state["backend"]:
                    raise DomainError("执行后端已改变，请刷新状态后重试。", 409)
                if not state["actions"][action]["enabled"]:
                    raise DomainError(state["actions"][action]["reason"], 409)
                self.capture.store.put("arm_operation", key, self.operation)
                if action == "prepare":
                    result = self._prepare(state["mode"]["mode"], request_id)
                else:
                    self._phase("recovering_executor" if action == "enable" and state.get("enable_recovery") else "quiescing")
                    self._quiesce(for_enable=action == "enable")
                    self._invalidate()
                    if action == "reset":
                        result = self._reset(state["mode"]["mode"])
                    else:
                        self._phase("enabling")
                        result = self.capture.enable_arm()
                with self.lock:
                    self.operation.update(state="SUCCEEDED", phase="done", result=result, ended_at=time.time())
                    self.capture.store.put("arm_operation", key, self.operation)
                return result
        except Exception as exc:
            with self.lock:
                self.operation.update(state="FAILED", error=str(exc), ended_at=time.time())
                self.capture.store.put("arm_operation", key, self.operation)
            raise
        finally:
            with self.lock:
                self.last_operation = deepcopy(self.operation)
                self.operation = None
                self.owner = None
