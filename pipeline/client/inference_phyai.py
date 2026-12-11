"""PhyAI control-service provider; no ROS, engine or robot-specific imports."""
from __future__ import annotations

import math
import subprocess
import time
from urllib.parse import urlsplit

import httpx

from pipeline.shared.core import DomainError

from .inference_hardware import arm_snapshot


class PhyaiInferenceService:
    def __init__(self, settings, capture, replay, config):
        self.capture, self.replay, self.config = capture, replay, config
        self.hardware_config = settings.capture.get("inference", {})
        self.url = str(config["control_url"]).rstrip("/")
        if urlsplit(self.url).scheme not in {"http", "https"}:
            raise ValueError("PhyAI control URL must be HTTP(S)")
        self.http = httpx.Client(timeout=3, trust_env=False,
                                 headers={"Authorization": "Bearer " + config["token"]})
        self.last_active = False

    def call(self, method, path, body=None, timeout=3):
        try:
            response = self.http.request(method, self.url + path, json=body, timeout=timeout)
            result = response.json()
        except (httpx.HTTPError, ValueError) as error:
            raise DomainError("PhyAI 执行服务未连接或响应超时。", 503) from error
        if not isinstance(result, dict):
            raise DomainError("PhyAI 返回无效状态。", 502)
        if response.status_code >= 400 or result.get("ok") is False:
            raise DomainError(str(result.get("error") or result.get("detail") or "PhyAI 操作失败"),
                              response.status_code if response.status_code >= 400 else 409)
        return result

    def ensure_service(self):
        try:
            self.call("GET", "/state")
            return
        except DomainError as error:
            if error.code != 503:
                raise
        startup = self.config.get("service_start") or {}
        if not startup.get("command"):
            raise DomainError("PhyAI 执行服务未连接且未配置启动命令。", 503)
        try:
            result = subprocess.run(startup["command"], capture_output=True, text=True, timeout=30, check=False)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise DomainError(f"PhyAI 服务启动失败：{error}", 503) from error
        if result.returncode:
            raise DomainError("PhyAI 服务启动失败：" + (result.stderr or result.stdout)[-1500:], 503)
        deadline = time.monotonic() + float(startup.get("startup_timeout_s", 30))
        while time.monotonic() < deadline:
            try:
                self.call("GET", "/state")
                return
            except DomainError as error:
                if error.code != 503:
                    raise
            time.sleep(.2)
        raise DomainError("等待 PhyAI 执行服务启动超时。", 504)

    def supports_control_recovery(self):
        return bool((self.config.get("service_start") or {}).get("command"))

    def recover_control_connection(self):
        """Start only the control service; no model load or run request."""
        self.ensure_service()

    def status(self):
        connected, native = True, {}
        try:
            native = self.call("GET", "/state")
            self.last_active = bool(native.get("running") or native.get("busy"))
        except DomainError as error:
            connected = False
            native = {"error": error.message, "running": self.last_active}
        arm = arm_snapshot(self.capture, self.hardware_config)
        mode = self.control_modes.status().get("mode") if getattr(self, "control_modes", None) and self.control_modes.enabled else None
        blocked = ("PhyAI 尚未确认机械臂停止，请先检查执行服务。" if native.get("recovery_required")
                   else "请先切换到推理模式。" if mode not in {None, "inference"}
                   else "双臂反馈未就绪。" if not arm.get("ready")
                   else "请先点击机械臂预备。" if arm.get("state") != "prepared"
                   else None)
        ready = bool(native.get("model_ready"))
        phase_message = {"loading": "PhyAI 正在加载模型…", "starting": "PhyAI 正在预热并启动本次推理…",
                         "running": "PhyAI 正在执行推理。", "preparing": "机械臂正在进入预备位…",
                         "stopping": "正在等待 PhyAI 执行停止…"}.get(native.get("phase"))
        return {"provider": "phyai", "connected": connected, "executor_connected": connected,
                "execution_horizon": native.get("execution_horizon"),
                "execution_horizon_supported": bool(native.get("execution_horizon_supported")),
                "execution_horizon_max": native.get("execution_horizon_max"),
                "model_hz": native.get("model_hz"),
                "publish_hz": native.get("publish_hz"),
                "default_model_hz": float(native.get("default_model_hz")
                                          if native.get("default_model_hz") is not None
                                          else self.config.get("default_model_hz", 30.0)),
                "default_publish_hz": float(native.get("default_publish_hz")
                                            if native.get("default_publish_hz") is not None
                                            else self.config.get("default_publish_hz", 200.0)),
                "control_rates_supported": bool(native.get("control_rates_supported")),
                "policy_connected": ready, "checkpoint_path": native.get("checkpoint_path"),
                "default_checkpoint_path": self.config.get("default_checkpoint"),
                "prompt": native.get("prompt") or "", "model_family": "pi0.5",
                "inference_active": bool(native.get("running")), "preparing": bool(native.get("busy")),
                "model_loading": native.get("phase") == "loading", "arm_operation": native.get("arm_operation"),
                "arm_controls_blocked": bool(native.get("recovery_required")),
                "stage2_active": False, "dagger_active": False, "dagger_controls": [],
                "capabilities": {"inference": connected and ready, "dagger": False, "stage2": False},
                "feature_messages": {"dagger": "PhyAI 当前支持普通推理，暂不支持 DAgger。",
                                     "stage2": "PhyAI 当前不支持 RLT。"},
                "policy_start_supported": True, "executor_start_supported": bool(self.config.get("service_start")),
                "strategy_start_supported": connected or bool(self.config.get("service_start")),
                "policy_stop_supported": connected and ready,
                "hardware_enabled": arm.get("ready", False), "robot_enabled": arm.get("state") == "prepared",
                "robot_enable_supported": True, "arm_reset_supported": True, "arm_state": arm.get("state"),
                "arm_max_error": arm.get("max_error"), "control_mode": mode, "start_blocked_reason": blocked,
                "state": native.get("phase", "offline"), "error": native.get("error"),
                "message": native.get("error") or phase_message or ("PhyAI 策略已启动，" + (blocked or "可以开始推理。") if ready
                                                     else "选择 PhyAI 权重目录后点击启动策略。")}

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
        self.ensure_service()
        native = self.call("GET", "/state")
        current_model_hz = native.get("model_hz")
        current_publish_hz = native.get("publish_hz")
        target_model_hz = model_hz if model_hz is not None else (float(current_model_hz) if current_model_hz is not None else None)
        target_publish_hz = publish_hz if publish_hz is not None else (float(current_publish_hz) if current_publish_hz is not None else None)
        if target_model_hz is not None and target_publish_hz is not None and target_publish_hz < target_model_hz:
            raise DomainError("publish_hz 不能小于 model_hz。", 400)
        rates_requested = model_hz is not None or publish_hz is not None
        horizon_matches = horizon is None or native.get("execution_horizon") == horizon
        model_matches = model_hz is None or (current_model_hz is not None and math.isclose(float(current_model_hz), model_hz, rel_tol=1e-6, abs_tol=1e-6))
        publish_matches = publish_hz is None or (current_publish_hz is not None and math.isclose(float(current_publish_hz), publish_hz, rel_tol=1e-6, abs_tol=1e-6))
        if not (horizon_matches and model_matches and publish_matches):
            if rates_requested and not native.get("control_rates_supported"):
                raise DomainError("当前 PhyAI 执行服务尚不支持修改推理频率，请更新执行服务。", 409)
            payload = {}
            if horizon is not None:
                payload["execution_horizon"] = horizon
            if model_hz is not None:
                payload["model_hz"] = model_hz
            if publish_hz is not None:
                payload["publish_hz"] = publish_hz
            result = self.call("POST", "/settings", payload)
            if horizon is not None and result.get("execution_horizon") != horizon:
                raise DomainError("PhyAI 未确认新的执行步长。", 502)
            if model_hz is not None and (result.get("model_hz") is None or not math.isclose(float(result["model_hz"]), model_hz, rel_tol=1e-6, abs_tol=1e-6)):
                raise DomainError("PhyAI 未确认新的 model_hz。", 502)
            if publish_hz is not None and (result.get("publish_hz") is None or not math.isclose(float(result["publish_hz"]), publish_hz, rel_tol=1e-6, abs_tol=1e-6)):
                raise DomainError("PhyAI 未确认新的 publish_hz。", 502)
        if not rates_requested and horizon is not None:
            return {**self.status(), "message": f"执行步长已生效：{horizon} 步。"}
        parts = []
        if horizon is not None:
            parts.append(f"执行步长 {horizon} 步")
        if model_hz is not None:
            parts.append(f"model_hz {model_hz:g} Hz")
        if publish_hz is not None:
            parts.append(f"publish_hz {publish_hz:g} Hz")
        return {**self.status(), "message": "推理参数已生效：" + " · ".join(parts) + "。"}

    def start_strategy(self, checkpoint, prompt=None, rlt_source='continue', execution_horizon=None,
                       warmup=None, critic_use_measured_positions=None, model_hz=None, publish_hz=None):
        if critic_use_measured_positions is not None:
            raise DomainError("当前推理后端不支持设置 RLT Critic 动作来源。", 409)
        if warmup is not None:
            raise DomainError('此后端不支持 RLT 预热。', 400)
        if rlt_source != 'continue':
            raise DomainError('当前推理后端不支持在线训练起点选择。', 409)
        self.ensure_service()
        self.call("POST", "/model/load", {"checkpoint_path": checkpoint}, timeout=180)
        if execution_horizon is not None or model_hz is not None or publish_hz is not None:
            self.set_execution_settings(execution_horizon, model_hz, publish_hz)
        return self.status()

    def quiesce(self):
        reply = self.call("POST", "/run/stop", {}, timeout=40)
        if not reply.get("quiescent"):
            raise DomainError("PhyAI 尚未确认执行停止。", 409)
        self.last_active = False

    def stop_strategy(self):
        self.quiesce()
        self.call("POST", "/model/unload", {}, timeout=25)
        return {**self.status(), "message": "PhyAI 策略已关闭。"}

    def action(self, operation, body):
        if operation != "start":
            raise DomainError("PhyAI 当前仅支持普通推理。", 409)
        self.control_modes.require("inference")
        if arm_snapshot(self.capture, self.hardware_config).get("state") != "prepared":
            raise DomainError("请先完成机械臂预备。", 409)
        self.ensure_service()
        if any(body.get(k) is not None for k in ("execution_horizon", "model_hz", "publish_hz")):
            self.set_execution_settings(body.get("execution_horizon"), body.get("model_hz"), body.get("publish_hz"))
        self.call("POST", "/run/start", body, timeout=5)
        return self.status()

    def control(self, operation):
        if operation == "pause":
            self.quiesce()
            return self.status()
        self.control_modes.require("inference")
        if operation == "enable":
            self.capture.enable_arm()
        elif operation == "reset":
            self.capture.reset_arm()
        elif operation == "prepare":
            if arm_snapshot(self.capture, self.hardware_config).get("state") == "prepared":
                return {**self.status(), "message": "机械臂已在实测预备位。"}
            self.ensure_service()
            self.call("POST", "/robot/prepare", {}, timeout=5)
        else:
            raise DomainError("未知操作。", 400)
        return self.status()

    def dagger_control(self, body):
        raise DomainError("PhyAI 当前不支持 DAgger。", 409)

    def close(self):
        self.http.close()
