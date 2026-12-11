"""Run the configured native RLT supervisor and relay its operator protocol."""


import re
import socket
import subprocess
from pathlib import Path
from typing import Literal

import httpx
from fastapi import APIRouter, Body
from pydantic import BaseModel, ConfigDict, Field

from pipeline.shared.core import DomainError

from .replay import ACTIVE
from .service import BUSY


class IntentContext(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instance: str = Field(min_length=1, max_length=128)
    revision: int = Field(ge=0)


class RLTControl(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["start", "actor", "success", "failure", "discard", "stop", "episode_reset"]
    episode_id: int = Field(ge=0)
    intent_context: IntentContext
    request_id: str = Field(min_length=8, max_length=128)


class RLTShutdown(BaseModel):
    model_config = ConfigDict(extra="forbid")
    invocation: str = Field(pattern=r"^[0-9a-f]{32}$")


class RLTService:
    def __init__(self, profile, capture, replay):
        self.capture, self.replay = capture, replay
        self.cwd = self._path(profile["cwd"], directory=True)
        self.python = self._path(profile["python"])
        self.config = self._path(profile["config"])
        self.port = int(profile["supervisor_port"])
        if not 1 <= self.port <= 65535:
            raise ValueError("RLT supervisor_port 无效")
        self.url = f"http://127.0.0.1:{self.port}"
        self.unit = str(profile["unit"])
        if not re.fullmatch(r"bodypipeline-rlt-[a-z0-9-]+\.service", self.unit):
            raise ValueError("RLT unit 必须是 BodyPipeline 专用的用户服务")
        self.label = str(profile["label"])

    @staticmethod
    def _path(value, *, directory=False):
        path = Path(value)
        if not path.is_absolute() or not (path.is_dir() if directory else path.is_file()):
            raise ValueError(f"RLT 配置路径无效：{path}")
        return path

    @staticmethod
    def _command(args):
        try:
            return subprocess.run(args, capture_output=True, text=True, timeout=5, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise DomainError("暂时无法访问 RLT 会话管理服务", 503) from exc

    def _unit(self):
        result = self._command([
            "systemctl", "--user", "show", self.unit, "--no-pager",
            "-p", "LoadState", "-p", "ActiveState", "-p", "InvocationID", "-p", "Result",
        ])
        fields = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
        if result.returncode and fields.get("LoadState") != "not-found":
            raise DomainError("无法读取 RLT 会话服务状态", 503)
        if "ActiveState" not in fields:
            raise DomainError("RLT 会话服务状态不完整", 503)
        return fields

    @staticmethod
    def _active(unit):
        return unit["ActiveState"] not in {"inactive", "failed"}

    def _upstream(self, path, body=None):
        try:
            with httpx.Client(timeout=22 if body is not None else 1.5, trust_env=False) as client:
                response = client.get(self.url + path) if body is None else client.post(self.url + path, json=body)
            data = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            message = "操作回执未收到，请查看回合状态" if body else "原生 RLT 会话暂未连接"
            raise DomainError(message, 503) from exc
        if not isinstance(data, dict):
            raise DomainError("RLT 会话返回了无效响应", 502)
        if not response.is_success:
            raise DomainError(str(data.get("error") or data.get("detail") or "RLT 会话拒绝操作"),
                              response.status_code)
        return data

    def _native_state(self, unit):
        data = self._upstream("/state")
        training = data.get("rl_training")
        if (not isinstance(training, dict) or not unit.get("InvocationID")
                or training.get("supervisor_invocation") != unit["InvocationID"]):
            raise DomainError("正在等待本次 RLT 会话就绪", 503)
        return data, training

    def occupied(self):
        if self._active(self._unit()):
            return True
        try:
            with socket.create_connection(("127.0.0.1", self.port), timeout=.2):
                return True
        except ConnectionRefusedError:
            return False
        except OSError as exc:
            raise DomainError("无法确认 RLT 操作端口状态", 503) from exc

    def status(self):
        unit = self._unit()
        active = self._active(unit)
        status = {"active": active, "phase": "initializing" if active else "idle",
                  "label": self.label, "connected": False, "observer_mode": True,
                  "invocation": unit.get("InvocationID"), "service_result": unit.get("Result")}
        if not active:
            if unit["ActiveState"] == "failed":
                status.update(phase="failed", message="RLT 服务退出，可查看本机 journalctl 日志")
            return status
        try:
            data, training = self._native_state(unit)
        except DomainError as exc:
            return {**status, "message": exc.message}
        return {**status, "connected": True, "phase": training.get("phase"),
                "observer_mode": bool(data.get("observer_mode") or data.get("server_ok") is False),
                "training": {key: training[key] for key in (
                    "phase", "episode_id", "intent_context", "steps", "source", "control_state",
                    "running", "awaiting_label", "resetting", "actor_requested", "policy_version",
                    "replay_episodes", "replay_size", "critic_updates", "actor_updates",
                    "warmup_actor_ready", "replay_readiness", "training_paused",
                    "actor_control", "actor_weight_schedule", "run_output_dir",
                ) if key in training}, "message": training.get("message") or ""}

    def start(self, config=None):
        with self.capture.lock:
            unit = self._unit()
            if self._active(unit):
                return self.status()
            if self.occupied():
                raise DomainError("原生 RLT 操作端口已被占用", 409)
            if self.replay.row["state"] in ACTIVE:
                raise DomainError("请先结束当前回放", 409)
            if any(row["state"] in BUSY for row in self.capture.store.all("capture")):
                raise DomainError("请先结束当前采集", 409)
            if unit["ActiveState"] == "failed":
                self._command(["systemctl", "--user", "reset-failed", self.unit])
            result = self._command([
                "systemd-run", "--user", f"--unit={self.unit}", "--service-type=exec",
                f"--working-directory={self.cwd}", "--property=KillMode=mixed",
                "--property=TimeoutStopSec=930", "--setenv=PYTHONDONTWRITEBYTECODE=1",
                "--setenv=OMP_NUM_THREADS=1", str(self.python), "-m", "cli", "rl", "train",
                str(config or self.config), "--python", str(self.python), "--no-stop-services",
            ])
            if result.returncode:
                raise DomainError("无法启动原生 RLT 会话，可查看本机 journalctl 日志", 503)
            return self.status()

    def control(self, body):
        unit = self._unit()
        if not self._active(unit):
            raise DomainError("当前没有活动的 RLT 会话", 409)
        _, training = self._native_state(unit)
        if body.intent_context.instance != (training.get("intent_context") or {}).get("instance"):
            raise DomainError("RLT 会话已变化，请刷新状态", 409)
        result = self._upstream("/control", body.model_dump())
        if result.get("action") != body.action or result.get("request_id") != body.request_id:
            raise DomainError("RLT 操作回执身份不符，请查看回合状态", 502)
        return result

    def shutdown(self, body: RLTShutdown):
        with self.capture.lock:
            unit = self._unit()
            if self._active(unit):
                if body.invocation != unit.get("InvocationID"):
                    raise DomainError("RLT 会话已变化，请刷新状态", 409)
                result = self._command([
                    "systemctl", "--user", "kill", "--kill-who=main", "--signal=SIGINT", self.unit,
                ])
                if result.returncode and self._active(self._unit()):
                    raise DomainError("RLT 会话未确认停止，请检查状态", 503)
            return self.status()

    def routes(self):
        router = APIRouter(prefix="/api/rlt")
        router.add_api_route("/status", self.status)
        @router.post("/prepare", status_code=202)
        def prepare():
            return self.start()
        @router.post("/control")
        def control(body: RLTControl = Body()):
            return self.control(body)

        @router.post("/shutdown", status_code=202)
        def shutdown(body: RLTShutdown = Body()):
            return self.shutdown(body)

        return router
