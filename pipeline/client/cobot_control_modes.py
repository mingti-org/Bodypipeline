"""Adapt the resident Cobot Console's phase protocol to the capture Bridge."""
from __future__ import annotations

import json
import socket
import threading
import time
import uuid
from pathlib import Path

from pipeline.shared.core import DomainError


class CobotControlModes:
    PHASE_BY_MODE = {"capture": "capture", "inference": "infer"}
    MODE_BY_PHASE = {"idle": None, "capture": "capture", "infer": "inference",
                     "dagger": "inference", "take": "inference"}
    PHASE_LABELS = {"idle": "待选择模式", "dagger": "DAgger · 模型侧", "take": "DAgger · 人手侧"}

    def __init__(self, config, feedback_ready):
        directory = Path(config["runtime_dir"]).resolve()
        self.socket_path = directory / "control.sock"
        self.state_path = directory / "status.json"
        self.feedback_ready = feedback_ready
        self.switching = threading.Event()

    def _snapshot(self):
        try:
            row = json.loads(self.state_path.read_text())
            if (not self.socket_path.is_socket() or row.get("phase") not in self.MODE_BY_PHASE
                    or not 0 <= time.time() - row["updated_at"] < 3
                    or type(row.get("settling")) is not bool or type(row.get("pid")) is not int):
                raise ValueError("invalid state")
        except (AttributeError, KeyError, OSError, TypeError, ValueError) as error:
            raise DomainError("Cobot 同步服务未连接或状态已过期。", 503) from error
        return row

    def status(self):
        row = self._snapshot()
        phase = row["phase"]
        home = row.get("home") or {}
        return {"mode": self.MODE_BY_PHASE[phase], "phase": phase,
                "phase_label": self.PHASE_LABELS.get(phase),
                "transition_required": phase in {"dagger", "take"} or home.get("state") in {"SUCCEEDED", "FAILED"},
                "home": home or None,
                "supported_modes": list(self.PHASE_BY_MODE),
                "hot_switch_supported": True, "switching": row["settling"] or self.switching.is_set() or (row.get("home") or {}).get("state") == "RUNNING",
                "switch_blocked_reason": None if self.feedback_ready() else
                "双臂反馈未就绪，请先点击「机械臂使能」。"}

    def _request_phase(self, target):
        command = json.dumps({"cmd": "phase", "arg": target}).encode() + b"\n"
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as channel:
                channel.settimeout(10)
                channel.connect(str(self.socket_path))
                channel.sendall(command)
                with channel.makefile("rb") as stream:
                    reply = json.loads(stream.readline(16384))
        except (ValueError, OSError) as error:
            raise DomainError("未收到 Cobot 切换回执，请刷新状态确认当前模式。", 503) from error
        if not isinstance(reply, dict):
            raise DomainError("Cobot 切换回执无效。", 503)
        if reply.get("ok") is not True:
            raise DomainError(reply.get("text") or "Cobot 同步服务拒绝切换。", 409)

    def switch(self, mode):
        target = self.PHASE_BY_MODE[mode]
        before = self._snapshot()
        if before["settling"]:
            raise DomainError("前臂正在对齐，请等待对齐完成。", 409)
        if (before.get("home") or {}).get("state") == "RUNNING":
            raise DomainError("正在回零，请等待完成。", 409)
        if before["phase"] == target and not before.get("home"):
            return self.status()
        if not self.feedback_ready():
            raise DomainError("双臂反馈未就绪，请先点击「机械臂使能」。", 409)
        self.switching.set()
        try:
            self._request_phase(target)
            self._wait_for_phase(before, target)
        finally:
            self.switching.clear()
        return self.status()

    def _wait_for_phase(self, before, target):
        started = time.monotonic()
        # A transition from a free rear-arm phase to ordinary inference needs
        # the Console's role-settling time before model commands can resume.
        settle_seconds = 10 if target == "infer" and before["phase"] in {"capture", "take", "idle"} else 0
        while time.monotonic() - started < 30:
            row = self._snapshot()
            if row["pid"] != before["pid"]:
                raise DomainError("Cobot 同步进程在切换期间重启，请刷新状态。", 503)
            if row["updated_at"] > before["updated_at"]:
                if row["phase"] not in {before["phase"], target}:
                    raise DomainError("Cobot 相位已被其他操作改变，请刷新状态。", 409)
                if row["phase"] == target and not row["settling"] and time.monotonic() - started >= settle_seconds:
                    return
            time.sleep(.15)
        raise DomainError("等待 Cobot 模式确认超时，请查看当前状态。", 504)

    def reset(self):
        before = self._snapshot()
        if before['phase'] not in {'capture', 'idle'} or before['settling'] or not self.feedback_ready():
            raise DomainError('请结束录制并进入采集模式、确认反馈就绪后回零', 409)
        request_id = uuid.uuid4().hex
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as channel:
            channel.settimeout(5)
            channel.connect(str(self.socket_path))
            channel.sendall(json.dumps({'cmd': 'home', 'request_id': request_id}).encode() + b'\n')
            with channel.makefile('rb') as stream:
                reply = json.loads(stream.readline(16384))
        if reply.get('ok') is not True:
            raise DomainError(reply.get('text') or '回零命令未确认', 409)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            row = self._snapshot()
            if row['pid'] != before['pid']:
                raise DomainError('同步进程已改变，回零结果未确认', 409)
            home = row.get('home') or {}
            if home.get('id') == request_id:
                if home.get('state') == 'SUCCEEDED':
                    return {'reset': True, 'message': '四臂已确认回到固定零位；按 2 开始下一条采集。'}
                if home.get('state') == 'FAILED':
                    raise DomainError(home.get('error') or '回零失败', 409)
            time.sleep(.2)
        raise DomainError('等待回零超时，请检查设备状态，不要重复发送', 504)
