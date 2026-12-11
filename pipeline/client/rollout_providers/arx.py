"""Read-only ROS subscriber process; never opens devices or sends commands."""

from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

from pipeline.shared.core import DomainError, atomic_json


class ArxRolloutProvider:
    capture_backend_id = "arx_ros2"

    def __init__(self, config, profile):
        if profile.get("robot_type") != "ARX_X5":
            raise DomainError("Rollout Provider 与机器人 Profile 不匹配")
        if set(profile.get("arm_topics", {})) != {"left", "right"}:
            raise DomainError("Rollout Profile 缺少双臂反馈 topic")
        if [c["id"] for c in profile.get("cameras", [])] != ["head", "left_wrist", "right_wrist"]:
            raise DomainError("ARX Rollout Profile 相机定义不匹配")
        self.config, self.profile = config, profile
        if not config.get("command") or not all(isinstance(x, str) for x in config["command"]):
            raise DomainError("Rollout 录制进程未配置")
        self.process = None
        self.directory = None

    def start(self, directory, metadata):
        self.directory = Path(directory)
        atomic_json(self.directory / "worker-config.json", {
            "profile": self.profile, "repository": self.config["repository"],
            "episode_id": metadata["id"], "backend": metadata["backend"],
            "instruction": metadata["prompt"],
            "journal": self.config.get("journal")
            if (metadata.get("execution_provider") or metadata["backend"]) == "enactive" else None,
            "min_free_bytes": self.config.get("min_free_bytes", 5 * 1024**3),
            "stale_seconds": self.config.get("stale_seconds", 3),
            "max_queue_bytes": self.config.get("max_queue_bytes", 128 * 1024**2),
            "ros_queue_depth": self.config.get("ros_queue_depth", 128),
        })
        with (self.directory / "worker.log").open("ab") as log:
            self.process = subprocess.Popen(
                [*self.config["command"], "--directory", str(self.directory)],
                cwd=self.config.get("cwd"), stdout=log, stderr=log,
                env=os.environ.copy(), start_new_session=True,
            )
        deadline = time.monotonic() + float(self.config.get("startup_timeout_s", 20))
        while time.monotonic() < deadline:
            row = self.status()
            if row.get("ready") and row.get("state") == "RECORDING":
                return row
            if row.get("state") == "FAILED" or self.process.poll() is not None:
                raise DomainError(row.get("error") or "Rollout 录制进程未能启动，请检查 worker.log", 503)
            time.sleep(.1)
        raise DomainError("等待 Rollout 相机与关节数据就绪超时；尚未开始推理", 503)

    def export_command(self, python, request_path):
        return [python, "-m", "pipeline.client.rollout_providers.arx_export", str(request_path)]

    def status(self):
        if self.directory is None:
            return {}
        try:
            row = json.loads((self.directory / "worker-status.json").read_text())
        except FileNotFoundError:
            row = {}
        if self.process and self.process.poll() is not None and row.get("state") not in {"SAVED", "FAILED"}:
            return {**row, "state": "FAILED", "error": "Rollout 录制进程已退出，原始数据需恢复"}
        if row.get("state") == "RECORDING" and time.time() - row.get("updated_at", 0) > 5:
            return {**row, "state": "FAILED", "error": "Rollout 录制进程心跳中断"}
        return row

    def stop(self):
        if self.directory is None:
            return {}
        (self.directory / "STOP").touch()
        if self.process:
            try:
                self.process.wait(timeout=40)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=5)
                raise DomainError("Rollout 录制封存超时，原始数据需恢复", 503)
        return self.status()
