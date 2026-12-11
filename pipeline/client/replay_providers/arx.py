"""ARX trajectory preparation and dispatch to a configured execution backend."""

from __future__ import annotations

import json
import math
import re
from copy import copy
from dataclasses import replace
from pathlib import Path

from pipeline.shared.core import DomainError

from . import arx_formats
from .arx_bridge_backend import bridge_address
from .base import ReplayCapabilities


class ArxReplayProvider:
    capabilities = ReplayCapabilities(
        id="arx_tool",
        version="1",
        label="ARX X5 双臂轨迹回放",
        robot_types=("ARX_X5", "arx_x5"),
        file_extensions=(".hdf5", ".h5"),
        input_description="已保留的 ARX 采集与对齐 HDF5，使用实测双臂位置及夹爪",
        progress_timeout=90,
    )

    def __init__(self, config, profile):
        self.config, self.profile = config, profile
        self.tool_root = Path(config.get("tool_root", "/home/ey/arx-data-studio"))
        self.python = Path(
            config.get(
                "python", "/home/ey/ROS2_AC-one_Play/tools/.collect_venv/bin/python"
            )
        )
        self.speed = float(config.get("speed", 1))
        self.alignment_duration = float(config.get("alignment_duration", 5))
        self.legacy_fps = config.get("legacy_fps")
        self.backend = config.get("backend", "installed_tool")
        if self.backend not in {"installed_tool", "capture_bridge", "resident_control"}:
            raise ValueError("未知 ARX 回放 backend")
        self.capabilities = replace(self.capabilities, speed_scales=(1.0, 0.2) if self.backend == "resident_control" else (1.0,))
        self.bridge_url = config.get("bridge_url", "http://127.0.0.1:8091")
        if self.backend == "capture_bridge":
            bridge_address(self.bridge_url)
        for value, upper, label in (
            (self.speed, 1, "speed"),
            (self.alignment_duration, 30, "alignment_duration"),
        ):
            if not math.isfinite(value) or not 0 < value <= upper:
                raise ValueError(f"ARX replay.{label} 必须在 (0, {upper}] 内")

    def probe(self, path):
        try:
            _, info = arx_formats.trajectory(path, self.profile, self.legacy_fps)
            return {"supported": True, "error": "", **info}
        except (OSError, KeyError, ValueError, TypeError, DomainError) as exc:
            return {"supported": False, "frames": 0, "error": str(exc)}

    def reference(self, path, max_points=4096):
        import numpy as np

        from .reference_sampling import select_reference_indices

        values, info = arx_formats.trajectory(path, self.profile, self.legacy_fps, measured_reference=True)
        times = info.pop("timestamps")
        # Original gaps remain breaks even if overview sampling skips frames.
        gaps = np.flatnonzero(np.diff(times) > max(.5, 3 / info["fps"]))
        indices = select_reference_indices(values, max_points)
        breaks = (np.searchsorted(gaps, indices[1:]) > np.searchsorted(gaps, indices[:-1])).tolist()
        return {
            "schema": "bodypipeline.collected_trajectory.v1", "robot_type": self.profile["robot_type"],
            "joint_names": self.profile["joint_names"], "joint_units": self.profile["joint_units"],
            "positions": values[indices].tolist(), "frame_indices": indices.tolist(),
            "times": times[indices].tolist(), "break_before": [False, *breaks],
            "frames": len(values), "displayed_frames": len(indices), "fps": info["fps"],
            "duration_s": float(times[-1]), "decimated": len(indices) < len(values),
            "sampling": "joint_extrema_overview" if len(indices) < len(values) else "all_frames",
            "metadata": info["metadata"], "format": info["format"],
        }

    def prepare(self, path, cache):
        return arx_formats.prepare(path, cache, self.profile, self.legacy_fps)

    def command_at_speed(self, path, speed_scale):
        if type(speed_scale) not in (float, int) or speed_scale not in self.capabilities.speed_scales:
            raise DomainError("当前回放执行端不支持此速度", 400)
        # A per-job copy prevents slow replay from changing the next normal job.
        job = copy(self)
        job.speed = self.speed * speed_scale
        job.alignment_duration = self.alignment_duration / speed_scale
        return job.command(path)

    def command(self, path):
        if (
            self.backend == "installed_tool"
            and not (self.tool_root / "ros_client.py").is_file()
        ):
            raise DomainError(f"找不到已安装的 ARX 回放工具：{self.tool_root}", 503)
        if not self.python.is_file():
            raise DomainError(f"找不到 ARX 回放 Python 环境：{self.python}", 503)
        command = [
            "bash",
            str(Path(__file__).with_name("run_arx.sh")),
            str(self.python),
            "--tool-root",
            str(self.tool_root),
            "--dataset",
            str(path),
            "--speed",
            str(self.speed),
            "--alignment-duration",
            str(self.alignment_duration),
        ]
        if self.backend == "capture_bridge":
            command += ["--backend", "capture_bridge", "--bridge-url", self.bridge_url]
        if self.backend == "resident_control":
            command[1:3] = [str(Path(__file__).with_name("run_arx_resident.sh")), str(self.python),
                            self.config["ros_setup"], self.config["robot_setup"]]
            command += ["--backend", "resident_control", "--hardware-profile", self.config["hardware_profile"],
                        "--resident-config", json.dumps({key: self.config[key] for key in
                            ("controller_nodes", "command_topics", "feedback_topics", "observer_nodes")})]
        return command

    def trace_supported(self):
        return self.backend == "resident_control"

    @staticmethod
    def trace(line):
        from .arx_trace import decode_trace
        return decode_trace(line)

    @staticmethod
    def frame(line):
        match = re.fullmatch(r"ARX_FRAME (\d+)", line.strip())
        return int(match[1]) if match else None

    @staticmethod
    def error(line):
        if line.startswith("ARX_ERROR "):
            return line[len("ARX_ERROR ") :]
        if "Traceback" in line:
            return "ARX 回放工具异常，详见日志"
        return None
