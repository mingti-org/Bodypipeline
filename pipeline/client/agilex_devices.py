"""Start the configured ALOHA device stack and confirm both Piper drivers."""
from __future__ import annotations

import json
import os
import subprocess
import threading
import time

from pipeline.shared.core import DomainError


class AgilexDeviceStartup:
    CAMERA_NODES = {"camera_l", "camera_f", "camera_r"}
    PIPER_NODES = {"piper_left_ctrl_node", "piper_right_ctrl_node"}
    ARMS = {"left": "左臂", "right": "右臂"}

    def __init__(self, config, profile, node, health):
        from piper_msgs.srv import Enable
        from std_msgs.msg import String

        self.config = config
        self.node = node
        self.health = health
        self.camera_topics = [camera["topic"] for camera in profile["cameras"]]
        self.arm_topics = profile["joint_topics"] + profile.get("pose_topics", [])
        self.request_type = Enable.Request
        self.clients = {}
        self.admission = {}
        self.pending = {}
        for arm in self.ARMS:
            self.clients[arm] = node.create_client(Enable, f"/piper_{arm}/enable_srv")
            node.create_subscription(
                String, f"/piper_{arm}/command_admission",
                lambda message, arm=arm: self._observe(arm, message.data), 10,
            )

    def _observe(self, arm, data):
        try:
            row = json.loads(data)
            if (row.get("schema") == "piper_command_admission_v1"
                    and row.get("arm") == arm and type(row.get("command_enabled")) is bool):
                self.admission[arm] = time.monotonic(), row["command_enabled"]
        except (AttributeError, ValueError):
            return

    def _topics_ready(self, topics):
        ages = self.health()["topic_ages"]
        return all(ages.get(topic) is not None and ages[topic] < 2 for topic in topics)

    @staticmethod
    def _wait(check, seconds, message=None):
        deadline = time.monotonic() + seconds
        while True:
            if check():
                return True
            if time.monotonic() >= deadline:
                if message:
                    raise DomainError(message, 503)
                return False
            time.sleep(.1)

    def _run(self, command):
        try:
            return subprocess.run(command, capture_output=True, text=True, timeout=10, check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            detail = getattr(exc, "stderr", "") or str(exc)
            raise DomainError(f"设备启动检查失败：{detail.strip()[-600:]}", 503) from exc

    def _start(self, component):
        command = ["systemd-run", "--user", "--collect", "--service-type=exec",
                   f"--unit=bodypipeline-agilex-{component}"]
        for name in ("ROS_DOMAIN_ID", "ROS_LOCALHOST_ONLY", "RMW_IMPLEMENTATION"):
            if name in os.environ:
                command.append(f"--setenv={name}={os.environ[name]}")
        if component == "recorder":
            command.append(f"--setenv=ALOHA_CAPTURE_PROFILE={self.config['recorder_profile']}")
        self._run([*command, self.config[component]])

    def _check_can(self):
        links = json.loads(self._run(["ip", "-details", "-json", "link", "show", "type", "can"]).stdout)
        by_name = {link["ifname"]: link for link in links}
        unavailable = []
        for name, bitrate in self.config["can_interfaces"].items():
            link = by_name.get(name, {})
            can = link.get("linkinfo", {}).get("info_data", {})
            if ("UP" not in link.get("flags", []) or can.get("state") == "BUS-OFF"
                    or can.get("bittiming", {}).get("bitrate") != bitrate):
                unavailable.append(name)
        if unavailable:
            raise DomainError(
                "CAN 未就绪（" + "、".join(unavailable) +
                "）。请在 AGX 桌面使用「启动设备」完成 CAN 管理员授权后重试。", 409,
            )

    def _driver_enabled(self, arm):
        if self.node.count_publishers(f"/piper_{arm}/command_admission") != 1:
            return False
        at, enabled = self.admission.get(arm, (0, False))
        return enabled and time.monotonic() - at < 1.0

    def _enable(self, arm):
        label = self.ARMS[arm]
        previous = self.pending.get(arm)
        if previous is not None and not previous.done():
            raise DomainError(f"{label}上一次使能结果尚未确认。", 409)
        client = self.clients[arm]
        request = self.request_type()
        request.enable_request = True
        # The ROS executor runs separately from this HTTP operation.
        future = client.call_async(request)
        self.pending[arm] = future
        done = threading.Event()
        future.add_done_callback(lambda _: done.set())
        if not done.wait(8):
            raise DomainError(f"等待{label}使能回执超时，请检查当前设备状态。", 504)
        try:
            result = future.result()
        except Exception as exc:
            raise DomainError(f"{label}驱动未返回使能回执：{exc}", 503) from exc
        if result is None or result.enable_response is not True:
            raise DomainError(f"{label}驱动未确认电机使能。", 503)

    def run(self):
        self._check_can()
        nodes = self.node.get_node_names()
        if "split_piper_bridge" in nodes:
            raise DomainError("现有 split_piper_bridge 占用双臂，不能再启动 Piper 厂商驱动。", 409)
        if self.PIPER_NODES.intersection(nodes) and any(nodes.count(name) != 1 for name in self.PIPER_NODES):
            raise DomainError("双臂驱动实例不完整或重复，请检查现有 Piper 进程。", 409)

        if not self._topics_ready(self.camera_topics):
            if not self.CAMERA_NODES.intersection(nodes):
                self._start("camera")
            self._wait(lambda: self._topics_ready(self.camera_topics), 20,
                       "相机未发布全部实时图像，请检查现有相机驱动。")

        nodes = self.node.get_node_names()
        if "split_piper_bridge" in nodes:
            raise DomainError("现有 split_piper_bridge 占用双臂。", 409)
        piper_started = not self.PIPER_NODES.intersection(nodes)
        if piper_started:
            if any(self.node.count_publishers(topic) for topic in self.arm_topics):
                raise DomainError("检测到未识别的机械臂数据发布者，请检查现有驱动。", 409)
            self._start("piper")
        self._wait(lambda: all(self.node.get_node_names().count(name) == 1 for name in self.PIPER_NODES)
                   and all(client.service_is_ready() for client in self.clients.values())
                   and self._topics_ready(self.arm_topics), 18, "Piper 双臂节点或关节反馈未就绪。")
        # A new desktop launch checks motor enable in its auto-enable loop.
        # An existing driver may hold an old software flag, so ask it to confirm
        # the motor state through the enable service.
        if piper_started:
            self._wait(lambda: all(self._driver_enabled(arm) for arm in self.ARMS), 6)
        for arm in self.ARMS:
            if self.node.count_publishers(f"/piper_{arm}/command_admission") != 1:
                raise DomainError(f"{self.ARMS[arm]}驱动状态发布者缺失或重复。", 409)
            if not piper_started or not self._driver_enabled(arm):
                self._enable(arm)
        self._wait(lambda: all(self._driver_enabled(arm) for arm in self.ARMS), 3,
                   "双臂驱动未持续确认使能。")

        if not self.health()["service_ready"]:
            if "data_capture" not in self.node.get_node_names():
                self._start("recorder")
            self._wait(lambda: self.health()["service_ready"], 12, "采集服务未就绪。")
        if not self.health()["ready"]:
            raise DomainError("设备启动后，Bridge 尚未确认相机、双臂反馈和采集服务全部就绪。", 503)
        return {"enabled": True, "message": "双臂已使能，相机与采集服务已就绪。"}
