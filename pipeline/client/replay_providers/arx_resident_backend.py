"""Finite replay jobs on existing workbench controllers; no driver lifecycle."""
from __future__ import annotations

from collections import deque
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace

from pipeline.client.arx_replay_bridge import ArxReplayControl, RosReplayTransport, load_tool
from pipeline.shared.core import DomainError
from .arx_trace import ArxReplayTrace


class ResidentReplayTransport(RosReplayTransport):
    # Slow replay stretches the existing <=30s alignment by up to 5x.
    max_alignment_duration = 150
    def __init__(self, config):
        from arx5_arm_msg.msg import RobotStatus
        from rclpy.duration import Duration
        from rclpy.executors import SingleThreadedExecutor
        from rclpy.node import Node
        from std_srvs.srv import Trigger

        self.trace = ArxReplayTrace()
        self.closed, self.error, self.thread = False, None, None
        self.Duration, self.message, self.trigger = Duration, RobotStatus, Trigger
        self.nodes = config["controller_nodes"]
        self.topics = config["command_topics"]
        self.feedback_topics = config["feedback_topics"]
        self.observers = config.get("observer_nodes", [])
        if any(len(values) != 2 or len(set(values)) != 2 for values in
               (self.nodes, self.topics, self.feedback_topics)) or set(self.topics) & set(self.feedback_topics):
            raise ValueError("常驻控制器回放需要独立的双臂命令和反馈话题")
        self.node = Node("bodypipeline_resident_replay")
        self.source = SimpleNamespace(lock=threading.Lock(), receipts={
            name: deque(maxlen=1) for name in ("left_arm", "right_arm")})
        self.publishers = [self.node.create_publisher(RobotStatus, topic, 1) for topic in self.topics]
        self.subscriptions = []
        for name, topic in zip(("left_arm", "right_arm"), self.feedback_topics):
            def receive(message, name=name):
                with self.source.lock:
                    self.source.receipts[name].append((message, time.monotonic()))
            self.subscriptions.append(self.node.create_subscription(RobotStatus, topic, receive, 10))
        self.clients = {action: [self.node.create_client(Trigger, f"/{node}/{action}")
                                for node in self.nodes]
                        for action in ("health_check", "remember_fold", "select_inference")}
        self.executor = SingleThreadedExecutor()
        self.executor.add_node(self.node)

    def check(self):
        if self.error or self.closed:
            raise DomainError(self.error or "回放 ROS 连接已关闭", 503)
        for node, command, feedback in zip(self.nodes, self.topics, self.feedback_topics):
            targets = self.node.get_subscriptions_info_by_topic(command)
            reports = self.node.get_publishers_info_by_topic(feedback)
            if (sum(entry.node_name == node for entry in targets) != 1
                    or any(entry.node_name not in [node, *self.observers]
                           or entry.topic_type != "arx5_arm_msg/msg/RobotStatus" for entry in targets)):
                raise DomainError(f"{command} 未连接到预期常驻控制器 {node}，或存在未配置的订阅者", 503)
            if (len(reports) != 1 or reports[0].node_name != node
                    or reports[0].topic_type != "arx5_arm_msg/msg/RobotStatus"):
                raise DomainError(f"{feedback} 不是预期常驻控制器 {node} 的唯一反馈", 503)

    def service(self, action):
        clients = self.clients[action]
        label = {"health_check": "健康检查", "remember_fold": "回放控制权接管",
                 "select_inference": "回放控制权释放"}[action]
        missing = [node for node, client in zip(self.nodes, clients)
                   if not client.wait_for_service(timeout_sec=3)]
        if missing:
            raise DomainError(f"{label}接口未就绪：{'、'.join(missing)}，请检查供电和机械臂使能", 503)
        futures = [client.call_async(self.trigger.Request()) for client in clients]
        deadline = time.monotonic() + 5
        while not all(future.done() for future in futures):
            if time.monotonic() >= deadline:
                pending = [node for node, future in zip(self.nodes, futures) if not future.done()]
                for future in futures:
                    if not future.done():
                        future.cancel()
                raise DomainError(f"{label}响应超时（5 秒）：{'、'.join(pending)}", 503)
            time.sleep(.01)
        for node, future in zip(self.nodes, futures):
            response = future.result()
            if response is None or not response.success:
                detail = getattr(response, "message", None) or "控制器拒绝请求"
                raise DomainError(f"{node} {label}失败：{detail}", 409)

    def record_trace(self, *args):
        self.trace.observe(*args)

    def publish(self, values):
        for index, publisher in enumerate(self.publishers):
            message = self.message()
            message.header.stamp = self.node.get_clock().now().to_msg()
            message.joint_pos = [float(value) for value in values[index * 7:index * 7 + 7]]
            publisher.publish(message)


class ResidentRosBackend:
    def __init__(self, tool_root, profile_path, config):
        import rclpy

        self.rclpy = rclpy
        profile = json.loads(Path(profile_path).read_text())
        if [arm.get("can_port") for arm in profile.get("arms", [])] != ["can1", "can3"]:
            raise ValueError("回放硬件配置与现有双臂 CAN 不匹配")
        motion, validators = load_tool(tool_root, "ros_motion"), load_tool(tool_root, "core")
        rclpy.init(args=[])
        try:
            self.transport = ResidentReplayTransport(config)
            recorder = SimpleNamespace(row=None, mutex=threading.RLock())
            self.control = ArxReplayControl(recorder, self.transport, profile, motion.Motion, validators)
            self.transport.start(self._tick)
        except Exception:
            rclpy.shutdown()
            raise

    def _tick(self):
        # Service futures run on this same ROS executor. A timer must never
        # block it on a lock held by the thread waiting for those futures.
        if not self.control.mutex.acquire(blocking=False):
            return
        try:
            self.control.tick()
        finally:
            self.control.mutex.release()

    def start_services(self):
        # Verify existing controllers. Never enable motors or start devices.
        deadline = time.monotonic() + 10
        while True:
            try:
                self.transport.check()
                break
            except DomainError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(.1)
        self.transport.service("health_check")

    def status(self):
        with self.control.mutex:
            return {**self.control.status(), "trace": self.transport.trace.snapshot()}

    def request(self, path, body):
        if path == "/start":
            # No target can publish until both controllers acknowledge the gate.
            with self.control.mutex:
                try:
                    return self.control.start(
                        body, before_motion=lambda: self.transport.service("remember_fold")
                    )
                except Exception:
                    self.control.motion.stop("回放控制权未确认", failed=True)
                    self.control.motion.target = None
                    try:
                        self.transport.service("select_inference")
                    except Exception:
                        pass
                    raise
        if path == "/heartbeat":
            with self.control.mutex:
                return {**self.control.heartbeat(body["owner"]), "trace": self.transport.trace.snapshot()}
        if path == "/stop":
            if self.control.owner is None and self.control.motion.target is None:
                # A failed handshake never created motion or an owner. Cleanup
                # must not turn that failure into a newly published hold target.
                return self.control.status()
            return self.control.stop(body["owner"])
        raise ValueError("未知常驻控制器回放请求")

    def close(self):
        try:
            self.control.tick()
            self.transport.drain()
            self.transport.service("select_inference")
        finally:
            self.control.close()
            self.rclpy.shutdown()
