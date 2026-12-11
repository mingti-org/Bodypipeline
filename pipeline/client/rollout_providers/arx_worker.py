"""Record original ROS messages and executor events without owning hardware.

The parent Client owns episode lifecycle; this child also closes on parent death.
No preview frames, HTTP joint polling, robot publishers, or motion services.
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import shutil
import signal
import sys
import threading
import time
from pathlib import Path

from pipeline.shared.core import atomic_json


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", required=True)
    directory = Path(parser.parse_args().directory)
    config = json.loads((directory / "worker-config.json").read_text())
    stopping = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stopping.set())
    parent = os.getppid()
    error = None
    node = journal = source = event_stream = None
    last = {}
    started = time.time()
    ready = False
    journal_error = None
    events = 0
    journal_thread = None
    latest = {}

    def snapshot(state):
        counts = dict(journal.counts) if journal else {}
        row = {"episode_id": config["episode_id"], "state": state,
               "ready": ready, "updated_at": time.time(), "started_at": started,
               "counts": counts, "frames": counts.get("head", 0),
               "stream_ages": {k: time.monotonic() - v for k, v in last.items()},
               "rejected_messages": journal.rejected if journal else 0,
               "error": error, "journal_error": journal_error,
               "events": events, "last_control": latest.get("control"),
               "action_coverage": "executed_interpolation_endpoints" if source else "unavailable",
               "teacher_action_coverage": "unavailable_measured_states_only"}
        atomic_json(directory / "worker-status.json", row)

    try:
        act = Path(config["repository"]).resolve() / "act"
        sys.path.insert(0, str(act))
        loader = importlib.import_module("utils.setup_loader")
        if Path(loader.__file__).resolve() != act / "utils/setup_loader.py":
            raise ValueError("ARX ROS message loader does not match configured repository")
        loader.setup_loader(act)
        import rclpy
        from rosidl_runtime_py.utilities import get_message

        from pipeline.client.capture_sources.arx_raw import RawJournal, message_record
        from pipeline.client.trace_sources.enactive_arx import EnactiveArxJournal

        profile = config["profile"]
        queue_depth = config.get("ros_queue_depth", 128)
        if type(queue_depth) is not int or not 2 <= queue_depth <= 1024:
            raise ValueError("Rollout ROS queue depth must match the configured capture queue")
        streams = {c["id"]: c["topic"] for c in profile["cameras"]}
        streams.update({side + "_arm": topic for side, topic in profile["arm_topics"].items()})
        journal = RawJournal(directory / "observations.raw", {
            "episode_id": config["episode_id"], "session_id": config["episode_id"],
            "instruction": config.get("instruction", ""), "profile": profile,
            "purpose": "rollout_observations", "action_labels": "not_inferred",
            "rollout_vla_journal": bool(config.get("journal")),
            "timebase": "ros_source_ns_and_recorder_host_monotonic_ns",
        }, max_queue_bytes=config["max_queue_bytes"])
        event_stream = (directory / "executor-events.jsonl").open("w")
        if config.get("journal"):
            source = EnactiveArxJournal(config["journal"], profile)
            source.discover()  # Establish the cursor BEFORE acknowledging ready.

        def consume(event, context, runtime):
            nonlocal events
            event_stream.write(json.dumps({"event": event, "source": context,
                                           "runtime": runtime, "received_at": time.time(),
                                           "received_monotonic_ns": time.monotonic_ns()}, ensure_ascii=False) + "\n")
            events += 1
            if event.get("kind") == "control":
                latest["control"] = event

        def poll_journal():
            nonlocal journal_error, error
            while not stopping.wait(.1):
                try:
                    source.poll(consume)
                    event_stream.flush()
                except Exception as exc:
                    journal_error = str(exc)
                    # Mark action coverage incomplete, but keep observations.
            try:
                source.poll(consume)
                event_stream.flush()
                os.fsync(event_stream.fileno())
            except Exception as exc:
                journal_error = str(exc)

        if source:
            journal_thread = threading.Thread(target=poll_journal, daemon=True)
            journal_thread.start()
        rclpy.init()
        node = rclpy.create_node("bodypipeline_rollout_" + config["episode_id"][:12])
        subscriptions = {}
        next_check = 0
        while not stopping.is_set():
            if (directory / "STOP").exists():
                break
            if os.getppid() != parent:
                raise RuntimeError("Client 已退出，回合按中断保留")
            rclpy.spin_once(node, timeout_sec=.02)
            if time.monotonic() < next_check:
                continue
            next_check = time.monotonic() + .25
            topics = dict(node.get_topic_names_and_types())
            for name, topic in streams.items():
                if name in subscriptions or topic not in topics:
                    continue
                msg_type = get_message(topics[topic][0])

                def receive(msg, name=name):
                    nonlocal error
                    try:
                        stamp = time.monotonic_ns()
                        journal.enqueue(message_record(name, msg, stamp))
                        last[name] = stamp / 1e9
                    except Exception as exc:
                        error = str(exc)
                        stopping.set()

                subscriptions[name] = node.create_subscription(msg_type, topic, receive, queue_depth)
            journal.check()
            if shutil.disk_usage(directory).free < config["min_free_bytes"]:
                raise RuntimeError("Rollout 磁盘低水位，录制已中断")
            fresh = all(time.monotonic() - last.get(name, 0) < config["stale_seconds"] for name in streams)
            if ready and not fresh:
                raise RuntimeError("Rollout 相机或关节数据中断，原始记录已保留")
            if fresh:
                ready = True
            snapshot("RECORDING" if ready else "PREPARING")
    except Exception as exc:
        error = str(exc)
    finally:
        stopping.set()
        if node:
            node.destroy_node()
        if journal_thread:
            journal_thread.join(timeout=5)
            if journal_thread.is_alive():
                error = error or "执行日志封存超时"
        if journal:
            try:
                journal.close(complete=ready and error is None)
            except Exception as exc:
                error = error or str(exc)
        if source and not (journal_thread and journal_thread.is_alive()):
            source.close()
        if event_stream and not (journal_thread and journal_thread.is_alive()):
            event_stream.flush()
            os.fsync(event_stream.fileno())
            event_stream.close()
        snapshot("SAVED" if ready and error is None else "FAILED")


if __name__ == "__main__":
    main()
