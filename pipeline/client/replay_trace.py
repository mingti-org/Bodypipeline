"""Durable replay diagnostics. Reuses the trace archive's read/export contract.

The producer only enqueues bounded telemetry; disk I/O never runs on the robot
control loop. Start/finish here are journal boundaries, not motion operations.
"""

from __future__ import annotations

import hashlib
import json
import os
import queue
import shutil
import threading
import time
from dataclasses import replace

from pipeline.shared.core import atomic_json

from .inference_trace import InferenceTraceService


class ReplayTraceService(InferenceTraceService):
    def __init__(self, settings, profile, supported=False):
        super().__init__(replace(settings, capture={}), profile)
        self.root = settings.root / "replay-traces"
        self.config = settings.replay.get("trace", {})
        self.supported = supported
        self.queue = queue.Queue(maxsize=4096)
        self.dropped = 0
        self.active_id = None
        self.root.mkdir(parents=True, exist_ok=True)
        for path in self.root.glob("*/run.json"):
            try:
                meta = json.loads(path.read_text())
                if meta["state"] == "RECORDING":
                    meta.update(state="INTERRUPTED", end_reason="client_restart")
                    atomic_json(path, meta)
                self.runs[meta["id"]] = meta
            except (OSError, ValueError, KeyError):
                continue
        if self.runs:
            self.current = max(self.runs.values(), key=lambda r: r["created_at"])
            self._recover_rows()

    def start(self):
        if self.thread is None:
            self.thread = threading.Thread(
                target=self._writer, name="replay-trace-writer", daemon=True
            )
            self.thread.start()

    def begin(self, replay):
        if not self.supported:
            return
        run_id = hashlib.sha256(
            f"{replay['request_id']}:{replay['started_at']}".encode()
        ).hexdigest()[:24]
        self.active_id = run_id
        self._enqueue(("begin", run_id, dict(replay)))

    def record(self, sample):
        if self.active_id:
            self._enqueue(("sample", self.active_id, sample))

    def finish(self, state, error=""):
        if self.active_id:
            self._enqueue(("end", self.active_id, {"state": state, "error": error}))
            self.active_id = None

    def _enqueue(self, event):
        try:
            self.queue.put_nowait(event)
        except queue.Full:
            self.dropped += 1
            self.error = "回放记录队列已满，部分可视化样本丢失"
            if event[0] != "sample":
                # Make room for a run boundary so samples cannot cross runs.
                self.queue.get_nowait()
                self.queue.task_done()
                self.queue.put_nowait(event)

    def _writer(self):
        while not self.stopping.is_set() or not self.queue.empty():
            try:
                event = self.queue.get(timeout=0.1)
            except queue.Empty:
                continue
            try:
                self.consume_event(*event)
            except Exception as exc:
                with self.lock:
                    self.dropped += 1
                    self.error = f"回放记录写入失败：{type(exc).__name__}: {exc}"
            finally:
                self.queue.task_done()

    def consume_event(self, kind, run_id, value):
        with self.lock:
            if kind == "begin":
                self.rows.clear()
                self.error = None
                self.current = {
                    "id": run_id,
                    "schema": "bodypipeline.replay_trace.v1",
                    "backend": "replay",
                    "state": "RECORDING",
                    "created_at": time.time(),
                    "started_at": None,
                    "count": 0,
                    "last_offset": -1,
                    "partial": False,
                    "prompt": value["path"],
                    "checkpoint": None,
                    "source_path": value["path"],
                    "source_root": value.get("root"),
                    "request_id": value["request_id"],
                    "frames": value.get("frames"),
                    "fps": value.get("fps"),
                    "speed_scale": value.get("speed_scale", 1.0),
                    "source_metadata": value.get("source_metadata"),
                    "joint_names": self.profile["joint_names"],
                    "joint_units": self.profile["joint_units"],
                    "events": [],
                    "invalid_events": 0,
                    "source_dropped": 0,
                    "observer_errors": 0,
                }
                self.runs[run_id] = self.current
                self._save()
                return
            if not self.current or self.current["id"] != run_id:
                self.dropped += 1
                return
            if kind == "end":
                self.current.update(
                    state=self.current["state"]
                    if self.current["state"] == "TRUNCATED"
                    else value["state"],
                    replay_result=value["state"],
                    error=value["error"],
                    ended_at=time.time(),
                    local_dropped=self.dropped,
                )
                self._save()
                return
            if (
                self.current["state"] != "RECORDING"
                or value["seq"] <= self.current["last_offset"]
            ):
                return
            if self.current["count"] >= int(
                self.config.get("max_samples_per_run", 1000000)
            ):
                self.current.update(state="TRUNCATED", end_reason="sample_limit")
                self._save()
                return
            if shutil.disk_usage(self.root).free < int(
                self.config.get("min_free_bytes", 512 * 1024**2)
            ):
                raise OSError("存储空间不足")
            row = dict(value)
            row.update(
                seq=self.current["count"] + 1,
                run_id=run_id,
                source_offset=value["seq"],
                command_id=f"{run_id}:{value['seq']}",
                reference_id=f"frame:{value.get('step')}",
            )
            # Reuse the neutral chart input channel for the source-file reference;
            # UI explicitly labels it as file reference, never policy input.
            row["policy_state"] = row.get("reference_state")
            row["prediction_id"] = row["reference_id"] if row["policy_state"] else None
            if self.current["started_at"] is None:
                self.current["started_at"] = row["t"]
            if row["t"] < self.current.get("last_t", row["t"]):
                raise ValueError("回放采样时间回退")
            with (self.root / run_id / "samples.jsonl").open("a") as stream:
                stream.write(
                    json.dumps(
                        row, ensure_ascii=False, allow_nan=False, separators=(",", ":")
                    )
                    + "\n"
                )
                stream.flush()
                os.fsync(stream.fileno())
            self.rows.append(row)
            self.last_event_at = time.time()
            self.current.update(
                count=row["seq"],
                last_offset=value["seq"],
                last_t=row["t"],
                phase=row.get("phase"),
                source_dropped=self.current["source_dropped"]
                + row.get("source_dropped", 0),
                observer_errors=row.get("observer_errors", 0),
            )
            self._save()

    def status(self):
        value = super().status()
        value.update(
            enabled=self.supported,
            source="回放执行端 · 被动观测",
            dropped=self.dropped,
            capabilities={"replay": self.supported},
        )
        return value

    def close(self):
        self.stopping.set()
        if self.thread:
            self.thread.join(timeout=5)
