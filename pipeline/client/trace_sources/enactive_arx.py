"""Tail the existing Enactive ARX executor journal without modifying its loop.

Only GET /state and local file reads are used. Report timestamps are host
monotonic receipt times, not proof of physical target arrival.
"""

from __future__ import annotations

import hashlib
import json
import math
import time
from pathlib import Path

import httpx


def finite(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def vector(value, size):
    return (
        list(value)
        if isinstance(value, list)
        and len(value) == size
        and all(finite(v) for v in value)
        else None
    )


class EnactiveArxJournal:
    def __init__(self, config, profile, state=None):
        self._validate_profile(profile)
        self._init_source(config, state)

    def _validate_profile(self, profile):
        expected = [
            f"{arm}_joint_{i}" if i < 7 else f"{arm}_gripper"
            for arm in ("left", "right")
            for i in range(1, 8)
        ]
        if (
            profile.get("robot_type") not in {"ARX_X5", "arx_x5"}
            or profile.get("joint_names") != expected
        ):
            raise ValueError(
                "Enactive ARX trace source does not match active robot Profile"
            )
        if profile.get("joint_units") != ["rad"] * 14:
            raise ValueError("ARX trace requires raw-radian joint units")
    def _init_source(self, config, state):
        self.config = config
        self.roots = [
            Path(p).expanduser().resolve() for p in config.get("allowed_roots", [])
        ]
        self.http = httpx.Client(timeout=1, trust_env=False)
        self.next_discovery = 0
        self.path = None
        self.state = state or {}
        self.initialized = bool(state)
        self.error = None
        self.runtime = {}

    def discover(self):
        response = self.http.get(self.config["dashboard_url"].rstrip("/") + "/state")
        response.raise_for_status()
        runtime = response.json()
        path = (Path(runtime["output"]).expanduser() / "events.jsonl").resolve()
        if not any(path.is_relative_to(root) for root in self.roots):
            raise ValueError("Executor journal is outside configured allowed_roots")
        stat = path.stat()
        identity = hashlib.sha256(
            f"{path}:{stat.st_dev}:{stat.st_ino}".encode()
        ).hexdigest()[:24]
        changed = identity != self.state.get("source_id")
        truncated = not changed and stat.st_size < self.state.get("offset", 0)
        if changed or truncated:
            # The first attachment skips historical events. Later root changes
            # are consumed from their start, even if the run already finished.
            offset = stat.st_size if not self.initialized else 0
            generation = int(self.state.get("generation", 0)) + 1
            self.state = {
                "source_id": identity,
                "offset": offset,
                "generation": generation,
                "path": str(path),
                "attached_mid_run": offset > 0,
            }
            self.initialized = True
        self.path = path
        self.runtime = {
            k: runtime.get(k)
            for k in (
                "instruction",
                "checkpoint",
                "episode_id",
                "mode",
                "running",
                "rlt_leased",
            )
        }
        return changed or truncated

    def poll(self, consume):
        # Drain the previous root before discovering a newly rotated session.
        if self.path is not None:
            self.read(consume)
        if time.monotonic() >= self.next_discovery:
            self.next_discovery = time.monotonic() + 1
            self.discover()
        if self.path is not None:
            self.read(consume)

    def read(self, consume):
        with self.path.open("rb") as stream:
            stream.seek(self.state.get("offset", 0))
            for _ in range(256):
                offset = stream.tell()
                raw = stream.readline(1024 * 1024 + 1)
                if not raw or not raw.endswith(b"\n"):
                    if len(raw) > 1024 * 1024:
                        raise ValueError("Oversized executor trace event")
                    break  # An in-flight write will be retried at the same offset.
                try:
                    event = json.loads(raw)
                    if not isinstance(event, dict):
                        raise ValueError("Trace event is not an object")
                except (ValueError, UnicodeError):
                    event = {"kind": "invalid", "time": None}
                consume(
                    event,
                    {
                        **self.state,
                        "event_offset": offset,
                        "next_offset": stream.tell(),
                    },
                    self.runtime,
                )
                self.state["offset"] = stream.tell()

    def close(self):
        self.http.close()

    @staticmethod
    def sample(event, prediction):
        execution = event.get("execution") or {}
        if not isinstance(execution, dict):
            raise ValueError("Invalid execution receipt")
        target = vector(execution.get("last_joint_target"), 14)
        start, end = execution.get("started_at"), execution.get("completed_at")
        if (
            execution.get("executed_steps") != 1
            or target is None
            or not finite(start)
            or not finite(end)
            or end < start
        ):
            raise ValueError("Incomplete execution receipt")
        if vector(event.get("target"), 14) != target:
            raise ValueError("Executed endpoint disagrees with recorded target")
        records = [
            r
            for r in execution.get("feedback_trace", [])
            if isinstance(r, dict) and r.get("target_index") == 1
        ]
        feedback = records[-1] if records else {}
        measured = vector(feedback.get("positions"), 14)
        times = feedback.get("timestamps") or {}
        if not isinstance(times, dict):
            times = {}
        times = {
            arm: stamp
            for arm, stamp in times.items()
            if arm in {"left", "right"} and finite(stamp)
        }
        valid = {}
        for arm in ("left", "right"):
            stamp = times.get(arm)
            valid[arm] = finite(stamp) and start < stamp <= end and end - stamp <= 0.5
        positions = [
            value if valid["left" if i < 7 else "right"] else None
            for i, value in enumerate(measured or [None] * 14)
        ]
        error = [
            actual - command if actual is not None else None
            for actual, command in zip(positions, target)
        ]
        valid_times = [times[arm] for arm in valid if valid[arm]]
        policy = prediction or {}
        return {
            "step": event.get("step"),
            "control_generation": event.get("revision"),
            "t": end,
            "command_started_at": start,
            "command_completed_at": end,
            "command_state": target,
            "command_start": vector(execution.get("command_start"), 14),
            "published_commands": execution.get("published_commands"),
            "measured_state": positions,
            "raw_measured_state": measured,
            "error": error,
            "feedback_timestamps": times,
            "feedback_valid": valid,
            "feedback_age_ms": (end - min(valid_times)) * 1000 if valid_times else None,
            "execution_ms": (end - start) * 1000,
            "arrival_latency_ms": None,
            "policy_state": policy.get("state"),
            "prediction_id": policy.get("id"),
            "policy_ms": policy.get("elapsed_ms"),
            "policy_step": policy.get("step"),
            "policy_input_timestamp": None,
            "policy_request_started_at_estimate": policy.get("started_at"),
            "trajectory_id": None,
            "sample_id": ":".join(str(times.get(arm)) for arm in ("left", "right")),
            "owner": "policy",
            "command_semantics": "executed_interpolation_endpoint",
            "clock": "executor_host_monotonic",
            "feedback_clock": "host_receipt_monotonic",
        }
