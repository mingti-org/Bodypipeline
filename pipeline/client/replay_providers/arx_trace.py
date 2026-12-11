"""Passive bounded telemetry for ARX resident replay; never publishes commands."""

import math
from collections import deque


def valid_vector(value, n=14):
    try:
        result = [float(v) for v in value]
    except (TypeError, ValueError):
        return None
    return (
        result if len(result) == n and all(math.isfinite(v) for v in result) else None
    )


class ArxReplayTrace:
    def __init__(self):
        self.commands = deque(maxlen=512)
        self.rows = deque(maxlen=256)
        self.sequence = 0
        self.last_sample = None
        self.last_recorded = -math.inf
        self.errors = 0

    def observe(self, target, measured, fresh, timestamps, sent_at, phase, frame):
        """Called after a successful publish. Feedback was read before publish.

        Each arm is compared with the most recent command published BEFORE its
        feedback receipt. This is timestamp alignment, not an arrival receipt.
        """
        target = valid_vector(target)
        if target is None:
            return
        self.commands.append((sent_at, target))
        # Keep full publication history for matching, render/save at up to 30 Hz.
        if sent_at - self.last_recorded < 1 / 30:
            return
        measured = valid_vector(measured)
        stamps = valid_vector(timestamps, 2)
        if stamps is None:
            stamps = [None, None]
        sample_id = str(stamps)
        if sample_id == self.last_sample and fresh:
            return
        command, positions, command_times, valid = [], [], [], {}
        for side, arm in enumerate(("left", "right")):
            stamp = stamps[side]
            match = next(
                (
                    (at, q)
                    for at, q in reversed(self.commands)
                    if stamp is not None and at <= stamp
                ),
                None,
            )
            ok = bool(
                fresh
                and measured is not None
                and stamp is not None
                and 0 <= sent_at - stamp <= 0.5
                and match
                and stamp - match[0] <= 0.5
            )
            valid[arm] = ok
            indices = slice(side * 7, side * 7 + 7)
            # Before the first command's feedback, show missing instead of a
            # fictional zero pose or a target sent after this feedback.
            command.extend(match[1][indices] if ok else [None] * 7)
            positions.extend(measured[indices] if ok else [None] * 7)
            command_times.append(match[0] if ok else None)
        self.sequence += 1
        self.last_sample = sample_id
        self.last_recorded = sent_at
        self.rows.append(
            {
                "seq": self.sequence,
                "t": sent_at,
                "step": frame,
                "phase": phase,
                "command_state": command,
                "measured_state": positions,
                "raw_measured_state": measured,
                "published_state": target,
                "error": [
                    a - b if a is not None and b is not None else None
                    for a, b in zip(positions, command)
                ],
                "feedback_timestamps": dict(zip(("left", "right"), stamps)),
                "command_timestamps": dict(zip(("left", "right"), command_times)),
                "feedback_valid": valid,
                "sample_id": sample_id,
                "feedback_age_ms": max(
                    (sent_at - s for s in stamps if s is not None), default=0
                )
                * 1000
                if any(valid.values())
                else None,
                "execution_ms": None,
                "arrival_latency_ms": None,
                "command_semantics": "last_published_before_each_arm_feedback_receipt",
                "clock": "replay_host_monotonic",
                "feedback_clock": "host_receipt_monotonic",
                "owner": "replay",
                "policy_state": None,
                "policy_ms": None,
                "prediction_id": None,
                "trajectory_id": None,
            }
        )

    def snapshot(self):
        return {
            "samples": list(self.rows),
            "errors": self.errors,
            "capacity": self.rows.maxlen,
        }


def decode_trace(line):
    """Provider-owned validation of the optional subprocess telemetry contract."""
    import json

    if not line.startswith("ARX_TRACE "):
        return None
    if len(line) > 16384:
        raise ValueError("Replay trace event too large")
    row = json.loads(line[len("ARX_TRACE ") :])
    if not isinstance(row, dict) or type(row.get("seq")) is not int or row["seq"] < 1:
        raise ValueError("Invalid replay telemetry sequence")
    if not isinstance(row.get("t"), (int, float)) or not math.isfinite(row["t"]):
        raise ValueError("Invalid replay telemetry timestamp")
    for field in ("command_state", "measured_state", "error"):
        values = row.get(field)
        if (
            not isinstance(values, list)
            or len(values) != 14
            or any(
                v is not None and (type(v) not in (int, float) or not math.isfinite(v))
                for v in values
            )
        ):
            raise ValueError("Invalid replay telemetry vector")
    # Validate every number before a generic journal serializes it.
    json.dumps(row, allow_nan=False)
    return row
