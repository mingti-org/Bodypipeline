"""Persistent inference traces, independent from recording/control and UI lifetime."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import threading
import time
from collections import deque

from pipeline.shared.core import DomainError, atomic_json

from .trace_sources.enactive_arx import EnactiveArxJournal, finite, vector


class InferenceTraceService:
    def __init__(self, settings, profile):
        self.config = settings.capture.get("inference_trace") or {}
        self.profile = profile
        self.root = settings.root / "inference-traces"
        self.lock = threading.RLock()
        self.rows = deque(maxlen=3000)
        self.runs = {}
        self.current = None
        self.prediction = None
        self.segment_key = None
        self.error = None
        self.invalid_events = 0
        self.source = None
        self.stopping = threading.Event()
        self.thread = None
        self.last_event_at = None
        if not self.config.get("enabled"):
            return
        self.root.mkdir(parents=True, exist_ok=True)
        for path in self.root.glob("*/run.json"):
            try:
                row = json.loads(path.read_text())
                if re.fullmatch(r"[a-f0-9]{24}", row["id"]):
                    self.runs[row["id"]] = row
            except (OSError, ValueError, KeyError):
                continue
        checkpoint = {}
        try:
            checkpoint = json.loads((self.root / "cursor.json").read_text())
        except (OSError, ValueError):
            pass
        latest = max(
            self.runs.values(), key=lambda row: row["created_at"], default=None
        )
        if latest and (
            checkpoint.get("current") != latest["id"] or not checkpoint.get("source")
        ):
            source = {
                "source_id": latest["source_id"],
                "path": latest["source_path"],
                "generation": latest.get("source_generation", 1),
                "offset": latest.get("source_first_offset", 0),
            }
            checkpoint = {
                "source": source,
                "current": latest["id"],
                "segment_key": self.key(source, latest["control_generation"]),
            }
        try:
            from .trace_sources.enactive_cobot import EnactiveCobotJournal
            source = {"enactive_arx_journal": EnactiveArxJournal,
                      "enactive_cobot_journal": EnactiveCobotJournal}.get(self.config.get("provider"))
            if source is None:
                raise ValueError("Unsupported inference trace source")
            self.source = source(
                self.config, profile, checkpoint.get("source")
            )
            self.segment_key = checkpoint.get("segment_key")
            self.prediction = checkpoint.get("prediction")
            current_id = checkpoint.get("current")
            if current_id in self.runs:
                self.current = self.runs[current_id]
                self._recover_rows()
                if self.rows and self.source.state.get("source_id") == self.current.get(
                    "source_id"
                ):
                    tail = self.rows[-1]
                    if tail.get("source_next_offset", 0) > self.source.state.get(
                        "offset", 0
                    ):
                        self.source.state["offset"] = tail["source_next_offset"]
                        self.prediction = {
                            "state": tail.get("policy_state"),
                            "id": tail.get("prediction_id"),
                            "elapsed_ms": tail.get("policy_ms"),
                            "step": tail.get("policy_step"),
                            "started_at": tail.get(
                                "policy_request_started_at_estimate"
                            ),
                        }
        except (OSError, ValueError, KeyError) as exc:
            self.error = str(exc)

    def _recover_rows(self):
        path = self.root / self.current["id"] / "samples.jsonl"
        self.rows.clear()
        count = 0
        if path.exists():
            # Recover the last complete line; never append after a torn write.
            end = 0
            with path.open("rb") as stream:
                for raw in stream:
                    try:
                        row = json.loads(raw)
                        if not raw.endswith(b"\n"):
                            break
                    except ValueError:
                        break
                    self.rows.append(row)
                    count = row["seq"]
                    end = stream.tell()
            with path.open("r+b") as stream:
                stream.truncate(end)
        self.current["count"] = count
        if self.rows:
            self.current["last_offset"] = self.rows[-1]["source_offset"]

    def start(self):
        if self.source and self.thread is None:
            self.thread = threading.Thread(
                target=self._loop, name="inference-trace-reader", daemon=True
            )
            self.thread.start()

    def _loop(self):
        while not self.stopping.is_set():
            try:
                self.tick()
            except Exception as exc:
                with self.lock:
                    self.error = f"记录源暂不可用：{type(exc).__name__}: {exc}"
            self.stopping.wait(0.1)

    def tick(self):
        if not self.source:
            return
        if shutil.disk_usage(self.root).free < int(
            self.config.get("min_free_bytes", 512 * 1024**2)
        ):
            raise OSError("闭环记录存储空间不足；机器人控制不受影响")
        self.source.poll(self.consume)
        with self.lock:
            self.error = None
            atomic_json(
                self.root / "cursor.json",
                {
                    "source": self.source.state,
                    "current": self.current["id"] if self.current else None,
                    "prediction": self.prediction,
                    "segment_key": self.segment_key,
                },
            )

    @staticmethod
    def key(context, revision):
        return f"{context['source_id']}:{context['generation']}:{revision}"

    def _begin(self, event, context, runtime, partial=False):
        key = self.key(context, event.get("revision"))
        run_id = hashlib.sha256(key.encode()).hexdigest()[:24]
        if self.current and self.current["id"] != run_id:
            self._finish("superseded", event.get("time"))
        self.current = self.runs.get(run_id)
        self.rows.clear()
        if self.current:
            self._recover_rows()
        else:
            self.current = {
                "id": run_id,
                "schema": "bodypipeline.inference_trace.v1",
                "backend": "enactive",
                "state": "RECORDING",
                "created_at": time.time(),
                "started_at": event.get("time"),
                "count": 0,
                "last_offset": -1,
                "partial": partial,
                "prompt": runtime.get("instruction", ""),
                "checkpoint": runtime.get("checkpoint"),
                "source_path": context["path"],
                "source_id": context["source_id"],
                "source_generation": context["generation"],
                "source_first_offset": context["event_offset"],
                "joint_names": self.profile["joint_names"],
                "joint_units": self.profile["joint_units"],
                "control_generation": event.get("revision"),
                "events": [{"kind": "policy_start", "t": event.get("time")}],
                "invalid_events": 0,
            }
            self.runs[run_id] = self.current
            (self.root / run_id).mkdir(exist_ok=True)
        self.segment_key = key
        self.prediction = None
        self._save()

    def _save(self):
        if self.current:
            atomic_json(self.root / self.current["id"] / "run.json", self.current)

    def _finish(self, reason, stamp):
        if self.current and self.current["state"] == "RECORDING":
            self.current.update(state="SAVED", ended_at=stamp, end_reason=reason)
            self.current["events"] = (
                self.current["events"] + [{"kind": reason, "t": stamp}]
            )[-100:]
            self._save()
        self.prediction = None

    def consume(self, event, context, runtime):
        with self.lock:
            kind = event.get("kind")
            if kind == "error":
                self._finish("executor_error", event.get("time"))
                if self.current:
                    self.current.update(
                        state="FAILED",
                        executor_error=str(event.get("error", ""))[:2000],
                    )
                    self._save()
                self.segment_key = None
                return
            if kind == "control":
                if event.get("mode") == "policy" and event.get("action") in {
                    "policy",
                    "dagger_start",
                }:
                    key = self.key(context, event.get("revision"))
                    if key != self.segment_key:
                        self._begin(event, context, runtime)
                else:
                    self._finish(event.get("action", "hold"), event.get("time"))
                    self.segment_key = None
                return
            if kind not in {"student_prediction", "action_executed"}:
                if kind == "invalid":
                    self.invalid_events += 1
                return
            key = self.key(context, event.get("revision"))
            if key != self.segment_key or self.current is None:
                self._begin(event, context, runtime, partial=True)
            if context["event_offset"] <= self.current["last_offset"]:
                return
            if self.current["state"] != "RECORDING":
                return
            if kind == "student_prediction":
                values = vector(
                    event.get("input_proprio_state"), len(self.profile["joint_names"])
                )
                elapsed = event.get("request_elapsed_s")
                stamp = event.get("time")
                self.prediction = {
                    "state": values,
                    "step": event.get("step"),
                    "id": f"prediction:{context['event_offset']}",
                    "elapsed_ms": elapsed * 1000
                    if finite(elapsed) and elapsed >= 0
                    else None,
                    "started_at": stamp - elapsed
                    if finite(stamp) and finite(elapsed)
                    else None,
                }
                return
            try:
                sample = self.source.sample(event, self.prediction)
            except (ValueError, TypeError, KeyError):
                self.invalid_events += 1
                self.current["invalid_events"] += 1
                self._save()
                return
            if self.current["count"] >= int(
                self.config.get("max_samples_per_run", 1000000)
            ):
                self.current.update(state="TRUNCATED", end_reason="sample_limit")
                self._save()
                return
            if sample["t"] < self.current.get("last_t", sample["t"]):
                self.invalid_events += 1
                self.current["invalid_events"] += 1
                self._save()
                return
            sample.update(
                seq=self.current["count"] + 1,
                run_id=self.current["id"],
                source_offset=context["event_offset"],
                source_next_offset=context["next_offset"],
                command_id=f"command:{context['event_offset']}",
            )
            # Journal first, metadata second. On restart the journal recovers
            # sequence/offset, making replay of an older cursor idempotent.
            path = self.root / self.current["id"] / "samples.jsonl"
            with path.open("a", encoding="utf-8") as stream:
                stream.write(
                    json.dumps(
                        sample,
                        ensure_ascii=False,
                        allow_nan=False,
                        separators=(",", ":"),
                    )
                    + "\n"
                )
                stream.flush()
                os.fsync(stream.fileno())
            self.rows.append(sample)
            self.last_event_at = time.time()
            self.current.update(
                count=sample["seq"],
                last_offset=context["event_offset"],
                last_t=sample["t"],
            )
            self._save()

    def status(self):
        with self.lock:
            return {
                "enabled": bool(self.source),
                "error": self.error,
                "invalid_events": self.invalid_events,
                "current": dict(self.current) if self.current else None,
                "last_event_at": self.last_event_at,
                "source": "Enactive 执行日志 · 只读",
                "capabilities": {
                    "enactive": bool(self.source),
                    "phyai": False,
                    "rlt": False,
                },
                "runs": [
                    dict(row)
                    for row in sorted(
                        self.runs.values(), key=lambda r: r["created_at"], reverse=True
                    )[:100]
                ],
            }

    def run(self, run_id):
        if not re.fullmatch(r"[a-f0-9]{24}", run_id) or run_id not in self.runs:
            raise DomainError("推理记录不存在", 404)
        return self.runs[run_id]

    def samples(self, run_id, after=0, limit=1000):
        with self.lock:
            meta = self.run(run_id)
            after = max(0, int(after))
            limit = max(1, min(int(limit), 3000))
            if (
                self.current
                and self.current["id"] == run_id
                and self.rows
                and after >= self.rows[0]["seq"] - 1
            ):
                rows = [r for r in self.rows if r["seq"] > after][:limit]
            else:
                rows = []
                path = self.root / run_id / "samples.jsonl"
                if path.exists():
                    with path.open() as stream:
                        for raw in stream:
                            try:
                                row = json.loads(raw)
                            except ValueError:
                                break
                            if row["seq"] > after:
                                rows.append(row)
                                if len(rows) >= limit:
                                    break
            return {
                "run": dict(meta),
                "samples": rows,
                "next": rows[-1]["seq"] if rows else after,
                "has_more": bool(rows and rows[-1]["seq"] < meta["count"]),
            }

    def overview(self, run_id, limit=2000):
        with self.lock:
            meta = dict(self.run(run_id))
        # Keep each bucket's first sample and maximum-error sample. Original
        # samples stay on disk and are available by sequence for exact inspection.
        stride = max(1, (meta["count"] + limit // 2 - 1) // (limit // 2))
        rows, first, worst = [], None, None
        path = self.root / run_id / "samples.jsonl"

        def score(row):
            return max((abs(v) for v in row["error"] if v is not None), default=0)

        if path.exists():
            with path.open() as stream:
                for raw in stream:
                    try:
                        row = json.loads(raw)
                    except ValueError:
                        break
                    if row["seq"] > meta["count"]:
                        break
                    if (
                        first is not None
                        and (row["seq"] - 1) // stride != (first["seq"] - 1) // stride
                    ):
                        rows.extend(
                            [first]
                            if first["seq"] == worst["seq"]
                            else sorted([first, worst], key=lambda r: r["seq"])
                        )
                        first = worst = None
                    if first is None:
                        first = worst = row
                    elif score(row) > score(worst):
                        worst = row
                if first:
                    rows.extend(
                        [first]
                        if first["seq"] == worst["seq"]
                        else sorted([first, worst], key=lambda r: r["seq"])
                    )
                    if rows[-1]["seq"] != row["seq"]:
                        rows.append(row)
        return {"run": meta, "samples": rows, "decimated": stride > 1, "stride": stride}

    def export(self, run_id):
        with self.lock:
            meta = dict(self.run(run_id))
            # Snapshot the byte count so a running download is finite.
            path = self.root / run_id / "samples.jsonl"
            size = path.stat().st_size if path.exists() else 0
        yield json.dumps({"kind": "manifest", **meta}, ensure_ascii=False) + "\n"
        if size:
            with path.open("rb") as stream:
                while size:
                    chunk = stream.read(min(size, 65536))
                    if not chunk:
                        break
                    size -= len(chunk)
                    yield chunk

    def close(self):
        self.stopping.set()
        if self.thread:
            self.thread.join(timeout=5)
        if self.source:
            self.source.close()
