"""Persistent task-level recording, independent of correction capture leases."""

from __future__ import annotations

import json
import re
import shutil
import threading
import time
import uuid
from copy import deepcopy

from pipeline.shared.collections import dataset_name
from pipeline.shared.core import DomainError, atomic_json, digest

from .rollout_providers import create_provider

ACTIVE = {"PREPARING", "RECORDING", "STOPPING", "RECOVERY_REQUIRED"}


class RolloutService:
    def __init__(self, settings, profile, inference):
        self.config = dict(settings.capture.get("rollout", {}))
        trace = settings.capture.get("inference_trace") or {}
        if "journal" not in self.config and trace.get("dashboard_url") and trace.get("allowed_roots"):
            self.config["journal"] = {
                key: trace[key] for key in ("dashboard_url", "allowed_roots")
            }
        self.config["ros_queue_depth"] = settings.capture.get("raw_ros_queue_depth", 128)
        self.enabled = bool(self.config.get("enabled", False))
        self.profile, self.inference = profile, inference
        self.root = settings.root / "rollouts"
        self.lock = threading.RLock()
        self.current = None
        self.provider = None
        self.rows = {}
        self.offset = 0
        self.error = None
        self.auto_record = True
        self.output = None
        self.stop_execution = None
        self.publication = None
        if not self.enabled:
            return
        self.root.mkdir(parents=True, exist_ok=True)
        try:
            saved = json.loads((self.root / "settings.json").read_text())
            self.auto_record = saved["auto_record"] is True
            self.output = saved.get("output")
        except FileNotFoundError:
            pass
        for path in self.root.glob("*/manifest.json"):
            try:
                row = json.loads(path.read_text())
                if row["state"] in ACTIVE:
                    # A restart never fabricates continuity or resumes robot motion.
                    (path.parent / "STOP").touch()
                    row.update(state="INTERRUPTED", end_reason="client_restart",
                               ended_at=time.time(), complete=False)
                    atomic_json(path, row)
                self.rows[row["id"]] = row
            except (OSError, ValueError, KeyError):
                self.error = "有 Rollout manifest 无法读取，请检查原始记录"

    def _save(self, row):
        atomic_json(self.root / row["id"] / "manifest.json", row)
        self.rows[row["id"]] = row

    def require_idle(self):
        if self.current:
            raise DomainError("当前 Rollout 尚未结束，请先点击“结束本轮并保存”。", 409)

    def settings(self, enabled):
        with self.lock:
            self.require_idle()
            if not self.enabled:
                raise DomainError("Rollout 录制尚未配置", 409)
            self.auto_record = enabled
            self._save_settings()
            return self.snapshot()

    def _save_settings(self):
        atomic_json(self.root / "settings.json", {"auto_record": self.auto_record, "output": self.output})

    def generate_path(self, task_name):
        with self.lock:
            self.require_idle()
            if not self.enabled or not self.publication or not self.publication.enabled:
                raise DomainError("Rollout 自动归档尚未配置", 409)
            output = self.publication.generate_output(task_name)
            self.output = output
            self._save_settings()
            return self.snapshot()

    def get(self, episode_id):
        if not re.fullmatch(r"[a-f0-9]{32}", episode_id) or episode_id not in self.rows:
            raise DomainError("Rollout 不存在", 404)
        return self.rows[episode_id]

    def snapshot(self):
        with self.lock:
            snapshot = deepcopy({"enabled": self.enabled, "auto_record": self.auto_record, "output": self.output,
                    "current": self.current, "error": self.error,
                    "episodes": sorted(self.rows.values(), key=lambda x: x["created_at"], reverse=True)[:100]})
        return self.publication.decorate(snapshot) if self.publication else snapshot

    def _append(self, kind, body):
        if not self.current:
            return
        with (self.root / self.current["id"] / "events.jsonl").open("a") as stream:
            stream.write(json.dumps({"kind": kind, "time": time.time(),
                                     "monotonic": time.monotonic(), **body}, ensure_ascii=False) + "\n")

    def _segment(self, kind, stamp, source, revision=None):
        row = self.current
        segments = row["segments"]
        if segments and stamp < segments[-1]["started_monotonic"]:
            return
        if segments and segments[-1]["mode"] == kind:
            return
        if segments:
            segments[-1]["ended_monotonic"] = stamp
        segments.append({"id": len(segments) + 1, "mode": kind,
                         "started_monotonic": stamp, "ended_monotonic": None,
                         "boundary_source": source, "control_revision": revision,
                         "training_excluded": kind in {"hold", "transition", "unknown"}})
        row["takeovers"] = sum(s["mode"] == "human" for s in segments)
        row["assisted"] = row["takeovers"] > 0

    def _read_controls(self, *, drain=False):
        if not self.current:
            return
        path = self.root / self.current["id"] / "executor-events.jsonl"
        if not path.exists():
            return
        with path.open("rb") as stream:
            stream.seek(self.offset)
            remaining = None if drain else 4096
            while remaining is None or remaining > 0:
                if remaining is not None:
                    remaining -= 1
                raw = stream.readline(2 * 1024**2)
                if not raw or not raw.endswith(b"\n"):
                    break
                self.offset = stream.tell()
                item = json.loads(raw)
                event = item["event"]
                stamp = event.get("time")
                if not isinstance(stamp, (float, int)) or stamp < self.current["started_monotonic"]:
                    continue
                if event.get("kind") == "control":
                    if event.get("action") == "discard":
                        for segment in reversed(self.current["segments"]):
                            if segment["mode"] == "human":
                                segment.update(training_excluded=True, exclusion_reason="dagger_discard")
                                break
                    self._segment(event.get("mode", "unknown"), stamp,
                                  "executor_control_applied", event.get("revision"))

    def begin(self, body, backend, operation):
        if not self.enabled:
            raise DomainError("Rollout 录制尚未配置", 409)
        if self.publication and self.publication.enabled and len(body["prompt"]) > 2000:
            raise DomainError("Rollout 自动转换上传沿用采集协议，任务指令不能超过 2000 字符。", 400)
        request = {k: body.get(k) for k in ("checkpoint_path", "prompt", "execution_horizon")}
        # The operator may name the dataset when starting; it is fixed for the
        # whole task and decides the published dataset name.
        requested = str(body.get("dataset_name") or "").strip()
        request["dataset_name"] = dataset_name(requested) if requested else None
        if operation != "dagger":
            previous = next((r for r in self.rows.values() if r.get("start_request_id") == body["request_id"]
                             or body["request_id"] in r.get("execution_requests", [])), None)
            output = (previous or self.current).get("output") if previous or self.current else self.output
            if body.get("rollout_path") is not None and body["rollout_path"] != (output or {}).get("data_path"):
                raise DomainError("Rollout 保存路径已变化，请重新生成或刷新后重试", 409)
            if output:
                self.publication.output_directory(output)
                request["output"] = deepcopy(output)
                request["dataset_name"] = output["dataset_name"]
        request.update(backend=backend, operation=operation)
        inference_status = self.inference.status()
        rtc = inference_status.get("inference_rtc") or {}
        request["inference_rtc"] = bool(rtc.get("inference_enabled", rtc.get("enabled")))
        request["training_rtc"] = bool(rtc.get("training_enabled"))
        request["rtc_mode"] = rtc.get("mode", "inference_guidance" if request["inference_rtc"] else "off")
        fingerprint = digest(request)
        for row in self.rows.values():
            if row.get("start_request_id") == body["request_id"] or body["request_id"] in row.get("execution_requests", []):
                if row["request_hash"] != fingerprint:
                    raise DomainError("同一开始请求不能更改 Rollout 参数", 409)
                return row, False
        if self.current:
            if self.current.get("discard_requested"):
                raise DomainError("本轮已请求丢弃，请先确认结束，不能继续执行。", 409)
            # A paused ordinary run resumes its existing task; never silently split.
            if any(self.current.get(k) != request.get(k) for k in request):
                raise DomainError("当前 Rollout 配置已固定，请先结束本轮再修改。", 409)
            if self.current["state"] != "RECORDING":
                raise DomainError("当前 Rollout 尚未恢复，请先结束本轮", 409)
            return self.current, False
        if operation == "dagger" and rtc.get("enabled") and rtc.get("dagger_supported") is not True:
            raise DomainError("当前执行器尚未报告 DAgger 与 RTC 联用能力。", 409)
        directory = self.root / uuid.uuid4().hex
        directory.mkdir()
        if shutil.disk_usage(directory).free < self.config.get("min_free_bytes", 5 * 1024**3):
            raise DomainError("磁盘剩余空间不足，未开始推理", 409)
        row = {"id": directory.name, "schema": "bodypipeline_rollout_v1", **request,
               "state": "PREPARING", "created_at": time.time(), "started_at": time.time(),
               "started_monotonic": time.monotonic(), "start_request_id": body["request_id"],
               "request_hash": fingerprint, "result": "unknown", "complete": False,
               "segments": [], "takeovers": 0, "assisted": False,
               "profile": self.profile, "profile_hash": digest(self.profile),
               "path": str(directory), "frames": 0, "counts": {},
               "action_coverage": "pending", "teacher_action_coverage": "measured_states_only",
               "upload_state": "LOCAL_ONLY", "duration_s": 0,
               "execution_provider": inference_status.get("execution_provider")}
        self.current = row
        self.offset = 0
        self._segment("transition", row["started_monotonic"], "recorder_start")
        self._save(row)
        try:
            self.provider = create_provider(
                self.config, self.profile,
                **({"capture": self.inference.capture} if self.config.get("provider") == "cobot_bridge" else {}),
            )
            status = self.provider.start(directory, row)
            row.update(state="RECORDING", recorder=status,
                       action_coverage=status.get("action_coverage", "unavailable"))
            self._save(row)
            return row, True
        except Exception as exc:
            if self.provider:
                try:
                    self.provider.stop()
                except Exception:
                    pass
            row.update(state="FAILED", error=str(exc), end_reason="recording_start_failed", ended_at=time.time())
            self._save(row)
            self.current = self.provider = None
            raise

    def execute(self, body, backend, operation, invoke):
        with self.lock:
            record = body.pop("record_rollout", None)
            if operation == "dagger":
                # A DAgger session is published as one whole-session episode
                # (policy, takeover and pauses). It cannot depend on the
                # Rollout auto-record toggle or the operator would lose the
                # policy half of the trajectory, so refuse to start without a
                # configured recorder instead of silently dropping data.
                if not self.enabled:
                    raise DomainError(
                        "DAgger 整段录制尚未启用；请先启用 Rollout 录制（capture.rollout.enabled）。", 409)
                record = True
            elif record is None:
                record = self.enabled and self.auto_record
            if not record and not self.current:
                body.pop("rollout_path", None)
                return invoke(body)
            # Existing task always continues recording even from an older browser.
            existing_request = next((r for r in self.rows.values() if r.get("start_request_id") == body["request_id"] or body["request_id"] in r.get("execution_requests", [])), None)
            row, _ = self.begin(body, backend, operation)
            body.pop("rollout_path", None)
            body["dataset_name"] = row["dataset_name"]
            if existing_request:
                # Never repeat a start after a response was lost, even if already saved.
                return {**self.inference.status(), "rollout": row,
                        "message": "该开始请求已处理，未重复启动。"}
            self._append("execution_requested", {"request_id": body["request_id"], "operation": operation})
            row.setdefault("execution_requests", []).append(body["request_id"])
            self._save(row)
            try:
                result = invoke(body)
                row["execution_accepted"] = True
                row["session_id"] = result.get("session_id")
                row["dagger_session_id"] = result.get("dagger", {}).get("session_id")
                if result.get("dagger_start_revision") is not None:
                    row["dagger_start_revision"] = result["dagger_start_revision"]
                self.observe(result)
                self._save(row)
                return {**result, "rollout": row}
            except Exception as exc:
                # HTTP failure does not prove the robot stayed idle. Keep the data
                # and recorder alive until an acknowledged stop resolves ambiguity.
                row.update(execution_error=str(exc), execution_uncertain=True)
                self._append("execution_request_failed", {"error": str(exc)})
                self._save(row)
                raise

    def observe(self, status):
        if not self.current:
            return
        self._read_controls()
        for field in ('execution_provider', 'compute_engine'):
            if status.get(field):
                self.current[field] = status[field]
        training = status.get("rl_training") or {}
        legacy_phyai = self.current["backend"] == "phyai" and status.get('execution_provider') != 'enactive'
        if legacy_phyai or status.get("rlt_session_active"):
            mode = ("human" if training.get("human_control") else "policy"
                    if status.get("inference_active") or training.get("running") else "hold")
            if status.get("preparing"):
                mode = "transition"
            self._segment(mode, time.monotonic(), "sampled_status_not_exact_boundary")
            self.current["action_coverage"] = "unavailable" if legacy_phyai else "partial_rlt"
        elif self.current.get("operation") == "dagger":
            # Whole-session DAgger reports the executor's control mode instead of
            # writing control events into the Rollout directory, so the boundary
            # is sampled with the same honest source label.
            dagger = status.get("dagger") or {}
            mode = dagger.get("mode") if dagger.get("mode") in {"human", "policy", "hold"} else "unknown"
            if status.get("preparing"):
                mode = "transition"
            self._segment(mode, time.monotonic(), "sampled_status_not_exact_boundary")
        self.current["execution_status"] = {
            k: status.get(k) for k in ("inference_active", "dagger_active", "stage2_active", "preparing", "connected")}

    def exclude_last_human(self, reason):
        """Keep the frames but exclude the latest human segment from training."""
        with self.lock:
            row = self.current
            # Only an open, human-owned last segment can be attributed to the
            # correction the operator just discarded. Anything else is ambiguous.
            if not row or not row["segments"] or row["segments"][-1]["mode"] != "human":
                return
            segment = row["segments"][-1]
            if not segment["training_excluded"]:
                segment.update(training_excluded=True, exclusion_reason=reason)
                self._save(row)

    def tick(self):
        with self.lock:
            if not self.current or not self.provider:
                return
            row = self.current
            try:
                status = self.provider.status()
            except Exception as exc:
                status = {"state": "FAILED", "error": str(exc)}
            row.update(recorder=status, counts=status.get("counts", {}), frames=status.get("frames", 0),
                       duration_s=max(0, time.time() - row["started_at"]))
            try:
                self.observe(self.inference.status())
            except Exception as exc:
                row["execution_status_error"] = str(exc)
            if status.get("state") == "FAILED" and row["state"] == "RECORDING":
                self._recording_failed(status.get("error"))
            else:
                try:
                    self._save(row)
                except OSError as exc:
                    if row["state"] == "RECORDING":
                        self._recording_failed(str(exc))
                    else:
                        self.error = str(exc)

    def _recording_failed(self, error):
        row = self.current
        row.update(state="RECOVERY_REQUIRED", error=error, complete=False)
        # A full disk must not prevent the independent stop request.
        try:
            self._save(row)
        except OSError as exc:
            self.error = str(exc)
        try:
            self.stop_execution(row["backend"])
            row["stop_confirmed"] = True
        except Exception as exc:
            row["stop_error"] = str(exc)
        try:
            self._save(row)
        except OSError as exc:
            self.error = str(exc)

    def request_discard(self, episode_id):
        """Durably cancel publication independently of executor availability."""
        with self.lock:
            row = self.get(episode_id)
            if row["state"] != "DISCARDED" and (self.current is not row or row.get("operation") != "dagger"):
                raise DomainError("只能丢弃当前 DAgger 整段录制", 409)
            row.update(discard_requested=True, discard_requested_at=row.get("discard_requested_at") or time.time(),
                       upload_state="CANCELLED", conversion_state="CANCELLED", result="aborted")
            self._save(row)
            if self.publication and callable(getattr(self.publication, "cancel", None)):
                self.publication.cancel(episode_id)
            return row

    def discard(self, episode_id, finish):
        """Persist the no-publication decision BEFORE asking the executor to finish."""
        with self.lock:
            row = self.get(episode_id)
            if row["state"] == "DISCARDED":
                return row
            if self.current is not row or row.get("operation") != "dagger":
                raise DomainError("只能丢弃当前 DAgger 整段录制", 409)
            self.request_discard(episode_id)
            try:
                finish()
                return self.end(episode_id, "aborted", reason="dagger_discarded")
            except Exception as exc:
                # Keep the recorder attached until execution is acknowledged idle.
                # A retry or restart must never turn this intent into an upload.
                row.update(state="RECOVERY_REQUIRED", error=str(exc))
                self._save(row)
                raise

    def end(self, episode_id, result="unknown", *, reason="operator_finished", feedback_ack=False):
        with self.lock:
            row = self.get(episode_id)
            if row["state"] not in ACTIVE:
                return row
            if self.current is not row:
                raise DomainError("当前录制归属不匹配", 409)
            # Stop acknowledgement must precede detaching the raw observation stream.
            if not feedback_ack:
                self.stop_execution(row["backend"])
            row.update(state="STOPPING", stop_confirmed=not feedback_ack,
                       end_boundary="training_feedback_ack" if feedback_ack else "executor_quiesce_ack")
            self._save(row)
            try:
                status = self.provider.stop()
                self._read_controls(drain=True)
            except Exception as exc:
                row.update(state="RECOVERY_REQUIRED", error=str(exc))
                self._save(row)
                raise
            end = time.monotonic()
            if row["segments"]:
                row["segments"][-1]["ended_monotonic"] = end
            complete = status.get("state") == "SAVED" and not status.get("error")
            discarded = bool(row.get("discard_requested"))
            row.update(state="DISCARDED" if discarded else "SAVED" if complete else "INTERRUPTED", complete=complete,
                       result=result, end_reason=reason, ended_at=time.time(),
                       duration_s=max(0, end - row["started_monotonic"]), recorder=status,
                       counts=status.get("counts", {}), frames=status.get("frames", 0),
                       action_complete=False, error=status.get("error"))
            if discarded:
                row.update(result="aborted", end_reason="dagger_discarded",
                           upload_state="CANCELLED", conversion_state="CANCELLED")
            elif complete and self.publication and self.publication.enabled:
                row.update(conversion_state="QUEUED", upload_state="WAITING_FOR_CONVERSION")
            self._save(row)
            self.current = self.provider = None
            return row

    def label(self, episode_id, result):
        with self.lock:
            row = self.get(episode_id)
            if row["state"] in ACTIVE:
                raise DomainError("请先结束本轮再标注结果", 409)
            row.update(result=result, labelled_at=time.time())
            self._save(row)
            return row

    def close(self):
        with self.lock:
            if self.current and self.provider:
                # Service shutdown must never submit a new movement command.
                try:
                    self.provider.stop()
                    self._read_controls()
                finally:
                    self.current.update(state="INTERRUPTED", complete=False,
                                        end_reason="client_shutdown", ended_at=time.time())
                    self._save(self.current)

    def download(self, episode_id):
        row = self.get(episode_id)
        if row["state"] in ACTIVE:
            raise DomainError("请先结束录制再下载", 409)
        status_path = self.root / episode_id / "worker-status.json"
        if status_path.exists():
            status = json.loads(status_path.read_text())
            if status.get("state") in {"PREPARING", "RECORDING"} and time.time() - status.get("updated_at", 0) < 5:
                raise DomainError("中断的录制器正在封存，请稍后下载", 409)
        return self.root / episode_id
