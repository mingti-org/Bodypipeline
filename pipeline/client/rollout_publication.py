"""Publish one full rollout through the existing capture/HDF5/upload lifecycle."""
from __future__ import annotations

import errno
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from pipeline.shared.core import DomainError, atomic_json, digest, fsync_dir

from .adapters.registry import get_capture_backend
from .rollout_providers import create_provider


class RolloutPublicationService:
    def __init__(self, settings, capture, rollouts):
        self.settings, self.capture, self.rollouts = settings, capture, rollouts
        self.enabled = rollouts.enabled and rollouts.config.get("publish_hdf5", True)
        self.closed = threading.Event()
        self.thread = None
        self.process = None
        self.job = None
        self.log = None
        rollouts.publication = self
        capture.conversion_retry_handlers["rollout"] = lambda row: self.retry(row["source_episode_id"])

    def update(self, episode_id, **changes):
        with self.rollouts.lock:
            row = self.rollouts.get(episode_id)
            row.update(changes)
            if row.get("discard_requested") or row["state"] == "DISCARDED":
                row.update(upload_state="CANCELLED", conversion_state="CANCELLED")
            self.rollouts._save(row)
            return deepcopy(row)

    def cancel(self, episode_id):
        """Mirror the durable Rollout decision into the uploader's own record."""
        with self.rollouts.lock:
            episode = self.rollouts.get(episode_id)
            if not episode.get("capture_id"):
                return
            with self.capture.lock:
                row = self.capture.store.get("capture", episode["capture_id"])
                if not (row.get("discard_requested") and row.get("upload_state") == "CANCELLED"
                        and row.get("conversion_state") == "CANCELLED"):
                    row.update(discard_requested=True, upload_state="CANCELLED", conversion_state="CANCELLED")
                    self.capture.save(row)
            uploader = getattr(self.capture, "uploader", None)
            if uploader:
                uploader.request_cancel(row["id"])

    def decorate(self, snapshot):
        snapshot["publication_enabled"] = self.enabled
        snapshot["upload_server"] = self.settings.server_url
        for row in snapshot["episodes"]:
            if row.get("discard_requested") or row["state"] == "DISCARDED":
                row.update(publication_cancelled=True, hdf5_available=False,
                           upload_state="CANCELLED", conversion_state="CANCELLED")
                continue
            if (row.get("recorder") or {}).get("hdf5"):
                row["hdf5_available"] = row["state"] == "SAVED" and (
                    self.rollouts.root / row["id"] / "episode.hdf5").is_file()
            if not row.get("capture_id"):
                continue
            try:
                capture = self.capture.store.get("capture", row["capture_id"])
            except DomainError:
                continue
            for key in ("conversion_state", "conversion_error", "published_path", "published_raw_path",
                        "upload_state", "upload_error", "uploaded_bytes", "total_bytes", "uploaded_at", "capture_failed"):
                if key in capture:
                    row[key] = capture[key]
            receipt = capture.get("receipt") or {}
            row["remote_path"] = capture.get("remote_path") or receipt.get("raw_path")
            row["upload_id"] = capture.get("upload_id")
            row["publication_cancelled"] = bool(capture.get("discard_requested") or capture["state"] == "DISCARDED")
            row["hdf5_available"] = bool(capture.get("conversion_state") == "DONE" and capture.get("published_path")
                                         and not row["publication_cancelled"] and Path(capture["published_path"]).is_file())
        return snapshot

    def start(self):
        if not self.enabled:
            return
        self.thread = threading.Thread(target=self._loop, name="rollout-publication", daemon=True)
        self.thread.start()

    def _loop(self):
        while not self.closed.is_set():
            try:
                self.tick()
            except Exception as error:
                self.rollouts.error = "Rollout 转换队列：" + str(error)
            self.closed.wait(.5)

    def _destination(self, episode):
        if episode.get("operation") != "dagger" and episode.get("output"):
            output = episode["output"]
            directory = self.output_directory(output)
            return output["dataset_name"], "", directory
        checkpoint = Path(episode["checkpoint_path"])
        label = re.sub(r"[^A-Za-z0-9_.-]", "_", checkpoint.parent.name + "-" + checkpoint.name)[:90]
        identity = digest({"checkpoint": episode["checkpoint_path"], "prompt": episode["prompt"]})[:10]
        date = datetime.fromtimestamp(episode["started_at"], ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
        if episode.get("operation") == "dagger":
            # A whole DAgger session keeps the historical DAgger layout on
            # disk. The uploaded name is exactly what the operator typed (or
            # the weights-based fallback) and carries no collector suffix.
            name = "__".join(re.sub(r"[^\w.-]", "_", part)
                             for part in (checkpoint.parent.name, checkpoint.name) if part)
            task = episode.get("dataset_name") or "DAgger-" + (name or "policy")
            folder = re.sub(r"[^\w.-]", "_", task).strip("._-")[:96] or "dagger"
            return task, "", self.capture._capture_root() / "DAgger" / folder / date
        task = episode.get("dataset_name") or "Rollout-" + (label or "policy") + "-" + identity
        # The published name is exactly what the operator typed; the local
        # folder is only a bounded alias that can never escape the data root.
        folder = re.sub(r"[^\w.-]", "_", task).strip("._-")[:96] or "rollout"
        collector = "rollout"
        return task, collector, self.capture._capture_root() / folder / collector / date

    def generate_output(self, task_name):
        task = self.capture._component(task_name, "任务名称")
        if len(task) > 64 or any(ord(c) < 32 or ord(c) == 127 for c in task):
            raise DomainError("任务名称最多 64 个字符，不能包含控制字符", 400)
        date = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
        name = f"rollout_{task}_{date}"
        if len(name.encode("utf-8")) > 240:
            raise DomainError("任务名称过长，请缩短后重新生成", 400)
        output = {"task_name": task, "date": date, "dataset_name": name,
                  "data_path": str(self.capture._capture_root() / name)}
        self.output_directory(output)
        return output

    def output_directory(self, output):
        """Only server-generated, root-contained destinations may be published."""
        task = self.capture._component(output["task_name"], "任务名称")
        date = output["date"]
        if not re.fullmatch(r"\d{8}", date):
            raise DomainError("Rollout 目录日期无效，请重新生成", 400)
        name = f"rollout_{task}_{date}"
        root = self.capture._capture_root()
        directory = root / name
        if output.get("dataset_name") != name or output.get("data_path") != str(directory):
            raise DomainError("Rollout 保存目录已变化，请重新生成", 409)
        return self.capture._data_path(directory, root=root)

    def _allocate(self, episode):
        if episode.get("discard_requested") or episode["state"] == "DISCARDED":
            raise DomainError("本轮已丢弃，不能转换或上传", 409)
        if len(episode["prompt"]) > 2000:
            raise DomainError("任务指令超过采集/H800 上传协议的 2000 字符限制，原始数据保留。")
        provider = create_provider(self.rollouts.config, episode["profile"])
        if not callable(getattr(provider, "export_command", None)):
            raise DomainError("当前 Rollout Provider 未提供采集格式转换能力")
        if episode.get("capture_id"):
            row = self.capture.store.get("capture", episode["capture_id"])
        else:
            backend = get_capture_backend(self.settings, episode["profile"], provider.capture_backend_id)
            task, collector, directory = self._destination(episode)
            row = self.capture.create({
                "idempotency_key": "rollout-" + episode["id"], "dataset_name": task,
                "collector_name": collector, "instruction": episode["prompt"], "data_path": str(directory),
                "local_root": next(iter(self.capture.roots)), "local_prefix": "", "continuous": False,
            }, external_backend=backend, external_profile=episode["profile"])
            self.update(episode["id"], capture_id=row["id"])
        self._check_allowed(row)
        if row.get("conversion_state") == "DONE":
            completed = Path(row["raw_root"]) / "episode0/episode.hdf5"
            if not completed.is_file():
                raise DomainError("已转换的 HDF5 文件缺失，禁止静默重建已封存上传包")
            with self.capture.lock:
                row = self.capture.store.get("capture", row["id"])
                self._check_allowed(row)
                self.capture._publish_hdf5(row, completed)
                self.capture.save(row)
            return provider, row, None
        source = self.rollouts.root / episode["id"] / "observations.raw"
        if source.resolve() != source or not source.is_file():
            raise DomainError("Rollout 原始数据不存在或路径无效")
        raw = Path(row["raw_root"]) / "episode0"
        raw.mkdir(parents=True, exist_ok=True)
        minimum = max(self.settings.min_free_bytes, self.rollouts.config.get("min_free_bytes", 0))
        if shutil.disk_usage(raw).free - 2 * source.stat().st_size < minimum:
            raise DomainError("磁盘空间不足以转换并封装 Rollout，原始数据保留")
        linked = raw / "episode.raw"
        if not linked.exists():
            try:
                os.link(source, linked)
            except OSError as error:
                if error.errno != errno.EXDEV:
                    raise
                temporary = raw / "episode.raw.copying"
                with source.open("rb") as src, temporary.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                    dst.flush()
                    os.fsync(dst.fileno())
                os.link(temporary, linked)
                temporary.unlink()
            fsync_dir(raw)
        with self.capture.lock:
            row = self.capture.store.get("capture", row["id"])
            self._check_allowed(row)
            row.update(source="rollout", source_episode_id=episode["id"], source_session_id=episode["id"],
                       checkpoint=episode["checkpoint_path"], external_recording=True,
                       started_at=episode["started_at"], stopped_at=episode["ended_at"],
                       state="SAVED", saved_at=episode["ended_at"], frames=episode["frames"],
                       duration_s=episode["duration_s"], upload_trigger_checked=True,
                       upload_state="NONE", conversion_state="RUNNING", conversion_error=None,
                       source_raw_path=str(source))
            self.capture._publish_episode(row, linked, ".raw")
            self.capture.save(row)
        request = {"source": str(source), "output": str(raw / "episode.hdf5"),
                   "capture_id": row["id"], "episode": episode, "result_path": str(raw / "rollout-export.json")}
        request_path = raw / "rollout-export-request.json"
        atomic_json(request_path, request)
        return provider, row, request_path

    def _publish_cobot(self, episode):
        """Publish the Bridge's sealed HDF5 and queue its original streams for upload."""
        source = self.rollouts.root / episode['id'] / 'episode.hdf5'
        raw = self.capture._capture_root() / 'rlt_rollout_raw' / episode['id'] / 'raw'
        if (str(raw) != episode.get('cobot_raw_path') or raw.resolve() != raw
                or not (raw / 'episode0').is_dir() or (raw / 'episode0').is_symlink()
                or source.resolve() != source or not source.is_file()):
            raise DomainError('Cobot 本轮录制的 HDF5 或原始数据缺失。')
        backend = self.capture.backend
        task, collector, directory = self._destination(episode)
        with self.capture.lock:
            row = self.capture.create({
                'idempotency_key': 'rollout-' + episode['id'], 'dataset_name': task,
                'collector_name': collector, 'instruction': episode['prompt'], 'data_path': str(directory),
                'local_root': next(iter(self.capture.roots)), 'local_prefix': '', 'continuous': False,
            }, external_backend=backend, external_profile=episode['profile'])
            self.update(episode['id'], capture_id=row['id'])
            self._check_allowed(row)
            if row.get('conversion_state') != 'DONE':
                row.update(source='rollout', source_episode_id=episode['id'],
                           source_session_id=episode['id'], raw_root=str(raw),
                           checkpoint=episode['checkpoint_path'], external_recording=True,
                           started_at=episode['started_at'], stopped_at=episode['ended_at'],
                           state='SAVED', saved_at=episode['ended_at'], frames=episode['frames'],
                           duration_s=episode['duration_s'], upload_trigger_checked=True,
                           rollout_metadata={'id': episode['id'], 'operation': episode['operation'],
                                             'segments': episode['segments'], 'result': episode['result'],
                                             'action_coverage': episode['action_coverage']})
                self.capture._publish_hdf5(row, source)
                row.update(conversion_state='DONE', conversion_error=None, upload_state='QUEUED',
                           upload_error=None, retry_at=0, upload_requested_at=time.time())
                self.capture.save(row)
        self.update(episode['id'], conversion_state='DONE', conversion_error=None,
                    published_path=row['published_path'], upload_state=row.get('upload_state', 'NONE'))

    @staticmethod
    def _check_allowed(row):
        if row.get("discard_requested") or row.get("delete_pending") or row["state"] == "DISCARDED":
            raise DomainError("关联 HDF5 采集已删除或正在删除，不自动重新导出")

    def _start_job(self, episode):
        with self.rollouts.lock:
            episode = self.rollouts.get(episode["id"])
            if episode.get("discard_requested") or episode["state"] == "DISCARDED":
                self.cancel(episode["id"])
                return
            return self._start_allowed_job(episode)

    def _start_allowed_job(self, episode):
        self.update(episode["id"], conversion_state="RUNNING", conversion_error=None)
        try:
            if self.rollouts.config.get("provider") == "cobot_bridge":
                return self._publish_cobot(episode)
            provider, capture, request_path = self._allocate(episode)
            if request_path is None:
                self.update(episode["id"], conversion_state="DONE", conversion_error=None,
                            published_path=capture["published_path"], upload_state=capture.get("upload_state", "NONE"))
                return
            self.job = {"episode_id": episode["id"], "capture_id": capture["id"], "request_path": request_path}
            self.log = (request_path.parent / "conversion.log").open("ab")
            env = dict(os.environ, OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
            self.process = subprocess.Popen(provider.export_command(sys.executable, request_path),
                                            stdout=self.log, stderr=self.log, env=env)
        except Exception as error:
            self._failed(episode["id"], str(error))
            self._clear_job()

    def _finish_job(self, code):
        with self.rollouts.lock:
            episode = self.rollouts.get(self.job["episode_id"])
            if episode.get("discard_requested") or episode["state"] == "DISCARDED":
                self.cancel(episode["id"])
                return
            return self._finish_allowed_job(code)

    def _finish_allowed_job(self, code):
        job = self.job
        if code:
            path = job["request_path"].parent / "conversion.log"
            with path.open("rb") as stream:
                stream.seek(max(0, path.stat().st_size - 3000))
                error = stream.read().decode(errors="replace")
            self._failed(job["episode_id"], error or f"转换进程退出：{code}")
            return
        request = json.loads(job["request_path"].read_text())
        result = json.loads(Path(request["result_path"]).read_text())
        output = Path(request["output"])
        if (not result.get("complete") or result.get("capture_id") != job["capture_id"]
                or result.get("rollout_id") != job["episode_id"] or not output.is_file()
                or output.stat().st_size != result["size_bytes"]):
            raise DomainError("Rollout HDF5 转换结果未通过会话与文件校验")
        with self.capture.lock:
            row = self.capture.store.get("capture", job["capture_id"])
            self._check_allowed(row)
            row.update(conversion_state="DONE", conversion_finished_at=time.time(), conversion_error=None,
                       raw_alignment_report=result["alignment"], frames=result["frames"],
                       rollout_metadata=result["rollout_metadata"], capture_failed=False, error=None)
            self.capture._publish_hdf5(row, output)
            row.update(upload_state="QUEUED", upload_error=None, retry_at=0, upload_requested_at=time.time())
            self.capture.save(row)
        self.update(job["episode_id"], conversion_state="DONE", conversion_error=None,
                    hdf5_frames=result["frames"], published_path=row["published_path"],
                    published_raw_path=row.get("published_raw_path"), upload_state="QUEUED")

    def _failed(self, episode_id, error):
        row = self.update(episode_id, conversion_state="FAILED", conversion_error=error)
        if row.get("discard_requested") or row["state"] == "DISCARDED":
            self.cancel(episode_id)
            return
        if row.get("capture_id"):
            with self.capture.lock:
                capture = self.capture.store.get("capture", row["capture_id"])
                if capture.get("discard_requested"):
                    return
                capture.update(conversion_state="FAILED", conversion_error=error)
                self.capture.save(capture)

    def _clear_job(self):
        if self.log:
            self.log.close()
        self.job = self.process = self.log = None

    def _sync_receipts(self):
        with self.rollouts.lock:
            rows = [deepcopy(r) for r in self.rollouts.rows.values() if r.get("capture_id")]
        for episode in rows:
            if episode.get("discard_requested") or episode["state"] == "DISCARDED":
                self.cancel(episode["id"])
                continue
            try:
                capture = self.capture.store.get("capture", episode["capture_id"])
            except DomainError:
                continue
            fields = {k: capture[k] for k in ("upload_state", "upload_error", "uploaded_at", "published_path") if k in capture}
            remote = capture.get("remote_path") or (capture.get("receipt") or {}).get("raw_path")
            if remote:
                fields["remote_path"] = remote
            if capture.get("upload_state") == "ACKED":
                fields.update(upload_id=capture.get("upload_id"), uploaded_bytes=capture.get("uploaded_bytes"),
                              upload_manifest_hash=capture.get("manifest_hash"))
            if any(episode.get(k) != value for k, value in fields.items()):
                self.update(episode["id"], **fields)

    def tick(self):
        if not self.enabled:
            return
        self._sync_receipts()
        if self.process:
            code = self.process.poll()
            if code is None:
                return
            try:
                self._finish_job(code)
            except Exception as error:
                self._failed(self.job["episode_id"], str(error))
            finally:
                self._clear_job()
        with self.rollouts.lock:
            candidates = [deepcopy(r) for r in self.rollouts.rows.values()
                           if r["state"] == "SAVED" and r.get("complete")
                           and not r.get("discard_requested")
                          and r.get("conversion_state") not in {"DONE", "FAILED"}]
        if candidates and not self.closed.is_set():
            # New completions and explicit retries take precedence over legacy
            # backfill. Finish small historical recordings first, so one long
            # idle recording does not delay all usable data becoming available.
            self._start_job(min(candidates, key=lambda r: (
                0 if r.get("conversion_state") in {"QUEUED", "RUNNING"} else 1,
                r.get("frames", 0) if not r.get("conversion_state") else r["created_at"],
                r["created_at"],
            )))

    def retry(self, episode_id):
        if not self.enabled:
            raise DomainError("Rollout 自动转换上传未启用")
        with self.rollouts.lock:
            episode = self.rollouts.get(episode_id)
            if episode.get("discard_requested") or episode["state"] == "DISCARDED":
                raise DomainError("本轮已丢弃，不能重试转换或上传", 409)
            if episode["state"] != "SAVED" or not episode.get("complete"):
                raise DomainError("只有完整封存的 Rollout 可以转换和上传")
            if episode.get("capture_id"):
                with self.capture.lock:
                    capture = self.capture.store.get("capture", episode["capture_id"])
                    self._check_allowed(capture)
                    if capture.get("conversion_state") == "DONE":
                        if capture.get("upload_state") not in {"ACKED", "UPLOADING"}:
                            capture.update(upload_state="QUEUED", retry_at=0, upload_error=None)
                            self.capture.save(capture)
                        return {"ok": True}
                    if self.job and self.job["episode_id"] == episode_id:
                        return {"ok": True}
                    capture.update(conversion_state="QUEUED", conversion_error=None)
                    self.capture.save(capture)
            self.update(episode_id, conversion_state="QUEUED", conversion_error=None)
            return {"ok": True}

    def hdf5(self, episode_id):
        episode = self.rollouts.get(episode_id)
        if not episode.get("capture_id"):
            raise DomainError("HDF5 尚未生成", 409)
        capture = self.capture.store.get("capture", episode["capture_id"])
        self._check_allowed(capture)
        path = Path(capture.get("published_path") or "")
        if capture.get("conversion_state") != "DONE" or not path.is_file() or path.resolve() != path:
            raise DomainError("HDF5 尚未生成或文件已不存在", 409)
        return path

    def close(self):
        self.closed.set()
        if self.thread:
            self.thread.join(timeout=5)
        if self.process:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
            self.update(self.job["episode_id"], conversion_state="QUEUED", conversion_error=None)
            self._clear_job()
