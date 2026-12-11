"""Executor-owned correction boundaries over the common capture adapter.

The executor acknowledges teaching before begin, and must receive boundary_closed
before leaving teaching. This service never sends robot motion commands.
"""
from __future__ import annotations

import hashlib
import shutil
from contextlib import nullcontext
from pathlib import Path

from pipeline.shared.core import DomainError, digest, now

from .service import BUSY


class ExternalRecordingService:
    def __init__(self, settings, capture, episodes):
        self.settings, self.capture, self.episodes = settings, capture, episodes
        # Set by the app after the Rollout service exists. Whole-session DAgger
        # verifies that a Rollout is still recording instead of opening a second
        # per-segment capture, and heartbeat replies report its frame count.
        self.rollouts = None
        # Correction boundaries of whole-session DAgger live only in memory.
        # The Rollout recorder owns the trajectory; after a client restart no
        # trajectory is being written, so the executor's next heartbeat must
        # fail rather than acknowledge data that no longer exists.
        self.session_boundaries = {}

    def _enabled(self):
        if not self.settings.capture.get("external_recording_enabled", False):
            raise DomainError("外部纠偏录制未启用", 409)

    def _session_mode(self, route="dagger"):
        # Whole-session DAgger: the Rollout recorder owns the trajectory, so
        # acknowledge the executor's correction boundary without creating a
        # second per-segment capture. RLT keeps its independent recorder.
        return route == "dagger" and not getattr(self.episodes, "segment_import", True)

    def _boundary(self, episode_id, owner):
        row = self.session_boundaries.get(episode_id)
        if row is None:
            return None
        if row["owner"] != owner:
            raise DomainError("纠偏录制会话归属不匹配", 409)
        return row

    def _prune(self):
        cutoff = now() - 3600
        for key, row in list(self.session_boundaries.items()):
            if row["state"] != "RECORDING" and row.get("ended_at", 0) < cutoff:
                self.session_boundaries.pop(key, None)

    def _ack_frames(self):
        row = getattr(self.rollouts, "current", None) if self.rollouts else None
        return int((row or {}).get("frames") or 0)

    def _ack(self, episode_id):
        return {"episode_id": episode_id, "capture_id": None,
                "recording": True, "frames": self._ack_frames()}

    def _session_status(self, episode_id, row):
        ended = row["state"] == "ENDED"
        return {"episode_id": episode_id, "capture_id": None, "state": row["state"],
                "boundary_closed": ended, "frames": self._ack_frames(),
                "data_route": "dagger", "conversion_state": None,
                "capture_failed": False, "error": None, "hdf5_path": None,
                "raw_path": None, "alignment": None, "run_id": None,
                "training_episode_id": None}

    def _item(self, episode_id, owner):
        item = self.capture.store.get("dagger_episode", episode_id)
        if not item.get("local_recording") or item["source"]["session_id"] != owner:
            raise DomainError("纠偏录制会话归属不匹配", 409)
        if item.get("delete_requested") or item.get("deleted_at"):
            raise DomainError("纠偏已删除或正在删除", 409)
        return item

    def _guard_dagger(self, body, native):
        if native.get('rlt_leased') or native.get('rlt_teaching'):
            raise DomainError('RLT 接管由当前训练数据集录制，不能写入纯 DAgger 数据集。', 409)
        if (not native.get('dagger_active') or native.get('dagger', {}).get('session_id') != body['session_id']
                or native.get('checkpoint') != body['checkpoint']):
            raise DomainError('执行端纠偏会话或推理权重已经变化', 409)

    def _destination(self, body, native, source):
        if body.get('data_route', 'dagger') == 'dagger':
            self._guard_dagger(body, native)
            return self.episodes._destination(source)
        inference = self.episodes.inference
        automatic = getattr(inference, 'rlt_session', None)
        training = inference._state('stage2').get('rl_training') or {}
        if (not automatic or not automatic.owns_ready(training) or not training.get('session_active')
                or training.get('run_id') != body.get('run_id')
                or training.get('episode_id') != body.get('hardware_episode_id')
                or training.get('human_recording_owner') != body.get('training_episode_id')
                or body.get('training_episode_id') != body['session_id']
                or training.get('label') is not None or not training.get('running')
                or training.get('checkpoint', body['checkpoint']) != body['checkpoint']
                or automatic.snapshot().get('checkpoint') != body['checkpoint']
                or automatic.snapshot().get('instruction') != body['instruction']):
            raise DomainError('RLT 录制任务、回合或权重归属不匹配。', 409)
        health = inference.call('GET', str(inference.urls['inference']).rstrip('/')+'/rlt/health')
        if not health.get('leased') or not health.get('teaching') or health.get('episode_id') != body['hardware_episode_id']:
            raise DomainError('执行端尚未确认 RLT 人工接管。', 409)
        job = automatic.snapshot()['job_id']
        directory = self.capture._capture_root()/'RLT'/job/body['training_episode_id']
        return 'RLT-'+job, '', directory

    def begin(self, body):
        priority = getattr(self.capture, "prioritize_recording_boundary", nullcontext)
        with priority():
            return self._begin(body)

    def _begin(self, body):
        self._enabled()
        owner, segment = body["session_id"], body["segment_id"]
        episode_id = hashlib.sha256((owner + "/" + segment).encode()).hexdigest()[:32]
        signature = digest(body)
        if self._session_mode(body.get("data_route", "dagger")):
            return self._begin_session(body, owner, episode_id, signature)
        with self.capture.lock:
            try:
                existing = self._item(episode_id, owner)
            except DomainError as error:
                if error.code != 404:
                    raise
            else:
                if existing.get("recording_request_hash") != signature:
                    raise DomainError("同一纠偏片段不能更改录制参数", 409)
                # A lost start reply never authorizes a second start.
                return self.heartbeat(episode_id, owner)
            modes = getattr(self.capture, "control_modes", None)
            if modes:
                modes.require("inference")
            if any(row["state"] in BUSY for row in self.capture.store.all("capture")):
                raise DomainError("已有采集或未确认结束的会话", 409)
            replay = getattr(self.capture, "replay", None)
            if replay and replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                raise DomainError("请先结束当前回放", 409)
            # The common adapter verifies the Bridge/Profile handshake here,
            # just as for an ordinary capture, before allocating a new session.
            if not self.capture.adapter.health().get("ready"):
                raise DomainError("公共采集录制器尚未就绪", 409)
            native = self.episodes.inference._state("dagger")
            source = {"id": episode_id, **body, "started_at": now(), "state": "RECORDING",
                      "frames": 0, "saved_frames": 0, "duration_s": 0,
                      "fps": self.capture.profile["output_fps"],
                      "episode_index": int(segment.rsplit("_", 1)[1]) + 1}
            task, collector, directory = self._destination(body, native, source)
            row = self.capture.create({
                "idempotency_key": "dagger-" + episode_id, "dataset_name": task,
                "collector_name": collector, "instruction": body["instruction"],
                "data_path": str(directory), "local_root": next(iter(self.capture.roots)),
                "local_prefix": "", "continuous": False,
            }, external_backend=self.capture.backend, external_profile=self.capture.profile)
            route = body.get('data_route', 'dagger')
            provenance = {"source": "rlt_dagger" if route == 'rlt' else 'dagger', "source_episode_id": episode_id,
                          "source_session_id": owner, "checkpoint": body["checkpoint"], 'data_route':route}
            if route == 'rlt':
                provenance.update(run_id=body['run_id'], training_episode_id=body['training_episode_id'])
            row.update(**provenance, external_recording=True, upload_trigger_checked=True,
                       upload_state="NONE", state="STARTING", start_requested_at=now())
            self.capture.save(row)
            self.capture.store.put("dagger_episode", episode_id, {
                "id": episode_id, "source": source, "capture_id": row["id"],
                "local_recording": True, "recording_request_hash": signature,
                "import_state": "RECORDING", "created_at": now(),
            })
            raw = Path(row["raw_root"])
            try:
                if shutil.disk_usage(raw.parent).free < self.settings.min_free_bytes:
                    raise DomainError("磁盘剩余容量不足")
                raw.mkdir(parents=True, exist_ok=True)
                result = self.capture.adapter.start_external(
                    row["id"], raw, body["instruction"], owner=owner, provenance=provenance)
                if result.get("started") is not True:
                    raise DomainError("Recorder 尚未确认外部录制开始", 409)
                row.update(state="RECORDING", started_at=result["recording_started_at"])
                self.capture.save(row)
            except Exception as error:
                row.update(state="RECOVERY_REQUIRED", error=str(error))
                self.capture.save(row)
                raise
            return self.heartbeat(episode_id, owner)

    def _begin_session(self, body, owner, episode_id, signature):
        """Acknowledge a whole-session DAgger boundary without a second capture."""
        self._guard_dagger(body, self.episodes.inference._state("dagger"))
        rollout = getattr(self.rollouts, "current", None) if self.rollouts else None
        if self.rollouts and (not rollout or rollout.get("operation") != "dagger"
                              or rollout.get("state") != "RECORDING"):
            raise DomainError("DAgger 整段录制尚未开始或已经结束", 409)
        with self.capture.lock:
            existing = self.session_boundaries.get(episode_id)
            if existing:
                if existing["request_hash"] != signature:
                    raise DomainError("同一纠偏片段不能更改录制参数", 409)
                # A lost start reply never authorizes a second boundary.
                return self._ack(episode_id)
            self._prune()
            self.session_boundaries[episode_id] = {
                "id": episode_id, "owner": owner, "request_hash": signature,
                "state": "RECORDING", "created_at": now()}
        return self._ack(episode_id)

    def heartbeat(self, episode_id, owner):
        self._enabled()
        if self._boundary(episode_id, owner):
            return self._ack(episode_id)
        with self.capture.lock:
            item = self._item(episode_id, owner)
            if item.get("cancelled_start"):
                raise DomainError("该纠偏录制已取消", 409)
            row = self.capture.store.get("capture", item["capture_id"])
            status = self.capture.adapter.external_recording(row["id"], owner)
            if status.get("session_id") != row["id"] or status.get("external_owner") != owner:
                raise DomainError("Recorder 回执会话不匹配", 409)
            if status.get("fail") or status.get("phase") != "RECORDING" or row.get("end_requested"):
                raise DomainError(status.get("error") or "纠偏录制已停止或需要恢复", 409)
            row.update(state="RECORDING", started_at=status["recording_started_at"],
                       frames=status.get("frames", 0), error=None)
            self.capture.save(row)
            source = {**item["source"], "frames": row["frames"], "saved_frames": row["frames"],
                      "duration_s": max(0, now() - row["started_at"])}
            self.episodes.update(episode_id, source=source)
            return {"episode_id": episode_id, "capture_id": row["id"], "recording": True,
                    "frames": row["frames"]}

    def result(self, episode_id, owner):
        self._enabled()
        self.capture.sync_continuous()
        self.sync()
        boundary = self._boundary(episode_id, owner)
        if boundary:
            return self._session_status(episode_id, boundary)
        with self.capture.lock:
            item = self._item(episode_id, owner)
            row = self.capture.store.get('capture', item['capture_id'])
            return {'episode_id':episode_id, 'capture_id':row['id'], 'state':row['state'],
                    'boundary_closed':bool(row.get('boundary_closed')), 'frames':row.get('frames', 0),
                    'data_route':row.get('data_route', 'dagger'), 'conversion_state':row.get('conversion_state'),
                    'capture_failed':bool(row.get('capture_failed')),
                    'error':row.get('error') or row.get('conversion_error'),
                    'hdf5_path':row.get('published_path'), 'raw_path':row.get('published_raw_path'),
                    'alignment':row.get('raw_alignment_report'),
                    'run_id':row.get('run_id'), 'training_episode_id':row.get('training_episode_id')}

    def end(self, episode_id, owner, *, keep):
        priority = getattr(self.capture, "prioritize_recording_boundary", nullcontext)
        with priority():
            return self._end(episode_id, owner, keep=keep)

    def _end(self, episode_id, owner, *, keep):
        self._enabled()
        boundary = self._boundary(episode_id, owner)
        if boundary:
            return self._end_session(episode_id, boundary, keep=keep)
        if self._session_mode():
            # Whole-session DAgger owns no per-segment capture, so there is no
            # queued start to tombstone. A recording Rollout already covers this
            # boundary; without one the end cannot be acknowledged as recorded.
            recording = bool(self.rollouts and getattr(self.rollouts, "current", None))
            return {"episode_id": episode_id, "boundary_closed": True,
                    "keep": keep, "capture_failed": not recording}
        with self.capture.lock:
            try:
                item = self._item(episode_id, owner)
            except DomainError as error:
                if error.code != 404:
                    raise
                # A start request may still be queued or may never have arrived.
                # Persist a tombstone so that neither case can start after end.
                self.capture.store.put("dagger_episode", episode_id, {
                    "id": episode_id, "local_recording": True, "cancelled_start": True,
                    "created_at": now(), "import_state": "DISCARDED",
                    "source": {"id": episode_id, "session_id": owner, "state": "DISCARDED",
                               "frames": 0, "started_at": now()},
                })
                return {"episode_id": episode_id, "boundary_closed": True,
                        "keep": keep, "capture_failed": True}
            if item.get("cancelled_start"):
                return {"episode_id": episode_id, "boundary_closed": True,
                        "keep": keep, "capture_failed": True}
            row = self.capture.store.get("capture", item["capture_id"])
            if row.get("end_requested") and row.get("keep_recording") != keep:
                raise DomainError("该纠偏片段已经提交了不同的结束操作", 409)
            row.update(end_requested=True, keep_recording=keep,
                       discard_requested=not keep, upload_trigger_checked=True)
            self.capture.save(row)  # Persist the keep/discard decision before stopping.
            status = self.capture.adapter.external_recording(row["id"], owner, stop=True, discard=not keep)
            if (status.get("session_id") != row["id"] or status.get("external_owner") != owner
                    or not status.get("boundary_closed")):
                raise DomainError("Recorder 尚未确认截断录制，不能恢复策略", 409)
            row.update(boundary_closed=True, stopped_at=row.get("stopped_at") or now())
            row["frames"] = status.get("frames", row.get("frames", 0))
            if status.get("fail"):
                row.update(capture_failed=True, error=status.get("error"))
            if row["state"] not in {"SAVED", "DISCARDED"}:
                row["state"] = "STOPPING"
            self.capture.save(row)
            # The input boundary is already acknowledged. Publication, conversion
            # and history reconciliation run on the existing background loop.
            # Never make returning control to the policy wait for that work.
            return {"episode_id": episode_id, "boundary_closed": True,
                    "keep": keep, "capture_failed": bool(row.get("capture_failed"))}

    def _end_session(self, episode_id, boundary, *, keep):
        if boundary["state"] == "ENDED":
            if boundary.get("keep") != keep:
                raise DomainError("该纠偏片段已经提交了不同的结束操作", 409)
            return {"episode_id": episode_id, "boundary_closed": True,
                    "keep": keep, "capture_failed": False}
        boundary.update(state="ENDED", keep=keep, ended_at=now())
        exclude = getattr(self.rollouts, "exclude_last_human", None) if self.rollouts else None
        if not keep and exclude:
            # The operator discarded this correction. The whole-session frames
            # still belong to the episode, but the sampled human segment must
            # not be used as training data.
            exclude("dagger_discard")
        return {"episode_id": episode_id, "boundary_closed": True,
                "keep": keep, "capture_failed": False}

    def sync(self):
        """Publish completed local episodes; polling never grants a recording lease."""
        with self.capture.lock:
            for item in self.capture.store.all("dagger_episode"):
                if getattr(self.capture, "control_priority", None) and self.capture.control_priority.is_set():
                    return
                if (not item.get("local_recording") or item.get("deleted_at")
                        or item.get("cancelled_start")):
                    continue
                row = self.capture.store.get("capture", item["capture_id"])
                if row.get("end_requested") and row["state"] in BUSY:
                    try:
                        # Reconcile persisted intent after a lost reply, including
                        # discard. Do not substitute an ordinary keep-and-stop.
                        status = self.capture.adapter.external_recording(
                            row["id"], row["source_session_id"], stop=True,
                            discard=not row["keep_recording"])
                        if (status.get("session_id") != row["id"]
                                or status.get("external_owner") != row["source_session_id"]
                                or not status.get("boundary_closed")):
                            raise DomainError("Recorder 尚未确认纠偏结束", 409)
                        row["boundary_closed"] = True
                        if status.get("fail"):
                            row.update(capture_failed=True, error=status.get("error"))
                        self.capture.save(row)
                        row = self.capture.stop(row["id"])
                    except Exception as error:
                        self.episodes.update(item["id"], import_error=str(error))
                        continue
                state = row["state"]
                if (state == "SAVED" and row.get("keep_recording")
                        and not row.get("capture_failed") and not row.get("discard_requested")
                        and row.get('data_route') != 'rlt' and row.get("upload_state", "NONE") == "NONE"):
                    row.update(upload_state="QUEUED", retry_at=0)
                    self.capture.save(row)
                frames = row.get("raw_alignment_report", {}).get("frames", row.get("frames", 0))
                source = {**item["source"], "frames": frames, "saved_frames": frames,
                          "error": row.get("error") or row.get("conversion_error")}
                conversion = row.get("conversion_state")
                source_state = state
                import_state = state
                if state == "DISCARDED":
                    import_state = "DONE"
                elif row.get("capture_failed") or conversion == "FAILED":
                    source_state, import_state = "ERROR", "RETRY"
                elif state in {"STOPPING", "SAVED"}:
                    done = state == "SAVED" and conversion == "DONE"
                    source_state, import_state = ("SAVED", "DONE") if done else ("SEALING", "CONVERTING")
                source["state"] = source_state
                if row.get("stopped_at"):
                    source.update(stopped_at=row["stopped_at"],
                                  duration_s=max(0, row["stopped_at"] - row.get("started_at", row["stopped_at"])))
                if source != item["source"] or import_state != item.get("import_state"):
                    self.episodes.update(item["id"], source=source, import_state=import_state, import_error=None)
