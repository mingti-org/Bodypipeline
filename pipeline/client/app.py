from __future__ import annotations

import asyncio
import io
import json
import math
import os
import tempfile
import zipfile
from contextlib import asynccontextmanager
from typing import Literal
from urllib.parse import quote

from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, Response, StreamingResponse
from PIL import Image
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator, model_validator
from starlette.background import BackgroundTask

from pipeline.shared.core import DomainError, ProcessLock
from pipeline.shared.security import install_security
from pipeline.shared.web import mount_ui

from .arm_controls import ArmControlService
from .control_modes import ControlModeService
from .dagger_episodes import DaggerEpisodeService
from .external_recording import ExternalRecordingService
from .inference_backends import create_inference
from .inference_trace import InferenceTraceService
from .nas_archive import NasArchiveAgent
from .nas_cleanup import NasCleanup
from .replay import ACTIVE as REPLAY_ACTIVE
from .replay import ReplayService
from .replay_trace import ReplayTraceService
from .rlt_session import RLTSession
from .robot_model import RobotModel
from .rollout_publication import RolloutPublicationService
from .rollouts import RolloutService
from .service import CaptureService
from .trace_api import mount_trace_api
from .training import TrainingService
from .upload import UploadAgent
from .video import VideoDownload


class CaptureRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    dataset_name: str | None = Field(default=None, min_length=1, max_length=2000)
    collector_name: str = Field(default="", max_length=200)
    data_path: str | None = Field(default=None, min_length=1, max_length=4096)
    instruction: str = Field(default="", max_length=2000)
    idempotency_key: str = Field(min_length=8, max_length=128)
    # Kept for compatibility with older clients; the new UI uses data_path.
    local_root: str = "default"
    local_prefix: str = ""
    continuous: bool = False


class CorrectionStartRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")
    segment_id: str = Field(pattern=r"^correction_[0-9]{6,10}$")
    checkpoint: str = Field(min_length=1, max_length=4096)
    instruction: str = Field(min_length=1, max_length=2000)
    data_route: Literal['dagger', 'rlt'] = 'dagger'
    run_id: str | None = Field(default=None, max_length=4096)
    training_episode_id: str | None = Field(default=None, pattern=r'^[a-f0-9]{32}$')
    hardware_episode_id: int | None = Field(default=None, ge=0)


class CorrectionOwnerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,128}$")


class CorrectionEndRequest(CorrectionOwnerRequest):
    keep: bool


class DataPathRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_name: str = Field(min_length=1, max_length=2000)
    collector_name: str = Field(min_length=1, max_length=200)


class ControlModeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["capture", "inference", "replay"]


class ArmControlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: str | None = Field(default=None, min_length=8, max_length=128)
    expected_mode: Literal["capture", "inference", "replay"] | None = None
    expected_backend: str | None = Field(default=None, max_length=128)


def _validate_hz(value, *, minimum: float, maximum: float, name: str):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} 必须是有效数字。")
    number = float(value)
    if not minimum <= number <= maximum:
        raise ValueError(f"{name} 必须在 {minimum:g} 到 {maximum:g} Hz 之间。")
    return number


class InferenceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    checkpoint_path: str = Field(min_length=1, max_length=4096)
    prompt: str = Field(min_length=1, max_length=4000)
    execution_horizon: int | None = Field(default=None, strict=True, ge=1, le=1000)
    model_hz: float | None = None
    publish_hz: float | None = None
    request_id: str = Field(min_length=8, max_length=128)
    run_id: str | None = Field(default=None, max_length=4096)
    session_id: str | None = Field(default=None, max_length=128)
    record_rollout: bool | None = None
    # Optional operator-facing dataset name for Rollout / DAgger publication.
    dataset_name: str | None = Field(default=None, max_length=2000)
    rollout_path: str | None = Field(default=None, max_length=4096)

    @field_validator("model_hz", mode="before")
    @classmethod
    def _check_model_hz(cls, v):
        return _validate_hz(v, minimum=1.0, maximum=200.0, name="model_hz")

    @field_validator("publish_hz", mode="before")
    @classmethod
    def _check_publish_hz(cls, v):
        return _validate_hz(v, minimum=1.0, maximum=1000.0, name="publish_hz")

    @model_validator(mode="after")
    def _check_rate_order(self):
        if self.model_hz is not None and self.publish_hz is not None and self.publish_hz < self.model_hz:
            raise ValueError("publish_hz 不能小于 model_hz。")
        return self


class RolloutSettingsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool


class RolloutPathRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    task_name: str = Field(min_length=1, max_length=64)


class RolloutResultRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    result: Literal["success", "failed", "aborted", "unknown"] = "unknown"


class BackendRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    backend: Literal["enactive", "phyai", "auto"]
    expected_backend: str | None = None


class StrategyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    checkpoint_path: str = Field(min_length=1, max_length=4096)
    execution_horizon: int = Field(strict=True, ge=1, le=1000)
    model_hz: float | None = None
    publish_hz: float | None = None

    prompt: str | None = Field(default=None, max_length=4000)
    rlt_source: str = Field(default='continue', min_length=1, max_length=4096)
    critic_use_measured_positions: StrictBool | None = None

    @field_validator("model_hz", mode="before")
    @classmethod
    def _check_model_hz(cls, v):
        return _validate_hz(v, minimum=1.0, maximum=200.0, name="model_hz")

    @field_validator("publish_hz", mode="before")
    @classmethod
    def _check_publish_hz(cls, v):
        return _validate_hz(v, minimum=1.0, maximum=1000.0, name="publish_hz")

    @model_validator(mode="after")
    def _check_rate_order(self):
        if self.model_hz is not None and self.publish_hz is not None and self.publish_hz < self.model_hz:
            raise ValueError("publish_hz 不能小于 model_hz。")
        return self


class ExecutionSettingsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    execution_horizon: int | None = Field(default=None, strict=True, ge=1, le=1000)
    model_hz: float | None = None
    publish_hz: float | None = None

    @field_validator("model_hz", mode="before")
    @classmethod
    def _check_model_hz(cls, v):
        return _validate_hz(v, minimum=1.0, maximum=200.0, name="model_hz")

    @field_validator("publish_hz", mode="before")
    @classmethod
    def _check_publish_hz(cls, v):
        return _validate_hz(v, minimum=1.0, maximum=1000.0, name="publish_hz")

    @model_validator(mode="after")
    def _check_settings(self):
        if self.execution_horizon is None and self.model_hz is None and self.publish_hz is None:
            raise ValueError("至少需要提供执行步长、model_hz 或 publish_hz 之一。")
        if self.model_hz is not None and self.publish_hz is not None and self.publish_hz < self.model_hz:
            raise ValueError("publish_hz 不能小于 model_hz。")
        return self


class InferenceRTCRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = Field(strict=True)


class TrainingRTCRequest(InferenceRTCRequest):
    checkpoint_path: str | None = Field(default=None, min_length=1, max_length=4096)


class InferenceFeedbackRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    result: Literal["failed", "success", "discard"]
    request_id: str = Field(min_length=8, max_length=128)
    session_id: str = Field(min_length=1, max_length=128)
    run_id: str | None = Field(default=None, max_length=4096)


class DaggerControlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["takeover", "resume", "save", "discard", "finish", "discard_session"]
    session_id: str = Field(min_length=1, max_length=128)
    request_id: str = Field(min_length=8, max_length=128)
    run_id: str | None = Field(default=None, max_length=4096)
    rollout_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")


class RLTControlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["actor", "vla", "start_insertion", "stage2_start", "stage2_end", "stage2_success", "stage2_failure",
                    "episode_end", "takeover", "resume", "episode_reset", "stop", "finish", "mark_intervention",
                    "stage2_result", "label_source", "actor_preview_start", "actor_preview_accept", "actor_preview_resume", "discard"]
    session_id: str = Field(min_length=1, max_length=128)
    request_id: str = Field(min_length=8, max_length=128)
    run_id: str | None = Field(default=None, max_length=4096)
    result: Literal['success', 'failure'] | None = None
    source: Literal['vla', 'actor', 'human'] | None = None


class TrainingJobRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    profile: str = Field(min_length=1, max_length=128)
    kind: Literal["initialize", "train", "resume", "export", "warmup"]
    source_job: str | None = None
    artifact: str | None = None
    request_id: str = Field(min_length=8, max_length=128)


class ReplayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    speed_scale: Literal[1.0, 0.2] = 1.0
    root: str
    path: str
    request_id: str = Field(min_length=8, max_length=128)


def create_app(settings, background=True):
    recording_token = os.environ.get("PIPELINE_RECORDING_TOKEN", "")
    if settings.capture.get("external_recording_enabled") and len(recording_token) < 24:
        raise ValueError("外部录制需要独立的 PIPELINE_RECORDING_TOKEN（至少 24 字符）")
    if recording_token and recording_token in {settings.token, settings.device_token, settings.bridge_token}:
        raise ValueError("录制凭据必须与用户、设备和 Bridge 凭据不同")
    service = CaptureService(settings)
    robot_model = RobotModel(settings.capture.get("visualization"), service.profile)
    trace = InferenceTraceService(settings, service.profile)
    uploader = UploadAgent(service)
    nas_archive = NasArchiveAgent(service)
    video = VideoDownload(service)
    replay = ReplayService(settings, service)
    service.replay = replay
    replay_trace = ReplayTraceService(settings, service.profile,
        supported=bool(getattr(replay.provider, "trace_supported", lambda: False)()))
    replay.trace = replay_trace
    inference = create_inference(settings, service, replay)
    training = TrainingService(settings)
    def cleanup_busy():
        return (
            video.process is not None
            or replay.row["state"] in REPLAY_ACTIVE
            or any(job["state"] in {"STARTING", "RUNNING", "STOPPING"} for job in training.jobs())
        )

    nas_cleanup = NasCleanup(nas_archive, cleanup_busy)
    provider = getattr(inference, "episode_backend", inference)
    if not hasattr(provider, "rlt_session"):
        provider.rlt_session = RLTSession(settings, training, provider)
    occupied = getattr(provider, "occupied", None)
    service.inference_owner = lambda: rollouts.current is not None or bool(occupied and occupied())
    for job in training.jobs():
        if job["state"] in {"STARTING", "RUNNING", "STOPPING"} and job["kind"] in {"train", "resume", "warmup"}:
            provider = getattr(inference, "episode_backend", inference)
            profile = json.loads((training.directory(job["id"])/"job.json").read_text())["profile"]
            if profile.get("dashboard_url"):
                provider.urls["stage2"] = profile["dashboard_url"]
    dagger_episodes = DaggerEpisodeService(settings, service, getattr(inference, "episode_backend", inference))
    external_recording = ExternalRecordingService(settings, service, dagger_episodes)
    dagger_episodes.external_recording = external_recording
    control_modes = ControlModeService(settings, service, inference, replay)
    service.control_modes = inference.control_modes = control_modes
    rollouts = RolloutService(settings, service.profile, inference)
    rollout_publication = RolloutPublicationService(settings, service, rollouts)
    external_recording.rollouts = rollouts
    arm_controls = ArmControlService(service, inference, replay, control_modes, rollouts)
    lock = ProcessLock(settings.root / "client.lock")
    stopping = asyncio.Event()

    async def upload_loop():
        while not stopping.is_set():
            await asyncio.to_thread(uploader.process_once)
            try:
                await asyncio.wait_for(stopping.wait(), timeout=settings.poll_seconds)
            except asyncio.TimeoutError:
                pass

    async def dagger_episode_loop():
        while not stopping.is_set():
            await asyncio.to_thread(dagger_episodes.tick)
            try:
                await asyncio.wait_for(stopping.wait(), timeout=1)
            except asyncio.TimeoutError:
                pass

    async def rollout_loop():
        while not stopping.is_set():
            try:
                await asyncio.to_thread(rollouts.tick)
            except Exception as error:
                rollouts.error = str(error)
            try:
                await asyncio.wait_for(stopping.wait(), timeout=.5)
            except asyncio.TimeoutError:
                pass

    async def health_loop():
        while not stopping.is_set():
            try:
                await asyncio.to_thread(service.sync_continuous)
                await asyncio.to_thread(service.sync_pending_starts)
                await asyncio.to_thread(service.sync_recording_stops)
            except Exception:
                # A temporary status outage never authorizes another start.
                pass
            for row in service.background_captures():
                if row["state"] == "RECORDING":
                    import shutil

                    status = await asyncio.to_thread(service.health)
                    if status.get("status", {}).get("session_id") not in (
                        None,
                        row["id"],
                    ):
                        continue
                    low_disk = (
                        shutil.disk_usage(row["raw_root"]).free
                        < settings.min_free_bytes
                    )
                    failed = status.get("status", {}).get("fail", False)
                    if low_disk or failed:
                        await asyncio.to_thread(
                            service.stop,
                            row["id"],
                            fault="磁盘低水位" if low_disk else "Recorder 报告失败",
                        )
            try:
                await asyncio.wait_for(stopping.wait(), timeout=2)
            except asyncio.TimeoutError:
                pass

    @asynccontextmanager
    async def lifespan(app):
        lock.acquire()
        service.recover()
        if background:
            trace.start()
            replay_trace.start()
            rollout_publication.start()
            nas_archive.start()
            nas_cleanup.start()
        tasks = (
            [
                asyncio.create_task(health_loop()),
                # process_once claims a distinct record under the capture lock;
                # network transfers run outside that lock, one per worker.
                *[
                    asyncio.create_task(upload_loop(), name=f"upload-{index}")
                    for index in range(settings.upload_concurrency)
                ],
                asyncio.create_task(dagger_episode_loop()),
                asyncio.create_task(rollout_loop()),
            ]
            if background
            else []
        )
        try:
            yield
        finally:
            stopping.set()
            nas_archive.close()
            await asyncio.to_thread(rollout_publication.close)
            trace.close()
            video.close()
            if tasks:
                await asyncio.gather(*tasks)
            await asyncio.to_thread(replay.close)
            replay_trace.close()
            await asyncio.to_thread(dagger_episodes.close)
            await asyncio.to_thread(rollouts.close)
            inference.close()
            service.adapter.close()
            lock.release()

    app = FastAPI(title="Embodied Pipeline Client", lifespan=lifespan)
    app.state.replay_trace = replay_trace
    app.state.trace = trace
    app.state.service = service
    app.state.uploader = uploader
    app.state.nas_archive = nas_archive
    app.state.nas_cleanup = nas_cleanup
    app.state.video = video
    app.state.replay = replay
    app.state.inference = inference
    app.state.dagger_episodes = dagger_episodes
    app.state.rollouts = rollouts
    app.state.rollout_publication = rollout_publication
    app.state.arm_controls = arm_controls
    install_security(app, settings, machine_prefix="/api/internal/recordings",
                     machine_token=recording_token)
    mount_ui(app, replay=True)

    @app.post("/api/internal/recordings/start")
    def correction_start(body: CorrectionStartRequest):
        return external_recording.begin(body.model_dump(exclude_defaults=True))

    @app.post("/api/internal/recordings/{episode_id}/heartbeat")
    def correction_heartbeat(episode_id: str, body: CorrectionOwnerRequest):
        return external_recording.heartbeat(episode_id, body.session_id)

    @app.post("/api/internal/recordings/{episode_id}/end")
    def correction_end(episode_id: str, body: CorrectionEndRequest):
        return external_recording.end(episode_id, body.session_id, keep=body.keep)

    @app.post('/api/internal/recordings/{episode_id}/status')
    def correction_status(episode_id: str, body: CorrectionOwnerRequest):
        return external_recording.result(episode_id, body.session_id)

    @app.get("/api/replay/status")
    def replay_status():
        return replay.status()

    @app.get("/api/replay/captures")
    def replay_captures():
        return replay.captures()

    @app.get("/api/replay/files")
    def replay_files(root: str, directory: str = ""):
        return replay.files(root, directory)

    @app.get("/api/replay/reference")
    def replay_reference(root: str, path: str):
        return replay.reference(root, path)

    @app.get("/api/replay/inspect")
    def replay_inspect(root: str, path: str):
        return replay.inspect(root, path)

    @app.post("/api/replay/start", status_code=202)
    def replay_start(body: ReplayRequest):
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            return replay.start(body.root, body.path, body.request_id, speed_scale=body.speed_scale)

    @app.post("/api/replay/stop", status_code=202)
    def replay_stop():
        return replay.stop()

    @app.get("/healthz")
    def live():
        return {"service": "client", "alive": True}

    @app.get("/api/config")
    def config():
        return {
            "role": "client",
            "server_url": settings.server_url,
            "mode": settings.mode,
            "robot_id": settings.robot_id,
            "profile": service.profile,
            "local_roots": [
                {"id": k, "path": str(v)} for k, v in service.roots.items()
            ],
            "data_root": str(service._capture_root()),
            "capture_destination": service.capture_destination(),
            "upload_destination": {
                key: value
                for key, value in settings.capture.get("upload_ssh", {}).items()
                if key in {"host", "port", "user", "root"}
            },
            "auto_upload_on_next_recording": True,
            "mode_switching_enabled": control_modes.enabled,
            "recording_enabled": settings.capture.get("recording_enabled", True),
            "continuous_capture": service.backend.id == "arx_ros2"
            and settings.capture.get("start_trigger", "arx_buttons") == "arx_buttons"
            and settings.capture.get("continuous", True),
        }

    @app.get("/api/health")
    def health():
        return service.health()

    @app.get("/api/control-mode")
    def control_mode_status():
        return control_modes.status()

    @app.post("/api/control-mode")
    def control_mode_switch(body: ControlModeRequest):
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            rollouts.require_idle()
            return control_modes.switch(body.mode)

    @app.get("/api/arm/status")
    def arm_status():
        return arm_controls.status()

    @app.post("/api/arm/sync")
    def arm_sync():
        return arm_controls.start_sync()

    @app.post("/api/arm/enable")
    def arm_enable(body: ArmControlRequest | None = None):
        return arm_controls.run("enable", body.model_dump(exclude_none=True) if body else {})

    @app.post("/api/arm/prepare")
    def arm_prepare(body: ArmControlRequest | None = None):
        return arm_controls.run("prepare", body.model_dump(exclude_none=True) if body else {})

    @app.post("/api/arm/reset")
    def arm_reset(body: ArmControlRequest | None = None):
        return arm_controls.run("reset", body.model_dump(exclude_none=True) if body else {})

    @app.post("/api/data-paths", status_code=201)
    def create_data_path(body: DataPathRequest):
        return service.create_data_path(body.task_name, body.collector_name)

    @app.get("/api/data-paths")
    def browse_data_paths(path: str = ""):
        return service.browse_data_paths(path)

    @app.post("/api/capture-destination")
    def select_capture_destination(body: CaptureRequest):
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            data = body.model_dump(exclude_none=True)
            data["instruction"] = data["instruction"].strip()
            return service.select_destination(data)

    @app.get("/api/captures")
    def captures():
        with service.lock:
            return [service.describe(row) for row in service.store.all("capture")]

    @app.get("/api/capture-live")
    def capture_live():
        return service.live_status()

    @app.get("/api/capture-status")
    def capture_status():
        # Keep polling small: full profiles and manifests are not needed by the UI.
        omitted = {
            "profile",
            "profile_hash",
            "request_hash",
            "idempotency_key",
            "receipt",
            "manifest_hash",
        }
        with service.lock:
            return [
                {k: v for k, v in service.describe(row).items() if k not in omitted}
                for row in service.store.all("capture")
            ]

    @app.post("/api/captures/start", status_code=201)
    def create_and_start(body: CaptureRequest):
        data = body.model_dump(exclude_none=True)
        data["instruction"] = data["instruction"].strip()
        if not (data.get("dataset_name") or data["instruction"]):
            raise DomainError("请填写任务名称", 400)
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            return service.create_and_start(data)

    @app.post("/api/captures", status_code=201)
    def create(body: CaptureRequest):
        data = body.model_dump(exclude_none=True)
        data["instruction"] = data["instruction"].strip()
        if not (data.get("dataset_name") or data["instruction"]):
            raise DomainError("请填写任务名称", 400)
        return service.create(data)

    @app.get("/api/captures/{cid}")
    def get(cid: str):
        return service.store.get("capture", cid)

    @app.post("/api/captures/{cid}/start")
    def start(cid: str):
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            return service.start(cid)

    @app.post("/api/captures/{cid}/stop")
    def stop(cid: str):
        return service.stop(cid)

    @app.post("/api/captures/{cid}/discard")
    def discard(cid: str):
        return service.stop(cid, discard=True)

    @app.post("/api/captures/{cid}/delete")
    def delete_capture(cid: str):
        return service.delete(cid)

    @app.post("/api/captures/{cid}/retry-convert-upload")
    def retry_convert_upload(cid: str):
        return service.retry_conversion_and_upload(cid)

    @app.post("/api/captures/{cid}/video")
    def download_video(cid: str):
        filename, content, finish = video.start(cid)
        return StreamingResponse(content, media_type="video/mp4", headers={
            "Content-Disposition": "attachment; filename*=UTF-8''" + quote(filename),
            "Cache-Control": "no-store",
        }, background=BackgroundTask(finish))

    @app.get("/api/nas-cleanup/status")
    def nas_cleanup_status():
        return nas_cleanup.status()

    @app.post("/api/captures/{cid}/nas-restore")
    def restore_capture(cid: str):
        return nas_cleanup.restore(cid)

    @app.put("/api/captures/{cid}/nas-keep-local")
    def keep_local_capture(cid: str, keep: bool):
        return nas_cleanup.pin(cid, keep)

    @app.post("/api/captures/{cid}/retry-upload")
    def retry_upload(cid: str):
        with service.lock:
            row = service.store.get("capture", cid)
            if row.get("upload_state") != "RETRY":
                raise DomainError("该 Episode 没有等待重试的上传")
            if row.get("discard_requested"):
                raise DomainError("该片段已请求删除，不能重新上传")
            row.update(upload_state="QUEUED", retry_at=0)
            return service.save(row)

    @app.get("/api/robot-model")
    def robot_model_description():
        return robot_model.data

    @app.get("/api/robot-model/meshes/{asset}")
    def robot_model_mesh(asset: str):
        return FileResponse(robot_model.mesh(asset), media_type="application/octet-stream")

    mount_trace_api(app, trace, stopping, base="/api/inference-traces", stream_path="/api/inference-trace-stream")
    mount_trace_api(app, replay_trace, stopping, base="/api/replay-traces", stream_path="/api/replay-trace-stream")

    @app.get("/api/joints")
    def joint_positions():
        names = service.profile.get("joint_names") or []
        try:
            snapshot = service.adapter.joints()
        except (DomainError, AttributeError):
            snapshot = {"ready": False, "positions": [None] * len(names),
                        "timestamp": None, "sample_id": None,
                        "simulated": settings.mode == "mock"}
        names = names or snapshot.get("names") or [
            f"joint_{index + 1}" for index in range(len(snapshot.get("positions", [])))
        ]
        units = service.profile.get("joint_units") or ["rad"] * len(names)
        return {**snapshot, "names": names, "units": units}


    def inference_call(method, *args, backend=None):
        stop_request = method == "quiesce" or (method == "control" and args and args[0] == "pause")
        if stop_request:
            # Stop delivery must not wait behind a long preparation transaction.
            # The recorder's background observer reconciles the acknowledged state.
            return serialized_inference_call(method, *args, backend=backend, observe=False)
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            return serialized_inference_call(method, *args, backend=backend)

    def serialized_inference_call(method, *args, backend=None, observe=True):
        if method in {"set_execution_horizon", "set_execution_settings", "start_strategy", "set_inference_rtc",
                      "set_training_rtc", "set_rlt_enabled"} or (method == "control" and args[0] in {"reset", "prepare"}):
            rollouts.require_idle()
        if method == "start_strategy" and len(args) > 2 and args[2] == "paper_warmup":
            if any(row["state"] in {"STARTING", "RECORDING", "STOPPING"} for row in service.store.all("capture")):
                raise DomainError("请先结束采集，再准备论文式预热。", 409)
            if replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                raise DomainError("请先结束回放，再准备论文式预热。", 409)
        if method == "stop_strategy" and rollouts.current:
            rollouts.end(rollouts.current["id"], reason="strategy_stopped")
        if hasattr(inference, "invoke"):
            row = inference.invoke(method, *args, expected=backend)
        else:
            if backend not in {None, "enactive"}:
                raise DomainError("未配置此推理后端", 409)
            row = getattr(inference, method)(*args)
        if isinstance(row, dict) and observe:
            with rollouts.lock:
                rollouts.observe(row)
        return row

    rollouts.stop_execution = lambda backend: inference_call("quiesce", backend=backend)

    def recorded_action(operation, body, backend):
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            selected = getattr(inference, "selected", "enactive")
            if backend is not None and backend != selected:
                raise DomainError("推理后端已变化，请刷新后重试。", 409)
            # A DAgger session is always recorded as one whole episode, so its
            # start must run the same idle/capture guards even when the Rollout
            # auto-record toggle is off.
            recording = rollouts.enabled if operation == "dagger" else (
                body.record_rollout if body.record_rollout is not None
                else rollouts.enabled and rollouts.auto_record)
            duplicate = any(r.get("start_request_id") == body.request_id or body.request_id in r.get("execution_requests", []) for r in rollouts.rows.values())
            if recording and not rollouts.current and not duplicate:
                if control_modes.enabled:
                    control_modes.require("inference")
                state = inference.status()
                if any(state.get(k) for k in ("inference_active", "dagger_active", "stage2_active", "preparing", "arm_operation")):
                    raise DomainError("已有执行中的任务，请先暂停或结束，再开始新的 Rollout。", 409)
                if service.recording_blocks() or replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                    raise DomainError("请先结束当前采集或回放，再开始 Rollout。", 409)
            return rollouts.execute(body.model_dump(), selected, operation,
                                    lambda payload: inference_call("action", operation, payload, backend=backend))

    @app.get("/api/inference/rollouts")
    def rollout_list():
        return rollouts.snapshot()

    @app.post("/api/inference/rollouts/settings")
    def rollout_settings(body: RolloutSettingsRequest):
        return rollouts.settings(body.enabled)

    @app.post("/api/inference/rollouts/path")
    def rollout_path(body: RolloutPathRequest):
        return rollouts.generate_path(body.task_name)

    @app.post("/api/inference/rollouts/{episode_id}/end")
    def rollout_end(episode_id: str, body: RolloutResultRequest):
        return rollouts.end(episode_id, body.result)

    @app.post("/api/inference/rollouts/{episode_id}/result")
    def rollout_result(episode_id: str, body: RolloutResultRequest):
        return rollouts.label(episode_id, body.result)

    @app.post("/api/inference/rollouts/{episode_id}/retry")
    def rollout_retry(episode_id: str):
        return rollout_publication.retry(episode_id)

    @app.get("/api/inference/rollouts/{episode_id}/hdf5")
    def rollout_hdf5(episode_id: str):
        row = rollouts.get(episode_id)
        if (row.get("recorder") or {}).get("hdf5"):
            path = rollouts.download(episode_id) / "episode.hdf5"
            if row["state"] != "SAVED" or not path.is_file():
                raise DomainError("当前 Rollout 无可下载的 HDF5 文件", 404)
        else:
            path = rollout_publication.hdf5(episode_id)
        return FileResponse(path, filename=f"rollout-{episode_id}.hdf5")

    @app.get("/api/inference/rollouts/{episode_id}/download")
    def rollout_download(episode_id: str):
        directory = rollouts.download(episode_id)
        episode = rollouts.get(episode_id)
        fd, path = tempfile.mkstemp(prefix="rollout-", suffix=".zip", dir=rollouts.root)
        os.close(fd)
        try:
            with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_STORED) as archive:
                for name in ("manifest.json", "observations.raw", "observations.raw-wal", "observations.raw-shm", "executor-events.jsonl", "events.jsonl", "worker-status.json"):
                    source = directory / name
                    if source.is_file():
                        archive.write(source, name)
                if episode.get("cobot_raw_path"):
                    raw = service._capture_root() / "rlt_rollout_raw" / episode_id
                    for candidate in (raw / "raw", raw):
                        if str(candidate) != episode["cobot_raw_path"] or candidate.resolve() != candidate:
                            continue
                        for source in (candidate / "episode0").rglob("*"):
                            if source.is_file() and source.resolve() == source:
                                archive.write(source, "raw/" + source.relative_to(candidate).as_posix())
                        break
            return FileResponse(path, filename=f"rollout-{episode_id}.zip",
                                background=BackgroundTask(os.unlink, path))
        except Exception:
            os.unlink(path)
            raise

    @app.post("/api/inference/backend")
    def inference_backend(body: BackendRequest):
        arm_controls.require_idle()
        with rollouts.lock:
            arm_controls.require_idle()
            rollouts.require_idle()
            if not hasattr(inference, "select_backend"):
                raise DomainError("此部署尚未启用多推理后端", 409)
            return inference.select_backend(body.backend, body.expected_backend)

    @app.get("/api/inference/status")
    def inference_status():
        state = inference.status()
        # Do not wait for finish RPC/disk work on the live status path.
        current = rollouts.current
        return {**state, "rollout": dict(current) if current else None}

    @app.post("/api/inference/start")
    def inference_start(body: InferenceRequest, backend: str | None = None):
        return recorded_action("start", body, backend)

    @app.post("/api/inference/strategy")
    def inference_strategy(body: StrategyRequest, backend: str | None = None):
        if body.model_hz is not None or body.publish_hz is not None:
            options = (None, body.critic_use_measured_positions, body.model_hz, body.publish_hz)
        elif body.critic_use_measured_positions is not None:
            options = (None, body.critic_use_measured_positions)
        else:
            options = ()
        return inference_call("start_strategy", body.checkpoint_path, body.prompt, body.rlt_source,
                              body.execution_horizon, *options, backend=backend)

    @app.post("/api/inference/settings")
    def inference_settings(body: ExecutionSettingsRequest, backend: str | None = None):
        if body.model_hz is None and body.publish_hz is None and body.execution_horizon is not None:
            return inference_call("set_execution_horizon", body.execution_horizon, backend=backend)
        return inference_call("set_execution_settings", body.execution_horizon, body.model_hz, body.publish_hz,
                              backend=backend)

    @app.post("/api/inference/rtc")
    def inference_rtc(body: InferenceRTCRequest, backend: str | None = None):
        return inference_call("set_inference_rtc", body.enabled, backend=backend)

    @app.post("/api/inference/training-rtc")
    def training_rtc(body: TrainingRTCRequest, backend: str | None = None):
        return inference_call("set_training_rtc", body.enabled, body.checkpoint_path, backend=backend)

    @app.post("/api/inference/rlt")
    def inference_rlt(body: InferenceRTCRequest, backend: str | None = None):
        return inference_call("set_rlt_enabled", body.enabled, backend=backend)

    @app.get('/api/inference/rlt/sources')
    def inference_rlt_sources(checkpoint_path: str, prompt: str = '', backend: str | None = None):
        if hasattr(inference, 'training_sources'):
            if hasattr(inference, 'providers'):
                return inference.training_sources(checkpoint_path, prompt, expected=backend)
            if backend not in {None, 'enactive'}:
                raise DomainError('未配置此推理后端。', 409)
            return inference.training_sources(checkpoint_path, prompt)
        return {'enabled':False, 'options':[]}

    @app.post("/api/inference/strategy/stop")
    def inference_strategy_stop(backend: str | None = None):
        return inference_call("stop_strategy", backend=backend)

    @app.post("/api/inference/enable")
    def inference_enable(backend: str | None = None):
        return inference_call("control", "enable", backend=backend)

    @app.post("/api/inference/prepare")
    def inference_prepare(backend: str | None = None):
        return inference_call("control", "prepare", backend=backend)

    @app.post("/api/inference/pause")
    def inference_pause(backend: str | None = None):
        return inference_call("control", "pause", backend=backend)

    @app.post("/api/inference/reset")
    def inference_reset(backend: str | None = None):
        return inference_call("control", "reset", backend=backend)

    @app.post("/api/inference/stage1")
    def inference_stage1(body: InferenceRequest, backend: str | None = None):
        if getattr(provider, "supervisor", None) is not None:
            return inference_call("action", "stage1", body.model_dump(), backend=backend)
        return recorded_action("stage1", body, backend)

    @app.post("/api/inference/stage2")
    def inference_stage2(body: InferenceRequest, backend: str | None = None):
        return inference_call("action", "stage2", body.model_dump(exclude={"record_rollout"}), backend=backend)

    @app.post("/api/inference/rlt/control")
    def rlt_control(body: RLTControlRequest, backend: str | None = None):
        return inference_call("rlt_control", body.model_dump(), backend=backend)

    @app.get("/api/training/jobs")
    def training_jobs(summary: bool = False):
        native_jobs = getattr(inference, "native_training_jobs", None)
        if summary:
            return {"jobs": training.jobs() + (native_jobs() if native_jobs else [])}
        return training.describe()

    @app.post("/api/training/jobs")
    def training_start(body: TrainingJobRequest):
        with service.lock:
            if body.kind in {"train", "resume", "warmup"}:
                if control_modes.enabled:
                    control_modes.require("inference")
                row = inference.status()
                if row.get("execution_provider", row.get("backend", "enactive")) != "enactive":
                    raise DomainError("请先切换到 Enactive 后端，再创建 RLT 训练任务", 409)
                if any(row.get(k) for k in ("inference_active", "dagger_active", "stage2_active", "preparing", "arm_operation")):
                    raise DomainError("请先暂停推理并结束当前执行会话", 409)
                if training.profiles.get(body.profile, {}).get("require_prepared") and row.get("arm_state") != "prepared":
                    raise DomainError("请先完成机械臂预备，再创建在线训练任务；训练启动不会自动移动机械臂", 409)
                if any(row["state"] in {"STARTING", "RECORDING", "STOPPING"} for row in service.store.all("capture")):
                    raise DomainError("请先结束采集", 409)
                if replay.row["state"] in {"PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"}:
                    raise DomainError("请先结束回放", 409)
            result = training.create(body.profile, body.kind, source_job=body.source_job,
                                     artifact=body.artifact, request_id=body.request_id)
            if body.kind in {"train", "resume", "warmup"}:
                provider = getattr(inference, "episode_backend", inference)
                provider.urls["stage2"] = training.runtime_profile(body.profile, body.kind, body.source_job)["dashboard_url"]
            return result

    @app.get("/api/training/jobs/{identity}")
    def training_job(identity: str):
        return training.get(identity)

    @app.get("/api/training/jobs/{identity}/logs")
    def training_logs(identity: str):
        return {"text": training.logs(identity)}

    @app.get("/api/training/jobs/{identity}/artifacts")
    def training_artifacts(identity: str):
        return {"artifacts": training.artifacts(identity)}

    @app.get("/api/training/jobs/{identity}/metrics")
    def training_metrics(identity: str, history: bool = False, cursor: str | None = Query(None, max_length=96)):
        native_metrics = getattr(inference, "native_training_metrics", None)
        if native_metrics and identity.startswith("cobot-"):
            return native_metrics(identity, history=history, cursor=cursor)
        return training.metrics_snapshot(identity, history=history, cursor=cursor)

    @app.post("/api/training/jobs/{identity}/cancel")
    def training_cancel(identity: str):
        return training.cancel(identity)

    @app.post("/api/inference/dagger")
    def inference_dagger(body: InferenceRequest, backend: str | None = None):
        return recorded_action("dagger", body, backend)

    @app.post("/api/inference/dagger/control")
    def inference_dagger_control(body: DaggerControlRequest, backend: str | None = None):
        if body.action == "discard_session":
            if body.run_id:
                raise DomainError("RLT 请使用训练回合的丢弃入口", 409)
            arm_controls.require_idle()
            with rollouts.lock:
                selected = getattr(inference, "selected", "enactive")
                if backend is not None and backend != selected:
                    raise DomainError("推理后端已变化，未丢弃任何数据", 409)
                explicit = rollouts.get(body.rollout_id) if body.rollout_id else None
                if explicit is not None:
                    if (explicit.get("operation") != "dagger" or explicit.get("backend") != selected
                            or (explicit is not rollouts.current and explicit["state"] != "DISCARDED")):
                        raise DomainError("当前录制归属不匹配，未丢弃任何数据", 409)
                    # A named current Rollout is sufficient authority to cancel
                    # publication, but never to control an unrelated executor.
                    rollouts.request_discard(explicit["id"])
                # Resolve the executor owner before any motion/control request.
                # Do not hold capture.lock: finishing a human takeover calls back
                # into the external recording boundary endpoint.
                if hasattr(inference, "handoff"):
                    state = inference.handoff(expected=backend)
                else:
                    if backend not in {None, "enactive"}:
                        raise DomainError("推理后端不匹配", 409)
                    state = inference.dagger_handoff_status()
                if (state.get("dagger") or {}).get("session_id") != body.session_id:
                    raise DomainError("DAgger 会话已经变化；上传已取消，但执行停止尚未确认" if explicit else
                                      "DAgger 会话已经变化，未丢弃任何数据", 409)
                if explicit is not None and explicit["state"] == "DISCARDED":
                    return {**state, "rollout": explicit, "message": "本轮已丢弃，不转换、不上传。"}
                episode = rollouts.current
                if not episode:
                    previous = next((r for r in rollouts.rows.values()
                                     if r.get("dagger_session_id") == body.session_id
                                     and r["state"] == "DISCARDED"), None)
                    if previous:
                        return {**state, "rollout": previous, "message": "本轮已丢弃，不转换、不上传。"}
                    raise DomainError("没有可丢弃的当前 DAgger 整段录制", 409)
                if (episode.get("operation") != "dagger"
                        or episode.get("dagger_session_id") != body.session_id
                        or (backend is not None and episode.get("backend") != backend)):
                    raise DomainError("当前录制归属不匹配；已指定本轮的上传已取消，但执行停止尚未确认" if explicit else
                                      "当前录制归属不匹配，未丢弃任何数据", 409)
                def finish():
                    request = {**body.model_dump(exclude={"rollout_id"}), "action": "finish"}
                    if hasattr(inference, "handoff"):
                        return inference.handoff(request, expected=backend)
                    return inference.dagger_handoff(request)
                # If the finish reply was lost, the same owner may already be idle.
                if not state.get("dagger_active"):
                    if (not episode.get("discard_requested") or state.get("inference_active")
                            or state.get("preparing") or (state.get("dagger") or {}).get("mode") != "hold"):
                        raise DomainError("当前 DAgger 会话未运行，未丢弃任何数据", 409)
                    def finish():
                        return None
                discarded = rollouts.discard(episode["id"], finish)
                return {**state, "dagger_active": False, "inference_active": False,
                        "dagger": {**state["dagger"], "mode": "hold", "active": False, "segment_id": None},
                        "rollout": discarded, "message": "本轮已丢弃，原始数据保留，不转换、不上传。"}
        if body.action in {"takeover", "resume", "save", "discard"} and not body.run_id:
            arm_controls.require_idle()
            # Existing DAgger control authority is checked atomically by the
            # executor. Neither Rollout disk work nor capture history is on this path.
            if hasattr(inference, "handoff"):
                return inference.handoff(body.model_dump(), expected=backend)
            if backend not in {None, "enactive"}:
                raise DomainError("推理后端不匹配", 409)
            return inference.dagger_handoff(body.model_dump())
        row = inference_call("dagger_control", body.model_dump(), backend=backend)
        if body.action == "finish" and rollouts.current:
            rollouts.end(rollouts.current["id"], reason="dagger_finished")
        return row

    @app.get("/api/inference/dagger/status")
    def inference_dagger_status(backend: str | None = None):
        if hasattr(inference, "handoff"):
            return inference.handoff(expected=backend)
        if backend not in {None, "enactive"}:
            raise DomainError("推理后端不匹配", 409)
        return inference.dagger_handoff_status()

    @app.get("/api/inference/dagger/episodes")
    def inference_dagger_episodes():
        return {"enabled": dagger_episodes.enabled, "episodes": dagger_episodes.rows(),
                "error": dagger_episodes.error, "auto_upload": True, 'data_route':'dagger',
                'dataset_path':dagger_episodes.current_dataset_path()}

    @app.post("/api/inference/dagger/episodes/{episode_id}/retry")
    def retry_dagger_episode(episode_id: str):
        dagger_episodes.retry(episode_id)
        return {"ok": True}

    @app.post("/api/inference/dagger/episodes/{episode_id}/delete", status_code=202)
    def delete_dagger_episode(episode_id: str):
        return dagger_episodes.delete(episode_id)

    @app.post("/api/inference/feedback")
    def inference_feedback(body: InferenceFeedbackRequest, backend: str | None = None):
        row = inference_call("action", "feedback", body.model_dump(), backend=backend)
        if rollouts.current:
            rollouts.end(rollouts.current["id"], "aborted" if body.result == "discard" else body.result,
                         reason="training_feedback", feedback_ack=True)
        return row

    @app.get("/api/cameras/{camera_id}/frame")
    def frame(camera_id: str, preview: Literal["full", "low"] = "full"):
        if camera_id not in {c["id"] for c in service.profile["cameras"]}:
            raise DomainError("相机不存在", 404)
        content = service.adapter.frame(camera_id)
        if not content:
            raise DomainError("暂未收到相机图像", 503)
        if preview == "low":
            # Preview only; recorded images remain at their original resolution.
            with Image.open(io.BytesIO(content)) as image:
                image.thumbnail((320, 320))
                output = io.BytesIO()
                image.convert("RGB").save(output, format="JPEG", quality=45)
                content = output.getvalue()
        return Response(
            content, media_type="image/jpeg", headers={"Cache-Control": "no-store"}
        )

    return app
