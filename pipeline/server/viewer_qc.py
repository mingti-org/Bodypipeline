"""Quality dashboard operations scoped to live, server-registered previews."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Literal

from fastapi import Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt

from pipeline.shared.core import DomainError

from .ai_video_review import AiVideoReviewManager, load_dataset_tasks
from .execution_identity import execution_principal
from .subset_export import SubsetExportManager


class FlagSnapshot(BaseModel):
    generation: StrictInt | None = Field(default=None, ge=0)
    flags: list[StrictInt] = Field(default_factory=list, max_length=100000)


class FlagUpdate(FlagSnapshot):
    version: Literal[2] = 2
    notice: str = Field(default="", max_length=2000)
    unmapped: FlagSnapshot | None = None
    criteria: dict | None = None
    previous_update: float = Field(default=0, ge=0, allow_inf_nan=False)


class ExportRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    excluded_episodes: list[StrictInt] = Field(default_factory=list, max_length=100000)
    output_name: str | None = Field(default=None, max_length=200)


class AiReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    excluded_episodes: list[StrictInt] = Field(default_factory=list, max_length=100000)
    prompt: str = Field(min_length=1, max_length=32000)
    provider: Literal["agy", "agy_gemini", "openai"]
    base_url: str | None = Field(default=None, max_length=2048)
    api_key: str | None = Field(default=None, max_length=4096, repr=False)
    model: str | None = Field(default=None, max_length=200)
    speed_factor: float = Field(default=2, ge=0.5, le=4)
    max_episodes: StrictInt | None = Field(default=None, gt=0)
    concurrency: StrictInt = Field(default=5, ge=1, le=10)
    reuse_cached: StrictBool = True
    target_episodes: list[StrictInt] | None = Field(default=None, min_length=1, max_length=100000)


def register_qc_routes(app, transport):
    settings = transport.settings
    store = transport.store
    flags_lock = threading.Lock()
    exports = transport.qc_export = SubsetExportManager(settings, store, transport.registry)
    review = transport.ai_review = AiVideoReviewManager(
        settings.root / "ai-review-tmp", state_root=settings.root / "state/ai_review"
    )

    def preview(dataset_id):
        return transport.require_preview_asset(f"bp/{dataset_id}")

    def selection(dataset_id, body, request):
        root = Path(preview(dataset_id)["dataset_path"])
        if not (root / "meta/episodes").is_dir():
            raise DomainError("独立导出和 AI 视频终审目前仅支持 LeRobot v3.0 分片数据集", 400)
        if transport.runner is not None:
            transport.runner.require_principal_path_access(execution_principal(settings, request), root)
        status = transport.recycle.status(f"bp/{dataset_id}")
        if (status.get("operation") or {}).get("state") in {"pending", "running"}:
            raise DomainError("数据集正在清理，请完成后再试", 409)
        excluded = {entry["episode"] for entry in status["entries"]}
        excluded.update(body.excluded_episodes)
        if any(index < 0 or index >= status["total_episodes"] for index in excluded):
            raise DomainError("筛选编号已失效，请刷新预览", 409)
        if len(excluded) >= status["total_episodes"]:
            raise DomainError("至少需要保留一条 Episode", 400)
        body.excluded_episodes = sorted(excluded)
        return root

    def read_flags(dataset_id):
        try:
            return {**store.get("review_flags", dataset_id), "exists": True}
        except DomainError as exc:
            if exc.code != 404:
                raise
            return {"exists": False, "flags": [], "criteria": {}, "updated_at": 0}

    @app.get("/api/review-flags/{dataset_id}")
    def get_flags(dataset_id: str):
        preview(dataset_id)
        return JSONResponse(read_flags(dataset_id), headers={"Cache-Control": "no-store"})

    @app.put("/api/review-flags/{dataset_id}")
    def update_flags(dataset_id: str, body: FlagUpdate):
        preview(dataset_id)
        status = transport.recycle.status(f"bp/{dataset_id}")
        if body.generation is None and status["cleanup_generation"] == 0:
            body.generation = 0
        if body.generation != status["cleanup_generation"]:
            raise DomainError("编号已更新，请刷新后重新标记", 409)
        if any(index < 0 or index >= status["total_episodes"] for index in body.flags):
            raise DomainError("Episode 编号超出范围", 400)
        with flags_lock:
            previous = read_flags(dataset_id)
            if body.previous_update != previous["updated_at"]:
                raise DomainError("其他页面已更新标记，请刷新后重试", 409)
            saved = body.model_dump(exclude={"previous_update"}, exclude_none=True)
            saved.update(
                exists=True, dataset_id=dataset_id, flags=sorted(set(body.flags)),
                updated_at=max(time.time(), previous["updated_at"] + 0.0001),
            )
            saved.setdefault("criteria", previous["criteria"])
            store.put("review_flags", dataset_id, saved)
            return saved

    @app.post("/api/qc-export/{dataset_id}", status_code=202)
    def start_export(dataset_id: str, body: ExportRequest, request: Request):
        selection(dataset_id, body, request)
        return exports.start(dataset_id, body.excluded_episodes, body.output_name)

    @app.get("/api/qc-export/{dataset_id}/{job_id}")
    def export_status(dataset_id: str, job_id: str):
        preview(dataset_id)
        record = exports.get(job_id)
        if record.get("dataset_id") != dataset_id:
            raise DomainError("导出任务不存在", 404)
        return record

    @app.get("/api/ai-review/config")
    def review_config():
        return review.public_config()

    @app.get("/api/ai-review/{dataset_id}")
    def review_history(dataset_id: str):
        root = Path(preview(dataset_id)["dataset_path"])
        result = review.list_jobs(dataset_id)
        result["dataset_tasks"] = list(dict.fromkeys(load_dataset_tasks(root).values()))
        return result

    @app.post("/api/ai-review/{dataset_id}", status_code=202)
    def start_review(dataset_id: str, body: AiReviewRequest, request: Request):
        root = selection(dataset_id, body, request)
        if body.api_key and request.url.scheme != "https":
            raise DomainError("请使用服务端配置的密钥，或通过 HTTPS 提交", 400)
        config = review.public_config()
        if body.provider != "agy":
            key = "default_base_url" if body.provider == "openai" else "default_gemini_base_url"
            endpoint = config[key].rstrip("/")
            if body.base_url and body.base_url.rstrip("/") != endpoint:
                raise DomainError("仅允许使用部署配置的审核服务地址", 400)
            body.base_url = endpoint or None
        if body.target_episodes and set(body.target_episodes).intersection(body.excluded_episodes):
            raise DomainError("复核对象已被剔除，请重新选择", 409)
        try:
            return review.start_job(dataset_id=dataset_id, dataset_root=root, **body.model_dump())
        except ValueError as exc:
            raise DomainError(str(exc), 400) from exc

    @app.get("/api/ai-review/{dataset_id}/{job_id}")
    def review_status(dataset_id: str, job_id: str):
        preview(dataset_id)
        record = review.get_job(dataset_id, job_id)
        if record is None:
            raise DomainError("审核任务不存在", 404)
        return record

    @app.post("/api/ai-review/{dataset_id}/{job_id}/cancel")
    def cancel_review(dataset_id: str, job_id: str):
        preview(dataset_id)
        record = review.cancel_job(dataset_id, job_id)
        if record is None:
            raise DomainError("审核任务不存在", 404)
        return record
