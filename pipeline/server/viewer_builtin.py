"""FastAPI-native LeRobot Visualizer hosting.

The built-in mode serves a prebuilt static bundle from the Server process.
There is no Next.js, Bun, proxy hop, child process or per-preview service.
Dataset files remain confined to registered preview roots and every request
re-checks the preview TTL before returning data.
"""

from __future__ import annotations

import asyncio
import mimetypes
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse

from pipeline.shared.core import DomainError
from pipeline.shared.web import ASSETS

from .viewer_data import _confined_file, serve_dataset_file
from .viewer_gateway import builtin_enabled

VIEWER_STATIC = Path(__file__).resolve().parent / "viewer_static"
_STATIC_TYPES = {
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".html": "text/html; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".map": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
    ".woff": "font/woff",
    ".txt": "text/plain; charset=utf-8",
}


def viewer_index_path() -> Path:
    return VIEWER_STATIC / "index.html"


def viewer_index_available() -> bool:
    return viewer_index_path().is_file()


def _missing_preview() -> JSONResponse:
    return JSONResponse(
        {"detail": "预览已过期或不存在，请在管理台重新打开"},
        status_code=404,
        headers={"Cache-Control": "no-store"},
    )


def _stale_preview() -> JSONResponse:
    return JSONResponse(
        {"detail": "数据集资产已更新，请在管理台重新打开预览"},
        status_code=409,
        headers={"Cache-Control": "no-store"},
    )


def _registered_preview(registry, dataset_id: str):
    row, state = registry.check(
        f"bp/{dataset_id}", verify_asset=True
    )
    if row is not None:
        return row, None
    if state == "stale":
        return None, _stale_preview()
    return None, _missing_preview()


def _index_response() -> FileResponse:
    index = viewer_index_path()
    if not index.is_file():
        raise DomainError("内置预览前端资源缺失，请重新构建发布包", 503)
    return FileResponse(
        index,
        media_type="text/html; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


def _confined_static(relative: str) -> Path | None:
    if not relative or "\0" in relative or relative.startswith("/"):
        return None
    root = VIEWER_STATIC.resolve(strict=False)
    candidate = (root / relative).resolve(strict=False)
    if not candidate.is_relative_to(root):
        return None
    current = root
    for part in candidate.relative_to(root).parts:
        current = current / part
        if current.is_symlink():
            return None
    if not candidate.is_file():
        return None
    return candidate


def register_builtin_routes(app: FastAPI, transport) -> None:
    """Register the built-in read-only preview and interaction routes."""

    from .episode_ratings import register_rating_routes
    from .viewer_qc import register_qc_routes

    register_rating_routes(app, transport)
    register_qc_routes(app, transport)

    @app.get("/bp/{dataset_id}/trash")
    async def trash_page(dataset_id: str):
        _, error = _registered_preview(transport.registry, dataset_id)
        if error is not None:
            return error
        return await transport.recycle_page(dataset_id)

    @app.api_route(
        "/bp/{dataset_id}/resolve/main/{relative:path}",
        methods=["GET", "HEAD"],
    )
    async def dataset_file(request: Request, dataset_id: str, relative: str):
        preview, error = _registered_preview(transport.registry, dataset_id)
        if error is not None:
            return error
        return await serve_dataset_file(
            request,
            transport.registry,
            f"bp/{dataset_id}/resolve/main/{relative}",
            preview,
        )

    @app.api_route(
        "/bp/{dataset_id}/episode_{episode}",
        methods=["GET", "HEAD"],
    )
    async def episode_page(dataset_id: str, episode: str):
        _, error = _registered_preview(transport.registry, dataset_id)
        if error is not None:
            return error
        if not episode.isdigit():
            return JSONResponse({"detail": "Episode 路径无效"}, status_code=404)
        status = await asyncio.to_thread(
            transport.recycle.status, f"bp/{dataset_id}"
        )
        if int(episode) >= status["total_episodes"] or any(
            entry["episode"] == int(episode) for entry in status["entries"]
        ):
            return RedirectResponse(
                f"/bp/{dataset_id}/trash",
                status_code=303,
                headers={"Cache-Control": "no-store"},
            )
        return _index_response()

    @app.api_route("/bp/{dataset_id}/batch", methods=["GET", "HEAD"])
    async def batch_page(dataset_id: str):
        _, error = _registered_preview(transport.registry, dataset_id)
        if error is not None:
            return error
        return _index_response()

    @app.get("/api/preview-assets/{dataset_id}")
    async def preview_assets(dataset_id: str):
        preview, error = _registered_preview(transport.registry, dataset_id)
        if error is not None:
            return error
        root = Path(preview["dataset_path"])
        progress_files = [
            name
            for name in ("sarm_progress.parquet", "srm_progress.parquet")
            if _confined_file(root, name) is not None
        ]
        return JSONResponse(
            {"progress_files": progress_files},
            headers={"Cache-Control": "no-store"},
        )

    @app.api_route("/bp/{dataset_id}", methods=["GET", "HEAD"])
    async def dataset_root(dataset_id: str):
        _, error = _registered_preview(transport.registry, dataset_id)
        if error is not None:
            return error
        return RedirectResponse(
            f"/bp/{dataset_id}/episode_0",
            status_code=307,
            headers={"Cache-Control": "no-store"},
        )

    @app.api_route("/bp/{dataset_id}/{path:path}", methods=["GET", "HEAD"])
    async def unknown_preview_path(dataset_id: str, path: str):
        return JSONResponse(
            {"detail": "预览资源不存在"},
            status_code=404,
            headers={"Cache-Control": "no-store"},
        )

    @app.api_route("/_data/{path:path}", methods=["GET", "HEAD"])
    async def data(request: Request, path: str):
        return await transport.data(request, path)

    @app.api_route("/_viewer/{path:path}", methods=["GET", "HEAD"])
    async def viewer_asset(path: str):
        target = _confined_static(path)
        if target is None:
            return JSONResponse({"detail": "静态资源不存在"}, status_code=404)
        media_type = (
            _STATIC_TYPES.get(target.suffix.lower())
            or mimetypes.guess_type(target.name)[0]
            or "application/octet-stream"
        )
        cache = (
            "public, max-age=31536000, immutable"
            if path.startswith("assets/")
            else "no-cache"
        )
        return FileResponse(
            target,
            media_type=media_type,
            headers={"Cache-Control": cache},
        )

    @app.api_route("/favicon.ico", methods=["GET", "HEAD"])
    async def favicon():
        target = _confined_static("favicon.ico")
        if target is None:
            return JSONResponse({"detail": "图标不存在"}, status_code=404)
        return FileResponse(
            target,
            media_type="image/x-icon",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    @app.get("/bodypipeline-icon.png")
    @app.get("/bodypipeline-mark.png")
    def bodypipeline_asset(request: Request):
        return FileResponse(ASSETS / request.url.path.removeprefix("/"))

    @app.api_route("/_next/{path:path}", methods=["GET", "HEAD"])
    async def retired_next_asset(path: str):
        return JSONResponse(
            {"detail": "内置预览不再提供 Next.js 资源"},
            status_code=404,
            headers={"Cache-Control": "no-store"},
        )


__all__ = [
    "VIEWER_STATIC",
    "builtin_enabled",
    "register_builtin_routes",
    "viewer_index_available",
    "viewer_index_path",
]
