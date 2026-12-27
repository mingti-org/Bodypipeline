"""Read-only dataset file service for the always-running Visualizer.

The upstream application reads Hugging Face style ``<repo>/resolve/main/<path>``
URLs. The gateway exposes exactly that shape for every registered dataset, so one
long-lived Visualizer can show any number of datasets at once and "opening a
preview" only has to register a mapping, never start or stop a process.
"""

from __future__ import annotations

import asyncio
import hashlib
import mimetypes
import re
import stat
import threading
import time
from collections import OrderedDict
from pathlib import Path
from urllib.parse import unquote

from fastapi import Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.background import BackgroundTask

from pipeline.shared.core import DomainError, Store, digest

REPO_ORG = "bp"
REPO_PATTERN = re.compile(r"^bp/([A-Za-z0-9_-]{1,128})$")
REGISTRY_KIND = "preview"
DEFAULT_STREAM_LIMIT = 8
DEFAULT_STREAM_BUFFER = 256 * 1024
_GENERATION_CACHE_LIMIT = 1024
_GENERATION_CACHE: OrderedDict[str, tuple[tuple[int, ...], str]] = OrderedDict()
_GENERATION_LOCK = threading.Lock()


def repo_id_for(job_id: str) -> str:
    return f"{REPO_ORG}/{job_id}"


def dataset_generation(dataset: Path) -> str | None:
    """Return a cheap, change-sensitive fingerprint for preview authorization.

    Dataset writers publish in-place changes together with ``meta/info.json``
    (including ``bodypipeline_revision``). Fingerprinting that small file plus
    its stable stat identity catches atomic replacements and manual metadata
    changes without walking every video or Parquet shard on each request.
    """

    info = dataset / "meta" / "info.json"
    try:
        if info.is_symlink():
            return None
        entry = info.stat()
        if not stat.S_ISREG(entry.st_mode):
            return None
        identity = (
            entry.st_dev,
            entry.st_ino,
            entry.st_size,
            entry.st_mtime_ns,
            entry.st_ctime_ns,
        )
        key = str(info.absolute())
        with _GENERATION_LOCK:
            cached = _GENERATION_CACHE.get(key)
            if cached is not None and cached[0] == identity:
                _GENERATION_CACHE.move_to_end(key)
                return cached[1]
        raw = info.read_bytes()
        generation = digest(
            [
                "meta/info.json",
                entry.st_size,
                entry.st_mtime_ns,
                hashlib.sha256(raw).hexdigest(),
            ]
        )
        with _GENERATION_LOCK:
            _GENERATION_CACHE[key] = (identity, generation)
            _GENERATION_CACHE.move_to_end(key)
            while len(_GENERATION_CACHE) > _GENERATION_CACHE_LIMIT:
                _GENERATION_CACHE.popitem(last=False)
        return generation
    except OSError:
        return None


class FileStreamLimiter:
    """Process-local per-file concurrency guard for long-lived media streams."""

    def __init__(self, limit: int = DEFAULT_STREAM_LIMIT):
        self.limit = max(1, int(limit))
        self._lock = threading.Lock()
        self._active: dict[str, int] = {}
        self._acquired = 0
        self._rejected = 0

    def try_acquire(self, key: str) -> bool:
        with self._lock:
            active = self._active.get(key, 0)
            if active >= self.limit:
                self._rejected += 1
                return False
            self._active[key] = active + 1
            self._acquired += 1
            return True

    def release(self, key: str) -> None:
        with self._lock:
            active = self._active.get(key, 0)
            if active <= 1:
                self._active.pop(key, None)
            else:
                self._active[key] = active - 1

    def active(self, key: str) -> int:
        with self._lock:
            return self._active.get(key, 0)

    def stats(self) -> dict:
        with self._lock:
            return {
                "limit": self.limit,
                "active_total": sum(self._active.values()),
                "active_files": len(self._active),
                "acquired": self._acquired,
                "rejected": self._rejected,
            }


class PreviewRegistry:
    """Datasets that currently have a preview link, persisted as JSON files."""

    def __init__(
        self,
        store: Store,
        ttl: float,
        *,
        stream_limit: int = DEFAULT_STREAM_LIMIT,
        stream_buffer: int = DEFAULT_STREAM_BUFFER,
    ):
        self.store, self.ttl = store, ttl
        self.temporary = getattr(store, "temporary_previews", None)
        self.stream_buffer = max(64 * 1024, int(stream_buffer))
        self.streams = FileStreamLimiter(stream_limit)

    def register(self, job_id: str, dataset: Path) -> dict:
        row = {
            "id": job_id,
            "job_id": job_id,
            "repo_id": repo_id_for(job_id),
            "dataset_path": str(dataset),
            "page_path": f"/{repo_id_for(job_id)}/episode_0",
            "asset_generation": dataset_generation(dataset),
            "expires_at": time.time() + self.ttl,
            "created_at": time.time(),
        }
        if self.temporary is not None:
            with self.store.lock:
                self.prune()
                self.temporary[job_id] = row
            return row
        try:
            row["created_at"] = self.store.get(REGISTRY_KIND, job_id)["created_at"]
        except DomainError:
            pass
        self.store.put(REGISTRY_KIND, job_id, row)
        return row

    def refresh(self, job_id: str, dataset: Path | None = None) -> dict | None:
        """Re-register an open preview after an in-place dataset update."""

        if self.temporary is not None:
            return self.lookup(repo_id_for(job_id))
        try:
            existing = self.store.get(REGISTRY_KIND, job_id)
        except DomainError as exc:
            if exc.code != 404:
                raise
            return None
        path = Path(str(dataset or existing.get("dataset_path") or ""))
        if not str(path) or not (path / "meta/info.json").is_file():
            return None
        return self.register(job_id, path)

    def _row(self, repo_id: str) -> dict | None:
        match = REPO_PATTERN.fullmatch(repo_id)
        if not match:
            return None
        try:
            if self.temporary is not None:
                with self.store.lock:
                    row = self.temporary.get(match.group(1))
            else:
                row = self.store.get(REGISTRY_KIND, match.group(1))
        except DomainError as exc:
            if exc.code == 404:
                return None
            raise
        if not isinstance(row, dict):
            return None
        if row.get("job_id") != match.group(1):
            return None
        if not isinstance(row.get("expires_at"), (int, float)):
            return None
        if row["expires_at"] < time.time():
            return None
        return row

    @staticmethod
    def asset_matches(row: dict) -> bool:
        """Compare the registered asset generation with the current disk state."""

        stored = row.get("asset_generation")
        if stored is None:
            # Older registrations did not record a generation. New writes always
            # record one whenever meta/info.json exists.
            return True
        return stored == dataset_generation(Path(row["dataset_path"]))

    def check(
        self, repo_id: str, *, verify_asset: bool = False
    ) -> tuple[dict | None, str]:
        """Return ``(row, state)`` where state is ok/missing/expired/stale."""

        row = self._row(repo_id)
        if row is None:
            return None, "missing"
        if verify_asset and not self.asset_matches(row):
            return None, "stale"
        return row, "ok"

    def lookup(self, repo_id: str, *, verify_asset: bool = False) -> dict | None:
        row, _ = self.check(repo_id, verify_asset=verify_asset)
        return row

    def active(self) -> list[dict]:
        now = time.time()
        if self.temporary is not None:
            with self.store.lock:
                self.prune()
                rows = list(self.temporary.values())
        else:
            rows = self.store.query_records(
                REGISTRY_KIND, number_gte={"expires_at": now}
            )
        return sorted(rows, key=lambda r: r.get("created_at", 0), reverse=True)

    def remove(self, job_id: str) -> None:
        if self.temporary is not None:
            with self.store.lock:
                self.temporary.pop(job_id, None)
            return
        try:
            self.store.delete(REGISTRY_KIND, job_id)
        except DomainError as exc:
            if exc.code != 404:
                raise

    def prune(self) -> int:
        removed = 0
        now = time.time()
        if self.temporary is not None:
            with self.store.lock:
                expired = [key for key, row in self.temporary.items() if row["expires_at"] < now]
                for key in expired:
                    del self.temporary[key]
                return len(expired)
        rows = self.store.query_records(
            REGISTRY_KIND, number_lt={"expires_at": now}, with_ids=True
        )
        rows += self.store.query_records(
            REGISTRY_KIND, non_numeric={"expires_at"}, with_ids=True
        )
        for row in rows:
            self.remove(row["id"])
            removed += 1
        return removed


def _confined_file(root: Path, relative: str) -> Path | None:
    """Resolve ``relative`` under ``root`` or return None (never raise to clients)."""

    if not relative or "\0" in relative:
        return None
    root = root.resolve(strict=False)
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


def _byte_range(header: str | None, size: int) -> tuple[int, int] | None:
    if header is None:
        return None
    if not header.startswith("bytes=") or "," in header:
        raise ValueError("仅支持单个字节范围")
    start_text, end_text = header[6:].split("-", 1)
    if not start_text:
        length = int(end_text)
        if length <= 0:
            raise ValueError("无效的后缀范围")
        return max(0, size - length), size - 1
    start = int(start_text)
    end = min(size - 1, int(end_text)) if end_text else size - 1
    if start < 0 or start >= size or end < start:
        raise ValueError("范围超出文件")
    return start, end


def _stale_preview() -> JSONResponse:
    return JSONResponse(
        {"detail": "数据集资产已更新，请在管理台重新打开预览"},
        status_code=409,
        headers={"Cache-Control": "no-store"},
    )


def _invalid_range(size: int) -> Response:
    return Response(status_code=416, headers={"Content-Range": f"bytes */{size}"})


async def serve_dataset_file(
    request: Request,
    registry: PreviewRegistry,
    path: str,
    preview: dict | None = None,
):
    """Serve ``bp/<job>/resolve/main/<file>`` from the registered dataset root."""

    parts = path.split("/", 4)
    if len(parts) != 5 or parts[2] != "resolve" or parts[3] != "main":
        return Response(status_code=404)
    repo_id = f"{parts[0]}/{parts[1]}"
    row = preview if preview is not None else registry.lookup(repo_id)
    if row is None:
        return JSONResponse(
            {"detail": "预览已过期或不存在，请在管理台重新打开"},
            status_code=404,
            headers={"Cache-Control": "no-store"},
        )
    if row.get("repo_id") != repo_id:
        return JSONResponse(
            {"detail": "预览归属不匹配，请在管理台重新打开"},
            status_code=403,
            headers={"Cache-Control": "no-store"},
        )
    if not registry.asset_matches(row):
        return _stale_preview()
    root = Path(row["dataset_path"])
    relative = unquote(parts[4])
    target = await asyncio.to_thread(_confined_file, root, relative)
    if target is None:
        return Response(status_code=404, headers={"Cache-Control": "no-store"})
    try:
        size = (await asyncio.to_thread(target.stat)).st_size
    except OSError:
        return Response(status_code=404, headers={"Cache-Control": "no-store"})
    try:
        selected = _byte_range(request.headers.get("range"), size)
    except (ValueError, TypeError):
        return _invalid_range(size)
    media_type = (
        mimetypes.guess_type(target.name)[0] or "application/octet-stream"
    )
    if selected is None:
        start, end, status_code = 0, max(0, size - 1), 200
        length = size
    else:
        start, end = selected
        status_code = 206
        length = end - start + 1 if size else 0
    headers = {
        "Accept-Ranges": "bytes",
        "Cache-Control": "no-cache",
    }
    if status_code == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    if request.method == "HEAD":
        headers["Content-Length"] = str(length)
        return Response(status_code=status_code, media_type=media_type, headers=headers)

    stream_key = str(target)
    if not registry.streams.try_acquire(stream_key):
        return JSONResponse(
            {"detail": "该文件并发读取已满，请稍后重试"},
            status_code=429,
            headers={"Cache-Control": "no-store", "Retry-After": "1"},
        )
    headers["Content-Length"] = str(length)
    released = False

    def release() -> None:
        nonlocal released
        if not released:
            released = True
            registry.streams.release(stream_key)

    async def body():
        try:
            source = await asyncio.to_thread(target.open, "rb")
            try:
                await asyncio.to_thread(source.seek, start)
                remaining = length
                while remaining > 0:
                    chunk = await asyncio.to_thread(
                        source.read, min(registry.stream_buffer, remaining)
                    )
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    yield chunk
            finally:
                await asyncio.to_thread(source.close)
        finally:
            release()

    return StreamingResponse(
        body(),
        status_code=status_code,
        media_type=media_type,
        headers=headers,
        background=BackgroundTask(release),
    )


__all__ = [
    "PreviewRegistry",
    "REPO_ORG",
    "REGISTRY_KIND",
    "dataset_generation",
    "repo_id_for",
    "serve_dataset_file",
]
