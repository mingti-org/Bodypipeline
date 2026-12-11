"""Background packaging and resumable upload; recorded source files are retained."""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
from pathlib import Path

import httpx

from pipeline.shared.core import DomainError, atomic_json, digest, file_hash

from .adapters.registry import backend_for_record


class UploadAgent:
    def __init__(self, service):
        self.service = service
        self.settings = service.settings
        self.active = {}
        service.uploader = self

    def request_cancel(self, cid):
        """Signal cancellation immediately; never wait on network I/O in delete."""
        with self.service.lock:
            job = self.active.get(cid)
            if not job:
                return
            job["cancel"].set()
            abort = job.get("abort")
        if abort:
            def close_transport():
                try:
                    abort()
                except Exception:
                    pass
            threading.Thread(target=close_transport, daemon=True,
                             name="cancel-upload").start()

    def _job(self, cid):
        with self.service.lock:
            return self.active.setdefault(cid, {"cancel": threading.Event(), "done": threading.Event()})

    def update(self, cid, **changes):
        # Merge into the latest record so status polling cannot lose progress,
        # and transfer progress cannot overwrite recorder state.
        with self.service.lock:
            row = self.service.store.get("capture", cid)
            if row.get("discard_requested") and changes.get("upload_state") in {"ACKED", "RETRY", "QUEUED", "UPLOADING", "SEALING"}:
                changes.update(upload_state="CANCELLED", retry_at=0, upload_error=None)
            row.update(changes)
            return self.service.save(row)

    def process_once(self):
        with self.service.lock:
            rows = sorted(
                self.service.background_captures(), key=lambda row: row["created_at"]
            )
            row = next(
                (
                    row
                    for row in rows
                    if row["state"] == "SAVED"
                    and row.get("conversion_state") in {None, "DONE"}
                    and not row.get("capture_failed")
                    and not row.get("discard_requested")
                    and row["id"] not in self.active
                    and row.get("upload_state") in {"SEAL_PENDING", "QUEUED", "RETRY"}
                    and row.get("retry_at", 0) <= time.time()
                ),
                None,
            )
            if row is None:
                return False
            self._job(row["id"])
            sealing = row.get("upload_when") == "sealed" and not row.get("manifest_hash")
            row = self.update(row["id"], upload_state="SEALING" if sealing else "UPLOADING", upload_error=None)
        self.upload(row)
        return True

    def package(self, row):
        root = Path(row["raw_root"])
        if root.resolve() != root:
            raise DomainError("原始采集目录不能包含符号链接")
        manifest_path = root.parent / "manifest.json"
        if row.get("manifest_hash"):
            manifest = json.loads(manifest_path.read_text())
            if digest(manifest) != row["manifest_hash"]:
                raise DomainError("本地 Manifest 被修改，禁止上传")
            return manifest
        backend = backend_for_record(row)
        package = root.parent / backend.filename
        metadata = {
            "session_id": row["id"],
            "robot_id": row["robot_id"],
            "project_id": row["project_id"],
            "instruction": row["instruction"],
            "dataset_name": row["dataset_name"],
            "task_name": row.get("task_name", row["dataset_name"]),
            "collector_name": row.get("collector_name", ""),
            "started_at": row["started_at"],
            "stopped_at": row.get("stopped_at"),
            "capture_mode": row["mode"],
            "profile_hash": row["profile_hash"],
            **{key: row[key] for key in ("source", "source_episode_id", "source_session_id", "checkpoint")
               if row.get(key)},
            **({"rollout": row["rollout_metadata"]} if row.get("source") == "rollout" and row.get("rollout_metadata") else {}),
        }
        stats = backend.package(root, package, row["profile"], metadata=metadata)
        manifest = {
            **metadata,
            "manifest_version": 1,
            "raw_format": backend.raw_format,
            "control_mode": "teleoperation",
            "profile": row["profile"],
            "complete": True,
            "files": [
                {
                    "path": backend.filename,
                    "size_bytes": stats["size_bytes"],
                    "sha256": file_hash(package),
                }
            ],
        }
        atomic_json(manifest_path, manifest)
        self.update(
            row["id"],
            package_path=str(package),
            sealed_sources=stats.get("sealed_sources", []),
            manifest_hash=digest(manifest),
            total_bytes=stats["size_bytes"],
            uploaded_bytes=0,
        )
        return manifest

    def upload(self, row):
        cid = row["id"]
        job = self._job(cid)
        def check_cancelled():
            if job["cancel"].is_set() or self.service.store.get("capture", cid).get("discard_requested"):
                raise DomainError("上传已取消")
        try:
            check_cancelled()
            manifest = self.package(row)
            check_cancelled()
            if row["upload_state"] == "SEALING":
                self.update(cid, upload_state="QUEUED", retry_at=0, upload_error=None)
                return
            manifest_hash = digest(manifest)
            root = Path(row["raw_root"]).parent
            for spec in self.service.store.get("capture", cid).get("sealed_sources", []):
                source = Path(row["raw_root"]) / spec["path"]
                if source.resolve() != source or not source.is_file() or file_hash(source) != spec["sha256"]:
                    raise DomainError(f"封存后原始文件发生变化：{spec['path']}")
            for spec in manifest["files"]:
                path = root / spec["path"]
                if (path.resolve() != path or not path.is_file()
                        or path.stat().st_size != spec["size_bytes"] or file_hash(path) != spec["sha256"]):
                    raise DomainError(f"封存后文件发生变化：{spec['path']}")
            if "upload_ssh" in self.settings.capture:
                from .ssh_upload import upload_package

                receipt = upload_package(
                    self.settings,
                    row,
                    manifest,
                    lambda done: self.update(cid, uploaded_bytes=done),
                    cancel_event=job["cancel"],
                )
                self.update(
                    cid,
                    upload_id=cid,
                    upload_state="ACKED",
                    receipt=receipt,
                    remote_path=receipt["remote_path"],
                    attempts=0,
                    uploaded_bytes=sum(spec["size_bytes"] for spec in manifest["files"]),
                    retry_at=0,
                    uploaded_at=time.time(),
                    upload_error=None,
                )
                return
            with httpx.Client(
                base_url=self.settings.server_url,
                headers={"Authorization": f"Bearer {self.settings.device_token}"},
                timeout=10,
                trust_env=False,
            ) as http:
                with self.service.lock:
                    job["abort"] = http.close

                def call(method, path, **kwargs):
                    check_cancelled()
                    response = http.request(method, path, **kwargs)
                    if response.status_code >= 400:
                        detail = response.text
                        for secret in (self.settings.device_token, self.settings.token):
                            if secret:
                                detail = detail.replace(secret, "[REDACTED]")
                        raise DomainError(f"服务器 {response.status_code}: {detail[:400]}", response.status_code)
                    return response.json()

                info = call(
                    "POST",
                    "/device/uploads",
                    json={
                        "manifest": manifest,
                        "target": row.get("remote_target", "default"),
                        "prefix": row.get("remote_prefix", ""),
                    },
                )
                uid = info["id"]
                self.update(cid, upload_id=uid)
                status = call("GET", f"/device/uploads/{uid}")
                if status["manifest_hash"] != manifest_hash:
                    raise DomainError("远端清单摘要不匹配")
                done = sum(status["offsets"])
                self.update(cid, uploaded_bytes=done)
                for index, spec in enumerate(manifest["files"]):
                    path = root / spec["path"]
                    if path.resolve() != path or file_hash(path) != spec["sha256"]:
                        raise DomainError(f"封存后文件发生变化：{spec['path']}")
                    offset = status["offsets"][index]
                    if not 0 <= offset <= spec["size_bytes"]:
                        raise DomainError("远端续传偏移无效")
                    with path.open("rb") as stream:
                        stream.seek(offset)
                        while offset < spec["size_bytes"]:
                            data = stream.read(
                                min(self.settings.chunk_bytes, status["chunk_bytes"])
                            )
                            result = call(
                                "PUT",
                                f"/device/uploads/{uid}/files/{index}",
                                params={"offset": offset},
                                content=data,
                                headers={
                                    "X-Chunk-SHA256": hashlib.sha256(data).hexdigest()
                                },
                            )
                            if not offset < result["offset"] <= spec["size_bytes"]:
                                raise DomainError("远端上传偏移未前进")
                            done += result["offset"] - offset
                            offset = result["offset"]
                            stream.seek(offset)
                            self.update(cid, uploaded_bytes=done)
                try:
                    receipt = call("POST", f"/device/uploads/{uid}/complete")
                except DomainError as exc:
                    match = re.search(r"file_index=(\d+)", str(exc))
                    if match and exc.code == 422 and 0 <= int(match.group(1)) < len(manifest["files"]):
                        call(
                            "POST",
                            f"/device/uploads/{uid}/files/{int(match.group(1))}/reset",
                        )
                    raise
                if (
                    receipt["state"] != "COMMITTED"
                    or receipt["manifest_hash"] != manifest_hash
                ):
                    raise DomainError("没有有效持久化回执")
                self.update(
                    cid,
                    upload_state="ACKED",
                    receipt=receipt,
                    attempts=0,
                    uploaded_bytes=sum(
                        spec["size_bytes"] for spec in manifest["files"]
                    ),
                    retry_at=0,
                    uploaded_at=time.time(),
                    upload_error=None,
                )
        except Exception as exc:
            if job["cancel"].is_set() or self.service.store.get("capture", cid).get("discard_requested"):
                self.update(cid, upload_state="CANCELLED", upload_error=None, retry_at=0)
                return
            attempts = row.get("attempts", 0) + 1
            self.update(
                cid,
                upload_state="RETRY",
                upload_error=str(exc),
                attempts=attempts,
                retry_at=time.time() + min(300, 2 ** min(attempts, 8)),
            )
        finally:
            with self.service.lock:
                self.active.pop(cid, None)
                job["done"].set()
