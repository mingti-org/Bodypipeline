"""Archive completed capture episodes independently of the Server upload."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path

from pipeline.shared.core import DomainError, atomic_json, digest, file_hash, fsync_dir

from .nas_archive_ssh import SshArchive

EPISODE_FILE = re.compile(r"episode[1-9][0-9]*\.(?:hdf5|raw)")


def _identity(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


class NasArchiveAgent:
    """Keep NAS archival independent from the Client and Server upload queues."""

    def __init__(self, service):
        self.service = service
        self.settings = service.settings
        configured = self.settings.capture.get("nas_archive") or {}
        self.config = dict(configured) if isinstance(configured, dict) else {}
        self.enabled = self.config.get("enabled") is True
        self.transport = self.config.get("transport", "nfs")
        self.root = (
            Path(self.config["root"]).expanduser().absolute()
            if self.config.get("root")
            else None
        )
        self.require_mount = self.config.get("require_mount", True) is not False
        self.mount_source = self.config.get("mount_source")
        self.poll_seconds = max(0.2, float(self.config.get("poll_seconds", 5)))
        self.chunk_bytes = max(
            1024 * 1024,
            min(int(self.config.get("chunk_bytes", 8 * 1024**2)), 64 * 1024**2),
        )
        self.active = {}
        self.stop_event = threading.Event()
        self.thread = None
        service.nas_archive = self

    def start(self):
        if not self.enabled or self.thread is not None:
            return
        self.thread = threading.Thread(
            target=self._run,
            daemon=True,
            name="nas-archive",
        )
        self.thread.start()

    def close(self):
        self.stop_event.set()
        # NFS operations can block indefinitely when the server disappears.
        # The thread is daemonized so Client shutdown is never held by the mount.
        thread = self.thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2)

    def _run(self):
        while not self.stop_event.wait(self.poll_seconds):
            try:
                self.process_once()
                self.service.nas_archive_error = None
            except Exception as exc:  # noqa: BLE001 - daemon keeps archiving later
                self.service.nas_archive_error = str(exc)

    def request_cancel(self, cid):
        with self.service.lock:
            cancel = self.active.get(cid)
        if cancel is not None:
            cancel.set()

    def _update(self, cid, **changes):
        with self.service.lock:
            row = self.service.store.get("capture", cid)
            if row.get("discard_requested") and changes.get("nas_state") != "CANCELLED":
                raise DomainError("NAS 归档已取消")
            row.update(changes)
            return self.service.save(row)

    def _check_cancel(self, cid, cancel):
        if cancel.is_set() or self.stop_event.is_set():
            raise DomainError("NAS 归档已取消")
        with self.service.lock:
            if self.service.store.get("capture", cid).get("discard_requested"):
                raise DomainError("NAS 归档已取消")

    def _eligible(self, row):
        return (
            row.get("nas_archive_requested") is True
            and row.get("state") == "SAVED"
            and row.get("conversion_state") in {None, "DONE"}
            and not row.get("capture_failed")
            and not row.get("discard_requested")
            and row.get("nas_state") not in {"ACKED", "CANCELLED"}
            and row.get("nas_retry_at", 0) <= time.time()
            and row["id"] not in self.active
        )

    def process_once(self):
        """Archive at most one completed episode."""
        if not self.enabled:
            return False
        with self.service.lock:
            rows = sorted(
                self.service.store.all("capture"),
                key=lambda row: (row.get("created_at", 0), row["id"]),
            )
            row = next((item for item in rows if self._eligible(item)), None)
            if row is None:
                return False
            cid = row["id"]
            cancel = threading.Event()
            self.active[cid] = cancel
            self._update(cid, nas_state="QUEUED", nas_error=None)
        try:
            self._validate_ready()
            row = self.service.store.get("capture", cid)
            manifest, receipt = self._archive(row, cancel)
            self._update(
                cid,
                nas_state="ACKED",
                nas_receipt=receipt,
                nas_path=receipt["remote_path"],
                nas_file_path=self._nas_file_path(receipt),
                nas_attempts=0,
                nas_total_bytes=sum(item["size_bytes"] for item in manifest["files"]),
                nas_uploaded_bytes=sum(
                    item["size_bytes"] for item in manifest["files"]
                ),
                nas_retry_at=0,
                nas_uploaded_at=time.time(),
                nas_error=None,
            )
        except DomainError as exc:
            with self.service.lock:
                latest = self.service.store.get("capture", cid)
                cancelled = (
                    cancel.is_set()
                    or latest.get("discard_requested")
                )
                if cancelled:
                    latest.update(nas_state="CANCELLED", nas_error=None, nas_retry_at=0)
                else:
                    attempts = latest.get("nas_attempts", 0) + 1
                    latest.update(
                        nas_state="RETRY",
                        nas_attempts=attempts,
                        nas_error=str(exc),
                        nas_retry_at=0 if self.stop_event.is_set()
                        else time.time() + min(300, 2 ** min(attempts, 8)),
                    )
                self.service.save(latest)
        except Exception as exc:  # noqa: BLE001 - preserve retry state for I/O errors
            with self.service.lock:
                latest = self.service.store.get("capture", cid)
                attempts = latest.get("nas_attempts", 0) + 1
                latest.update(
                    nas_state="RETRY",
                    nas_attempts=attempts,
                    nas_error=str(exc),
                    nas_retry_at=time.time() + min(300, 2 ** min(attempts, 8)),
                )
                self.service.save(latest)
        finally:
            with self.service.lock:
                self.active.pop(cid, None)
        return True

    def _validate_ready(self):
        if self.root is None or not Path(self.config["root"]).is_absolute():
            raise DomainError("NAS 归档需配置绝对根目录")
        if self.transport == "ssh":
            return
        if self.transport != "nfs":
            raise DomainError("未知 NAS 归档传输方式")
        if str(self.root) == "/" or self.root.is_symlink():
            raise DomainError("NAS 归档根目录不安全")
        if self.root.resolve() != self.root:
            raise DomainError("NAS 归档根目录不能包含符号链接")
        if self.require_mount:
            if not self.root.is_dir():
                raise DomainError("NAS 归档根目录不存在，挂载可能已断开")
            result = subprocess.run(
                ["findmnt", "-T", str(self.root), "-n", "-o", "SOURCE,FSTYPE"],
                capture_output=True,
                check=False,
                text=True,
                timeout=10,
            )
            fields = result.stdout.strip().split()
            if result.returncode or len(fields) != 2 or not fields[1].startswith("nfs"):
                raise DomainError("NAS 归档目录不是已挂载的 NFS 文件系统")
            if self.mount_source and fields[0] != self.mount_source:
                raise DomainError(
                    f"NAS 挂载源不匹配：期望 {self.mount_source}，实际 {fields[0]}"
                )
        self.root.mkdir(parents=True, exist_ok=True)

    def _source_specs(self, row):
        data_root = self.settings.capture.get("data_root")
        if not data_root:
            raise DomainError("NAS 归档需要配置 capture.data_root")
        capture_root = Path(data_root).expanduser().absolute()
        directory = Path(row["data_path"]).expanduser().absolute()
        if (
            capture_root.resolve() != capture_root
            or directory.resolve() != directory
            or not directory.is_relative_to(capture_root)
        ):
            raise DomainError("采集目录不属于配置的数据根目录")
        raw = Path(row["raw_root"]) / "episode0"
        candidates = (
            (row.get("published_path"), raw / "episode.hdf5"),
            (row.get("published_raw_path"), raw / "episode.raw"),
        )
        files = []
        for configured, fallback in candidates:
            file = Path(configured) if configured else fallback
            if not file.is_file():
                if configured:
                    raise DomainError(f"已保存采集文件不存在：{file}")
                continue
            if (
                file.resolve() != file
                or not EPISODE_FILE.fullmatch(file.name)
                or directory not in file.parents
            ):
                raise DomainError("采集归档文件路径不安全")
            before = _identity(file)
            sha256 = file_hash(file)
            if _identity(file) != before:
                raise DomainError(f"采集文件在归档前发生变化：{file.name}")
            files.append(
                {
                    "path": file.name,
                    "source": file,
                    "size_bytes": before[2],
                    "sha256": sha256,
                }
            )
        if not files:
            raise DomainError("没有可归档的 HDF5 或 RAW 文件")
        if len({item["path"] for item in files}) != len(files):
            raise DomainError("采集归档文件名重复")
        episodes = {Path(item["path"]).stem for item in files}
        if len(episodes) != 1:
            raise DomainError("HDF5 与 RAW 不属于同一个 episode")
        episode = episodes.pop()
        if not re.fullmatch(r"episode[1-9][0-9]*", episode):
            raise DomainError("NAS 归档只接受 episodeN 采集文件")
        return capture_root, directory.relative_to(capture_root), episode, files

    def _manifest(self, row, files):
        return {
            "archive_version": 1,
            "session_id": row["id"],
            "robot_id": row.get("robot_id"),
            "project_id": row.get("project_id"),
            "dataset_name": row.get("dataset_name"),
            "task_name": row.get("task_name"),
            "collector_name": row.get("collector_name"),
            "created_at": row.get("created_at"),
            "stopped_at": row.get("stopped_at"),
            "profile_hash": row.get("profile_hash"),
            "files": [
                {
                    "path": item["path"],
                    "size_bytes": item["size_bytes"],
                    "sha256": item["sha256"],
                }
                for item in files
            ],
        }

    def _archive(self, row, cancel):
        cid = row["id"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", cid) or ".." in cid:
            raise DomainError("NAS 归档会话标识不安全")
        _, relative, episode, files = self._source_specs(row)
        manifest = self._manifest(row, files)
        target = self.root / relative / episode
        self._check_cancel(cid, cancel)
        if self.transport == "ssh":
            total = sum(item["size_bytes"] for item in files)
            self._update(cid, nas_state="UPLOADING", nas_total_bytes=total,
                         nas_uploaded_bytes=0)
            last_update = time.monotonic()

            def progress(completed):
                nonlocal last_update
                self._check_cancel(cid, cancel)
                if time.monotonic() - last_update >= 1:
                    self._update(cid, nas_uploaded_bytes=completed)
                    last_update = time.monotonic()

            ssh = SshArchive(self.config)
            ssh.upload(relative / episode, target, manifest, files, self.chunk_bytes,
                       progress, cancel, self.stop_event)
            return manifest, {
                **self._receipt(target, manifest),
                "transport": "ssh-archive",
                "host": ssh.host,
            }
        if target.exists():
            self._verify_target(target, manifest, cancel)
            return manifest, self._receipt(target, manifest)

        incoming = self.root / ".incoming"
        incoming.mkdir(parents=True, exist_ok=True)
        if incoming.is_symlink() or incoming.resolve() != incoming:
            raise DomainError("NAS 归档暂存根目录不安全")
        staging = incoming / cid
        if staging.exists():
            if staging.parent != incoming or staging.name != cid:
                raise DomainError("NAS 暂存目录不安全")
            shutil.rmtree(staging)
        staging.mkdir()
        total = sum(item["size_bytes"] for item in files)
        completed = 0
        last_update = 0.0
        try:
            for item in files:
                self._check_cancel(row["id"], cancel)
                destination = staging / item["path"]
                part = staging / (item["path"] + ".part")
                offset = part.stat().st_size if part.is_file() else 0
                if offset > item["size_bytes"]:
                    part.unlink()
                    offset = 0
                with item["source"].open("rb") as source, part.open("ab") as output:
                    source.seek(offset)
                    while block := source.read(self.chunk_bytes):
                        self._check_cancel(row["id"], cancel)
                        output.write(block)
                        offset += len(block)
                        completed += len(block)
                        if time.monotonic() - last_update >= 1:
                            self._update(
                                row["id"],
                                nas_state="UPLOADING",
                                nas_total_bytes=total,
                                nas_uploaded_bytes=min(completed, total),
                            )
                            last_update = time.monotonic()
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(part, destination)
            atomic_json(staging / "archive-manifest.json", manifest)
            self._verify_target(staging, manifest, cancel)
            fsync_dir(staging)
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.rename(staging, target)
            except OSError:
                if not target.is_dir():
                    raise
                self._verify_target(target, manifest, cancel)
                shutil.rmtree(staging)
            fsync_dir(target.parent)
            return manifest, self._receipt(target, manifest)
        except BaseException:
            # A complete but corrupt temporary file must be recopied next time.
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)
            raise

    def _verify_target(self, directory, manifest, cancel):
        manifest_path = directory / "archive-manifest.json"
        if not manifest_path.is_file():
            raise DomainError("NAS 归档缺少 archive-manifest.json")
        stored = json.loads(manifest_path.read_text())
        if stored.get("session_id") != manifest["session_id"]:
            raise DomainError("NAS 归档目录属于另一个采集会话")
        if digest(stored) != digest(manifest):
            raise DomainError("NAS 归档 Manifest 与当前采集不一致")
        for spec in manifest["files"]:
            self._check_cancel(manifest["session_id"], cancel)
            file = directory / spec["path"]
            if (
                file.resolve() != file
                or not file.is_file()
                or file.stat().st_size != spec["size_bytes"]
                or file_hash(file) != spec["sha256"]
            ):
                raise DomainError(f"NAS 归档校验失败：{spec['path']}")

    def _receipt(self, target, manifest):
        return {
            "id": manifest["session_id"],
            "state": "COMMITTED",
            "transport": "nfs-archive",
            "remote_path": str(target),
            "manifest_hash": digest(manifest),
            "files": manifest["files"],
            "verified_by": "sha256",
            "committed_at": time.time(),
        }

    @staticmethod
    def _nas_file_path(receipt):
        for item in receipt["files"]:
            if item["path"].endswith(".hdf5"):
                return str(Path(receipt["remote_path"]) / item["path"])
        return None
