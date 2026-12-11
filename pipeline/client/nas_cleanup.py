"""Reclaim local capture files after independently verifying their Orion copy."""

import logging
import os
import re
import stat
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from pipeline.shared.core import DomainError, file_hash, fsync_dir

from .nas_archive import _identity
from .nas_archive_ssh import SshArchive

LOG = logging.getLogger(__name__)
PENDING = {"STAGING", "PURGING"}


def checked(path):
    if path.resolve() != path:
        raise DomainError(f"拒绝清理符号链接路径：{path}")
    return path


class NasCleanup:
    def __init__(self, archive, busy):
        self.archive = archive
        self.service = archive.service
        self.busy = busy
        self.config = archive.config.get("local_cleanup") or {}
        self.mode = self.config.get("mode", "off")
        if self.mode not in {"off", "preview", "delete"}:
            raise ValueError("无效的 NAS 本地清理模式")
        self.retention = max(60, float(self.config.get("retention_hours", 24)) * 3600)
        self.interval = max(30, float(self.config.get("interval_seconds", 1800)))
        self.next_run = 0
        self.restoring = set()
        self.thread = None
        self.last_scan = None

    def start(self):
        if self.mode == "off" or not self.archive.enabled or self.archive.transport != "ssh":
            return
        self.thread = threading.Thread(target=self.run, name="nas-cleanup", daemon=True)
        self.thread.start()

    def run(self):
        while not self.archive.stop_event.is_set():
            try:
                self.tick()
            except Exception:
                LOG.exception("NAS 本地清理检查失败")
            self.archive.stop_event.wait(self.interval)

    def eligible(self, row):
        return (
            self.archive.enabled and self.archive.transport == "ssh"
            and row["id"] not in self.restoring
            and row["state"] == "SAVED" and row.get("conversion_state") in (None, "DONE")
            and not any(row.get(key) for key in (
                "capture_failed", "discard_requested", "delete_pending", "nas_keep_local",
            ))
            and row.get("nas_local_state") != "PRUNED"
            and row.get("nas_state") == "ACKED"
            and (row.get("nas_receipt") or {}).get("transport") == "ssh-archive"
            and row.get("upload_state") in (None, "NONE", "ACKED")
            and (not row.get("upload_requested_at") or row.get("upload_state") == "ACKED")
            and row.get("nas_uploaded_at", 0) > 0
            and time.time() >= max(row["nas_uploaded_at"], row.get("nas_restored_at", 0)) + self.retention
        )

    def layout(self, row):
        root = checked(Path(self.service.settings.capture["data_root"]).expanduser().absolute())
        public = checked(Path(row["data_path"]))
        private = checked(Path(row["raw_root"]) / "episode0")
        cid = row["id"]
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", cid):
            raise DomainError("无效的采集会话标识")
        session = private.relative_to(root / ".bodypipeline" / "datasets").parts
        if len(session) != 5 or session[1:] != ("sessions", cid, "raw", "episode0"):
            raise DomainError("采集会话目录不符合可清理布局")
        if ".bodypipeline" in public.relative_to(root).parts or public == root:
            raise DomainError("采集发布目录无效")
        receipt = row["nas_receipt"]
        relative = Path(receipt["remote_path"]).relative_to(self.archive.root)
        if relative.parent != public.relative_to(root) or receipt["id"] != cid:
            raise DomainError("NAS 回执与本地会话不一致")
        if receipt.get("host") != self.archive.config.get("host") or receipt.get("state") != "COMMITTED":
            raise DomainError("NAS 回执与当前 Orion 配置不一致")
        if not re.fullmatch(r"[a-f0-9]{64}", receipt["manifest_hash"]):
            raise DomainError("NAS 回执缺少清单校验值")
        if {entry["path"] for entry in receipt["files"]} != {
            relative.name + ".hdf5", relative.name + ".raw",
        } or len(receipt["files"]) != 2 or not re.fullmatch(r"episode[1-9][0-9]*", relative.name):
            raise DomainError("NAS 回执必须包含 HDF5 和 RAW")
        files = []
        for entry in receipt["files"]:
            suffix = Path(entry["path"]).suffix
            published = checked(public / entry["path"])
            key = "published_path" if suffix == ".hdf5" else "published_raw_path"
            if str(published) != row.get(key):
                raise DomainError("发布路径与归档回执不一致")
            if entry["size_bytes"] <= 0 or not re.fullmatch(r"[a-f0-9]{64}", entry["sha256"]):
                raise DomainError("归档文件元数据无效")
            files.append((entry, published, checked(private / ("episode" + suffix))))
        return relative, checked(private.parent / ".nas-cleanup"), files

    @staticmethod
    def local_plan(files):
        plan = []
        for entry, public, private in files:
            st = public.lstat()
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 2 or not public.samefile(private):
                raise DomainError(f"存在额外硬链接或不是预期的采集文件：{public}")
            if st.st_size != entry["size_bytes"]:
                raise DomainError(f"本地文件大小与回执不同：{public}")
            identity = _identity(public)
            plan.append(list(identity))
            if private.suffix == ".raw":
                wal = checked(private.with_name(private.name + "-wal"))
                if wal.exists() and wal.stat().st_size:
                    raise DomainError("RAW 仍有未合并的 WAL")
        return plan

    def tick(self):
        if self.mode == "off" or time.monotonic() < self.next_run:
            return
        self.next_run = time.monotonic() + self.interval
        scan = {"at": time.time(), "busy": False, "candidates": [], "errors": []}
        with self.service.lock:
            if self.busy():
                self.last_scan = {**scan, "busy": True}
                return
            rows = [row for row in self.service.store.all("capture") if self.eligible(row)]
        for row in rows:
            if self.archive.stop_event.is_set():
                return
            try:
                candidate = self.clean(row)
                if candidate is not None:
                    scan["candidates"].append(candidate)
            except (OSError, ValueError, KeyError, DomainError, subprocess.TimeoutExpired) as exc:
                scan["errors"].append({"id": row["id"], "message": str(exc)})
                LOG.warning("NAS 本地清理跳过 %s：%s", row["id"], exc)
        self.last_scan = scan

    def status(self):
        scan = self.last_scan
        return {
            "mode": self.mode, "retention_hours": self.retention / 3600,
            "last_scan": scan,
            "candidate_bytes": sum(item["bytes"] for item in scan["candidates"]) if scan else 0,
        }

    def clean(self, row):
        relative, staging, files = self.layout(row)
        state = row.get("nas_local_state")
        plan = row.get("nas_local_cleanup_plan") if state in PENDING else self.local_plan(files)
        if self.mode == "preview":
            size = sum(public.stat().st_blocks * 512 for _, public, _ in files) if state not in PENDING else 0
            return {"id": row["id"], "bytes": size}
        if self.mode != "delete":
            return
        if state not in PENDING:
            for (entry, public, _), identity in zip(files, plan, strict=True):
                if file_hash(public) != entry["sha256"] or list(_identity(public)) != identity:
                    raise DomainError("本地文件 SHA-256 与归档回执不同")
        SshArchive(self.archive.config).verify(relative, row["nas_receipt"]["manifest_hash"])
        with self.service.lock:
            latest = self.service.store.get("capture", row["id"])
            if (not self.eligible(latest) or self.busy() or self.archive.stop_event.is_set()
                    or latest.get("nas_receipt") != row["nas_receipt"]
                    or latest.get("nas_local_state") != state
                    or latest.get("nas_restored_at") != row.get("nas_restored_at")
                    or self.layout(latest) != (relative, staging, files)):
                return
            if state not in PENDING:
                if self.local_plan(files) != plan or staging.exists():
                    raise DomainError("本地采集文件或暂存目录发生变化")
                latest.update(nas_local_state="STAGING", nas_local_cleanup_plan=plan)
                self.service.save(latest)
                state = "STAGING"
            staging.mkdir(mode=0o700, exist_ok=True)
            fsync_dir(staging.parent)
            moves = [(path, staging / f"{index}-{alias}", identity)
                     for index, ((_, public, private), identity) in enumerate(zip(files, plan, strict=True))
                     for alias, path in enumerate((public, private))]
            if state == "STAGING":
                for path, target, identity in moves:
                    if path.exists() == checked(target).exists():
                        raise DomainError("无法确认采集文件已暂存的位置")
                    source = path if path.exists() else target
                    if list(_identity(source)) != identity or source.stat().st_nlink != 2:
                        raise DomainError("暂存期间采集文件发生变化")
                    if source == path:
                        path.rename(target)
                        fsync_dir(path.parent)
                        fsync_dir(staging)
                latest["nas_local_state"] = "PURGING"
                self.service.save(latest)
            for index, (path, target, identity) in enumerate(moves):
                if path.exists():
                    raise DomainError("原采集路径已被重新占用")
                if checked(target).exists():
                    other = moves[index ^ 1][1]
                    if (list(_identity(target)) != identity
                            or target.stat().st_nlink != 1 + int(other.exists())):
                        raise DomainError("暂存文件发生变化")
                    target.unlink()
                    fsync_dir(staging)
            staging.rmdir()
            fsync_dir(staging.parent)
            latest.update(nas_local_state="PRUNED", nas_local_pruned_at=time.time())
            self.service.save(latest)
            LOG.info("已清理本地采集 %s，Orion 路径 %s", row["id"], row["nas_path"])

    def pin(self, cid, keep):
        with self.service.lock:
            row = self.service.store.get("capture", cid)
            if row.get("nas_local_state") in PENDING:
                raise DomainError("该回合正在清理，请在清理完成后恢复", 409)
            row["nas_keep_local"] = keep
            return self.service.save(row)

    def restore(self, cid):
        with self.service.lock:
            row = self.service.store.get("capture", cid)
            if (row.get("nas_local_state") != "PRUNED" or row.get("nas_state") != "ACKED"
                    or row.get("discard_requested") or cid in self.restoring):
                raise DomainError("该回合不可恢复或正在恢复", 409)
            relative, staging, files = self.layout(row)
            self.restoring.add(cid)
        try:
            with tempfile.TemporaryDirectory(dir=staging.parent, prefix=".nas-restore-") as directory:
                directory = Path(directory)
                specs = [entry for entry, _, _ in files]
                receipt = row["nas_receipt"]
                SshArchive(self.archive.config).restore(relative, receipt["manifest_hash"], specs, directory)
                with self.service.lock:
                    latest = self.service.store.get("capture", cid)
                    if (latest.get("nas_state") != "ACKED" or latest.get("discard_requested")
                            or latest.get("nas_receipt") != receipt
                            or self.layout(latest) != (relative, staging, files)):
                        raise DomainError("恢复期间采集记录发生变化", 409)
                    for entry, public, private in files:
                        # A previous attempt may have been interrupted between creating links.
                        existing = [p for p in (public, private) if checked(p).exists()]
                        if any(not p.is_file() or file_hash(p) != entry["sha256"] for p in existing):
                            raise DomainError("原路径已有不同文件，无法恢复", 409)
                        if len(existing) == 2 and not public.samefile(private):
                            raise DomainError("恢复路径已有独立副本", 409)
                        source = existing[0] if existing else directory / entry["path"]
                        for path in (public, private):
                            if not path.exists():
                                os.link(source, path)
                                fsync_dir(path.parent)
                    latest.update(nas_local_state="RESTORED", nas_restored_at=time.time())
                    return self.service.save(latest)
        except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
            raise DomainError(f"NAS 恢复失败：{exc}", 502) from exc
        finally:
            with self.service.lock:
                self.restoring.discard(cid)
