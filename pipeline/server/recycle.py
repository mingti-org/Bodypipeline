"""Persistent, dataset-scoped Episode recycle bin for the viewer gateway."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import subprocess
import threading
import time
import uuid
from pathlib import Path

from pipeline.shared.core import (
    DomainError,
    Store,
    atomic_json,
    confined,
    executable_path,
)

from .datasets import _dataset_roots

DATASET_READ_LOCK_TIMEOUT_SECONDS = 1.0
DATASET_LOCK_RETRY_SECONDS = 0.01
OPERATION_STATE_RANK = {
    "": 0,
    "pending": 1,
    "intended": 1,
    "submitted": 2,
    "running": 2,
    "reconciling": 2,
    "completed": 3,
    "failed": 3,
    "cancelled": 3,
}


def _operation_state_rank(row):
    operation = row.get("operation") if isinstance(row, dict) else None
    state = operation.get("state") if isinstance(operation, dict) else ""
    return OPERATION_STATE_RANK.get(str(state or "").strip().lower(), 2)


def _receipt_advances(current, incoming):
    current_rank = _operation_state_rank(current)
    if current_rank >= 3:
        return False
    incoming_rank = _operation_state_rank(incoming)
    if incoming_rank < current_rank:
        return False
    current_revision = current.get("revision")
    incoming_revision = incoming.get("revision")
    if (
        type(current_revision) is int
        and type(incoming_revision) is int
        and incoming_revision < current_revision
    ):
        return False
    return True


def record_cleanup(row):
    """Journal completed renumberings once, including pre-journal deployments."""
    op = row.get("operation") or {}
    if op.get("state") != "completed" or "mapping" not in op:
        return False
    history = row.setdefault("cleanup_history", [])
    if any(item["id"] == op["id"] for item in history):
        return False
    generation = row.get("cleanup_generation", 0)
    entry = {
        "id": op["id"],
        "from": generation,
        "to": generation + 1,
        "mapping": op["mapping"],
    }
    for field in ("from_signature", "to_signature", "started_at", "finished_at"):
        if field in op:
            entry[field] = op[field]
    history.append(entry)
    row["cleanup_generation"] = generation + 1
    # Maps can be large. Older browsers outside this window must recheck flags.
    row["cleanup_history"] = history[-32:]
    return True


@contextlib.contextmanager
def _dataset_file_lock(
    store: Store,
    key: str,
    operation: int,
    wait_seconds: float | None = 0.0,
):
    directory = store.path / "recycle-locks"
    path = directory / f"{key}.lock"
    if getattr(store, "read_only", False):
        try:
            handle = path.open("r")
        except FileNotFoundError:
            yield
            return
        operation = fcntl.LOCK_SH
    else:
        directory.mkdir(exist_ok=True)
        handle = path.open("a")
    with handle as lock:
        deadline = (
            time.monotonic() + max(0.0, wait_seconds)
            if wait_seconds is not None
            else None
        )
        while True:
            try:
                fcntl.flock(
                    lock, operation | (fcntl.LOCK_NB if deadline is not None else 0)
                )
                break
            except BlockingIOError as exc:
                remaining = deadline - time.monotonic() if deadline is not None else 0
                if remaining <= 0:
                    raise DomainError("该数据集正在处理，请稍后重试", 409) from exc
                time.sleep(min(DATASET_LOCK_RETRY_SECONDS, remaining))
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


@contextlib.contextmanager
def dataset_read_lock(store: Store, key: str):
    with _dataset_file_lock(
        store,
        key,
        fcntl.LOCK_SH,
        wait_seconds=DATASET_READ_LOCK_TIMEOUT_SECONDS,
    ):
        yield


@contextlib.contextmanager
def dataset_lock(store: Store, key: str, *, shared=False, wait=False):
    with _dataset_file_lock(
        store,
        key,
        fcntl.LOCK_SH if shared else fcntl.LOCK_EX,
        wait_seconds=None if wait else 0.0,
    ):
        yield


class RecycleBin:
    def __init__(self, settings, store, registry):
        self.settings, self.store, self.registry = settings, store, registry

    @property
    def receipt_dir(self):
        return self.settings.root / "reports" / "recycle-receipts"

    def _receipt_path(self, operation_id):
        return self.receipt_dir / f"{operation_id}.json"

    def poll_receipts(self, *, key=None):
        """Apply worker receipts without giving workers database credentials."""
        if getattr(self.store, "backend", "json") != "postgres":
            return 0
        directory = self.receipt_dir
        if not directory.is_dir():
            return 0
        applied = 0
        for path in sorted(directory.glob("*.json")):
            try:
                envelope = json.loads(path.read_text(encoding="utf-8"))
                kind = envelope["kind"]
                record_key = envelope["key"]
                incoming = envelope["record"]
                if key is not None and record_key != key:
                    continue
                if kind != "recycle":
                    raise ValueError("unexpected receipt kind")
                current = self.store.get("recycle", record_key)
                if (
                    current.get("operation", {}) or {}
                ).get("id") != path.stem:
                    path.unlink(missing_ok=True)
                    continue
                if incoming.get("id") != record_key or (
                    incoming.get("operation", {}) or {}
                ).get("id") != path.stem:
                    raise ValueError("receipt identity mismatch")
                if not _receipt_advances(current, incoming):
                    path.unlink(missing_ok=True)
                    continue
                changed_receipt = incoming != current
                if changed_receipt:
                    self.store.put("recycle", record_key, incoming)
                    applied += 1
                state = (incoming.get("operation") or {}).get("state")
                if state in {"completed", "failed"}:
                    path.unlink(missing_ok=True)
            except (OSError, ValueError, KeyError, DomainError):
                # A malformed or half-written receipt must not take down the
                # workbench.  Keep it for operator inspection and retry later.
                continue
        return applied

    def _put_record(self, key, row, *, audit=None):
        if audit is not None and getattr(self.store, "backend", "") == "postgres":
            self.store.put("recycle", key, row, audit=audit)
        else:
            self.store.put("recycle", key, row)

    def _audit_request(
        self,
        event,
        key,
        *,
        action,
        episodes,
        revision,
        operation_id=None,
        principal=None,
    ):
        if getattr(self.store, "backend", "") != "postgres":
            return None
        username = getattr(principal, "username", None) if principal else None
        auth_method = (
            getattr(principal, "auth_method", None) if principal else None
        )
        uid = getattr(principal, "uid", None) if principal else None
        is_admin = getattr(principal, "is_admin", None) if principal else None
        return {
            "event": event,
            "subject": key,
            "operation_id": operation_id,
            "record_kind": "recycle",
            "record_id": key,
            "actor_reference": username,
            "permission_reference": "recycle.change",
            "principal_reference": username,
            "allowed": True,
            "payload": {
                "action": action,
                "episodes": episodes,
                "revision": revision,
                "auth_method": auth_method,
                "uid": uid,
                "is_admin": is_admin,
            },
        }

    def resolve(self, repo: str) -> tuple[str, Path]:
        preview = self.registry.lookup(repo)
        if preview is None:
            raise DomainError("预览已过期，请从管理台重新打开数据集", 404)
        raw = Path(preview["dataset_path"])
        for root in _dataset_roots(self.settings):
            root = root.resolve()
            try:
                relative = raw.relative_to(root).as_posix()
                # A configured storage root itself must never become a deletion target.
                if relative == ".":
                    continue
                path = confined(root, relative)
            except (ValueError, DomainError):
                continue
            if path.is_dir() and (path / "meta/info.json").is_file():
                key = hashlib.sha256(str(path).encode()).hexdigest()
                return key, path
        raise DomainError("数据集路径不在允许的数据目录内", 403)

    def _load(self, key, path):
        try:
            return self.store.get("recycle", key)
        except DomainError as exc:
            if exc.code != 404:
                raise
        return {
            "id": key,
            "dataset_path": str(path),
            "entries": {},
            "revision": 0,
            "created_at": time.time(),
            "operation": None,
        }

    @staticmethod
    def _info(path):
        try:
            info = json.loads((path / "meta/info.json").read_text())
            if info.get("codebase_version") not in {"v2.1", "v3.0"}:
                raise ValueError("仅支持 LeRobot v2.1 / v3.0")
            int(info["total_episodes"])
            return info
        except (OSError, ValueError, KeyError) as exc:
            raise DomainError(f"无法读取数据集元数据：{exc}", 409) from exc

    def _recover(self, row):
        if self.settings.read_only:
            return row
        if getattr(self.store, "backend", "json") == "postgres":
            if self.poll_receipts(key=row["id"]):
                row = self.store.get("recycle", row["id"])
        op = row.get("operation") or {}
        # An older failed/pending operation may have replaced the last completed
        # operation before history existed. Do not call that dataset generation 0.
        if "cleanup_generation" not in row and self._info(
            Path(row["dataset_path"])
        ).get("bodypipeline_revision"):
            row["cleanup_generation"] = 1
            row["cleanup_history"] = []
            self.store.put("recycle", row["id"], row)
        if op.get("state") not in {"running", "pending"}:
            if record_cleanup(row):
                self.store.put("recycle", row["id"], row)
            return row
        pid = op.get("pid")
        if pid:
            try:
                os.kill(pid, 0)
                command = Path(f"/proc/{pid}/cmdline").read_bytes()
                if (
                    b"pipeline.server.recycle_worker" in command
                    and op["id"].encode() in command
                ):
                    return row
            except (ProcessLookupError, PermissionError, FileNotFoundError):
                pass
        # The worker journal and the marker inside the published dataset resolve
        # a crash on either side of the atomic directory exchange.
        from .recycle_worker import recover_operation

        return recover_operation(self.store, row)

    def _public(self, row, path):
        info = self._info(path)
        operation = row.get("operation")
        if operation:
            operation = {
                key: value
                for key, value in operation.items()
                if key not in {"pid", "entries_before"}
            }
        return {
            "entries": sorted(row["entries"].values(), key=lambda e: e["episode"]),
            "revision": row["revision"],
            "operation": operation,
            "cleanup_generation": row.get("cleanup_generation", 0),
            "cleanup_history": row.get("cleanup_history", []),
            "total_episodes": int(info["total_episodes"]),
            "total_frames": int(info["total_frames"]),
            "dataset_name": path.name,
        }

    def status(self, repo):
        key, path = self.resolve(repo)
        try:
            with dataset_lock(self.store, key):
                row = self._recover(self._load(key, path))
        except DomainError as exc:
            if exc.code != 409:
                raise
            row = self._load(key, path)
        return self._public(row, path)

    def assert_episode_writable(self, key, episode):
        """Reject writes to trashed episodes or a dataset being purged."""

        try:
            row = self.store.get("recycle", key)
        except DomainError as exc:
            if exc.code == 404:
                return
            raise
        operation = row.get("operation") or {}
        if operation.get("state") in {"running", "pending"}:
            raise DomainError("数据集正在永久清理，请等待完成后再编辑", 409)
        if str(episode) in (row.get("entries") or {}):
            raise DomainError(
                f"Episode {episode} 已在回收站，恢复后才能编辑", 409
            )

    def change(self, repo, action, episodes, revision, *, principal=None):
        key, path = self.resolve(repo)
        with dataset_lock(self.store, key):
            # A whole-dataset deletion may revoke the preview after resolve but
            # before we acquire the lock. Never operate using that stale handle.
            if self.registry.lookup(repo) is None:
                raise DomainError("预览已关闭或数据集正在删除", 409)
            row = self._recover(self._load(key, path))
            if (row.get("operation") or {}).get("state") in {"running", "pending"}:
                raise DomainError("正在永久清理，请等待完成", 409)
            if row["revision"] != revision:
                raise DomainError("列表已更新，请刷新后重新选择", 409)
            info = self._info(path)
            if any(ep < 0 or ep >= int(info["total_episodes"]) for ep in episodes):
                raise DomainError("Episode 编号不存在", 404)
            if action != "trash" and any(
                str(ep) not in row["entries"] for ep in episodes
            ):
                raise DomainError("只能操作已在回收站中的 Episode", 409)
            if action == "purge":
                from .datasets import require_mutable_dataset

                job_id = repo.removeprefix("bp/")
                try:
                    job = (
                        self.store.get("job", job_id)
                        if repo.startswith("bp/")
                        else None
                    )
                except DomainError as exc:
                    if exc.code != 404:
                        raise
                    job = None
                require_mutable_dataset(self.settings, path, job, store=self.store)
                tool = executable_path(self.settings.letools_bin)
                if not tool:
                    raise DomainError("未安装数据清理所需的 letools 运行环境", 503)
                python = Path(tool).parent / "python"
                if not python.is_file():
                    raise DomainError("找不到 letools Python 运行环境", 503)
                op_id = uuid.uuid4().hex
                row["operation"] = {
                    "id": op_id,
                    "state": "pending",
                    "episodes": episodes,
                    "entries_before": row["entries"].copy(),
                    "started_at": time.time(),
                    "progress": "准备清理",
                    "pid": None,
                }
                row["revision"] += 1
                self._put_record(
                    key,
                    row,
                    audit=self._audit_request(
                        "recycle.purge.requested",
                        key,
                        action=action,
                        episodes=episodes,
                        revision=row["revision"],
                        operation_id=op_id,
                        principal=principal,
                    ),
                )
                log = self.settings.root / "reports" / f"recycle-{op_id}.log"
                log.parent.mkdir(exist_ok=True, parents=True)
                try:
                    receipt = None
                    if getattr(self.store, "backend", "json") == "postgres":
                        self.receipt_dir.mkdir(parents=True, exist_ok=True)
                        receipt = self._receipt_path(op_id)
                        atomic_json(
                            receipt,
                            {"kind": "recycle", "key": key, "record": row},
                        )
                    with log.open("ab") as output:
                        command = [
                            str(python),
                            "-m",
                            "pipeline.server.recycle_worker",
                            "--store",
                            str(self.store.path),
                            "--key",
                            key,
                            "--operation",
                            op_id,
                        ]
                        if receipt is not None:
                            command += ["--receipt", str(receipt)]
                        process = subprocess.Popen(
                            command,
                            env=self.settings.tool_environment(),
                            stdout=output,
                            stderr=output,
                            start_new_session=True,
                        )
                    row["operation"]["pid"] = process.pid
                    self._put_record(key, row)
                    threading.Thread(target=process.wait, daemon=True).start()
                except OSError as exc:
                    row["operation"].update(state="failed", error=str(exc))
                    self._put_record(key, row)
                    raise DomainError("无法启动清理任务", 503) from exc
            else:
                for ep in episodes:
                    if action == "trash":
                        row["entries"].setdefault(
                            str(ep), {"episode": ep, "deleted_at": time.time()}
                        )
                    else:
                        row["entries"].pop(str(ep))
                row["revision"] += 1
                self._put_record(
                    key,
                    row,
                    audit=self._audit_request(
                        f"recycle.{action}",
                        key,
                        action=action,
                        episodes=episodes,
                        revision=row["revision"],
                        principal=principal,
                    ),
                )
        return self._public(row, path)
