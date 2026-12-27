#!/usr/bin/env python3
"""Copy legacy Server data into the robot-partitioned shared data layout."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.server.storage import ROBOT_LAYOUT, storage_path  # noqa: E402
from pipeline.shared.config import Settings  # noqa: E402
from pipeline.shared.core import ProcessLock, Store, atomic_json  # noqa: E402


def _validate_symlinks(source: Path, allowed_root: Path | None) -> None:
    source = source.resolve()
    allowed = allowed_root.resolve() if allowed_root is not None else None
    if source.is_symlink():
        raise ValueError(f"Refusing symlink source: {source}")
    for current, directories, files in os.walk(source, followlinks=False):
        for name in [*directories, *files]:
            path = Path(current) / name
            if not path.is_symlink():
                continue
            try:
                target = path.resolve(strict=True)
            except OSError as exc:
                raise ValueError(f"Refusing symlink with missing target: {path}") from exc
            if allowed is None or not target.is_relative_to(allowed):
                raise ValueError(f"Refusing symlink outside raw data: {path}")


def _stage_copy(
    source: Path, target: Path, allowed_root: Path | None
) -> Path:
    if not source.is_dir():
        raise FileNotFoundError(f"迁移源目录不存在：{source}")
    if target.exists() or target.is_symlink():
        raise FileExistsError(f"迁移目标已存在：{target}")
    _validate_symlinks(source, allowed_root)
    target.parent.mkdir(parents=True, exist_ok=True)
    stage = target.parent / f".{target.name}.migrate-{uuid.uuid4().hex}"
    try:
        shutil.copytree(source, stage, symlinks=False)
    except Exception:
        shutil.rmtree(stage, ignore_errors=True)
        raise
    return stage


def copy_verified(
    source: Path, target: Path, raw: Path
) -> None:
    """Copy a work tree while refusing symlinks outside the legacy raw root."""

    source, target = Path(source), Path(target)
    if target.exists() or target.is_symlink():
        raise FileExistsError(f"迁移目标已存在：{target}")
    stage = _stage_copy(source, target, Path(raw))
    try:
        if target.exists() or target.is_symlink():
            raise FileExistsError(f"迁移目标已存在：{target}")
        os.rename(stage, target)
    except Exception:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def _upload_raw_relative(row: dict) -> str:
    suffix = row["id"]
    if row.get("collection_layout"):
        suffix = (
            f"collections/{row['collection_id']}/episodes/{row['id']}"
        )
    return "/".join(
        value
        for value in (row.get("target"), row.get("prefix"), suffix)
        if value
    )


def _remap_path(value, old_root: Path, new_root: Path):
    if not isinstance(value, str) or not value:
        return value
    path = Path(value)
    try:
        relative = path.relative_to(old_root)
    except ValueError:
        return value
    return str(new_root / relative)


def _remap_job_paths(row: dict, old_work: Path, new_work: Path) -> dict:
    migrated = dict(row)
    migrated["data_layout"] = ROBOT_LAYOUT
    migrated["work_path"] = str(new_work)
    for key, value in row.items():
        if key == "work_path" or not isinstance(value, str):
            continue
        if key.endswith("_path"):
            migrated[key] = _remap_path(value, old_work, new_work)
    return migrated


def _robot_type_for(row: dict, uploads: list[dict]) -> str:
    robot_type = row.get("robot_type")
    if isinstance(robot_type, str) and robot_type:
        return robot_type
    for key in ("upload_id",):
        upload_id = row.get(key)
        if not isinstance(upload_id, str):
            continue
        for upload in uploads:
            if upload["id"] == upload_id and upload.get("robot_type"):
                return upload["robot_type"]
    for upload_id in row.get("upload_ids") or []:
        for upload in uploads:
            if upload["id"] == upload_id and upload.get("robot_type"):
                return upload["robot_type"]
    raise ValueError(f"无法确定记录机器人类型：{row.get('id')}")


def _backup(settings, uploads: list[dict], jobs: list[dict]) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = settings.root / "backups" / f"shared-data-{stamp}-{uuid.uuid4().hex[:8]}"
    backup.mkdir(parents=True, exist_ok=False)
    atomic_json(
        backup / "before.json",
        {"uploads": uploads, "jobs": jobs},
    )
    return backup


def migrate(settings):
    """Copy legacy records and files into ``data_root/<robot_type>`` offline."""

    if getattr(settings, "state_backend", "json") != "json":
        raise RuntimeError("migrate_server_data 仅支持 JSON 状态后端")
    if settings.data_root is None:
        raise RuntimeError("必须配置 data_root")
    data_root = Path(settings.data_root).expanduser().resolve()
    if not data_root.is_dir():
        raise RuntimeError(f"data_root 不存在：{data_root}")
    lock = ProcessLock(settings.root / "server.lock")
    lock.acquire()
    try:
        store = Store(
            settings.root / "state",
            legacy_name="server.sqlite",
        )
        all_uploads = store.all("upload", with_ids=True)
        all_jobs = store.all("job", with_ids=True)
        legacy_uploads = [
            row
            for row in all_uploads
            if row.get("data_layout") != ROBOT_LAYOUT
        ]
        legacy_jobs = [
            row
            for row in all_jobs
            if row.get("data_layout") != ROBOT_LAYOUT
        ]
        if not legacy_uploads and not legacy_jobs:
            return {"uploads": 0, "jobs": 0, "backup": None}

        plans = []
        migrated_uploads = []
        for row in legacy_uploads:
            migrated = dict(row)
            migrated["data_layout"] = ROBOT_LAYOUT
            robot_type = _robot_type_for(migrated, all_uploads)
            migrated["robot_type"] = robot_type
            if row.get("raw_path"):
                old_raw = Path(row["raw_path"]).expanduser().resolve()
                source = old_raw.parent if old_raw.name == "data" else old_raw
                target = storage_path(
                    settings,
                    migrated,
                    "raw",
                    _upload_raw_relative(migrated),
                )
                migrated["raw_path"] = str(target / "data")
                allowed_root = source
            else:
                source = storage_path(
                    settings, row, "incoming", row["id"]
                )
                target = storage_path(
                    settings, migrated, "incoming", row["id"]
                )
                allowed_root = source
            plans.append((source, target, allowed_root))
            migrated_uploads.append(migrated)

        migrated_jobs = []
        raw_root = (settings.root / "raw").resolve()
        for row in legacy_jobs:
            migrated = dict(row)
            migrated["data_layout"] = ROBOT_LAYOUT
            migrated["robot_type"] = _robot_type_for(migrated, all_uploads)
            old_work = (
                Path(row["work_path"]).expanduser().resolve()
                if row.get("work_path")
                else storage_path(settings, row, "work", row["id"])
            )
            new_work = storage_path(
                settings, migrated, "work", row["id"]
            )
            migrated = _remap_job_paths(migrated, old_work, new_work)
            migrated["robot_type"] = _robot_type_for(migrated, all_uploads)
            plans.append((old_work, new_work, raw_root))
            migrated_jobs.append(migrated)

        seen_targets = set()
        for source, target, _allowed in plans:
            key = str(target)
            if key in seen_targets:
                raise FileExistsError(f"多个记录映射到同一迁移目标：{target}")
            seen_targets.add(key)
            if target.exists() or target.is_symlink():
                raise FileExistsError(f"迁移目标已存在：{target}")
            if not source.is_dir():
                raise FileNotFoundError(f"迁移源目录不存在：{source}")
            _validate_symlinks(source, _allowed)

        backup = _backup(settings, legacy_uploads, legacy_jobs)
        staged = []
        moved = []
        try:
            for source, target, allowed in plans:
                staged.append(
                    (_stage_copy(source, target, allowed), target)
                )
            for stage, target in staged:
                if target.exists() or target.is_symlink():
                    raise FileExistsError(f"迁移目标已存在：{target}")
                os.rename(stage, target)
                moved.append(target)
            try:
                for row in migrated_uploads:
                    store.put("upload", row["id"], row)
                for row in migrated_jobs:
                    store.put("job", row["id"], row)
            except Exception:
                for target in reversed(moved):
                    shutil.rmtree(target, ignore_errors=True)
                for row in legacy_uploads:
                    store.put("upload", row["id"], row)
                for row in legacy_jobs:
                    store.put("job", row["id"], row)
                raise
        finally:
            for stage, _target in staged:
                if stage.exists():
                    shutil.rmtree(stage, ignore_errors=True)
        return {
            "uploads": len(migrated_uploads),
            "jobs": len(migrated_jobs),
            "backup": str(backup),
        }
    finally:
        lock.release()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Copy legacy Server data into data_root/<robot_type> offline."
    )
    parser.add_argument("--config", required=True, help="Server JSON configuration")
    parser.add_argument(
        "--root",
        help="Optional state root override",
    )
    parser.add_argument(
        "--data-root",
        help="Optional shared data root override",
    )
    args = parser.parse_args(argv)
    settings = Settings.load("server", args.config)
    if args.root:
        settings.root = Path(args.root).expanduser().resolve()
    if args.data_root:
        settings.data_root = Path(args.data_root).expanduser().resolve()
    result = migrate(settings)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
