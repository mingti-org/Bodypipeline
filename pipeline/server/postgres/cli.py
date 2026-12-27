"""Operational commands for the PostgreSQL read model."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy.engine import make_url

from pipeline.shared.config import Settings

from .database import make_engine, ping, redact_dsn
from .migration import (
    backfill_lifecycle_domain,
    backfill_quality_domain,
    backfill_task_domain,
    backfill_upload_domain,
    export_json,
    import_json,
    verify_state,
)


def _same_dsn(left: str, right: str) -> bool:
    try:
        return make_url(left) == make_url(right)
    except Exception:
        return left == right


def _settings(args):
    if args.config:
        settings = Settings.load("server", args.config)
    else:
        required = "config is required for this command"
        if getattr(args, "command", None) not in {"upgrade", "ping"}:
            raise SystemExit(required)
        settings = Settings(role="server", root=Path(args.root).resolve())
    environment_url = os.environ.get("PIPELINE_DATABASE_URL", "")
    if args.database_url and environment_url and not _same_dsn(
        args.database_url, environment_url
    ):
        raise SystemExit("--database-url 与 PIPELINE_DATABASE_URL 冲突，已拒绝执行")
    environment_mode = os.environ.get("PIPELINE_DATABASE_MODE", "")
    if args.database_mode and environment_mode and args.database_mode != environment_mode:
        raise SystemExit("--database-mode 与 PIPELINE_DATABASE_MODE 冲突，已拒绝执行")
    if args.database_url:
        settings.database_url = args.database_url
    elif not settings.database_url:
        settings.database_url = environment_url
    if args.database_mode:
        settings.database_mode = args.database_mode
    elif (
        not args.config
        and environment_mode
    ):
        settings.database_mode = environment_mode
    elif (
        getattr(args, "command", None)
        in {
            "backfill",
            "backfill-uploads",
            "backfill-tasks",
            "backfill-quality",
            "backfill-lifecycle",
            "sync",
            "verify",
        }
        and settings.database_mode == "off"
        and settings.database_url
    ):
        settings.database_mode = "shadow"
    settings._validate_database_configuration()
    if getattr(args, "command", None) in {
        "verify",
        "export-json",
        "verify-state",
    }:
        if (settings.slurm or {}).get("enabled") or settings.auto_process:
            raise SystemExit(
                "只读核对/导出命令要求禁用 slurm 与 auto_process，已拒绝执行"
            )
        settings.runtime_role = "verify"
    return settings


def _alembic_config(settings):
    root = Path(__file__).resolve().parents[3]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option(
        "script_location", str(Path(__file__).with_name("migrations"))
    )
    config.set_main_option(
        "sqlalchemy.url", settings.database_dsn().replace("%", "%%")
    )
    return config


def upgrade(settings):
    if not settings.database_dsn():
        raise SystemExit("database_url is required")
    command.upgrade(_alembic_config(settings), "head")


def _app(settings):
    from ..app import create_app

    return create_app(settings, background=False)


def backfill(settings):
    upload_domain = backfill_upload_domain(settings)
    task_domain = backfill_task_domain(settings)
    quality_domain = backfill_quality_domain(settings)
    lifecycle_domain = backfill_lifecycle_domain(settings)
    app = _app(settings)
    projector = app.state.projector
    if projector is None:
        raise SystemExit("database mode must be shadow or postgres")
    result = projector.sync_once(trigger="backfill")
    return {
        **result,
        "upload_domain": upload_domain,
        "task_domain": task_domain,
        "quality_domain": quality_domain,
        "lifecycle_domain": lifecycle_domain,
    }


def sync(settings):
    return backfill(settings)


def _normalized_status(value):
    return {key: item for key, item in value.items() if key != "revisions"}


def verify(settings, search=""):
    app = _app(settings)
    gate = app.state.query_gate
    if gate.database is None:
        raise SystemExit("database mode must be shadow or postgres")
    legacy = gate.legacy
    database = gate.database
    lists = app.state.lists
    builder = lists.job_response
    robot_types = legacy.robots()
    issues = []
    if database.robots() != robot_types:
        issues.append({"resource": "robots", "legacy": robot_types, "database": database.robots()})
    for robot_type in robot_types:
        old_status = _normalized_status(legacy.status(robot_type))
        new_status = _normalized_status(database.status(robot_type))
        if old_status != new_status:
            issues.append(
                {
                    "resource": "status",
                    "robot_type": robot_type,
                    "fields": sorted(
                        key
                        for key in set(old_status) | set(new_status)
                        if old_status.get(key) != new_status.get(key)
                    ),
                }
            )
        offset = 0
        while True:
            old_page = legacy.page(
                "results", robot_type, offset=offset, limit=200, q=search
            )
            new_page = database.page(
                "results", robot_type, offset=offset, limit=200, q=search
            )
            if old_page != new_page:
                issues.append(
                    {
                        "resource": "results",
                        "robot_type": robot_type,
                        "offset": offset,
                        "legacy_total": old_page.get("total"),
                        "database_total": new_page.get("total"),
                    }
                )
                break
            if not old_page["items"]:
                break
            offset += len(old_page["items"])

    legacy_jobs = [
        row
        for row in lists.ingest.store.all("job")
        if row["state"] not in {"DELETING", "DELETE_FAILED", "DELETED"}
    ]
    legacy_full = [builder(row, summary=False) for row in legacy_jobs]
    database_full = database.jobs_all(False, response_builder=builder)
    if legacy_full != database_full:
        issues.append(
            {
                "resource": "jobs-full",
                "legacy_total": len(legacy_full),
                "database_total": len(database_full),
                "legacy_ids": [row.get("id") for row in legacy_full],
                "database_ids": [row.get("id") for row in database_full],
            }
        )
    legacy_summary = [builder(row, summary=True) for row in legacy_jobs]
    database_summary = database.jobs_all(True)
    if legacy_summary != database_summary:
        issues.append(
            {
                "resource": "jobs-summary",
                "legacy_total": len(legacy_summary),
                "database_total": len(database_summary),
                "legacy_ids": [row.get("id") for row in legacy_summary],
                "database_ids": [row.get("id") for row in database_summary],
            }
        )
    return {"ok": not issues, "issues": issues, "checked_robots": robot_types}


def parser():
    result = argparse.ArgumentParser(description="imply PostgreSQL read-model operations")
    result.add_argument("--config", help="Server JSON configuration")
    result.add_argument("--database-url", help="PostgreSQL DSN (overrides config)")
    result.add_argument(
        "--database-mode", choices=("off", "shadow", "postgres"), default=None
    )
    result.add_argument("--root", default=".runtime/server", help="Legacy state root without config")
    commands = result.add_subparsers(dest="command", required=True)
    commands.add_parser("upgrade", help="Apply Alembic migrations")
    commands.add_parser("ping", help="Check PostgreSQL connectivity")
    for name in ("backfill", "sync"):
        commands.add_parser(name, help="Project legacy JSON records into PostgreSQL")
    backfill_uploads = commands.add_parser(
        "backfill-uploads",
        help="Backfill normalized D1 upload tables from compatibility state",
    )
    backfill_uploads.add_argument("--batch-size", type=int, default=500)
    backfill_tasks = commands.add_parser(
        "backfill-tasks",
        help="Backfill normalized D2 execution tables from compatibility state",
    )
    backfill_tasks.add_argument("--batch-size", type=int, default=500)
    backfill_quality = commands.add_parser(
        "backfill-quality",
        help="Backfill normalized D3 quality/delivery tables from compatibility state",
    )
    backfill_quality.add_argument("--batch-size", type=int, default=500)
    backfill_lifecycle = commands.add_parser(
        "backfill-lifecycle",
        help="Backfill normalized D4 recycle/operation tables from compatibility state",
    )
    backfill_lifecycle.add_argument("--batch-size", type=int, default=500)
    verify_parser = commands.add_parser("verify", help="Compare legacy and PostgreSQL reads")
    verify_parser.add_argument("--q", default="", help="Optional search string")
    import_parser = commands.add_parser(
        "import-json", help="Copy all legacy JSON state into PostgreSQL without modifying it"
    )
    import_parser.add_argument("--source", required=True, help="Legacy state directory")
    import_parser.add_argument(
        "--replace",
        action="store_true",
        help="Allow replacing an existing isolated target",
    )
    import_parser.add_argument("--dry-run", action="store_true")
    import_parser.add_argument("--batch-size", type=int, default=500)
    export_parser = commands.add_parser(
        "export-json", help="Export all PostgreSQL state into a new legacy-compatible directory"
    )
    export_parser.add_argument("--destination", required=True)
    verify_state_parser = commands.add_parser(
        "verify-state", help="Compare every JSON record with PostgreSQL by digest"
    )
    verify_state_parser.add_argument("--source", required=True, help="Legacy state directory")
    return result


def main(argv=None):
    args = parser().parse_args(argv)
    settings = _settings(args)
    if args.command == "upgrade":
        upgrade(settings)
        return 0
    if args.command == "ping":
        engine = make_engine(settings)
        try:
            ok = ping(engine)
        finally:
            engine.dispose()
        print(json.dumps({"ok": ok, "dsn": redact_dsn(settings.database_dsn())}))
        return 0 if ok else 1
    if args.command in {"backfill", "sync"}:
        result = backfill(settings)
    elif args.command == "backfill-uploads":
        result = backfill_upload_domain(settings, batch_size=args.batch_size)
    elif args.command == "backfill-tasks":
        result = backfill_task_domain(settings, batch_size=args.batch_size)
    elif args.command == "backfill-quality":
        result = backfill_quality_domain(settings, batch_size=args.batch_size)
    elif args.command == "backfill-lifecycle":
        result = backfill_lifecycle_domain(settings, batch_size=args.batch_size)
    elif args.command == "import-json":
        result = import_json(
            settings,
            Path(args.source),
            replace=args.replace,
            dry_run=args.dry_run,
            batch_size=args.batch_size,
        )
    elif args.command == "export-json":
        result = export_json(settings, Path(args.destination))
    elif args.command == "verify-state":
        result = verify_state(settings, Path(args.source))
    else:
        result = verify(settings, search=args.q)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok", True) else 1


if __name__ == "__main__":
    sys.exit(main())
