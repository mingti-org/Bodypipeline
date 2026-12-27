"""Guard every destructive test/database operation against accidental misuse."""

from __future__ import annotations

import hashlib
import os
import re
from datetime import datetime, timezone

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url

from pipeline.shared.config import Settings

UTC = timezone.utc

GUARD_TABLE = "imply_test_database_guard"
MARKER_ENV = "PIPELINE_TEST_DATABASE_MARKER"
PERMISSION_ENV = "PIPELINE_TEST_DATABASE_ALLOW_TRUNCATE"
TEST_URL_ENV = "PIPELINE_TEST_DATABASE_URL"
SAFE_DATABASE = re.compile(r"(?:^|[_-])(?:test|testing)(?:$|[_-])", re.I)


class TestDatabaseError(RuntimeError):
    __test__ = False
    pass


def _marker_hash(marker: str) -> str:
    return hashlib.sha256(marker.encode("utf-8")).hexdigest()


def _database_url(settings_or_url) -> str:
    if isinstance(settings_or_url, Settings):
        dsn = settings_or_url.database_dsn()
    else:
        dsn = str(settings_or_url or "")
        if dsn.startswith("postgres://"):
            dsn = "postgresql+psycopg://" + dsn[len("postgres://") :]
        elif dsn.startswith("postgresql://"):
            dsn = "postgresql+psycopg://" + dsn[len("postgresql://") :]
    if not dsn:
        raise TestDatabaseError("测试数据库未配置")
    return dsn


def _check_target_name(dsn: str):
    parsed = make_url(dsn)
    database = (parsed.database or "").strip()
    if not database or not SAFE_DATABASE.search(database):
        raise TestDatabaseError(
            "拒绝在非测试数据库上执行破坏性操作；数据库名必须包含独立的 test/testing 段"
        )
    if database in {"postgres", "template0", "template1"}:
        raise TestDatabaseError("拒绝使用系统数据库作为测试目标")
    return parsed, database


def _connection_identity(connection):
    row = connection.execute(
        text(
            """
            SELECT
                current_database(),
                current_user,
                inet_server_addr()::text,
                inet_server_port(),
                current_setting('server_version_num')::int,
                (SELECT rolsuper FROM pg_roles WHERE rolname = current_user),
                (SELECT rolbypassrls FROM pg_roles WHERE rolname = current_user)
            """
        )
    ).one()
    return {
        "database": row[0],
        "user": row[1],
        "host": row[2],
        "port": row[3],
        "server_version_num": row[4],
        "superuser": bool(row[5]),
        "bypass_rls": bool(row[6]),
    }


def _assert_url_matches_identity(parsed, identity):
    if parsed.database != identity["database"]:
        raise TestDatabaseError(
            f"连接目标数据库不一致：预期 {parsed.database!r}，实际 {identity['database']!r}"
        )
    if parsed.username and parsed.username != identity["user"]:
        raise TestDatabaseError(
            f"连接角色不一致：预期 {parsed.username!r}，实际 {identity['user']!r}"
        )


def prepare_test_database(settings_or_url, marker: str | None = None):
    """Create the one-time isolation marker on an empty, non-production test DB."""

    dsn = _database_url(settings_or_url)
    parsed, database = _check_target_name(dsn)
    marker = marker or os.environ.get(MARKER_ENV, "")
    if len(str(marker)) < 16:
        raise TestDatabaseError(
            f"需要至少 16 字符的一次性测试标记（{MARKER_ENV} 或 --marker）"
        )
    engine = create_engine(dsn)
    try:
        with engine.begin() as connection:
            identity = _connection_identity(connection)
            _assert_url_matches_identity(parsed, identity)
            if identity["superuser"] or identity["bypass_rls"]:
                raise TestDatabaseError(
                    "测试数据库角色必须是独立的最小权限角色，不能是超级用户或 BYPASSRLS"
                )
            tables = set(inspect(connection).get_table_names())
            if GUARD_TABLE in tables:
                expected = connection.execute(
                    text(
                        f"SELECT database_name, role_name, marker_hash "
                        f"FROM {GUARD_TABLE}"
                    )
                ).one_or_none()
                if expected is None or (
                    expected.database_name != database
                    or expected.role_name != identity["user"]
                    or expected.marker_hash != _marker_hash(marker)
                ):
                    raise TestDatabaseError("测试数据库标记与当前目标/角色/标记不匹配")
                return {
                    "ok": True,
                    "database": database,
                    "role": identity["user"],
                    "existing": True,
                }
            if tables:
                raise TestDatabaseError(
                    "目标测试数据库非空；只能为空的隔离实例写入一次性标记"
                )
            connection.execute(
                text(
                    f"""
                    CREATE TABLE {GUARD_TABLE} (
                        singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                        database_name text NOT NULL,
                        role_name text NOT NULL,
                        marker_hash text NOT NULL,
                        created_at timestamptz NOT NULL DEFAULT now()
                    )
                    """
                )
            )
            connection.execute(
                text(
                    f"""
                    INSERT INTO {GUARD_TABLE}
                        (singleton, database_name, role_name, marker_hash, created_at)
                    VALUES (true, :database, :role, :marker_hash, :created_at)
                    """
                ),
                {
                    "database": database,
                    "role": identity["user"],
                    "marker_hash": _marker_hash(marker),
                    "created_at": datetime.now(UTC),
                },
            )
        return {
            "ok": True,
            "database": database,
            "role": identity["user"],
            "existing": False,
        }
    finally:
        engine.dispose()


def assert_isolated_test_database(settings_or_url, *, operation: str = "write"):
    """Fail closed unless the target, role, marker and explicit permission agree."""

    dsn = _database_url(settings_or_url)
    parsed, database = _check_target_name(dsn)
    if os.environ.get(PERMISSION_ENV) != "1":
        raise TestDatabaseError(
            f"未显式允许测试数据库破坏性操作（{PERMISSION_ENV}=1），已拒绝 {operation}"
            "；不要将测试命令指向共享或业务数据库"
        )
    marker = os.environ.get(MARKER_ENV, "")
    if len(marker) < 16:
        raise TestDatabaseError(
            f"缺少一次性测试数据库标记 {MARKER_ENV}，已拒绝 {operation}"
        )
    allowed_url = os.environ.get(TEST_URL_ENV)
    if allowed_url and not _same_dsn(dsn, _database_url(allowed_url)):
        raise TestDatabaseError(
            f"{TEST_URL_ENV} 与显式测试目标冲突，已拒绝 {operation}"
        )
    if os.environ.get("PIPELINE_DATABASE_URL"):
        configured = _database_url(os.environ["PIPELINE_DATABASE_URL"])
        if not _same_dsn(dsn, configured):
            raise TestDatabaseError(
                f"PIPELINE_DATABASE_URL 与测试目标冲突，已拒绝 {operation}"
            )
    engine = create_engine(dsn)
    try:
        with engine.connect() as connection:
            identity = _connection_identity(connection)
            _assert_url_matches_identity(parsed, identity)
            if identity["database"] != database:
                raise TestDatabaseError("实际数据库名与连接参数不一致")
            if identity["superuser"] or identity["bypass_rls"]:
                raise TestDatabaseError(
                    "测试目标角色具有超级用户或 BYPASSRLS 权限；拒绝破坏性操作"
                )
            guard = connection.execute(
                text(
                    f"SELECT database_name, role_name, marker_hash "
                    f"FROM {GUARD_TABLE}"
                )
            ).one_or_none()
            if guard is None:
                raise TestDatabaseError(
                    f"目标数据库缺少一次性隔离标记表 {GUARD_TABLE}；拒绝 {operation}"
                )
            if (
                guard.database_name != database
                or guard.role_name != identity["user"]
                or guard.marker_hash != _marker_hash(marker)
            ):
                raise TestDatabaseError("测试数据库标记校验失败；拒绝执行")
            return {
                "database": database,
                "role": identity["user"],
                "server_version_num": identity["server_version_num"],
            }
    finally:
        engine.dispose()


def _same_dsn(left: str, right: str) -> bool:
    try:
        return make_url(left) == make_url(right)
    except Exception:
        return left == right


def truncate_isolated_test_database(engine, tables):
    """Guard and truncate only the explicitly listed application tables."""

    assert_isolated_test_database(engine.url.render_as_string(hide_password=False), operation="truncate")
    names = ", ".join(f'"{table.name}"' for table in tables)
    with engine.begin() as connection:
        connection.execute(text(f"TRUNCATE TABLE {names} RESTART IDENTITY CASCADE"))
