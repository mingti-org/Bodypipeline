"""Database engine construction and the read-only query gate."""

from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

logger = logging.getLogger(__name__)


def make_engine(settings, *, read_only=None):
    """Build a pooled engine without logging or embedding credentials."""

    dsn = settings.database_dsn()
    if not dsn:
        raise ValueError("database_url 未配置")
    read_only = settings.read_only if read_only is None else bool(read_only)
    options = (
        f"-c statement_timeout={settings.database_statement_timeout_ms} "
        "-c lock_timeout=5000 "
        "-c idle_in_transaction_session_timeout=30000"
    )
    if read_only:
        options += " -c default_transaction_read_only=on"
    return create_engine(
        dsn,
        pool_pre_ping=True,
        pool_size=settings.database_pool_size,
        max_overflow=settings.database_max_overflow,
        pool_timeout=5,
        connect_args={
            "connect_timeout": settings.database_connect_timeout,
            "application_name": "imply-workbench",
            "options": options,
        },
    )


def make_session_factory(engine):
    return sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)


def ping(engine) -> bool:
    with engine.connect() as connection:
        return connection.execute(text("SELECT 1")).scalar_one() == 1


@lru_cache(maxsize=1)
def migration_head() -> str | None:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    root = Path(__file__).resolve().parents[3]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option(
        "script_location", str(Path(__file__).resolve().parent / "migrations")
    )
    return ScriptDirectory.from_config(config).get_current_head()


def database_health(engine) -> dict:
    """Check connectivity and schema version without modifying the database."""

    with engine.connect() as connection:
        connection.execute(text("SELECT 1")).scalar_one()
        try:
            version = connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one_or_none()
        except Exception:
            version = None
    expected = migration_head()
    return {
        "reachable": True,
        "migration": version,
        "expected_migration": expected,
        "up_to_date": bool(version and version == expected),
    }


@lru_cache(maxsize=16)
def redact_dsn(value: str) -> str:
    """Return a useful identity string with the password removed."""

    try:
        url = make_url(value)
        return url.render_as_string(hide_password=True)
    except Exception:
        return "<database>"


class ReadOnlyQueryGate:
    """Route supported reads to PostgreSQL, with legacy fallback before cutover."""

    def __init__(self, settings, legacy, database):
        self.settings = settings
        self.legacy = legacy
        self.database = database
        self.mode = settings.database_mode
        self.authoritative = getattr(settings, "state_backend", "json") == "postgres"
        self.fallbacks = 0
        self.ready = False
        self.mismatches = 0
        self._shadow_busy = False
        self._shadow_lock = threading.Lock()
        self._shadow = (
            ThreadPoolExecutor(max_workers=1, thread_name_prefix="pg-shadow")
            if self.mode == "shadow" and database is not None
            else None
        )

    def close(self):
        if self._shadow is not None:
            self._shadow.shutdown(wait=False, cancel_futures=True)

    def _compare(self, name, robot_type, legacy_value, database_value):
        if name == "status":
            legacy_value = {
                key: value for key, value in legacy_value.items() if key != "revisions"
            }
            database_value = {
                key: value for key, value in database_value.items() if key != "revisions"
            }
        if legacy_value != database_value:
            self.mismatches += 1
            logger.warning(
                "PostgreSQL shadow mismatch resource=%s robot_type=%s", name, robot_type
            )

    def _shadow_compare(self, name, robot_type, legacy_value, loader):
        if not self.ready or self.database is None:
            return
        with self._shadow_lock:
            if self._shadow_busy:
                return
            self._shadow_busy = True

        def run():
            try:
                self._compare(name, robot_type, legacy_value, loader())
            except Exception:
                logger.exception("PostgreSQL shadow query failed resource=%s", name)
            finally:
                with self._shadow_lock:
                    self._shadow_busy = False

        try:
            self._shadow.submit(run)
        except RuntimeError:
            with self._shadow_lock:
                self._shadow_busy = False

    def robots(self):
        if self.mode == "off" or self.database is None:
            return self.legacy.robots()
        if self.mode == "shadow":
            result = self.legacy.robots()
            self._shadow_compare("robots", "", result, self.database.robots)
            return result
        if not self.ready:
            return self.legacy.robots()
        if self.authoritative:
            return self.database.robots()
        try:
            return self.database.robots()
        except Exception:
            self.fallbacks += 1
            logger.exception("PostgreSQL robots query failed; using legacy read path")
            return self.legacy.robots()

    def status(self, robot_type):
        if self.mode == "off" or self.database is None:
            return self.legacy.status(robot_type)
        if self.mode == "shadow":
            result = self.legacy.status(robot_type)
            self._shadow_compare(
                "status", robot_type, result, lambda: self.database.status(robot_type)
            )
            return result
        if not self.ready:
            return self.legacy.status(robot_type)
        if self.authoritative:
            return self.database.status(robot_type)
        try:
            return self.database.status(robot_type)
        except Exception:
            self.fallbacks += 1
            logger.exception("PostgreSQL status query failed; using legacy read path")
            return self.legacy.status(robot_type)

    def page(self, resource, robot_type, **kwargs):
        from .queries import SUPPORTED_RESOURCES

        if (
            self.mode == "off"
            or self.database is None
            or resource not in SUPPORTED_RESOURCES
        ):
            return self.legacy.page(resource, robot_type, **kwargs)
        if self.mode == "shadow":
            result = self.legacy.page(resource, robot_type, **kwargs)
            self._shadow_compare(
                resource,
                robot_type,
                result,
                lambda: self.database.page(resource, robot_type, **kwargs),
            )
            return result
        if not self.ready:
            return self.legacy.page(resource, robot_type, **kwargs)
        if self.authoritative:
            return self.database.page(resource, robot_type, **kwargs)
        try:
            return self.database.page(resource, robot_type, **kwargs)
        except Exception:
            self.fallbacks += 1
            logger.exception(
                "PostgreSQL %s query failed; using legacy read path", resource
            )
            return self.legacy.page(resource, robot_type, **kwargs)

    def collection_detail(self, robot_type, identifier):
        def legacy_loader():
            return self.legacy.collection_detail(robot_type, identifier)

        def database_loader():
            return self.database.collection_detail(robot_type, identifier)

        return self._read(
            "collection-detail", robot_type, legacy_loader, database_loader
        )

    def collections_all(self, summary, legacy_loader):
        return self._read(
            "collections",
            "",
            legacy_loader,
            lambda: self.database.collections_all(summary=summary),
        )

    def uploads_all(self, legacy_loader):
        return self._read(
            "uploads", "", legacy_loader, lambda: self.database.uploads_all()
        )

    def jobs_all(self, summary, legacy_loader, response_builder):
        return self._read(
            "jobs",
            "",
            legacy_loader,
            lambda: self.database.jobs_all(
                summary, response_builder=response_builder
            ),
        )

    def annotations_all(self, legacy_loader):
        return self._read(
            "annotations",
            "",
            legacy_loader,
            lambda: self.database.annotations_all(),
        )

    def candidates_all(self, resource, legacy_loader):
        return self._read(
            resource,
            "",
            legacy_loader,
            lambda: self.database.candidates_all(resource),
        )

    def _read(self, name, robot_type, legacy_loader, database_loader):
        if self.mode == "off" or self.database is None:
            return legacy_loader()
        if self.mode == "shadow":
            result = legacy_loader()
            self._shadow_compare(name, robot_type, result, database_loader)
            return result
        if not self.ready:
            return legacy_loader()
        if self.authoritative:
            return database_loader()
        try:
            return database_loader()
        except Exception:
            self.fallbacks += 1
            logger.exception(
                "PostgreSQL %s query failed; using legacy read path", name
            )
            return legacy_loader()
