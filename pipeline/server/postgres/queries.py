"""Bounded PostgreSQL queries that preserve the workbench listing contract."""

from __future__ import annotations

import inspect
from pathlib import Path

from sqlalchemy import select, text, union

from pipeline.shared.core import DomainError

from .models import (
    annotations,
    dataset_deletions,
    jobs,
    robot_status,
    uploads,
)

LISTING_RESOURCES = frozenset(
    {
        "results",
        "jobs",
        "merge-jobs",
        "collections",
        "datasets",
        "merge-candidates",
        "version-conversion-candidates",
        "trim-candidates",
        "annotation-candidates",
        "annotations",
    }
)
SUPPORTED_RESOURCES = LISTING_RESOURCES
CANDIDATE_RESOURCES = frozenset(
    {
        "merge-candidates",
        "version-conversion-candidates",
        "trim-candidates",
        "annotation-candidates",
    }
)
DELETION_SQL = "'DELETING', 'DELETE_FAILED', 'DELETED'"


def description_preview(value: str) -> str:
    if value is None:
        return ""
    return value if len(value) <= 300 else value[:300].rstrip() + "…"


class PostgresWorkbenchQueries:
    def __init__(
        self,
        session_factory,
        runtime_catalog,
        *,
        runner=None,
        annotations_service=None,
    ):
        self.session_factory = session_factory
        self.runtime_catalog = runtime_catalog
        self.runner = runner
        self.annotations_service = annotations_service

    def robots(self):
        runtime_types = {runtime.robot_type for runtime in self.runtime_catalog.all()}
        with self.session_factory() as session:
            job_types = select(jobs.c.robot_type).where(jobs.c.state != "DELETED")
            upload_types = select(uploads.c.robot_type).where(
                uploads.c.state != "DELETED"
            )
            rows = session.execute(union(job_types, upload_types)).scalars().all()
        return sorted(runtime_types | {row for row in rows if row})

    def status(self, robot_type):
        with self.session_factory() as session:
            payload = session.execute(
                select(robot_status.c.payload).where(
                    robot_status.c.robot_type == robot_type
                )
            ).scalar_one()
        if not isinstance(payload, dict):
            raise ValueError("robot_status payload is not an object")
        return payload

    def page(
        self,
        resource,
        robot_type,
        *,
        offset=0,
        limit=50,
        q="",
        kind=None,
    ):
        if resource not in SUPPORTED_RESOURCES:
            raise ValueError(f"unsupported PostgreSQL listing resource: {resource}")
        search = q.casefold()
        if resource in {"jobs", "merge-jobs"}:
            return self._job_page(
                resource, robot_type, offset=offset, limit=limit, search=search
            )
        if resource == "results":
            return self._result_page(
                robot_type, offset=offset, limit=limit, search=search
            )
        if resource == "collections":
            return self._collection_page(
                robot_type, offset=offset, limit=limit, search=search
            )
        if resource == "datasets":
            return self._dataset_page(
                robot_type,
                offset=offset,
                limit=limit,
                search=search,
                kind=kind,
            )
        if resource == "annotations":
            return self._annotation_page(
                robot_type, offset=offset, limit=limit, search=search
            )
        if resource in CANDIDATE_RESOURCES:
            return self._candidate_page(
                resource,
                robot_type,
                offset=offset,
                limit=limit,
                search=search,
            )
        raise ValueError(f"unsupported PostgreSQL listing resource: {resource}")

    def _job_page(self, resource, robot_type, *, offset, limit, search):
        merge_condition = (
            "j.operation = 'merge'"
            if resource == "merge-jobs"
            else "COALESCE(j.operation, '') <> 'merge'"
        )
        statement = text(
            f"""
            WITH filtered AS (
                SELECT j.id, j.created_at, j.display_payload
                FROM jobs AS j
                WHERE j.robot_type = :robot_type
                  AND j.state NOT IN ({DELETION_SQL})
                  AND {merge_condition}
                  AND (
                      :search = ''
                      OR strpos(j.search_text, :search) > 0
                  )
            ),
            total AS (
                SELECT count(*) AS value FROM filtered
            ),
            paged AS (
                SELECT * FROM filtered
                ORDER BY created_at DESC, id COLLATE "C" DESC
                LIMIT :limit OFFSET :offset
            )
            SELECT total.value, paged.display_payload AS payload
            FROM total
            LEFT JOIN paged ON TRUE
            ORDER BY paged.created_at DESC, paged.id COLLATE "C" DESC
            """
        )
        rows = self._execute(
            statement,
            {
                "robot_type": robot_type,
                "search": search,
                "limit": limit,
                "offset": offset,
            },
        )
        return self._display_page(rows, robot_type, offset, limit)

    def _result_page(self, robot_type, *, offset, limit, search):
        statement = text(
            """
            WITH filtered AS (
                SELECT
                    j.id,
                    j.created_at,
                    j.display_payload,
                    d.description
                FROM jobs AS j
                LEFT JOIN dataset_descriptions AS d ON d.job_id = j.id
                WHERE j.robot_type = :robot_type
                  AND j.is_ready
                  AND j.dataset_available
                  AND (
                      :search = ''
                      OR strpos(j.search_text, :search) > 0
                  )
            ),
            total AS (
                SELECT count(*) AS value FROM filtered
            ),
            paged AS (
                SELECT * FROM filtered
                ORDER BY created_at DESC, id COLLATE "C" DESC
                LIMIT :limit OFFSET :offset
            )
            SELECT total.value, paged.display_payload, paged.description
            FROM total
            LEFT JOIN paged ON TRUE
            ORDER BY paged.created_at DESC, paged.id COLLATE "C" DESC
            """
        )
        rows = self._execute(
            statement,
            {
                "robot_type": robot_type,
                "search": search,
                "limit": limit,
                "offset": offset,
            },
        )
        if not rows:
            return {"items": [], "total": 0, "offset": offset, "limit": limit}
        total = rows[0].value
        items = []
        for row in rows:
            if row.display_payload is None:
                continue
            item = dict(row.display_payload)
            item["robot_type"] = item.get("robot_type") or robot_type
            item["dataset_description_preview"] = description_preview(
                row.description or ""
            )
            items.append(item)
        return {"items": items, "total": total, "offset": offset, "limit": limit}

    def _collection_page(self, robot_type, *, offset, limit, search):
        statement = text(
            """
            WITH filtered AS (
                SELECT c.id, c.created_at, c.payload
                FROM collections AS c
                WHERE c.robot_type = :robot_type
                  AND (
                      :search = ''
                      OR strpos(c.search_text, :search) > 0
                  )
            ),
            total AS (
                SELECT count(*) AS value FROM filtered
            ),
            paged AS (
                SELECT * FROM filtered
                ORDER BY created_at DESC, id COLLATE "C" DESC
                LIMIT :limit OFFSET :offset
            )
            SELECT total.value, paged.payload
            FROM total
            LEFT JOIN paged ON TRUE
            ORDER BY paged.created_at DESC, paged.id COLLATE "C" DESC
            """
        )
        return self._display_page(
            self._execute(
                statement,
                {
                    "robot_type": robot_type,
                    "search": search,
                    "limit": limit,
                    "offset": offset,
                },
            ),
            robot_type,
            offset,
            limit,
        )

    def _dataset_page(self, robot_type, *, offset, limit, search, kind):
        kind_filter = "AND d.kind = :kind" if kind is not None else ""
        statement = text(
            f"""
            WITH filtered AS (
                SELECT d.id, d.created_at, d.payload
                FROM datasets AS d
                WHERE d.robot_type = :robot_type
                  {kind_filter}
                  AND (
                      :search = ''
                      OR strpos(d.search_text, :search) > 0
                  )
            ),
            total AS (
                SELECT count(*) AS value FROM filtered
            ),
            paged AS (
                SELECT * FROM filtered
                ORDER BY created_at DESC, id COLLATE "C" DESC
                LIMIT :limit OFFSET :offset
            )
            SELECT total.value, paged.payload
            FROM total
            LEFT JOIN paged ON TRUE
            ORDER BY paged.created_at DESC, paged.id COLLATE "C" DESC
            """
        )
        parameters = {
            "robot_type": robot_type,
            "search": search,
            "limit": limit,
            "offset": offset,
        }
        if kind is not None:
            parameters["kind"] = kind
        rows = self._execute(statement, parameters)
        response = self._display_page(rows, robot_type, offset, limit)
        with self.session_factory() as session:
            response["deletions"] = list(
                session.execute(
                    select(dataset_deletions.c.payload)
                    .where(dataset_deletions.c.robot_type == robot_type)
                    .order_by(
                        dataset_deletions.c.created_at.desc(),
                        dataset_deletions.c.id.desc(),
                    )
                    .limit(50)
                ).scalars()
            )
        return response

    def _annotation_page(self, robot_type, *, offset, limit, search):
        statement = text(
            """
            WITH filtered AS (
                SELECT a.id, a.created_at, a.payload
                FROM annotations AS a
                WHERE a.robot_type = :robot_type
                  AND (
                      :search = ''
                      OR strpos(a.search_text, :search) > 0
                  )
            ),
            total AS (
                SELECT count(*) AS value FROM filtered
            ),
            paged AS (
                SELECT * FROM filtered
                ORDER BY created_at DESC, id COLLATE "C" DESC
                LIMIT :limit OFFSET :offset
            )
            SELECT total.value, paged.payload
            FROM total
            LEFT JOIN paged ON TRUE
            ORDER BY paged.created_at DESC, paged.id COLLATE "C" DESC
            """
        )
        return self._display_page(
            self._execute(
                statement,
                {
                    "robot_type": robot_type,
                    "search": search,
                    "limit": limit,
                    "offset": offset,
                },
            ),
            robot_type,
            offset,
            limit,
        )

    def _candidate_page(self, resource, robot_type, *, offset, limit, search):
        if resource == "trim-candidates":
            worker = getattr(self.runner, "trims", None) if self.runner else None
            if worker is None:
                return {
                    "items": [],
                    "total": 0,
                    "offset": offset,
                    "limit": limit,
                    "available": False,
                }
        statement = text(
            """
            WITH filtered AS (
                SELECT
                    j.id,
                    j.created_at,
                    COALESCE(j.summary_payload, j.display_payload) AS candidate_payload,
                    j.dataset_path,
                    j.dataset_metadata
                FROM jobs AS j
                WHERE j.robot_type = :robot_type
                  AND j.is_ready
                  AND j.dataset_available
                  AND (
                      :search = ''
                      OR strpos(j.search_text, :search) > 0
                  )
            ),
            total AS (
                SELECT count(*) AS value FROM filtered
            ),
            paged AS (
                SELECT * FROM filtered
                ORDER BY created_at DESC, id COLLATE "C" DESC
                LIMIT :limit OFFSET :offset
            )
            SELECT
                total.value,
                paged.id,
                paged.created_at,
                paged.candidate_payload,
                paged.dataset_path,
                paged.dataset_metadata
            FROM total
            LEFT JOIN paged ON TRUE
            ORDER BY paged.created_at DESC, paged.id COLLATE "C" DESC
            """
        )
        rows = self._execute(
            statement,
            {
                "robot_type": robot_type,
                "search": search,
                "limit": limit,
                "offset": offset,
            },
        )
        if not rows:
            return {"items": [], "total": 0, "offset": offset, "limit": limit}
        total = rows[0].value
        selected = [row for row in rows if row.id is not None]
        jobs_page, metadata, paths = self._candidate_jobs(selected)
        if not jobs_page:
            return {"items": [], "total": total, "offset": offset, "limit": limit}
        if resource == "annotation-candidates":
            with self.session_factory() as session:
                annotation_rows = list(
                    session.execute(
                        select(annotations.c.payload)
                        .where(
                            annotations.c.robot_type == robot_type,
                            annotations.c.job_id.in_(
                                [job["id"] for job in jobs_page]
                            ),
                        )
                        .order_by(
                            annotations.c.created_at.desc(),
                            annotations.c.id.desc(),
                        )
                    ).scalars()
                )
            items = self.annotations_service.candidates(
                jobs=jobs_page,
                annotations=annotation_rows,
                metadata=self._metadata_loader(metadata, paths),
            )
        else:
            worker = self._candidate_worker(resource)
            if "jobs" not in inspect.signature(worker.candidates).parameters:
                candidates = worker.candidates()
                by_id = {row["id"]: row for row in candidates}
                items = [
                    by_id[job["id"]] for job in jobs_page if job["id"] in by_id
                ]
            else:
                items = worker.candidates(
                    jobs=jobs_page,
                    metadata=self._metadata_loader(metadata, paths),
                )
        items = [
            dict(item, robot_type=item.get("robot_type") or robot_type)
            for item in items
        ]
        return {"items": items, "total": total, "offset": offset, "limit": limit}

    def _candidate_worker(self, resource):
        if self.runner is None:
            raise RuntimeError("candidate worker is not configured")
        if resource == "merge-candidates":
            return self.runner.merges
        if resource == "version-conversion-candidates":
            return self.runner.version_conversions
        if resource == "trim-candidates":
            return self.runner.trims
        raise ValueError(resource)

    def _candidate_jobs(self, rows):
        jobs_page = []
        metadata = {}
        paths = {}
        for row in rows:
            item = dict(row.candidate_payload or {})
            item["id"] = row.id
            item.setdefault("created_at", row.created_at)
            if row.dataset_path:
                item["dataset_path"] = row.dataset_path
            jobs_page.append(item)
            metadata[row.id] = row.dataset_metadata
            paths[row.id] = row.dataset_path
        return jobs_page, metadata, paths

    @staticmethod
    def _metadata_loader(metadata, paths):
        def load(job):
            identifier = job["id"]
            info = metadata.get(identifier)
            path = paths.get(identifier)
            if not path or not isinstance(info, dict):
                raise DomainError("数据集元数据不存在或无法解析", 409)
            return Path(path), info

        return load

    def _display_page(self, rows, robot_type, offset, limit):
        if not rows:
            return {"items": [], "total": 0, "offset": offset, "limit": limit}
        total = rows[0].value
        items = []
        for row in rows:
            if row.payload is None:
                continue
            item = dict(row.payload)
            item["robot_type"] = item.get("robot_type") or robot_type
            items.append(item)
        return {"items": items, "total": total, "offset": offset, "limit": limit}

    def _execute(self, statement, parameters):
        with self.session_factory() as session:
            return session.execute(statement, parameters).all()

    def collection_detail(self, robot_type, identifier):
        with self.session_factory() as session:
            payload = session.execute(
                text(
                    """
                    SELECT variants -> 'detail' AS payload
                    FROM collections
                    WHERE robot_type = :robot_type AND id = :id
                    """
                ),
                {"robot_type": robot_type, "id": identifier},
            ).scalar_one_or_none()
        if not isinstance(payload, dict):
            raise DomainError("数据集不存在或不属于所选机器人", 404)
        return payload

    def collections_all(self, summary=False):
        variant = "summary" if summary else "full"
        with self.session_factory() as session:
            return list(
                session.execute(
                    text(
                        f"""
                        SELECT variants -> '{variant}' AS payload
                        FROM collections
                        ORDER BY created_at DESC,
                                 latest_upload_id COLLATE "C" DESC
                        """
                    )
                ).scalars()
            )

    def uploads_all(self):
        with self.session_factory() as session:
            return list(
                session.execute(
                    text(
                        f"""
                        SELECT display_payload
                        FROM uploads
                        WHERE state NOT IN ({DELETION_SQL})
                          AND display_payload IS NOT NULL
                        ORDER BY created_at DESC, id COLLATE "C" DESC
                        """
                    )
                ).scalars()
            )

    def jobs_all(self, summary, response_builder=None):
        if summary:
            with self.session_factory() as session:
                return list(
                    session.execute(
                        text(
                            f"""
                            SELECT display_payload
                            FROM jobs
                            WHERE state NOT IN ({DELETION_SQL})
                            ORDER BY created_at DESC, id COLLATE "C" DESC
                            """
                        )
                    ).scalars()
                )
        if response_builder is None:
            raise ValueError("response_builder is required for full job records")
        with self.session_factory() as session:
            rows = session.execute(
                text(
                    f"""
                    SELECT
                        s.legacy_id AS record_id,
                        s.payload,
                        j.dataset_path,
                        j.dataset_available,
                        j.dataset_metadata
                    FROM sync_records AS s
                    JOIN jobs AS j ON j.id = s.legacy_id
                    WHERE s.kind = 'job'
                      AND COALESCE(s.payload ->> 'state', '')
                          NOT IN ({DELETION_SQL})
                      AND j.state NOT IN ({DELETION_SQL})
                    ORDER BY j.created_at DESC,
                             j.id COLLATE "C" DESC
                    """
                )
            ).all()
        response = []
        for row in rows:
            payload = dict(row.payload)
            payload["id"] = row.record_id
            path = row.dataset_path
            available = row.dataset_available
            metadata = row.dataset_metadata

            def load_metadata(_job):
                if not available or not path:
                    raise DomainError(
                        "转换结果不存在或存储不可用，请检查数据目录", 409
                    )
                return Path(path), metadata or {}

            response.append(
                response_builder(payload, summary=False, metadata=load_metadata)
            )
        return response

    def annotations_all(self):
        with self.session_factory() as session:
            return list(
                session.execute(
                    select(annotations.c.payload).order_by(
                        annotations.c.created_at.desc(),
                        annotations.c.id.desc(),
                    )
                ).scalars()
            )

    def candidates_all(self, resource):
        if resource == "trim-candidates":
            worker = getattr(self.runner, "trims", None) if self.runner else None
            if worker is None:
                return []
        else:
            worker = None
        with self.session_factory() as session:
            rows = session.execute(
                text(
                    """
                    SELECT
                        j.id,
                        j.created_at,
                        COALESCE(j.summary_payload, j.display_payload) AS candidate_payload,
                        j.dataset_path,
                        j.dataset_metadata
                    FROM jobs AS j
                    WHERE j.is_ready
                      AND j.dataset_available
                    ORDER BY j.created_at DESC, j.id COLLATE "C" DESC
                    """
                )
            ).all()
        jobs_all, metadata, paths = self._candidate_jobs(rows)
        if resource in {"annotations", "annotation-candidates"}:
            with self.session_factory() as session:
                annotation_rows = list(
                    session.execute(
                        select(annotations.c.payload).order_by(
                            annotations.c.created_at.desc(),
                            annotations.c.id.desc(),
                        )
                    ).scalars()
                )
            return self.annotations_service.candidates(
                jobs=jobs_all,
                annotations=annotation_rows,
                metadata=self._metadata_loader(metadata, paths),
            )
        worker = worker or self._candidate_worker(resource)
        return worker.candidates(
            jobs=jobs_all,
            metadata=self._metadata_loader(metadata, paths),
        )
