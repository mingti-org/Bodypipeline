from __future__ import annotations

import json
import logging
import os
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from pathlib import Path

from pipeline.shared.collections import stored_collection_metadata
from pipeline.shared.core import (
    DomainError,
    atomic_json,
    canonical,
    confined,
    digest,
    executable_path,
    now,
)
from pipeline.shared.execution_budget import episode_worker_limit
from pipeline.shared.identity import Principal

from .conversion_options import (
    normalize_options,
    provider_capabilities,
    provider_service_capabilities,
)
from .conversion_trim import (
    MODE_STATIONARY,
    PLAN_VERSION,
    conversion_error,
    normalize_ranges,
)
from .datasets import TARGET_FORMATS
from .episode_prepare import PROGRESS_PREFIX, episode_failure, prepare_episode
from .episode_validation import (
    EpisodeValidationError,
    rollout_result,
    validate_episode_policy,
)
from .letools_progress import PREFIX as CONVERT_PROGRESS_PREFIX
from .letools_progress import progress_command, progress_stage
from .merges import MergeRunner
from .providers import RuntimeCatalog
from .quality import DOCTOR_CHECK_IDS, doctor_gate
from .static_intervals import ALGORITHM as STATIC_INTERVAL_ALGORITHM
from .storage import (
    data_directory,
    prepare_storage,
    share_data_path,
    share_data_tree,
    storage_path,
)
from .subtask_export import SubtaskExportRunner
from .trims import TrimRunner
from .version_conversions import VersionConversionRunner

log = logging.getLogger(__name__)


def _resource_snapshot() -> dict:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    rss = None
    try:
        for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
            if line.startswith("VmRSS:"):
                values = line.split()
                if len(values) >= 2 and values[1].isdecimal():
                    rss = int(values[1]) * 1024
                    break
    except OSError:
        rss = int(usage.ru_maxrss) * (1 if sys.platform == "darwin" else 1024)
    logical = {}
    try:
        for line in Path("/proc/self/io").read_text(encoding="ascii").splitlines():
            key, _, value = line.partition(":")
            if value.strip().isdecimal():
                logical[key.strip()] = int(value.strip())
    except OSError:
        pass
    return {
        "cpu_seconds": (
            float(usage.ru_utime)
            + float(usage.ru_stime)
            + float(children.ru_utime)
            + float(children.ru_stime)
        ),
        "rss_bytes": rss,
        "max_rss_bytes": int(usage.ru_maxrss)
        * (1 if sys.platform == "darwin" else 1024),
        "logical_io": {
            key: logical.get(key)
            for key in ("rchar", "wchar", "read_bytes", "write_bytes")
        },
    }


class JobRunner:
    def __init__(self, settings, ingest, user_sessions=None):
        self.settings, self.ingest, self.store = settings, ingest, ingest.store
        self.user_sessions = user_sessions
        self.catalog = RuntimeCatalog(settings)
        self.lock = threading.RLock()
        self.shutdown_requested = threading.Event()
        self._allocation_context = threading.local()
        self._execution_context = threading.local()
        self._performance_context = threading.local()
        self._executor = None
        self._active = {}
        self._source_reservations = {}
        self._active_attempts = {}
        self.merges = MergeRunner(settings, self)
        self.version_conversions = VersionConversionRunner(settings, self)
        self.subtask_exports = SubtaskExportRunner(settings, self)
        self.trims = TrimRunner(settings, self)

    @property
    def allocation_id(self):
        # Each worker owns its allocation, including checks using this runner.
        return getattr(self._allocation_context, "allocation_id", None)

    @allocation_id.setter
    def allocation_id(self, value):
        self._allocation_context.allocation_id = value

    @property
    def execution_session(self):
        return getattr(self._execution_context, "session", None)

    def _current_attempt_id(self):
        lookup = getattr(self.store, "current_attempt", None)
        return lookup() if callable(lookup) else None

    @contextmanager
    def bind_record_session(self, row):
        personal = row.get("submission_auth") == "h800-ssh"
        execution_row = row
        if personal and not row.get("slurm_execution_id") and row.get("job_id"):
            parent = self.store.get("job", row["job_id"])
            ownership_fields = (
                "owner_user_id",
                "owner_uid",
                "submitted_as",
                "slurm_user",
                "submission_auth",
            )
            if (
                parent.get("submission_auth") != "h800-ssh"
                or any(row.get(field) != parent.get(field) for field in ownership_fields)
            ):
                raise DomainError(
                    "任务执行父记录与子任务提交人不匹配；已拒绝执行",
                    403,
                )
            execution_row = parent
        execution_id = execution_row.get("slurm_execution_id")
        session = None
        if execution_id:
            if self.user_sessions is None:
                raise DomainError("任务需要 H800 用户会话，但服务未配置用户登录", 503)
            session = self.user_sessions.session_for_execution(execution_id)
            if session is None:
                raise DomainError(
                    "任务发起者的 H800 登录会话已过期；请重新登录并重新提交任务",
                    401,
                )
            expected = {
                "username": execution_row.get("slurm_user"),
                "uid": execution_row.get("owner_uid"),
            }
            actual = {
                "username": session.username,
                "uid": session.uid,
            }
            if (
                execution_row.get("owner_user_id") != session.username
                or execution_row.get("submitted_as") != session.username
                or expected != actual
            ):
                raise DomainError(
                    "任务执行会话与提交人不匹配；已拒绝执行", 403
                )
        elif personal:
            raise DomainError(
                "任务发起者的 H800 登录会话不可用；请重新登录",
                401,
            )
        previous = self.execution_session
        previous_bound = getattr(self._execution_context, "bound", False)
        self._execution_context.session = session
        self._execution_context.bound = True
        try:
            yield session
        finally:
            self._execution_context.session = previous
            self._execution_context.bound = previous_bound

    @staticmethod
    def submission_metadata(principal: Principal | None) -> dict:
        if principal is None:
            return {
                "owner_user_id": None,
                "owner_uid": None,
                "submitted_as": "service-account",
                "slurm_user": None,
                "slurm_execution_id": None,
                "submission_auth": "internal",
            }
        return principal.job_metadata()

    @contextmanager
    def bind_principal(self, principal):
        metadata = self.submission_metadata(principal)
        with self.bind_record_session(metadata) as session:
            yield session

    def run_captured(self, argv, *, timeout, remote_env=None):
        command = [str(value) for value in argv]
        environment = self.settings.tool_environment()
        if not getattr(self._execution_context, "bound", False):
            raise DomainError(
                "任务执行前必须绑定提交人身份；已拒绝未绑定执行", 500
            )
        session = self.execution_session
        if session is None:
            return subprocess.run(
                command,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=environment,
            )
        try:
            result = self.user_sessions.run(
                session,
                command,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=environment,
                remote_env=remote_env,
            )
        except subprocess.TimeoutExpired as exc:
            raise DomainError("远端命令执行超时；诊断已隐藏", 504) from exc
        except OSError as exc:
            raise DomainError("无法启动远端命令；请重新登录后重试", 503) from exc
        result.stderr = self._remote_diagnostic(
            result.stderr,
            operation="远端命令",
            failed=result.returncode != 0,
        )
        return result

    @staticmethod
    def _remote_diagnostic(stderr, *, operation, failed):
        """Reduce personal-user stderr to a useful, non-sensitive category."""

        if not failed:
            return ""
        if isinstance(stderr, bytes):
            text = stderr.decode("utf-8", errors="replace")
        else:
            text = str(stderr or "")
        lowered = text.casefold()
        if any(
            marker in lowered
            for marker in (
                "controlpath",
                "control socket",
                "session=",
                "session id",
                "authentication failed",
                "permission denied (publickey",
                "host key verification failed",
                "unauthorized",
            )
        ):
            reason = "用户会话不可用；请重新登录"
        elif "timed out" in lowered or "timeout" in lowered:
            reason = "执行超时"
        elif any(
            marker in lowered
            for marker in (
                "permission denied",
                "operation not permitted",
                "access denied",
                "read-only file system",
            )
        ):
            reason = "权限不足"
        elif any(
            marker in lowered
            for marker in (
                "could not resolve hostname",
                "connection refused",
                "connection timed out",
                "no route to host",
                "network is unreachable",
                "connection reset",
                "broken pipe",
                "connection failed",
            )
        ):
            reason = "无法连接提交人的登录节点"
        else:
            reason = "远端诊断已隐藏"
        return f"{operation}失败：{reason}"

    @staticmethod
    def _path_probe_checks(path, *, writable=False):
        path = Path(path).resolve()
        checks = []
        for candidate in (path, *path.parents):
            check = ("-x", str(candidate))
            if check not in checks:
                checks.append(check)
        if writable:
            checks.append(("-w", str(path)))
        return checks

    def require_principal_path_access(
        self,
        principal,
        dataset,
        *,
        writable=False,
        work_root=None,
        cache_root=None,
    ):
        if (
            principal is None
            or principal.is_admin
            or principal.auth_method != "h800-ssh"
        ):
            return
        dataset = Path(dataset).resolve()
        if work_root is None:
            work_root = self.settings.data_root or self.settings.root
        if cache_root is None:
            cache_root = self.settings.root / "viewer-cache"
        checks = self._path_probe_checks(dataset)
        checks.extend(
            [
                ("-r", str(dataset)),
                ("-r", str(dataset / "meta/info.json")),
            ]
        )
        if writable:
            for relative in ("meta", "data", "videos"):
                path = dataset / relative
                if path.exists():
                    checks.append(("-w", str(path)))
            checks.append(("-w", str(dataset)))
        for root in (work_root, cache_root):
            if root is not None:
                checks.extend(self._path_probe_checks(root, writable=True))
        checks = list(dict.fromkeys(checks))
        with self.bind_principal(principal) as session:
            if session is None:
                raise DomainError("任务需要 H800 用户会话", 503)
            for operation, path in checks:
                result = self.user_sessions.run(
                    session,
                    ["/usr/bin/test", operation, path],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                if result.returncode:
                    raise DomainError(
                        f"H800 用户 {principal.username} 无权访问数据集路径",
                        403,
                    )

    def recover(self):
        for job in self.store.query_records("job", states={"QUEUED", "RUNNING"}):
            if job["state"] == "QUEUED" and job.get("slurm_execution_id"):
                job.update(
                    state="INTERRUPTED",
                    error="服务重启后 H800 用户会话失效；请重新登录并重新提交任务",
                    finished_at=now(),
                )
                self.store.put("job", job["id"], job)
            if job["state"] == "RUNNING" and not hasattr(self.store, "claim_work"):
                job.update(
                    state="INTERRUPTED",
                    error="Worker 重启；可显式重试，既有工作目录作为诊断数据保留",
                    finished_at=now(),
                )
                self.store.put("job", job["id"], job)

    def enqueue(
        self,
        uid,
        target_format="v3.0",
        run_doctor=True,
        instruction=None,
        conversion_options=None,
        invalid_episode_policy="fail",
        trim_idle_frames=False,
        trim_static_intervals=False,
        principal: Principal | None = None,
    ):
        return self._enqueue(
            [uid],
            target_format,
            run_doctor,
            instruction,
            conversion_options=conversion_options,
            invalid_episode_policy=invalid_episode_policy,
            trim_idle_frames=trim_idle_frames,
            trim_static_intervals=trim_static_intervals,
            principal=principal,
        )

    def enqueue_collection(
        self,
        collection_id,
        instruction,
        target_format="v3.0",
        run_doctor=True,
        upload_ids=None,
        rollout_results=None,
        conversion_options=None,
        invalid_episode_policy="fail",
        trim_idle_frames=False,
        trim_static_intervals=False,
        principal: Principal | None = None,
    ):
        if upload_ids is None:
            upload_ids = []
            candidates = self.store.query_records(
                "upload", equals={"collection_id": collection_id}, states={"COMMITTED"}
            )
            if not candidates:
                candidates = self.store.query_records(
                    "upload", states={"COMMITTED"}
                )
            for row in candidates:
                try:
                    manifest = self.ingest.manifest(row)
                    metadata = stored_collection_metadata(manifest, row)
                except (DomainError, OSError, ValueError, KeyError):
                    continue
                if metadata["collection_id"] == collection_id and (
                    rollout_results is None or rollout_result(manifest) in rollout_results
                ):
                    upload_ids.append(row["id"])
        return self._enqueue(
            upload_ids,
            target_format,
            run_doctor,
            instruction,
            collection_id,
            rollout_results=rollout_results,
            conversion_options=conversion_options,
            invalid_episode_policy=invalid_episode_policy,
            trim_idle_frames=trim_idle_frames,
            trim_static_intervals=trim_static_intervals,
            principal=principal,
        )

    def _enqueue(
        self,
        upload_ids,
        target_format,
        run_doctor,
        instruction,
        collection_id=None,
        *,
        rollout_results=None,
        conversion_options=None,
        invalid_episode_policy="fail",
        trim_idle_frames=False,
        trim_static_intervals=False,
        principal: Principal | None = None,
    ):
        policy = validate_episode_policy(invalid_episode_policy)
        if (
            target_format not in TARGET_FORMATS
            or type(run_doctor) is not bool
            or type(trim_idle_frames) is not bool
            or type(trim_static_intervals) is not bool
        ):
            raise DomainError(
                "目标格式必须为 v3.0 / v2.1，run_doctor / trim_idle_frames / "
                "trim_static_intervals 必须为布尔值",
                400,
            )
        if trim_idle_frames and trim_static_intervals:
            raise DomainError(
                "“删除首尾静止帧”与“删除静止帧”不能同时开启", 400
            )
        if (
            (trim_idle_frames or trim_static_intervals)
            and self.settings.processing_mode == "demo"
        ):
            raise DomainError(
                "演示模式不生成 LeRobot 数据集，无法删除静止帧", 400
            )
        if (
            not upload_ids
            or len(upload_ids) > 1000
            or len(set(upload_ids)) != len(upload_ids)
        ):
            raise DomainError("请选择 1–1000 段不重复的已完成采集", 400)
        with self.lock:
            uploads = self._load_uploads(upload_ids)
            uploads.sort(key=lambda row: (row["created_at"], row["id"]))
            manifests, metadata, runtime_ids = [], [], []
            for upload in uploads:
                if upload["state"] != "COMMITTED":
                    raise DomainError("只有已提交原始数据可以转换")
                manifest = self.ingest.manifest(upload, fresh=True)
                if rollout_results is not None and rollout_result(manifest) not in rollout_results:
                    raise DomainError("所选采集包含不符合结果标签筛选的回合，请刷新后重新选择", 400)
                runtime = self.catalog.for_stored_record(upload, manifest)
                runtime_ids.append(runtime.id)
                manifests.append(manifest)
                metadata.append(stored_collection_metadata(manifest, upload))
            if len(set(runtime_ids)) != 1:
                raise DomainError(
                    "批量转换不允许混合不同机器人 Runtime，请按机器人类型分别提交", 400
                )
            runtime = self.catalog.get(runtime_ids[0])
            provider = self.catalog.provider(runtime)
            service = provider_service_capabilities(provider, runtime.profile)
            conversion = service.get("conversion") or {}
            if not conversion.get("available", True):
                raise DomainError(
                    conversion.get("reason") or "所选 Runtime 不支持原始数据转换",
                    409,
                )
            capabilities = provider_capabilities(provider, runtime.profile)
            if rollout_results is not None and not capabilities.get("rollout_result_filter"):
                raise DomainError("所选机器人 Runtime 不支持结果标签筛选", 400)
            options = normalize_options(conversion_options, capabilities)
            trim_execution = self._pretrim_execution(
                provider,
                runtime.profile,
                options,
                target_format,
                trim_idle_frames=trim_idle_frames,
                trim_static_intervals=trim_static_intervals,
            )
            cid = collection_id or metadata[0]["collection_id"]
            if any(m["collection_id"] != cid for m in metadata):
                raise DomainError(
                    "批量采集必须属于同一数据集、机器人配置和存储目标", 400
                )
            if instruction is None:
                instruction = manifests[0]["instruction"]
            if (
                not isinstance(instruction, str)
                or not 1 <= len(instruction.strip()) <= 2000
            ):
                raise DomainError("请在转换时填写 1–2000 字符的 instruction", 400)
            instruction = instruction.strip()
            # The Runtime and its Profile are both Server-owned. Provider code is
            # selected from the static registry, never from the Client manifest.
            profile = runtime.profile
            key = digest(
                {
                    "inputs": [(u["id"], u["manifest_hash"]) for u in uploads],
                    "collection_id": cid,
                    "instruction": instruction,
                    "runtime_id": runtime.id,
                    "provider": provider.id,
                    "profile_hash": runtime.profile_hash,
                    "profile": profile,
                    "mode": self.settings.processing_mode,
                    "target_format": target_format,
                    "run_doctor": run_doctor,
                    **({"conversion_options": options} if options else {}),
                    **({"invalid_episode_policy": policy} if policy != "fail" else {}),
                    **({"trim_idle_frames": True} if trim_idle_frames else {}),
                    **(
                        {"trim_static_intervals": STATIC_INTERVAL_ALGORITHM}
                        if trim_static_intervals
                        else {}
                    ),
                    **(
                        {"trim_execution": trim_execution}
                        if trim_execution is not None
                        else {}
                    ),
                    "pipeline": "runtime-provider-v2",
                    "submitted_by": (
                        "service-account"
                        if principal is None or principal.is_admin
                        else principal.username
                    ),
                    "encoding": "libx264-yuv420p",
                    "letools": "1c417cc9c205f85cd01a5e5860646f1594738354",
                }
            )
            for row in self.store.query_records("job", equals={"key": key}):
                if row["key"] == key and row["state"] not in {
                    "FAILED",
                    "INTERRUPTED",
                    "QUARANTINED",
                    "BLOCKED",
                    "DELETING",
                    "DELETE_FAILED",
                    "DELETED",
                }:
                    return row
            job = {
                "id": str(uuid.uuid4()),
                "key": key,
                "upload_id": uploads[0]["id"],
                "upload_ids": [u["id"] for u in uploads],
                "source_manifest_hashes": {
                    u["id"]: u["manifest_hash"] for u in uploads
                },
                "collection_id": cid,
                "dataset_name": metadata[0]["dataset_name"],
                **{
                    key: metadata[0][key]
                    for key in ("collection_date", "batch_id")
                    if key in metadata[0]
                },
                "source_count": len(uploads),
                "invalid_episode_policy": policy,
                "state": "QUEUED",
                "stage": "等待 Worker",
                "created_at": now(),
                "runtime_id": runtime.id,
                "provider": provider.id,
                "profile_hash": runtime.profile_hash,
                "raw_formats": list(runtime.raw_formats),
                "accepted_capture_profile_hashes": list(
                    dict.fromkeys(
                        [
                            *runtime.accepted_capture_profile_hashes,
                            *self.settings.accepted_capture_profile_hashes,
                        ]
                    )
                ),
                "profile": profile,
                "processing_mode": self.settings.processing_mode,
                "target_format": target_format,
                "run_doctor": run_doctor,
                "instruction": instruction,
                "conversion_options": options,
                "trim_idle_frames": trim_idle_frames,
                "trim_static_intervals": trim_static_intervals,
                **(
                    {"trim_execution": trim_execution}
                    if trim_execution is not None
                    else {}
                ),
                "interval_algorithm": (
                    STATIC_INTERVAL_ALGORITHM if trim_static_intervals else None
                ),
                "capture_mode": manifests[0]["capture_mode"],
                "error": None,
                **self.submission_metadata(principal),
            }
            job["robot_type"] = runtime.robot_type
            for field in ("data_layout",):
                if field in uploads[0]:
                    job[field] = uploads[0][field]
            self.store.put("job", job["id"], job)
            return job

    def runtime_for_job(self, job):
        """Resolve a trusted Runtime, including jobs created before phase two."""
        if job.get("runtime_id"):
            return self.catalog.get(job["runtime_id"])
        upload_id = job.get("upload_id") or (job.get("upload_ids") or [None])[0]
        if not upload_id:
            raise DomainError("任务没有可使用源采集，无法解析机器人 Runtime", 409)
        upload = self.store.get("upload", upload_id)
        manifest = self.ingest.manifest(upload)
        runtime = self.catalog.for_stored_record(upload, manifest)
        job["runtime_id"] = runtime.id
        job["provider"] = runtime.provider
        job["profile_hash"] = runtime.profile_hash
        job["raw_formats"] = list(runtime.raw_formats)
        job["accepted_capture_profile_hashes"] = list(
            dict.fromkeys(
                [
                    *runtime.accepted_capture_profile_hashes,
                    *self.settings.accepted_capture_profile_hashes,
                ]
            )
        )
        return runtime

    def _load_uploads(self, upload_ids):
        """Read an ordered upload batch with one PostgreSQL query when available."""

        bulk = getattr(self.store, "get_many", None)
        if callable(bulk):
            rows = bulk("upload", list(upload_ids))
        else:
            rows = [self.store.get("upload", uid) for uid in upload_ids]
        by_id = {row.get("id"): row for row in rows}
        if len(by_id) != len(upload_ids) or any(
            uid not in by_id for uid in upload_ids
        ):
            raise DomainError("记录不存在", 404)
        return [by_id[uid] for uid in upload_ids]

    def _pretrim_execution(
        self,
        provider,
        profile: dict,
        options: dict,
        target_format: str,
        *,
        trim_idle_frames: bool,
        trim_static_intervals: bool,
    ):
        if trim_idle_frames == trim_static_intervals:
            return None
        signal = getattr(provider, "conversion_signal_spec", None)
        prepare = getattr(provider, "prepare_for_conversion", None)
        if not callable(signal) or not callable(prepare):
            log.info(
                "conversion pretrim unavailable provider=%s; using legacy path",
                getattr(provider, "id", None),
            )
            return None
        spec = signal(profile, target_format, options)
        if not isinstance(spec, dict):
            return None
        resolved = self.trims.conversion_policy_for(
            provider,
            profile,
            {"features": spec.get("features") or {}, "fps": spec.get("fps")},
            trim_idle_frames=trim_idle_frames,
            trim_static_intervals=trim_static_intervals,
        )
        if resolved is None:
            return None
        mode, policy = resolved
        if mode not in (spec.get("modes") or []):
            return None
        execution = {
            "version": PLAN_VERSION,
            "mode": mode,
            "policy": policy,
            "target_format": target_format,
            "provider": provider.id,
            "provider_version": spec.get("provider_version"),
            "signal_version": spec.get("version"),
            "tool": {
                "letools": "1c417cc9c205f85cd01a5e5860646f1594738354",
                "encoding": "libx264-yuv420p",
            },
        }
        return json.loads(canonical(execution).decode("utf-8"))

    def _prepare_context(self, job: dict) -> dict:
        context = {"target_format": job.get("target_format", "v3.0")}
        if isinstance(job.get("trim_execution"), dict):
            context["trim_execution"] = job["trim_execution"]
        storage = job.get("prepared_image_storage")
        if storage is not None:
            context["image_storage"] = storage
        return context

    def _validate_frame_plan(
        self,
        plan,
        execution: dict,
        source: dict,
        *,
        provider_id: str,
        report_frames: int,
    ) -> int:
        from pipeline.shared.core import digest

        if not isinstance(plan, dict) or plan.get("version") != PLAN_VERSION:
            raise DomainError("转换裁剪计划版本不受支持")
        if (
            plan.get("mode") != execution.get("mode")
            or plan.get("provider") != execution.get("provider")
            or plan.get("provider") != provider_id
            or plan.get("provider_version") != execution.get("provider_version")
            or plan.get("target_format") != execution.get("target_format")
            or plan.get("policy_digest") != digest(execution.get("policy"))
            or plan.get("source_episode_index") != source.get("index")
            or plan.get("source_digest") != source.get("digest")
        ):
            raise DomainError("转换裁剪计划与任务快照不一致")
        frames = plan.get("frames")
        output_frames = plan.get("output_frames")
        if (
            type(frames) is not int
            or frames <= 0
            or frames != report_frames
            or type(output_frames) is not int
            or output_frames <= 0
        ):
            raise DomainError("转换裁剪计划的帧数与对齐产物不一致")
        ranges = normalize_ranges({"keep_ranges": plan.get("ranges")}, frames)
        normalized = [[start, stop] for start, stop in ranges]
        if normalized != plan.get("ranges") or sum(
            stop - start for start, stop in ranges
        ) != output_frames:
            raise DomainError("转换裁剪计划的保留区间无效")
        error = conversion_error(execution.get("mode"), plan)
        if error:
            raise DomainError(error)
        return output_frames

    def _share_work_inputs(self, work: Path) -> None:
        share_data_path(work)
        for name in ("aligned", "sources"):
            path = work / name
            if path.exists():
                share_data_tree(path)
        for child in work.iterdir():
            if child.name in {"aligned", "sources", "dataset"}:
                continue
            if child.is_file() or child.is_symlink():
                share_data_path(child)
            else:
                share_data_tree(child)

    def _share_patched_metadata(
        self, provider, dataset: Path, profile: dict, *, synthetic: bool
    ) -> None:
        declared = getattr(provider, "patched_dataset_paths", None)
        if callable(declared):
            relatives = declared(profile, synthetic=synthetic)
            if relatives is not None:
                for relative in relatives:
                    path = confined(dataset, relative)
                    if path.exists():
                        share_data_path(path)
                return
        share_data_tree(dataset)

    @staticmethod
    def _share_work_root(work: Path) -> None:
        share_data_path(work)
        for child in work.iterdir():
            if child.is_file():
                share_data_path(child)

    def save(self, job, **updates):
        job.update(**updates, updated_at=now())
        self.store.put("job", job["id"], job)

    @property
    def _performance_report(self):
        return getattr(self._performance_context, "report", None)

    @contextmanager
    def _measure_stage(self, name):
        report = self._performance_report
        if report is None:
            yield
            return
        started = time.perf_counter_ns()
        try:
            yield
        finally:
            elapsed = (time.perf_counter_ns() - started) / 1e9
            report["stages"][name] = round(
                float(report["stages"].get(name) or 0.0) + elapsed, 6
            )

    def _start_performance(self, job):
        trim_execution = job.get("trim_execution") or {}
        report = {
            "version": 1,
            "job_id": job["id"],
            "attempt_id": self._current_attempt_id(),
            "created_at": job.get("created_at"),
            "started_at": now(),
            "pipeline": "runtime-provider-v2",
            "provider": job.get("provider"),
            "provider_version": trim_execution.get("provider_version"),
            "profile_hash": job.get("profile_hash"),
            "target_format": job.get("target_format"),
            "tool_versions": trim_execution.get("tool") or {},
            "execution_path": (
                "pretrim"
                if trim_execution.get("version")
                else "legacy"
            ),
            "stages": {},
            "episode_prepare": [],
            "resources": {"start": _resource_snapshot()},
        }
        self._performance_context.report = report
        return report

    def _record_episode_metrics(self, report, metrics):
        if not isinstance(metrics, dict):
            return
        report["episode_prepare"].append(metrics)

    def _finish_performance(self, job, report, *, error=None):
        if report.get("finished_at") is not None:
            return
        report["finished_at"] = now()
        report["state"] = job.get("state")
        report["failure_stage"] = (
            job.get("stage")
            if error is not None
            or job.get("state") in {"FAILED", "INTERRUPTED", "QUARANTINED"}
            else None
        )
        if report.get("created_at") is not None and report.get("started_at") is not None:
            report["queue_seconds"] = max(
                0.0,
                float(report["started_at"]) - float(report["created_at"]),
            )
        resources = report.setdefault("resources", {})
        end = _resource_snapshot()
        start = resources.get("start") or {}
        resources["end"] = end
        if end.get("max_rss_bytes") is not None:
            resources["peak_rss_bytes"] = int(end["max_rss_bytes"])
        if start.get("cpu_seconds") is not None and end.get("cpu_seconds") is not None:
            resources["cpu_seconds"] = max(
                0.0, float(end["cpu_seconds"]) - float(start["cpu_seconds"])
            )
        io_start = (start.get("logical_io") or {}).get("rchar")
        io_end = (end.get("logical_io") or {}).get("rchar")
        if io_start is not None and io_end is not None:
            resources["logical_read_bytes"] = max(0, int(io_end) - int(io_start))
        io_start = (start.get("logical_io") or {}).get("wchar")
        io_end = (end.get("logical_io") or {}).get("wchar")
        if io_start is not None and io_end is not None:
            resources["logical_write_bytes"] = max(0, int(io_end) - int(io_start))
        if error is not None:
            report["error_type"] = type(error).__name__
        episodes = report.get("episode_prepare") or []
        report["episode_prepare_count"] = len(episodes)
        report["episode_prepare_totals"] = {
            key: round(sum(float(item.get(key) or 0.0) for item in episodes), 6)
            for key in (
                "file_hash_seconds",
                "source_snapshot_seconds",
                "provider_prepare_seconds",
                "provider_quality_seconds",
                "total_seconds",
            )
        }
        report["episode_prepare_totals"]["source_snapshot_bytes"] = sum(
            int(item.get("source_snapshot_bytes") or 0) for item in episodes
        )
        attempt = report.get("attempt_id")
        identifier = f"{job['id']}-{attempt or 'local'}"
        path = self.settings.root / "reports/performance" / f"{identifier}.json"
        try:
            atomic_json(path, report)
        except Exception:
            log.exception("failed to write internal performance report for %s", job["id"])
        finally:
            if self._performance_report is report:
                self._performance_context.report = None

    def command(
        self,
        args,
        work,
        name,
        allocation=None,
        *,
        timeout=None,
        cancel_event=None,
        remote_env=None,
        stdin=None,
        log_dir=None,
        on_output=None,
    ):
        logs = work if log_dir is None else log_dir
        stdout, stderr = logs / f"{name}.json", logs / f"{name}.stderr.log"
        # An allocation reused across one job's steps avoids paying the Slurm
        # queue latency three times for convert / validate / doctor.
        argv = self._scheduled(args, allocation=allocation)
        if stdin is not None and (self.settings.slurm or {}).get("enabled"):
            # One Slurm task receives the request and owns the Episode pool.
            argv.insert(1, "--ntasks=1")
        submission_id = None
        attempt_id = self._current_attempt_id()
        program = Path(str(argv[0])).name if argv else ""
        if (
            attempt_id
            and (self.settings.slurm or {}).get("enabled")
            and program in {"srun", "sbatch"}
            and "--jobid" not in argv
            and hasattr(self.store, "begin_submission")
        ):
            submission_id = self.store.begin_submission(
                attempt_id,
                "slurm_step",
                job_name=str((self.settings.slurm or {}).get("job_name") or name),
                work_dir=str(Path(work).resolve()),
                command_summary={"executable": program, "step": name},
            )
        try:
            code = self._run_logged_process(
                argv,
                stdout,
                stderr,
                operation=f"{name} 远端命令",
                timeout=self.settings.command_timeout if timeout is None else timeout,
                cancel_event=cancel_event,
                on_poll=None if on_output is None else lambda: on_output(stdout),
                start_new_session=True,
                cwd=work,
                env=self.settings.tool_environment(),
                remote_env=remote_env,
                stdin=stdin,
            )
        except BaseException as exc:
            if submission_id and hasattr(self.store, "mark_submission_unknown"):
                try:
                    self.store.mark_submission_unknown(
                        submission_id,
                        f"external step outcome unknown: {type(exc).__name__}",
                    )
                except Exception:
                    log.exception("failed to isolate unknown Slurm step %s", submission_id)
            raise
        if submission_id:
            self.store.mark_submission_submitted(submission_id)
            self.store.finish_submission(
                submission_id, state="COMPLETED" if code == 0 else "FAILED"
            )
        if name in {"convert", "merge", "trim", "subtask-export"}:
            self._share_user_work(work)
        return code, stdout, stderr

    def _run_logged_process(
        self,
        argv,
        stdout: Path,
        stderr: Path,
        *,
        operation,
        timeout,
        cancel_event=None,
        remote_env=None,
        on_poll=None,
        **popen_kwargs,
    ):
        """Stream stdout to disk while keeping personal stderr off shared logs."""

        captured = (
            tempfile.TemporaryFile()
            if self.execution_session is not None
            else None
        )
        code = None
        try:
            with stdout.open("wb") as out:
                share_data_path(stdout)
                if captured is None:
                    with stderr.open("wb") as err:
                        share_data_path(stderr)
                        process = self._popen(
                            argv,
                            stdout=out,
                            stderr=err,
                            remote_env=remote_env,
                            **popen_kwargs,
                        )
                        code = self._wait_process(
                            process,
                            timeout,
                            cancel_event=cancel_event,
                            on_poll=on_poll,
                        )
                else:
                    process = self._popen(
                        argv,
                        stdout=out,
                        stderr=captured,
                        remote_env=remote_env,
                        **popen_kwargs,
                    )
                    code = self._wait_process(
                        process,
                        timeout,
                        cancel_event=cancel_event,
                        on_poll=on_poll,
                    )
        finally:
            if captured is not None:
                captured.seek(0)
                raw = captured.read()
                captured.close()
                stderr.write_text(
                    self._remote_diagnostic(
                        raw,
                        operation=operation,
                        failed=code != 0,
                    ),
                    encoding="utf-8",
                )
                share_data_path(stderr)
        return code

    def _popen(self, argv, *, remote_env=None, **kwargs):
        session = self.execution_session
        if session is None:
            return subprocess.Popen(argv, **kwargs)
        return self.user_sessions.popen(
            session,
            argv,
            remote_env=remote_env,
            **kwargs,
        )

    def _run(self, argv, *, remote_env=None, **kwargs):
        session = self.execution_session
        if session is None:
            return subprocess.run(argv, **kwargs)
        return self.user_sessions.run(
            session,
            argv,
            remote_env=remote_env,
            **kwargs,
        )

    def _share_user_work(self, work: Path) -> None:
        """Publish files created by the authenticated Slurm user.

        ``umask 000`` covers ordinary file creation, but tools may retain source
        modes or use private temporary files. Only files owned by that user are
        changed; service-owned state and logs keep their configured modes.
        """

        session = self.execution_session
        if session is None:
            return
        with self._measure_stage("permissions"):
            result = self.user_sessions.run(
                session,
                [
                    "/usr/bin/find",
                    str(work),
                    "!",
                    "-type",
                    "l",
                    "-user",
                    str(session.uid),
                    "-exec",
                    "/usr/bin/chmod",
                    "a+rwX",
                    "{}",
                    "+",
                ],
                capture_output=True,
                text=True,
                timeout=300,
            )
        if result.returncode:
            raise DomainError(
                "无法发布 Slurm 用户的输出权限："
                + self._remote_diagnostic(
                    result.stderr,
                    operation="输出权限发布",
                    failed=True,
                )
            )

    def _wait_process(self, process, timeout, *, cancel_event=None, on_poll=None):
        try:
            deadline = time.monotonic() + timeout
            while process.poll() is None:
                if cancel_event is not None and cancel_event.is_set():
                    raise InterruptedError("命令已取消")
                if self.shutdown_requested.wait(0.25):
                    raise InterruptedError("Worker 收到停止请求")
                if time.monotonic() >= deadline:
                    raise TimeoutError("命令执行超时")
                if on_poll is not None:
                    on_poll()
            return process.returncode
        except BaseException:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
            raise

    def _deep_validate(self, executable: str, work: Path, allocation: str | None):
        """Validate the converted dataset, retrying only a publish race.

        A distributed filesystem caches directory metadata for about a second,
        so a check that starts the instant conversion publishes its dataset can
        miss ``meta/info.json`` and report ENOENT. A real validation failure
        must fail without retrying.
        """

        for attempt in range(3):
            code, report, err = self.command(
                [executable, "validate", str(work / "dataset"), "--deep"],
                work,
                "validate",
                allocation=allocation,
            )
            if not code:
                return
            missing = "No such file" in report.read_text(errors="replace")
            if not missing or attempt == 2:
                raise DomainError(
                    f"结构验证失败：{err.read_text(errors='replace')[-2000:]}"
                )
            time.sleep(2)

    def _open_allocation(self, work: Path) -> str | None:
        """Reserve one Slurm allocation for a job, or reuse the caller's.

        ``salloc --no-shell`` grants an allocation and exits immediately; the
        allocation stays alive until it is explicitly cancelled, and each step
        then runs inside it with ``srun --jobid``. That enters the queue once per
        job instead of once per command. Without Slurm this is a no-op.
        """

        config = self.settings.slurm or {}
        if not config.get("enabled"):
            return None
        if self.shutdown_requested.is_set():
            raise InterruptedError("Worker 收到停止请求")
        if self.execution_session is None and os.environ.get("SLURM_JOB_ID"):
            return os.environ["SLURM_JOB_ID"]
        if self.allocation_id:
            return self.allocation_id
        salloc = executable_path("salloc")
        if salloc is None:
            raise DomainError("配置了 Slurm 但找不到 salloc", 503)
        # A shared name can resolve to another concurrent job's allocation.
        job_name = (
            str(config.get("job_name", "bodypipeline-convert"))[:80]
            + "-"
            + uuid.uuid4().hex
        )
        argv = [
            salloc,
            "--no-shell",
            "--partition",
            str(config.get("partition", "dev")),
            "--job-name",
            job_name,
            "--chdir",
            str(work.resolve()),
            "--cpus-per-task",
            str(config.get("cpus_per_task", 16)),
            "--mem",
            str(config.get("mem", "64G")),
            "--time",
            str(config.get("time", "02:00:00")),
        ]
        if config.get("nodelist"):
            argv += ["--nodelist", str(config["nodelist"])]
        if config.get("extra_args"):
            argv += [str(value) for value in config["extra_args"]]
        stdout = work / "slurm-allocation.stdout.log"
        stderr = work / "slurm-allocation.stderr.log"
        submission_id = None
        attempt_id = self._current_attempt_id()
        if attempt_id and hasattr(self.store, "begin_submission"):
            session = self.execution_session
            submission_id = self.store.begin_submission(
                attempt_id,
                "slurm_allocation",
                job_name=job_name,
                work_dir=str(work.resolve()),
                execution_identity={
                    "slurm_user": getattr(session, "username", None),
                    "uid": getattr(session, "uid", None),
                    "auth_method": (
                        "h800-ssh" if session is not None else "service-account"
                    ),
                },
                command_summary={
                    "executable": Path(salloc).name,
                    "partition": str(config.get("partition", "dev")),
                    "cpus_per_task": int(config.get("cpus_per_task", 16)),
                    "mem": str(config.get("mem", "64G")),
                    "time": str(config.get("time", "02:00:00")),
                },
            )
            self._allocation_context.submission_id = submission_id
        try:
            code = self._run_logged_process(
                argv,
                stdout,
                stderr,
                operation="Slurm 分配",
                timeout=900,
                start_new_session=True,
                cwd=work,
                env=self.settings.tool_environment(),
            )
            if code:
                raise DomainError(
                    "Slurm 分配失败：" + stderr.read_text(errors="replace")[-800:]
                )
            job_id = self._allocation_id(job_name, work)
            if job_id is None:
                raise DomainError("Slurm 未返回分配编号")
            if submission_id and hasattr(self.store, "mark_submission_submitted"):
                self.store.mark_submission_submitted(
                    submission_id,
                    slurm_job_id=job_id,
                    result={"returncode": code},
                )
            self.allocation_id = job_id
            return job_id
        except BaseException as exc:
            if submission_id and hasattr(self.store, "mark_submission_unknown"):
                try:
                    self.store.mark_submission_unknown(
                        submission_id,
                        f"Slurm allocation outcome unknown: {type(exc).__name__}",
                    )
                except Exception:
                    log.exception(
                        "failed to isolate unknown Slurm allocation %s",
                        submission_id,
                    )
            self._allocation_context.submission_id = None
            # Also cancels a pending allocation when shutdown interrupts salloc.
            self._cancel_allocation("--name", job_name)
            raise

    def _allocation_id(self, job_name: str, work: Path) -> str | None:
        """Resolve only this request's unique job name and working directory."""

        squeue = executable_path("squeue")
        if squeue is None:
            return None
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            if self.shutdown_requested.is_set():
                raise InterruptedError("Worker 收到停止请求")
            result = self._run(
                [squeue, "--me", "--name", job_name, "--noheader", "--format=%i|%T|%Z"],
                capture_output=True,
                text=True,
                timeout=30,
                cwd=work,
            )
            matches = []
            for line in result.stdout.splitlines():
                row = [part.strip() for part in line.split("|", 2)]
                if (
                    len(row) == 3
                    and row[0].isdecimal()
                    and row[1] in {"PENDING", "RUNNING", "CONFIGURING"}
                    and row[2] == str(work.resolve())
                ):
                    matches.append(row[0])
            if len(matches) > 1:
                raise DomainError("Slurm 分配编号不唯一，拒绝复用")
            if matches:
                return matches[0]
            self.shutdown_requested.wait(2)
        return None

    def _close_allocation(self):
        job_id = getattr(self, "allocation_id", None)
        if not job_id:
            return
        submission_id = getattr(self._allocation_context, "submission_id", None)
        self.allocation_id = None
        self._allocation_context.submission_id = None
        cancelled = self._cancel_allocation(job_id)
        if submission_id and cancelled:
            cancelled = self._allocation_gone(str(job_id))
        if submission_id and hasattr(self.store, "finish_submission"):
            try:
                if cancelled:
                    self.store.finish_submission(
                        submission_id, state="COMPLETED"
                    )
                else:
                    if hasattr(self.store, "mark_submission_unknown"):
                        self.store.mark_submission_unknown(
                            submission_id,
                            "Slurm allocation cancellation was not verified; "
                            "awaiting reconciliation",
                        )
                    else:
                        self.store.finish_submission(
                            submission_id,
                            state="FAILED",
                            error=(
                                "Slurm allocation cancellation was not verified"
                            ),
                        )
            except Exception:
                log.exception(
                    "failed to finish Slurm allocation submission %s", submission_id
                )

    def _cancel_allocation(self, *args) -> bool:
        scancel = executable_path("scancel")
        if scancel is None:
            log.warning("scancel unavailable; allocation cancellation unverified")
            return False
        try:
            result = self._run(
                [scancel, *args],
                capture_output=True,
                timeout=10,
                cwd=self.settings.root,
            )
        except Exception as exc:
            log.warning("scancel failed: %s", exc)
            return False
        if getattr(result, "returncode", 1) != 0:
            return False
        return True

    def _allocation_gone(self, job_id: str) -> bool:
        """Confirm the allocation left squeue; scancel exit 0 alone is not enough."""

        squeue = executable_path("squeue")
        if squeue is None:
            return False
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                result = self._run(
                    [
                        squeue,
                        "--job",
                        job_id,
                        "--noheader",
                        "--format=%i|%T",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    cwd=self.settings.root,
                )
            except Exception:
                return False
            returncode = getattr(result, "returncode", 1)
            stdout = str(getattr(result, "stdout", "") or "")
            stderr = str(getattr(result, "stderr", "") or "")
            if returncode == 0:
                present = any(
                    line.startswith(f"{job_id}|")
                    for line in stdout.splitlines()
                    if line.strip()
                )
                if not present:
                    return True
            elif "invalid job id" in (stdout + stderr).casefold():
                return True
            if self.shutdown_requested.wait(0.5):
                return False
        return False

    def _cpu_budget(self):
        """CPU budget for one job's steps and video workers.

        The Server's affinity is not the remote Slurm step's CPU budget.
        Local workers share the host budget across the configured job slots.
        """

        try:
            cpus = len(os.sched_getaffinity(0))
        except (AttributeError, OSError):
            cpus = os.cpu_count() or 1
        config = self.settings.slurm or {}
        if config.get("enabled"):
            requested = int(config.get("cpus_per_task", 16))
            if self.execution_session is None and os.environ.get("SLURM_JOB_ID"):
                inherited = int(os.environ.get("SLURM_CPUS_PER_TASK") or cpus)
                requested = min(
                    requested, max(1, inherited // self.settings.max_concurrent_jobs)
                )
            cpus = max(1, requested)
        else:
            cpus = max(1, cpus // self.settings.max_concurrent_jobs)
        return cpus

    def _conversion_parallelism(self) -> dict:
        cpus = self._cpu_budget()
        config = self.settings.slurm or {}
        configured = int(config.get("conversion_workers") or 0)
        workers = max(1, min(cpus, configured or 8))
        return {
            "convert_workers": workers,
            "video_workers": workers,
            "video_codec_threads": max(1, cpus // max(1, workers)),
        }

    def _scheduled(self, args, allocation=None):
        """Wrap a heavy command in an Slurm allocation when one is configured.

        Conversion is CPU-bound (JPEG/H.264 encoding across every episode and
        camera), so it runs inside its own allocation instead of competing with
        whatever else the login node is doing. The wrapper is transparent: exit
        code, stdout and stderr belong to the inner command, and ``srun``
        propagates its signal so cancelling the server still stops the work.

        ``allocation`` reuses an existing ``SLURM_JOB_ID`` so a job's convert,
        validate and doctor steps share one allocation and queue once.
        """

        config = self.settings.slurm or {}
        if not config.get("enabled"):
            return list(args)
        srun = executable_path("srun")
        if srun is None:
            raise DomainError("配置了 Slurm 但找不到 srun", 503)
        reusable = allocation or (
            os.environ.get("SLURM_JOB_ID") if self.execution_session is None else None
        )
        if reusable:
            return [
                srun,
                "--jobid",
                str(reusable),
                "--exact",
                "--cpus-per-task",
                str(self._cpu_budget()),
                *args,
            ]
        argv = [
            srun,
            "--partition",
            str(config.get("partition", "dev")),
            "--job-name",
            str(config.get("job_name", "bodypipeline-convert")),
            "--cpus-per-task",
            str(config.get("cpus_per_task", 16)),
            "--mem",
            str(config.get("mem", "64G")),
            "--time",
            str(config.get("time", "02:00:00")),
            # Do NOT redirect srun's output: doctor writes its JSON report to
            # stdout, and --output /dev/null discards it, leaving an empty file.
            "--exact",
        ]
        if config.get("nodelist"):
            argv += ["--nodelist", str(config["nodelist"])]
        if config.get("extra_args"):
            argv += [str(value) for value in config["extra_args"]]
        return argv + list(args)

    def _auto_enqueue(self):
        if self.settings.auto_process:
            if hasattr(self.store, "pending_conversion_uploads"):
                uploads = self.store.pending_conversion_uploads()
            else:
                uploads = [
                    upload
                    for upload in self.store.all("upload")
                    if upload["state"] == "COMMITTED"
                    and not upload.get("imported")
                    and upload.get("instruction", "").strip()
                    and not any(
                        upload["id"] in j.get("upload_ids", [j.get("upload_id")])
                        for j in self.store.all("job")
                    )
                ]
            for upload in uploads:
                self.enqueue(upload["id"])

    def _release_slot(self, identifier):
        self._active.pop(identifier, None)
        self._source_reservations.pop(identifier, None)
        attempt_id = self._active_attempts.pop(identifier, None)
        if attempt_id and hasattr(self.store, "finish_attempt"):
            self.store.finish_attempt(attempt_id)

    def _reap(self):
        for identifier, future in list(self._active.items()):
            if future is not None and future.done():
                # Surface unexpected worker/storage errors in the polling log.
                self._release_slot(identifier)
                future.result()

    def _job_resources(self, job):
        # Derived jobs take exclusive dataset locks. Queue overlapping sources
        # instead of making concurrent merges/exports fail with a lock conflict.
        sources = set(job.get("source_job_ids") or [])
        if job.get("source_job_id"):
            sources.add(job["source_job_id"])
        resources = {"job:" + identifier for identifier in sources | {job["id"]}}
        for identifier in sources:
            try:
                source = self.store.get("job", identifier)
            except DomainError as exc:
                if exc.code != 404:
                    raise
                continue
            if source.get("dataset_path"):
                resources.add("path:" + str(Path(source["dataset_path"]).resolve()))
        return resources

    def _claim(self):
        if self.shutdown_requested.is_set():
            return None
        if hasattr(self.store, "claim_work"):
            claimed = self.store.claim_work(
                "job",
                max_running=self.settings.max_concurrent_jobs,
                running_updates={
                    "stage": "准备执行作业",
                    "started_at": now(),
                },
            )
            if claimed is None:
                return None
            job, attempt_id = claimed
            self._active[job["id"]] = None
            self._source_reservations[job["id"]] = self._job_resources(job)
            self._active_attempts[job["id"]] = attempt_id
            return job
        reserved = set().union(*self._source_reservations.values())
        queued = self.store.query_records("job", states={"QUEUED"})
        for job in reversed(queued):
            resources = self._job_resources(job)
            if reserved & resources:
                continue
            self.save(job, state="RUNNING", stage="准备执行作业", started_at=now())
            self._active[job["id"]] = None
            self._source_reservations[job["id"]] = resources
            return job
        return None

    def dataset_tick(self, worker, kind, *, save=None, run=None):
        """Run a read-only task without overlapping a job using its dataset."""
        with self.lock:
            if self.shutdown_requested.is_set():
                return False
            attempt_id = None
            if hasattr(self.store, "claim_work"):
                claimed = self.store.claim_work(
                    kind, running_updates={"started_at": now()}
                )
                if claimed is None:
                    return False
                row, attempt_id = claimed
                identifier = f"{kind}:{row['id']}"
                self._source_reservations[identifier] = self._job_resources(
                    {"id": identifier, "source_job_id": row["job_id"]}
                )
            else:
                reserved = set().union(*self._source_reservations.values())
                queued = self.store.query_records(kind, states={"QUEUED"})
                for row in reversed(queued):
                    identifier = f"{kind}:{row['id']}"
                    resources = self._job_resources(
                        {"id": identifier, "source_job_id": row["job_id"]}
                    )
                    if reserved & resources:
                        continue
                    (save or worker.save)(row, state="RUNNING", started_at=now())
                    self._source_reservations[identifier] = resources
                    break
                else:
                    return False
        scope = (
            self.store.bind_attempt(attempt_id)
            if attempt_id and hasattr(self.store, "bind_attempt")
            else nullcontext()
        )
        try:
            with scope:
                try:
                    with self.bind_record_session(row):
                        (run or worker.run)(row)
                except Exception as exc:
                    try:
                        (save or worker.save)(
                            row,
                            state="FAILED",
                            stage="任务失败",
                            error=str(exc),
                            finished_at=now(),
                        )
                    except DomainError as save_exc:
                        if save_exc.code != 409:
                            raise
                        log.warning(
                            "discarded stale failure write kind=%s id=%s",
                            kind,
                            row.get("id"),
                        )
        finally:
            with self.lock:
                self._source_reservations.pop(identifier, None)
            if attempt_id and hasattr(self.store, "finish_attempt"):
                self.store.finish_attempt(attempt_id)
        return True

    def _execute_job(self, job, attempt_id=None):
        if attempt_id is None:
            attempt_id = self._active_attempts.get(job["id"])
        scope = (
            self.store.bind_attempt(attempt_id)
            if attempt_id and hasattr(self.store, "bind_attempt")
            else nullcontext()
        )
        with scope:
            try:
                with self.bind_record_session(job):
                    try:
                        if self.shutdown_requested.is_set():
                            raise InterruptedError("Worker 收到停止请求")
                        self.run(job)
                    finally:
                        if self.allocation_id:
                            self._close_allocation()
            except InterruptedError as exc:
                try:
                    self.save(
                        job,
                        state="INTERRUPTED",
                        stage="Worker 已停止",
                        error=str(exc),
                        finished_at=now(),
                    )
                except DomainError as save_exc:
                    if save_exc.code != 409:
                        raise
                    log.warning(
                        "discarded stale interrupt write job=%s", job.get("id")
                    )
            except Exception as exc:
                try:
                    self.save(
                        job,
                        state="FAILED",
                        stage="任务失败",
                        error=str(exc),
                        finished_at=now(),
                    )
                except DomainError as save_exc:
                    if save_exc.code != 409:
                        raise
                    log.warning(
                        "discarded stale failure write job=%s", job.get("id")
                    )

    def dispatch(self):
        """Fill free execution slots without blocking the other Server queues."""
        with self.lock:
            self._reap()
            if self.shutdown_requested.is_set():
                return False
            slots = self.settings.max_concurrent_jobs - len(self._active)
            if slots < 1:
                return False
            self._auto_enqueue()
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=self.settings.max_concurrent_jobs,
                    thread_name_prefix="conversion",
                )
            launched = False
            for _ in range(slots):
                job = self._claim()
                if job is None:
                    break
                attempt_id = self._active_attempts.get(job["id"])
                try:
                    self._active[job["id"]] = self._executor.submit(
                        self._execute_job, job, attempt_id
                    )
                except Exception:
                    if attempt_id and hasattr(self.store, "requeue_attempt"):
                        self._active.pop(job["id"], None)
                        self._source_reservations.pop(job["id"], None)
                        self._active_attempts.pop(job["id"], None)
                        self.store.requeue_attempt(
                            attempt_id, reason="executor submit failed"
                        )
                    else:
                        self._release_slot(job["id"])
                        self.save(
                            job,
                            state="QUEUED",
                            stage="等待 Worker",
                            started_at=None,
                        )
                    raise
                launched = True
            return launched

    def tick(self):
        """Run one job synchronously for explicit drains and offline tooling."""
        with self.lock:
            self._reap()
            if (
                self.shutdown_requested.is_set()
                or len(self._active) >= self.settings.max_concurrent_jobs
            ):
                return False
            self._auto_enqueue()
            job = self._claim()
        if job is None:
            return False
        try:
            self._execute_job(job)
        finally:
            with self.lock:
                self._release_slot(job["id"])
        return True

    def shutdown(self):
        """Stop admission and wait for every worker to release its resources."""
        with self.lock:
            self.shutdown_requested.set()
            executor = self._executor
        if executor is not None:
            executor.shutdown(wait=True)
        with self.lock:
            self._reap()

    def _episode_source(self, job, runtime, profile, index, uid, upload=None):
        if upload is None:
            upload = self.store.get("upload", uid)
        manifest = self.ingest.manifest(upload, fresh=True)
        if upload["state"] != "COMMITTED" or upload[
            "manifest_hash"
        ] != job.get("source_manifest_hashes", {}).get(
            uid, upload["manifest_hash"]
        ):
            raise DomainError("源采集状态或 Manifest 与提交快照不一致")
        source_runtime = self.catalog.for_stored_record(upload, manifest)
        if source_runtime.id != runtime.id:
            raise DomainError(
                f"源采集 Runtime {source_runtime.id!r} 与任务 Runtime "
                f"{runtime.id!r} 不一致"
            )
        self.catalog.validate_capture(
            runtime, manifest, require_compatible_hash=False
        )
        metadata = stored_collection_metadata(manifest, upload)
        migrated_from = upload.get("collection_migration", {}).get(
            "original_collection_id"
        )
        if job.get("collection_id") and metadata[
            "collection_id"
        ] != job["collection_id"] and not (
            migrated_from == job["collection_id"]
            and metadata["collection_id"]
            in job.get("source_collection_ids", [])
        ):
            raise DomainError("源采集不属于任务数据集")
        if (
            manifest["capture_mode"] != job["capture_mode"]
            or manifest["profile"]["robot_type"] != profile["robot_type"]
        ):
            raise DomainError("采集模式或机器人类型与转换配置不匹配")
        recorded_profile_hash = (
            job["profile_hash"] if "profile_hash" in job else digest(profile)
        )
        accepted_hashes = {
            recorded_profile_hash,
            *job.get(
                "accepted_capture_profile_hashes",
                runtime.accepted_capture_profile_hashes,
            ),
        }
        if (
            not upload.get("imported")
            and manifest["profile_hash"] not in accepted_hashes
        ):
            raise DomainError(
                "上传 Profile 与服务器批准版本不同；请审核后将兼容摘要加入该 Runtime"
            )
        source = {
            "index": index,
            "raw_path": upload["raw_path"],
            "files": manifest["files"],
            "digest": digest(manifest["files"]),
            "upload_id": uid,
            "manifest_hash": upload["manifest_hash"],
            "capture_profile_hash": manifest["profile_hash"],
        }
        if isinstance(upload.get("image_validation_v1"), dict):
            source["image_validation"] = upload["image_validation_v1"]
        return source, {
            "session_id": manifest["session_id"],
            "robot_id": manifest["robot_id"],
            "manifest_hash": upload["manifest_hash"],
            "source_instruction": manifest["instruction"],
        }

    def _prepare_in_slurm(
        self,
        job,
        work,
        provider,
        profile,
        options,
        synthetic,
        sources,
        *,
        total,
        context=None,
    ):
        worker_limit = episode_worker_limit(self.settings.slurm)
        spec = {
            "provider": provider.id,
            "profile": profile,
            "options": options,
            "synthetic": synthetic,
            "workers": worker_limit,
            "sources": sources,
            "context": context or {},
            "tools": {
                "letools_bin": self.settings.letools_bin,
                "tianji_provider_bin": self.settings.tianji_provider_bin,
                "command_timeout": self.settings.command_timeout,
            },
        }
        (work / "sources").mkdir()
        share_data_path(work / "sources")
        prechecked = total - len(sources)
        offset = completed = 0

        def show_progress():
            self.save(
                job,
                stage=f"Slurm 并行核验与对齐 · 已处理 {prechecked + completed}/{total} 个 Episode",
            )

        def read_progress(output):
            nonlocal offset, completed
            previous = completed
            with output.open("rb") as stream:
                stream.seek(offset)
                while True:
                    line = stream.readline(64)
                    if not line.startswith(PROGRESS_PREFIX) or not line.endswith(b"\n"):
                        break
                    count = int(line[len(PROGRESS_PREFIX) :])
                    if count != completed + 1 or count > len(sources):
                        raise DomainError("Slurm 核验进度与输入不匹配")
                    completed = count
                    offset = stream.tell()
            if completed != previous:
                show_progress()

        self.save(job, stage=f"等待 Slurm 资源 · 核验与对齐 {prechecked}/{total} 个 Episode")
        with self._measure_stage("resource_request"):
            allocation = self._open_allocation(work)
        show_progress()
        # Keep the worker instruction and report off the shared dataset tree.
        with (
            tempfile.TemporaryFile() as request,
            tempfile.TemporaryDirectory(prefix="bodypipeline-prepare-") as logs,
        ):
            request.write(canonical(spec))
            request.seek(0)
            code, output, error = self.command(
                [
                    sys.executable,
                    str(Path(__file__).with_name("episode_prepare.py").resolve()),
                    str(work),
                ],
                work,
                "episode-prepare",
                allocation=allocation,
                stdin=request,
                log_dir=Path(logs),
                on_output=read_progress,
            )
            if code:
                raise DomainError(
                    "Slurm 核验与对齐失败：" + error.read_text(errors="replace")[-2000:]
                )
            try:
                read_progress(output)
                with output.open("rb") as stream:
                    stream.seek(offset)
                    result = json.load(stream)
                rows = result["episodes"]
                workers = result["workers"]
                if (
                    type(workers) is not int
                    or completed != len(sources)
                    or not 1 <= workers <= min(len(sources), worker_limit)
                    or [row["index"] for row in rows]
                    != [source["index"] for source in sources]
                ):
                    raise ValueError("结果与输入不匹配")
            except (OSError, ValueError, KeyError, TypeError) as exc:
                raise DomainError("Slurm 核验未生成有效的 episode 报告") from exc
        self._share_user_work(work / "sources")
        self.save(job, episode_prepare_workers=workers)
        return allocation, {row.pop("index"): row for row in rows}

    def _convert(self, job, args, executable, work, allocation):
        wrapped = progress_command(args, executable)
        if wrapped is args:
            return self.command(args, work, "convert", allocation=allocation)

        offset = 0

        def update_progress(output):
            nonlocal offset
            stage = None
            with output.open("rb") as stream:
                stream.seek(offset)
                while line := stream.readline():
                    if not line.endswith(b"\n"):
                        break
                    offset = stream.tell()
                    if line.startswith(CONVERT_PROGRESS_PREFIX):
                        stage = progress_stage(line) or stage
            if stage:
                label = f"LeTools 转换 · {stage}"
                if job.get("stage") != label:
                    self.save(job, stage=label)

        # Keep the existing conversion report as JSON, separate from progress.
        with tempfile.TemporaryDirectory(prefix="bodypipeline-convert-") as logs:
            code, output, error = self.command(
                wrapped,
                work,
                "convert",
                allocation=allocation,
                log_dir=Path(logs),
                on_output=update_progress,
            )
            update_progress(output)
            report = work / "convert.json"
            diagnostics = work / "convert.stderr.log"
            with output.open("rb") as source, report.open("wb") as destination:
                for line in source:
                    if not line.startswith(CONVERT_PROGRESS_PREFIX):
                        destination.write(line)
            shutil.copyfile(error, diagnostics)
            share_data_path(report)
            share_data_path(diagnostics)
        return code, report, diagnostics

    def run(self, job):
        if job.get("operation") == "merge":
            self.merges.run(job)
            return
        if job.get("operation") == "version_conversion":
            self.version_conversions.run(job)
            return
        if job.get("operation") == "subtask_export":
            self.subtask_exports.run(job)
            return
        if job.get("operation") in {"stationary_trim", "manual_trim"}:
            self.trims.run(job)
            return
        performance = self._start_performance(job)
        self.save(
            job,
            state="RUNNING",
            stage="原始数据核验与时间对齐",
            started_at=now(),
        )
        # A failed job must not leave an allocation holding CPUs until its wall
        # clock runs out, so every exit path releases it.
        self.allocation_id = None
        episode_diagnostics = []
        last_diagnostic_flush = 0

        def flush_episode_diagnostics():
            nonlocal last_diagnostic_flush
            if last_diagnostic_flush != len(episode_diagnostics):
                self.save(job, episode_diagnostics=list(episode_diagnostics))
                last_diagnostic_flush = len(episode_diagnostics)

        def record_episode_diagnostic(row):
            nonlocal last_diagnostic_flush
            episode_diagnostics.append(row)
            if len(episode_diagnostics) - last_diagnostic_flush >= 16:
                flush_episode_diagnostics()

        try:
            prepare_storage(self.settings, job)
            work = storage_path(self.settings, job, "work", job["id"])
            self.save(job, work_path=str(work))
            data_directory(self.settings, job, "work", job["id"], exist_ok=False)
            runtime = self.runtime_for_job(job)
            provider = self.catalog.provider(runtime)
            profile = job.get("profile") or runtime.profile
            service = provider_service_capabilities(provider, profile)
            conversion = service.get("conversion") or {}
            if not conversion.get("available", True):
                self.save(
                    job,
                    state="BLOCKED",
                    stage="Runtime 不支持该操作",
                    error=conversion.get("reason")
                    or "所选 Runtime 不支持原始数据转换",
                    finished_at=now(),
                )
                self._finish_performance(job, performance)
                return
            self.save(
                job,
                profile=profile,
                runtime_id=runtime.id,
                provider=provider.id,
                profile_hash=job.get("profile_hash", runtime.profile_hash),
                raw_formats=job.get("raw_formats", list(runtime.raw_formats)),
            )
            synthetic = job["capture_mode"] == "mock"
            blockers = provider.profile_blockers(profile) if not synthetic else []
            if blockers:
                self.save(
                    job,
                    state="BLOCKED",
                    stage="等待机器人配置核实",
                    blockers=blockers,
                    error="；".join(item["message"] for item in blockers),
                    finished_at=now(),
                )
                self._finish_performance(job, performance)
                return
            if not synthetic:
                provider.validate_profile(profile)
            options = normalize_options(
                job.get("conversion_options"), provider_capabilities(provider, profile)
            )
            ids = job.get("upload_ids", [job["upload_id"]])
            policy = validate_episode_policy(job.get("invalid_episode_policy", "fail"))
            reports, robot_reports, sources = [], [], []
            accepted_plans = []
            trim_execution = job.get("trim_execution")
            prepare_context = self._prepare_context(job)
            try:
                upload_rows = {
                    row["id"]: row for row in self._load_uploads(ids)
                }
            except DomainError:
                upload_rows = {}
                for uid in ids:
                    try:
                        upload_rows[uid] = self.store.get("upload", uid)
                    except DomainError as exc:
                        upload_rows[uid] = exc
            aligned = work / "aligned"
            aligned.mkdir()
            dimensions = None
            # Readers sort episode paths lexically. Preserve numeric ordering
            # for batches containing ten or more output episodes.
            index_width = len(str(len(ids) - 1))
            allocation = None
            parallel_prepare = (
                job["processing_mode"] != "demo"
                and self.settings.slurm.get("enabled")
                and self.settings.conversion_prepare_in_allocation
            )
            prepare_started = time.perf_counter_ns()
            source_details, source_records, prepared_episodes = {}, {}, {}
            if parallel_prepare:
                batch = []
                for index, uid in enumerate(ids):
                    if self.shutdown_requested.is_set():
                        raise InterruptedError("Worker 收到停止请求")
                    try:
                        upload = upload_rows.get(uid)
                        if isinstance(upload, Exception):
                            raise upload
                        source, source_details[index] = self._episode_source(
                            job, runtime, profile, index, uid, upload=upload
                        )
                        source_records[index] = source
                        batch.append(source)
                    except InterruptedError:
                        raise
                    except Exception as exc:
                        prepared_episodes[index] = episode_failure(exc)
                if batch:
                    allocation, results = self._prepare_in_slurm(
                        job, work, provider, profile, options, synthetic, batch,
                        total=len(ids), context=prepare_context,
                    )
                    prepared_episodes.update(results)
                self.save(job, stage="汇总 Episode 核验结果")
            for index, uid in enumerate(ids):
                if self.shutdown_requested.is_set():
                    raise InterruptedError("Worker 收到停止请求")
                if not parallel_prepare and (
                    index == 0
                    or (index + 1) % 16 == 0
                    or index + 1 == len(ids)
                ):
                    self.save(
                        job,
                        stage=f"核验与对齐 episode {index + 1}/{len(ids)}",
                        current_upload_id=uid,
                    )
                try:
                    if parallel_prepare:
                        prepared = prepared_episodes[index]
                        source_info = source_details.get(index)
                        source = source_records.get(index)
                    else:
                        upload = upload_rows.get(uid)
                        if isinstance(upload, Exception):
                            raise upload
                        source, source_info = self._episode_source(
                            job, runtime, profile, index, uid, upload=upload
                        )
                        source_records[index] = source
                        prepared = prepare_episode(
                            source,
                            work,
                            provider,
                            profile,
                            options,
                            synthetic,
                            context=prepare_context,
                        )
                    if prepared["passed"] is not True:
                        prepared.pop("metrics", None)
                        record_episode_diagnostic(
                            {
                                **prepared,
                                "episode_index": index,
                                "upload_id": uid,
                                "output_episode_index": None,
                            }
                        )
                        continue
                    self._record_episode_metrics(
                        performance, prepared.pop("metrics", None)
                    )
                    frame_plan = prepared.get("frame_plan")
                    proposed_output_frames = prepared.get("output_frames")
                    aligned_path = confined(work, f"sources/{index}/{prepared['path']}")
                    aligned_kind = prepared["kind"]
                    valid_output = {
                        "hdf5": aligned_path.is_file,
                        "directory": aligned_path.is_dir,
                    }.get(aligned_kind)
                    if valid_output is None or not valid_output():
                        raise DomainError("Episode 核验返回了无效的对齐产物")
                    robot_report = prepared["quality"]
                    prepared = prepared["report"]
                    shapes = {
                        k: v["dimensions"]
                        for k, v in prepared["streams"].items()
                        if v["dimensions"]
                    }
                    if dimensions is not None and shapes != dimensions:
                        raise EpisodeValidationError(
                            "批量采集的数据维度不一致", code="incompatible_dimensions"
                        )
                    dimensions = shapes
                    output_index = len(reports)
                    if trim_execution is not None:
                        if source is None:
                            raise DomainError("转换裁剪缺少源 Episode 快照")
                        output_frames = self._validate_frame_plan(
                            frame_plan,
                            trim_execution,
                            source,
                            provider_id=provider.id,
                            report_frames=prepared["frames"],
                        )
                        if (
                            proposed_output_frames is not None
                            and proposed_output_frames != output_frames
                        ):
                            raise DomainError("转换裁剪输出帧数与计划不一致")
                        plan = {
                            **frame_plan,
                            "episode_index": output_index,
                            "upload_id": uid,
                        }
                    else:
                        if frame_plan is not None:
                            raise DomainError(
                                "任务快照未启用前置裁剪，但核验返回了裁剪计划"
                            )
                        plan = None
                    episode_name = f"episode{output_index:0{index_width}d}"
                    target = (
                        aligned / f"{episode_name}.hdf5"
                        if aligned_kind == "hdf5"
                        else aligned / episode_name
                    )
                    os.replace(aligned_path, target)
                    if plan is not None:
                        accepted_plans.append(plan)
                    reports.append(
                        {
                            **prepared,
                            "episode_index": output_index,
                            "source_episode_index": index,
                            "upload_id": uid,
                        }
                    )
                    robot_reports.append(
                        {
                            **robot_report,
                            "episode_index": output_index,
                            "source_episode_index": index,
                            "upload_id": uid,
                        }
                    )
                    sources.append(
                        {
                            "episode_index": output_index,
                            "source_episode_index": index,
                            "upload_id": uid,
                            **source_info,
                        }
                    )
                    record_episode_diagnostic(
                        {
                            "episode_index": index,
                            "upload_id": uid,
                            "passed": True,
                            "output_episode_index": output_index,
                            "error": None,
                        }
                    )
                except InterruptedError:
                    flush_episode_diagnostics()
                    raise
                except Exception as exc:
                    record_episode_diagnostic(
                        {
                            "episode_index": index,
                            "upload_id": uid,
                            **episode_failure(exc),
                            "output_episode_index": None,
                        }
                    )
            flush_episode_diagnostics()
            performance["stages"]["prepare"] = round(
                (time.perf_counter_ns() - prepare_started) / 1e9, 6
            )
            failed = [row for row in episode_diagnostics if not row["passed"]]
            skipped = [row for row in failed if policy == "skip" and row["skippable"]]
            fatal = [row for row in failed if policy == "fail" or not row["skippable"]]
            selection = {
                "policy": policy,
                "input_count": len(ids),
                "accepted_count": len(reports),
                "skipped_count": len(skipped),
                "failed_count": len(fatal),
                "skipped": skipped,
            }
            flush_episode_diagnostics()
            self.save(job, selection_report=selection)
            atomic_json(
                work / "episode-selection.json",
                {**selection, "episodes": episode_diagnostics},
            )
            if fatal or not reports:
                summary = "；".join(
                    f"episode {row['episode_index']} / 采集 {row['upload_id']}：{row['error']}"
                    for row in failed
                )
                raise DomainError(
                    f"{len(failed)}/{len(ids)} 个 episode 未通过核验与对齐：{summary}"
                    + ("；没有合格采集可供转换" if not reports else "")
                )
            job["alignment_report"] = (
                reports[0]
                if len(reports) == 1
                else {
                    "frames": sum(r["frames"] for r in reports),
                    "fps": reports[0].get("fps", profile.get("output_fps")),
                    "episode_count": len(reports),
                    "episodes": reports,
                }
            )
            job["robot_report"] = (
                robot_reports[0]
                if len(robot_reports) == 1
                else {
                    "status": "SYNTHETIC" if synthetic else "PASS",
                    "joint_limits_enforced": False,
                    "episodes": robot_reports,
                }
            )
            alignment_frames = job["alignment_report"]["frames"]
            if trim_execution is not None:
                if len(accepted_plans) != len(reports):
                    raise DomainError("前置裁剪计划数量与入选 Episode 数量不一致")
                if {
                    plan["source_episode_index"] for plan in accepted_plans
                } != {report["source_episode_index"] for report in reports}:
                    raise DomainError("前置裁剪计划与入选 Episode 编号不一致")
                if (
                    sum(plan["frames"] for plan in accepted_plans)
                    != alignment_frames
                ):
                    raise DomainError("前置裁剪计划帧数与对齐报告不一致")
                atomic_json(
                    work / "trim-plans.json",
                    {"execution": trim_execution, "plans": accepted_plans},
                )
            atomic_json(work / "alignment-report.json", job["alignment_report"])
            atomic_json(work / "robot-report.json", job["robot_report"])
            atomic_json(
                work / "lineage.json",
                {
                    "manifest_hash": sources[0]["manifest_hash"],
                    "sources": sources,
                    "episode_selection": selection,
                    "collection_id": job.get("collection_id"),
                    "dataset_name": job.get("dataset_name"),
                    "instruction": job["instruction"],
                    "runtime_id": runtime.id,
                    "provider": provider.id,
                    "profile_hash": (
                        job["profile_hash"]
                        if "profile_hash" in job
                        else digest(profile)
                    ),
                    "job_id": job["id"],
                    "expected_tool_commit": "1c417cc9c205f85cd01a5e5860646f1594738354",
                    **provider.lineage_metadata(profile),
                    "synthetic": synthetic,
                    "target_format": job.get("target_format", "v3.0"),
                    "run_doctor": job.get("run_doctor", True),
                    "conversion_options": options,
                    "action_corrections": [
                        {
                            "episode_index": report["episode_index"],
                            "upload_id": report["upload_id"],
                            **report["action_corrections"],
                        }
                        for report in reports
                        if report.get("action_corrections")
                    ],
                    "video_encoding": {"codec": "libx264", "pixel_format": "yuv420p"},
                },
            )
            with self._measure_stage("permissions"):
                self._share_work_inputs(work)
            if job["processing_mode"] == "demo":
                self.save(
                    job,
                    state="DEMO_READY",
                    stage="演示对齐完成（未转换 LeRobot、未运行 Doctor）",
                    finished_at=now(),
                )
                self._finish_performance(job, performance)
                return
            executable = executable_path(self.settings.letools_bin)
            if not executable:
                raise DomainError(
                    "未找到 letools；请按 README 在独立 Python 3.12 环境安装固定提交并配置 letools_bin"
                )
            # One allocation for this job's whole toolchain chain.
            if allocation is None:
                with self._measure_stage("resource_request"):
                    allocation = self._open_allocation(work)
            with self._measure_stage("environment_diagnostic"):
                code, _, err = self.command(
                    [executable, "doctor", "environment"],
                    work,
                    "environment",
                    allocation=allocation,
                )
            if code:
                raise DomainError(
                    "letools 环境诊断失败：" + err.read_text(errors="replace")[-1200:]
                )
            self.save(job, stage="LeTools 转换 · 正在启动")
            job.update(self._conversion_parallelism())
            args = provider.conversion_args(
                executable=executable,
                source=work / "aligned",
                destination=work / "dataset",
                profile=profile,
                job=job,
            )
            with self._measure_stage("convert"):
                code, _, err = self._convert(
                    job, args, executable, work, allocation
                )
            if code:
                raise DomainError(
                    f"转换失败（{code}）：{err.read_text(errors='replace')[-2000:]}"
                )
            try:
                converter = json.loads((work / "convert.json").read_text())
                video_execute_stage = (
                    (converter.get("stages") or {}).get("video_execute") or {}
                )
                video_execute = video_execute_stage.get("elapsed_seconds")
                if isinstance(video_execute, (int, float)) and not isinstance(
                    video_execute, bool
                ):
                    performance.setdefault("converter", {}).update(
                        {
                        "video_execute_seconds": float(video_execute)
                        }
                    )
                reported_encoded = converter.get("encoded_frames")
                if reported_encoded is None:
                    reported_encoded = video_execute_stage.get("encoded_frames")
                if type(reported_encoded) is int and reported_encoded >= 0:
                    performance.setdefault("video", {})[
                        "reported_encoded_frames"
                    ] = reported_encoded
            except (OSError, ValueError, TypeError, AttributeError):
                pass
            # The converter runs as the submitting H800 user. Publish its output
            # before the service process applies trusted provider metadata.
            with self._measure_stage("permissions"):
                share_data_tree(work / "dataset")
            provider.patch_dataset_info(work / "dataset", profile, synthetic=synthetic)
            # Run after the provider's atomic metadata rewrite, and before the
            # dataset becomes available to previews or downstream users. This
            # also fixes restrictive modes created inside a Slurm allocation.
            with self._measure_stage("permissions"):
                self._share_patched_metadata(
                    provider,
                    work / "dataset",
                    profile,
                    synthetic=synthetic,
                )
                self._share_work_root(work)
            info = json.loads((work / "dataset/meta/info.json").read_text())
            expected_episodes = len(reports)
            expected_frames = job["alignment_report"]["frames"]
            verified_by_finalize = False
            if trim_execution is not None:
                with self._measure_stage("trim_finalize"):
                    trimmed = self.trims.finalize_pretrimmed(
                        job,
                        work,
                        allocation,
                        info,
                        accepted_plans,
                        trim_execution,
                    )
                expected_episodes = trimmed["episodes"]
                expected_frames = trimmed["frames"]
                verified_by_finalize = bool(trimmed.get("verified"))
                if trim_execution.get("mode") == MODE_STATIONARY:
                    self.save(
                        job,
                        trim_summary=trimmed["summary"],
                        trim_report=trimmed["report"],
                        trim_policy=trimmed["policy"],
                        episode_count=expected_episodes,
                        frame_count=expected_frames,
                    )
                else:
                    self.save(
                        job,
                        interval_summary=trimmed["summary"],
                        interval_report=trimmed["report"],
                        interval_policy=trimmed["policy"],
                        episode_count=expected_episodes,
                        frame_count=expected_frames,
                    )
            elif job.get("trim_idle_frames"):
                self.save(job, stage="检测并裁剪首尾静止帧")
                with self._measure_stage("trim"):
                    trimmed = self.trims.apply_to_conversion(
                        job, work, allocation, info
                    )
                expected_episodes = trimmed["episodes"]
                expected_frames = trimmed["frames"]
                self.save(
                    job,
                    trim_summary=trimmed["summary"],
                    trim_report=trimmed["report"],
                    trim_policy=trimmed["policy"],
                    episode_count=expected_episodes,
                    frame_count=expected_frames,
                )
            elif job.get("trim_static_intervals"):
                self.save(job, stage="检测并删除静止帧")
                with self._measure_stage("trim"):
                    trimmed = self.trims.apply_intervals_to_conversion(
                        job, work, allocation, info
                    )
                expected_episodes = trimmed["episodes"]
                expected_frames = trimmed["frames"]
                self.save(
                    job,
                    interval_summary=trimmed["summary"],
                    interval_report=trimmed["report"],
                    interval_policy=trimmed["policy"],
                    episode_count=expected_episodes,
                    frame_count=expected_frames,
                )
            performance["frames"] = {
                "input": int(job["alignment_report"]["frames"]),
                "output": int(expected_frames),
            }
            if trim_execution is not None:
                cameras = sum(
                    1
                    for feature in (info.get("features") or {}).values()
                    if isinstance(feature, dict)
                    and feature.get("dtype") == "video"
                )
                video_report = performance.setdefault("video", {})
                video_report.setdefault("reported_encoded_frames", None)
                video_report["expected_encoded_frames"] = int(expected_frames) * cameras
                if isinstance(trimmed.get("verify"), dict):
                    video_report["decoded_output_frames"] = trimmed["verify"].get(
                        "decoded_video_frames"
                    )
            self.save(job, stage="深度结构验证")
            if not verified_by_finalize:
                with self._measure_stage("deep_validate"):
                    self._deep_validate(executable, work, allocation)
            info = json.loads((work / "dataset/meta/info.json").read_text())
            if (
                info.get("total_episodes") != expected_episodes
                or info.get("total_frames") != expected_frames
            ):
                raise DomainError("转换结果的 episode / 帧数与输入快照不一致")
            self.save(
                job,
                dataset_ready=True,
                dataset_path=str(work / "dataset"),
                episode_count=info.get("total_episodes"),
                frame_count=info.get("total_frames"),
            )
            if not job.get("run_doctor", True):
                self._close_allocation()
                self.save(
                    job,
                    state="CONVERTED",
                    stage="转换完成，可预览或运行 Doctor",
                    finished_at=now(),
                )
                self._finish_performance(job, performance)
                return
            self.save(job, stage="Doctor 全量质检")
            with self._measure_stage("doctor"):
                code, output, err = self.command(
                    [
                        executable,
                        "doctor",
                        "check",
                        str(work / "dataset"),
                        "--checks",
                        ",".join(DOCTOR_CHECK_IDS),
                        "--ci",
                        "--fail-on",
                        "warn",
                    ],
                    work,
                    "doctor",
                    allocation=allocation,
                )
            try:
                doctor = json.loads(output.read_text())
                if not isinstance(doctor, dict) or not doctor:
                    raise ValueError("empty report")
            except (ValueError, OSError) as exc:
                raise DomainError(
                    f"Doctor 未生成有效 JSON，属于任务错误而不是质量通过：{err.read_text(errors='replace')[-1200:]}"
                ) from exc
            self._close_allocation()
            with self._measure_stage("permissions"):
                self._share_work_root(work)
            self.save(job, doctor_report=doctor)
            info = json.loads((work / "dataset/meta/info.json").read_text())
            gate = doctor_gate(doctor, info, code)
            job["quality_gate"] = gate
            job["episode_count"] = info.get("total_episodes")
            if not gate["passed"]:
                self.save(
                    job,
                    state="QUARANTINED",
                    stage="转换完成，Doctor 发现问题",
                    error=f"Doctor exit={code}, severity={gate['severity']}",
                    dataset_path=str(work / "dataset"),
                    finished_at=now(),
                )
                self._finish_performance(job, performance)
                return
            self.save(
                job,
                state="COMPLETED" if not synthetic else "SYNTHETIC_READY",
                stage=(
                    "转换与 Doctor 质检完成"
                    if not synthetic
                    else "模拟数据转换与 Doctor 质检完成"
                ),
                dataset_path=str(work / "dataset"),
                finished_at=now(),
            )
            self._finish_performance(job, performance)
        except InterruptedError as exc:
            flush_episode_diagnostics()
            self._close_allocation()
            self.save(
                job,
                state="INTERRUPTED",
                stage="Worker 已停止",
                error=str(exc),
                finished_at=now(),
            )
            self._finish_performance(job, performance, error=exc)
        except Exception as exc:
            flush_episode_diagnostics()
            self._close_allocation()
            self.save(
                job, state="FAILED", stage="任务失败", error=str(exc), finished_at=now()
            )
            self._finish_performance(job, performance, error=exc)
