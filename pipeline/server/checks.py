"""Queued, read-only Doctor runs. Reports never alter converted datasets."""

from __future__ import annotations

import json
import threading
import uuid

from pipeline.shared.core import DomainError, executable_path, now
from pipeline.shared.identity import Principal, public_execution_record

from .conversion_options import provider_service_capabilities
from .datasets import dataset_for_job
from .quality import DOCTOR_CHECK_IDS, doctor_gate
from .storage import data_directory


class QualityRunner:
    def __init__(
        self,
        settings,
        store,
        command,
        *,
        open_allocation=None,
        close_allocation=None,
        catalog=None,
    ):
        self.settings, self.store, self.command = settings, store, command
        self.catalog = catalog
        self.lock = threading.RLock()
        # Supplied by the JobRunner: a check reuses one Slurm allocation for
        # validate and doctor, and releases it when the report is stored.
        self._open_allocation = open_allocation
        self._close_allocation = close_allocation

    def runner_open_allocation(self, work):
        return self._open_allocation(work) if self._open_allocation else None

    def runner_close_allocation(self):
        if self._close_allocation:
            return self._close_allocation()

    def save(self, row, **fields):
        row.update(**fields, updated_at=now())
        self.store.put("check", row["id"], row)
        return row

    def recover(self):
        for row in self.store.query_records("check", states={"RUNNING"}):
            if not hasattr(self.store, "claim_work"):
                self.save(
                    row,
                    state="INTERRUPTED",
                    stage="质检已中断",
                    error="Worker 重启；可重新运行 Doctor",
                    finished_at=now(),
                )

    def enqueue(self, jid, *, principal: Principal | None = None):
        with self.lock:
            job = self.store.get("job", jid)
            dataset_for_job(self.settings, job)
            runtime_id = job.get("runtime_id")
            if runtime_id and self.catalog is not None:
                runtime = self.catalog.get(runtime_id)
                provider = self.catalog.provider(runtime)
                quality = provider_service_capabilities(
                    provider, runtime.profile
                ).get("quality") or {}
                if not quality.get("available", True):
                    raise DomainError(
                        quality.get("reason") or "所选 Runtime 不支持质量检查",
                        503,
                    )
            if not executable_path(self.settings.letools_bin):
                raise DomainError("未安装 letools / Doctor 依赖", 503)
            active = self.store.query_records(
                "check",
                equals={"job_id": jid},
                states={"QUEUED", "RUNNING"},
                limit=1,
            )
            if active:
                return active[0]
            row = {
                "id": str(uuid.uuid4()),
                "job_id": jid,
                "state": "QUEUED",
                "stage": "等待 Doctor",
                "created_at": now(),
                "error": None,
                "target_format": job.get("target_format", "v3.0"),
                **public_execution_record(
                    principal.job_metadata()
                    if principal is not None
                    else {
                        "owner_user_id": job.get("owner_user_id"),
                        "owner_uid": job.get("owner_uid"),
                        "submitted_as": job.get("submitted_as"),
                        "slurm_user": job.get("slurm_user"),
                        "submission_auth": job.get("submission_auth"),
                    }
                ),
            }
            return self.save(row)

    def tick(self):
        if hasattr(self.store, "claim_work"):
            claimed = self.store.claim_work(
                "check", running_updates={"started_at": now()}
            )
            if claimed is None:
                return False
            row, attempt_id = claimed
            with self.store.bind_attempt(attempt_id):
                try:
                    self.run(row)
                finally:
                    self.store.finish_attempt(attempt_id)
            return True
        queued = self.store.query_records("check", states={"QUEUED"})
        if queued:
            self.run(queued[-1])
            return True
        return False

    def run(self, row):
        self.save(row, state="RUNNING", stage="验证数据集结构", started_at=now())
        allocation_opened = False
        try:
            job = self.store.get("job", row["job_id"])
            data = dataset_for_job(self.settings, job)
            work = data_directory(
                self.settings,
                job,
                "work",
                f"{job['id']}/checks/{row['id']}",
                exist_ok=False,
            )
            self.save(row, work_path=str(work), dataset_path=str(data))
            tool = executable_path(self.settings.letools_bin)
            if not tool:
                raise DomainError("未安装 letools / Doctor 依赖")
            # One allocation for validate and doctor; without this each call
            # enters the Slurm queue separately.
            allocation_opened = True
            allocation = self.runner_open_allocation(work)
            code, _, err = self.command(
                [tool, "validate", str(data), "--deep"],
                work,
                "validate",
                allocation=allocation,
            )
            if code:
                raise DomainError(
                    "结构验证失败：" + err.read_text(errors="replace")[-2000:]
                )
            self.save(row, stage="Doctor 全量质检")
            code, output, err = self.command(
                [
                    tool,
                    "doctor",
                    "check",
                    str(data),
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
                report = json.loads(output.read_text())
                if not isinstance(report, dict) or not report:
                    raise ValueError("empty report")
            except (ValueError, OSError) as exc:
                raise DomainError(
                    "Doctor 未生成有效报告：" + err.read_text(errors="replace")[-1200:]
                ) from exc
            self.save(row, doctor_report=report)
            info = json.loads((data / "meta/info.json").read_text())
            gate = doctor_gate(report, info, code)
            self.save(
                row,
                state="COMPLETED",
                stage="质检完成",
                quality_gate=gate,
                severity=gate["severity"],
                finished_at=now(),
            )
        except InterruptedError as exc:
            self.save(
                row,
                state="INTERRUPTED",
                stage="质检已中断",
                error=str(exc),
                finished_at=now(),
            )
        except Exception as exc:
            self.save(
                row,
                state="FAILED",
                stage="质检执行失败",
                error=str(exc),
                finished_at=now(),
            )
        finally:
            if allocation_opened:
                error = self.runner_close_allocation()
                if error:
                    self.save(row, resource_cleanup_error=str(error))
