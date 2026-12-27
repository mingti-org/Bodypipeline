"""Prepare independent source Episodes inside one conversion job step."""

from __future__ import annotations

import hashlib
import json
import multiprocessing
import os
import shutil
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from functools import partial
from pathlib import Path
from types import SimpleNamespace

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pipeline.server.episode_validation import EpisodeValidationError
from pipeline.shared.core import DomainError, confined, digest, file_hash
from pipeline.shared.execution_budget import MAX_EPISODE_WORKERS, available_cpus

PROGRESS_PREFIX = b"progress "


def _snapshot_input(source, directory: Path) -> Path:
    """Copy one episode's immutable attempt-local input while hashing it."""

    raw = Path(source["raw_path"])
    raw_root = raw if raw.is_dir() else raw.parent
    snapshot_root = directory / "input"
    shutil.rmtree(snapshot_root, ignore_errors=True)
    snapshot_root.mkdir(parents=True)
    try:
        for entry in source["files"]:
            relative = entry["path"]
            origin = confined(raw_root, relative)
            if origin.is_symlink() or not origin.is_file():
                raise DomainError(f"原始文件无效：{relative}")
            target = confined(snapshot_root, relative)
            target.parent.mkdir(parents=True, exist_ok=True)
            hasher = hashlib.sha256()
            size = 0
            with origin.open("rb") as reader, target.open("xb") as writer:
                while chunk := reader.read(1024 * 1024):
                    writer.write(chunk)
                    hasher.update(chunk)
                    size += len(chunk)
            if (
                size != int(entry["size_bytes"])
                or hasher.hexdigest() != entry["sha256"]
            ):
                raise DomainError(f"原始文件摘要变化：{relative}")
            os.chmod(target, 0o400)
    except BaseException:
        shutil.rmtree(snapshot_root, ignore_errors=True)
        raise
    if raw.is_dir():
        return snapshot_root
    relative = raw.relative_to(raw_root).as_posix()
    candidates = {entry["path"] for entry in source["files"]}
    if relative not in candidates and len(candidates) == 1:
        relative = next(iter(candidates))
    return confined(snapshot_root, relative)


def episode_failure(exc):
    return {
        "passed": False,
        "error": str(exc),
        "skippable": isinstance(exc, EpisodeValidationError),
        "error_code": getattr(exc, "reason_code", "processing_error"),
        "details": getattr(exc, "details", {}),
    }


def prepare_episode(
    source, work, provider, profile, options, synthetic, *, context=None
):
    started = time.perf_counter_ns()
    raw = Path(source["raw_path"])
    raw_root = raw if raw.is_dir() else raw.parent
    hash_started = time.perf_counter_ns()
    directory = confined(work, f"sources/{source['index']}")
    destination = directory / "aligned"
    provider_context = dict(context or {})
    provider_context.update(
        {
            "source_episode_index": source["index"],
            "source_digest": source.get("digest"),
            "upload_id": source.get("upload_id"),
            "manifest_hash": source.get("manifest_hash"),
            "capture_profile_hash": source.get("capture_profile_hash"),
            "runtime_profile_hash": digest(profile),
            "image_validation": source.get("image_validation"),
        }
    )
    prepare_for_conversion = getattr(provider, "prepare_for_conversion", None)
    if provider_context.get("trim_execution") is not None and not callable(
        prepare_for_conversion
    ):
        raise DomainError("当前 Provider 不支持转换前置裁剪")
    use_planning = callable(prepare_for_conversion) and (
        provider_context.get("trim_execution") is not None
        or provider_context.get("image_validation") is not None
    )
    reuse_images = (
        use_planning and provider_context.get("image_validation") is not None
    )
    snapshot_seconds = 0.0
    snapshot_bytes = 0
    storage_mode = provider_context.get("image_storage", "materialized")
    try:
        if reuse_images:
            provider_raw = _snapshot_input(source, directory)
            snapshot_bytes = sum(
                int(entry["size_bytes"]) for entry in source["files"]
            )
            hash_finished = time.perf_counter_ns()
            snapshot_seconds = (hash_finished - hash_started) / 1e9
        else:
            for entry in source["files"]:
                if file_hash(confined(raw_root, entry["path"])) != entry["sha256"]:
                    raise DomainError(f"原始文件摘要变化：{entry['path']}")
            hash_finished = time.perf_counter_ns()
            provider_raw = raw
        prepare_started = time.perf_counter_ns()
        if use_planning and storage_mode != "materialized":
            from .providers.hdf5_images import image_storage

            with image_storage(storage_mode):
                report = prepare_for_conversion(
                    provider_raw,
                    destination,
                    profile,
                    options=options,
                    context=provider_context,
                )
        elif use_planning:
            report = prepare_for_conversion(
                provider_raw,
                destination,
                profile,
                options=options,
                context=provider_context,
            )
        else:
            report = provider.prepare(
                raw,
                destination,
                profile,
                **({"options": options} if options else {}),
            )
        prepare_finished = time.perf_counter_ns()
        path = Path(report.pop("aligned_path", destination / "episode0"))
        relative = path.relative_to(directory).as_posix()
        path = confined(work, f"sources/{source['index']}/{relative}")
        kind = report.pop("aligned_kind", "directory")
        quality_started = time.perf_counter_ns()
        quality = provider.quality(path, profile, synthetic=synthetic)
        quality_finished = time.perf_counter_ns()
        pop_metrics = getattr(provider, "pop_prepare_metrics", None)
        provider_metrics = pop_metrics() if callable(pop_metrics) else {}
    finally:
        if reuse_images and storage_mode == "materialized":
            shutil.rmtree(directory / "input", ignore_errors=True)
    if use_planning:
        frame_plan = report.pop("frame_plan", None)
        output_frames = report.pop("output_frames", None)
        if output_frames is None and isinstance(frame_plan, dict):
            output_frames = frame_plan.get("output_frames")
    else:
        frame_plan = None
        output_frames = None
    metrics = {
        "file_hash_seconds": (hash_finished - hash_started) / 1e9,
        "source_snapshot_seconds": snapshot_seconds,
        "source_snapshot_bytes": snapshot_bytes,
        "provider_prepare_seconds": (prepare_finished - prepare_started) / 1e9,
        "provider_quality_seconds": (quality_finished - quality_started) / 1e9,
        "total_seconds": (time.perf_counter_ns() - started) / 1e9,
        "provider": provider_metrics,
    }
    result = {
        "passed": True,
        "path": relative,
        "kind": kind,
        "report": report,
        "quality": quality,
        "metrics": metrics,
    }
    if use_planning:
        result["frame_plan"] = frame_plan
        result["output_frames"] = output_frames
    return result


def _prepare(source, work, spec):
    from pipeline.server.providers import get_provider

    try:
        provider = get_provider(spec["provider"])
        configure = getattr(provider, "configure", None)
        if configure is not None:
            configure(SimpleNamespace(**spec["tools"]))
        result = prepare_episode(
            source,
            work,
            provider,
            spec["profile"],
            spec["options"],
            spec["synthetic"],
            context=spec.get("context"),
        )
    except InterruptedError:
        raise
    except Exception as exc:
        result = episode_failure(exc)
    return {"index": source["index"], **result}


def run_batch(spec, work, on_progress):
    sources = spec["sources"]
    cpus = available_cpus()
    if value := os.environ.get("SLURM_CPUS_PER_TASK"):
        cpus = min(cpus, max(1, int(value)))
    workers = min(MAX_EPISODE_WORKERS, spec["workers"], cpus, len(sources))
    if workers < 1:
        raise ValueError("Episode 核验任务缺少输入或有效并发数")
    context = {key: value for key, value in spec.items() if key != "sources"}
    prepare = partial(_prepare, work=work, spec=context)
    results = {}

    def record(result):
        results[result["index"]] = result
        on_progress(len(results))

    if workers == 1:
        for source in sources:
            record(prepare(source))
    else:
        # Spawn fresh interpreters so workers never inherit open HDF5 handles.
        with ProcessPoolExecutor(
            max_workers=workers, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            futures = [pool.submit(prepare, source) for source in sources]
            for future in as_completed(futures):
                record(future.result())
    return {
        "workers": workers,
        "episodes": [results[source["index"]] for source in sources],
    }


def emit_progress(completed):
    sys.stdout.buffer.write(PROGRESS_PREFIX + str(completed).encode("ascii") + b"\n")
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    spec = json.load(sys.stdin)
    result = run_batch(spec, Path(sys.argv[1]), emit_progress)
    print(json.dumps(result, ensure_ascii=False))
