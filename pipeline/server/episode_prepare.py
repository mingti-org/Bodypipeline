"""Prepare independent source Episodes inside one conversion job step."""

from __future__ import annotations

import json
import multiprocessing
import os
import sys
from concurrent.futures import ProcessPoolExecutor, as_completed
from functools import partial
from pathlib import Path
from types import SimpleNamespace

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pipeline.server.episode_validation import EpisodeValidationError
from pipeline.shared.core import DomainError, confined, file_hash
from pipeline.shared.execution_budget import MAX_EPISODE_WORKERS, available_cpus

PROGRESS_PREFIX = b"progress "


def episode_failure(exc):
    return {
        "passed": False,
        "error": str(exc),
        "skippable": isinstance(exc, EpisodeValidationError),
        "error_code": getattr(exc, "reason_code", "processing_error"),
        "details": getattr(exc, "details", {}),
    }


def prepare_episode(source, work, provider, profile, options, synthetic):
    raw = Path(source["raw_path"])
    raw_root = raw if raw.is_dir() else raw.parent
    for entry in source["files"]:
        if file_hash(confined(raw_root, entry["path"])) != entry["sha256"]:
            raise DomainError(f"原始文件摘要变化：{entry['path']}")

    directory = confined(work, f"sources/{source['index']}")
    destination = directory / "aligned"
    report = provider.prepare(
        raw, destination, profile, **({"options": options} if options else {})
    )
    path = Path(report.pop("aligned_path", destination / "episode0"))
    relative = path.relative_to(directory).as_posix()
    path = confined(work, f"sources/{source['index']}/{relative}")
    kind = report.pop("aligned_kind", "directory")
    quality = provider.quality(path, profile, synthetic=synthetic)
    return {
        "passed": True,
        "path": relative,
        "kind": kind,
        "report": report,
        "quality": quality,
    }


def _prepare(source, work, spec):
    from pipeline.server.providers import get_provider

    try:
        provider = get_provider(spec["provider"])
        configure = getattr(provider, "configure", None)
        if configure is not None:
            configure(SimpleNamespace(**spec["tools"]))
        result = prepare_episode(
            source, work, provider, spec["profile"], spec["options"], spec["synthetic"]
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
