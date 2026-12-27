"""Isolated LeTools worker for idle-frame detection and boundary trimming.

Runs inside the pinned LeTools Python environment because only that toolchain
has pyarrow / av / letools. The Server never imports this module: it writes a
spec JSON, starts this script as a subprocess and reads the JSON printed here.

Modes:

``detect``
    Read every episode through the LeTools source plugin and return the frame
    range that would be kept. The source dataset is opened read-only.

``detect-static``
    The whole-recording counterpart: return every kept range per episode after
    removing sustained static intervals.

``trim``
    Write a new dataset into ``destination``: numeric rows are sliced, every
    camera video is cut to the same frame ranges, and indices, timestamps,
    per-episode statistics and dataset metadata are rebuilt. When the plan
    contains several ``keep_ranges`` for one source episode, the kept ranges are
    joined in order into a single output episode; a source episode is only
    dropped when its plan has no ranges at all. The source dataset is never
    modified.

``trim-manual``
    Same writer as ``trim``, but the plan is derived from frame ranges the user
    selected for one episode. The removed ranges are subtracted from that
    episode's real length and the remaining frames are joined back together.
    The source dataset is never modified.

``verify-pretrimmed``
    Read-only validation of a dataset that was already trimmed before its
    first video encode. It reuses the ``trim`` post-write checks and validates
    row counts, contiguous indices, timestamps, data/video shard boundaries,
    statistics and actual decoded camera frame counts without rewriting files.

Both detection modes and ``trim`` use the same detection modules so a preview,
a standalone trim and an in-conversion trim cannot disagree.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import shutil
import sys
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

# The pinned LeTools environment does not install this package, so the worker
# adds the repository root before importing the shared detection module. When
# the package is installed, this path is inside site-packages and already on
# ``sys.path``.
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

# H.264 encoding of one clip scales poorly beyond a few cores, so more than
# this many independent cuts only add I/O contention and process memory.
MAX_VIDEO_WORKERS = 32


def _read_json(path: Path) -> dict:
    with path.open(encoding="utf-8") as handle:
        value = json.load(handle)
    if not isinstance(value, dict):
        raise ValueError(f"{path} 必须是 JSON 对象")
    return value


def _feature_matrix(table, feature: str, dimensions: int):
    """Return one episode as an ``(frames, dimensions)`` float64 matrix."""

    import numpy as np

    if feature in table.column_names:
        values = np.asarray(table[feature].to_pylist(), dtype=np.float64)
    else:
        prefix = feature + "."
        columns = sorted(
            (name for name in table.column_names if name.startswith(prefix)),
            key=lambda name: int(name.rsplit(".", 1)[-1]),
        )
        if not columns:
            raise ValueError(f"数据分片缺少特征 {feature}")
        values = np.asarray(
            [table.column(name).to_pylist() for name in columns], dtype=np.float64
        ).T
    if values.ndim == 1:
        values = values.reshape(-1, 1)
    else:
        values = values.reshape(values.shape[0], -1)
    if values.shape[1] != dimensions:
        raise ValueError(
            f"特征 {feature} 的维度 {values.shape[1]} 与元数据 {dimensions} 不一致"
        )
    return values


def detect(spec: dict) -> dict:
    from letools.plugins import open_dataset

    from pipeline.server.stationary_trim import detect_dataset

    policy = spec["policy"]
    source = open_dataset(Path(spec["source"]))
    values: dict[int, object] = {}
    frames: dict[int, int] = {}
    for episode in source.episodes:
        table = source.read_episode(episode)
        matrix = _feature_matrix(table, policy["feature"], policy["dimensions"])
        values[episode.index] = matrix
        frames[episode.index] = matrix.shape[0]
    plan = detect_dataset(values, policy)
    plan.update(
        source_episode_count=source.metadata.total_episodes,
        source_frame_count=source.metadata.total_frames,
        source_format=source.metadata.version,
        episode_lengths=frames,
    )
    return plan


def detect_static(spec: dict) -> dict:
    """Detect whole-recording static intervals for the conversion option."""

    from letools.plugins import open_dataset

    from pipeline.server.static_intervals import detect_dataset

    policy = spec["policy"]
    source = open_dataset(Path(spec["source"]))
    values: dict[int, object] = {}
    frames: dict[int, int] = {}
    for episode in source.episodes:
        table = source.read_episode(episode)
        matrix = _feature_matrix(table, policy["feature"], policy["dimensions"])
        values[episode.index] = matrix
        frames[episode.index] = matrix.shape[0]
    plan = detect_dataset(values, policy)
    plan.update(
        source_episode_count=source.metadata.total_episodes,
        source_frame_count=source.metadata.total_frames,
        source_format=source.metadata.version,
        episode_lengths=frames,
    )
    return plan


# --------------------------------------------------------------------- rewrite
NUMERIC_DTYPES = {
    "float32",
    "float64",
    "float16",
    "int64",
    "int32",
    "int16",
    "int8",
    "uint8",
    "uint16",
    "bool",
}


def _write_table(path: Path, table) -> None:
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    path.unlink(missing_ok=True)  # Never mutate a hard-linked source file.
    pq.write_table(table, path)


def _jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.unlink(missing_ok=True)
    path.write_text("".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows))


def _scalar_stats(values) -> dict:
    import numpy as np

    data = np.asarray(values, dtype=np.float64)
    if data.ndim == 1:
        data = data.reshape(-1, 1)
    return {
        "min": data.min(axis=0).tolist(),
        "max": data.max(axis=0).tolist(),
        "mean": data.mean(axis=0).tolist(),
        "std": data.std(axis=0).tolist(),
        "count": [int(data.shape[0])] * data.shape[1],
    }


def _feature_stats(table, feature: str) -> dict:
    import numpy as np

    data = np.asarray(table[feature].to_pylist(), dtype=np.float64)
    if data.ndim == 1:
        data = data.reshape(-1, 1)
    else:
        data = data.reshape(data.shape[0], -1)
    stats = {
        "min": data.min(axis=0).tolist(),
        "max": data.max(axis=0).tolist(),
        "mean": data.mean(axis=0).tolist(),
        "std": data.std(axis=0).tolist(),
        "count": [int(data.shape[0])] * data.shape[1],
    }
    for quantile, key in (
        (1, "q01"),
        (10, "q10"),
        (50, "q50"),
        (90, "q90"),
        (99, "q99"),
    ):
        stats[key] = np.percentile(data, quantile, axis=0).tolist()
    return stats


def _episode_stats(table, features: dict, original: dict) -> dict:
    stats: dict[str, dict] = {}
    for name, spec in features.items():
        if name not in table.column_names:
            continue
        if spec.get("dtype") not in NUMERIC_DTYPES:
            # Video/image statistics require decoding frames per episode; the
            # source moments stay valid enough for a read-only quality report.
            if name in original:
                stats[name] = copy.deepcopy(original[name])
            continue
        try:
            stats[name] = _feature_stats(table, name)
        except (TypeError, ValueError):
            if name in original:
                stats[name] = copy.deepcopy(original[name])
    return stats


def _copy_ancillary(source: Path, destination: Path) -> None:
    from letools._native import clone_or_copy_files

    files = [
        (path, destination / path.relative_to(source))
        for path in sorted(source.rglob("*"))
        if path.is_file()
        and path.relative_to(source).parts[0] not in {"data", "videos"}
    ]
    if files:
        clone_or_copy_files(files, max(1, min(8, os.cpu_count() or 1)))


def _original_rows(source, version: str) -> dict[int, dict]:
    import pyarrow.parquet as pq

    rows: dict[int, dict] = {}
    if version == "v3.0":
        for path in sorted((source.root / "meta/episodes").rglob("*.parquet")):
            for row in pq.read_table(path).to_pylist():
                rows[int(row["episode_index"])] = row
    elif version == "v2.1":
        path = source.root / "meta/episodes.jsonl"
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                row = json.loads(line)
                rows[int(row["episode_index"])] = row
    else:
        raise ValueError(f"不支持的 LeRobot 版本：{version}")
    return rows


def _trim_video(
    source_video: Path, output: Path, ranges, fps: float, threads: int | None = None
) -> None:
    from fractions import Fraction

    from pipeline.server.recycle_worker import _trim_video as trim

    # ``av.add_stream(rate=...)`` needs an int/Fraction, not a float.
    return trim(
        source_video,
        output,
        ranges,
        Fraction(fps).limit_denominator(1_000_000),
        threads=threads,
    )


def _trim_video_task(task: tuple) -> dict:
    """Cut one independent (source video -> output video) pair.

    Runs in a worker process so files belonging to different cameras and source
    shards are encoded concurrently. Each task opens its own container and writes
    a path decided by the parent, so no mutable state is shared.
    """

    source, output, ranges, fps, threads = task
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    return _trim_video(Path(source), output, ranges, fps, threads=threads)


def _available_cpus() -> int:
    """CPUs this worker may use, inside or outside a Slurm step."""

    try:
        cpus = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        cpus = os.cpu_count() or 1
    requested = os.environ.get("SLURM_CPUS_PER_TASK", "")
    if requested.isdigit() and int(requested) > 0:
        cpus = min(cpus, int(requested))
    return max(1, cpus)


def video_parallelism(spec: dict, task_count: int) -> tuple[int, int]:
    """Return ``(workers, threads_per_encoder)`` for the independent cuts.

    The CPU budget comes from the current process, so the same code is bounded
    by a Slurm step's allocation. One encoder thread per worker is the default:
    H.264 encoders scale better across independent videos than inside one clip.
    """

    if task_count < 1:
        return 0, 1
    configured = spec.get("video_workers")
    if configured is not None:
        if (
            isinstance(configured, bool)
            or not isinstance(configured, int)
            or configured < 1
        ):
            raise ValueError("video_workers 必须是正整数")
        workers = configured
    else:
        workers = min(MAX_VIDEO_WORKERS, _available_cpus())
    workers = max(1, min(task_count, workers))
    return workers, max(1, _available_cpus() // workers)


def _plan_ranges(item: dict, length: int) -> list[tuple[int, int]]:
    """Return the kept frame ranges for one source episode.

    A plan row may describe a single boundary trim (``keep_start`` /
    ``keep_stop``) or several ranges (``keep_ranges``). Adjacent ranges are
    merged so the written data never contains a zero-frame gap.
    """
    from pipeline.server.conversion_trim import normalize_ranges

    return normalize_ranges(item, length)


def trim(spec: dict) -> dict:
    import numpy as np
    import pyarrow as pa
    from letools._stats import aggregate_episode_stats, flatten_stats
    from letools.plugins import open_dataset
    from letools.validation import validate_dataset

    root = Path(spec["source"])
    destination = Path(spec["destination"])
    plan = {int(item["episode_index"]): item for item in spec["episodes"]}
    fps = float(spec["fps"])
    if destination.exists():
        raise ValueError("输出目录已存在，拒绝覆盖")
    source = open_dataset(root)
    info = copy.deepcopy(source.metadata.info)
    version = source.metadata.version
    chunks_size = int(info.get("chunks_size", 1000))
    features = info.get("features") or {}
    # Each source episode becomes at most one output episode. A plan may carry
    # several kept ranges (static intervals removed inside the episode); those
    # ranges are joined in order instead of being published as separate
    # episodes, so the output keeps the source episode identity.
    outputs: list[dict] = []
    mapping: dict[str, int] = {}
    for episode in source.episodes:
        item = plan.get(episode.index)
        if item is None:
            raise ValueError(f"计划缺少 Episode {episode.index} 的裁剪范围")
        ranges = _plan_ranges(item, episode.length)
        if not ranges:
            continue
        new_id = len(outputs)
        outputs.append(
            {
                "source_index": episode.index,
                "ranges": ranges,
                "new_id": new_id,
            }
        )
        mapping[str(episode.index)] = new_id
    if not outputs:
        raise ValueError("裁剪会删除全部 Episode；请关闭“删除整段静止 Episode”")
    by_source = {episode.index: episode for episode in source.episodes}

    _copy_ancillary(root, destination)
    original_rows = _original_rows(source, version)

    episodes_dir = destination / "meta/episodes"
    data_files: list[Path] = []
    rows: list[dict] = []
    moments: list[dict] = []
    stats_rows: list[dict] = []
    details: list[dict] = []
    global_offset = 0
    for output in outputs:
        episode = by_source[output["source_index"]]
        new_id = output["new_id"]
        ranges = output["ranges"]
        episode_table = source.read_episode(episode)
        pieces = [episode_table.slice(start, stop - start) for start, stop in ranges]
        table = pieces[0] if len(pieces) == 1 else pa.concat_tables(pieces)
        length = table.num_rows
        for name, values in {
            "episode_index": np.full(length, new_id, dtype=np.int64),
            "index": np.arange(global_offset, global_offset + length, dtype=np.int64),
            "frame_index": np.arange(length, dtype=np.int64),
            "timestamp": (np.arange(length) / fps).astype(np.float32),
        }.items():
            if name in table.column_names:
                position = table.schema.get_field_index(name)
                field = table.schema.field(name)
                table = table.set_column(
                    position, field, pa.array(values, type=field.type)
                )
        already = {name for name in table.column_names}
        episode_stats = _episode_stats(table, features, episode.stats)
        for name in ("episode_index", "index", "frame_index"):
            if name in already:
                episode_stats[name] = _scalar_stats(table[name].to_numpy())
        moments.append(episode_stats)
        if version == "v2.1":
            stats_rows.append({"episode_index": new_id, "stats": episode_stats})
        row = {
            key: value
            for key, value in original_rows[episode.index].items()
            if not key.startswith("stats/")
        }
        row.update(
            episode_index=new_id,
            tasks=list(episode.tasks),
            length=length,
        )
        if version == "v3.0":
            chunk, file = divmod(new_id, chunks_size)
            data_path = info["data_path"].format(chunk_index=chunk, file_index=file)
            row.update(
                {
                    "data/chunk_index": chunk,
                    "data/file_index": file,
                    "dataset_from_index": global_offset,
                    "dataset_to_index": global_offset + length,
                    "meta/episodes/chunk_index": 0,
                    "meta/episodes/file_index": 0,
                    **flatten_stats(episode_stats),
                }
            )
        else:
            data_path = info["data_path"].format(
                episode_index=new_id, episode_chunk=new_id // chunks_size
            )
        _write_table(destination / data_path, table)
        data_files.append(destination / data_path)
        rows.append(row)
        details.append(
            {
                "episode_index": new_id,
                "source_episode_index": episode.index,
                "keep_ranges": [[start, stop] for start, stop in ranges],
                "length": length,
                "source_length": episode.length,
                "removed_frames": episode.length - length,
            }
        )
        global_offset += length

    # ------------------------------------------------------------------ videos
    # Every (source video -> output video) pair is independent: they never read
    # or write the same path, and the output names are decided here in the
    # parent. Encode them concurrently inside the CPU budget, then update the
    # per-episode timestamp columns in the original order.
    video_jobs: list[dict] = []
    for camera in source.metadata.video_keys:
        groups: dict[Path, list[dict]] = defaultdict(list)
        for output in outputs:
            episode = by_source[output["source_index"]]
            video = episode.videos.get(camera)
            if video is None:
                raise ValueError(f"Episode {episode.index} 缺少 {camera} 视频")
            groups[video.path].append(
                {
                    "episode": episode,
                    "video": video,
                    "new_id": output["new_id"],
                    "ranges": [
                        (
                            video.start + start / fps,
                            video.start + stop / fps,
                        )
                        for start, stop in output["ranges"]
                    ],
                }
            )
        for number, (path, items) in enumerate(groups.items()):
            if version == "v2.1":
                for item in items:
                    new_id = item["new_id"]
                    video_jobs.append(
                        {
                            "source": path,
                            "output": destination
                            / info["video_path"].format(
                                video_key=camera,
                                episode_index=new_id,
                                episode_chunk=new_id // chunks_size,
                            ),
                            "ranges": item["ranges"],
                            "camera": camera,
                        }
                    )
                continue
            merged: list[tuple[float, float]] = []
            for item in items:
                for start, stop in item["ranges"]:
                    if merged and abs(start - merged[-1][1]) < 1e-6:
                        merged[-1] = (merged[-1][0], stop)
                    else:
                        merged.append((start, stop))
            chunk, file = divmod(number, chunks_size)
            video_jobs.append(
                {
                    "source": path,
                    "output": destination
                    / info["video_path"].format(
                        video_key=camera, chunk_index=chunk, file_index=file
                    ),
                    "ranges": merged,
                    "camera": camera,
                    "chunk": chunk,
                    "file": file,
                    "items": items,
                }
            )

    workers, threads = video_parallelism(spec, len(video_jobs))
    tasks = [
        (
            str(job["source"]),
            str(job["output"]),
            job["ranges"],
            fps,
            threads,
        )
        for job in video_jobs
    ]
    if workers <= 1:
        executions = [_trim_video_task(task) for task in tasks]
    else:
        # ``map`` keeps submission order and re-raises the first worker failure.
        with ProcessPoolExecutor(max_workers=workers) as pool:
            executions = list(pool.map(_trim_video_task, tasks, chunksize=1))
    video_execution: dict[str, dict] = {}
    for job, result in zip(video_jobs, executions, strict=True):
        camera = job.get("camera")
        if not isinstance(camera, str) or not camera:
            raise ValueError("内部视频任务缺少相机标识")
        mode = result.get("mode")
        encoded = int(result.get("encoded_frames") or 0)
        summary = video_execution.setdefault(
            camera,
            {"link": 0, "remux": 0, "reencode": 0, "encoded_frames": 0},
        )
        if mode not in {"link", "remux", "reencode"}:
            raise ValueError("内部视频编码统计无效")
        summary[mode] += 1
        summary["encoded_frames"] += encoded
    metrics_path = spec.get("metrics_path")
    if metrics_path:
        _write_internal_json(
            Path(metrics_path),
            {
                "video_jobs": len(video_jobs),
                "video_workers": workers,
                "video_threads": threads,
                "video": video_execution,
                "encoded_frames": sum(
                    item["encoded_frames"] for item in video_execution.values()
                ),
                "reencoded_video_jobs": sum(
                    item["reencode"] for item in video_execution.values()
                ),
            },
        )

    for job in video_jobs:
        if version == "v2.1":
            continue
        camera = job["camera"]
        elapsed = 0.0
        prefix = f"videos/{camera}"
        for item in job["items"]:
            new_id = item["new_id"]
            row = rows[new_id]
            duration = sum(stop - start for start, stop in item["ranges"])
            row.update(
                {
                    f"{prefix}/chunk_index": job["chunk"],
                    f"{prefix}/file_index": job["file"],
                    f"{prefix}/from_timestamp": elapsed,
                    f"{prefix}/to_timestamp": elapsed + duration,
                }
            )
            elapsed += duration

    # -------------------------------------------------------------- metadata
    rows.sort(key=lambda row: row["episode_index"])
    if version == "v3.0":
        shutil.rmtree(episodes_dir, ignore_errors=True)
        _write_table(
            episodes_dir / "chunk-000/file-000.parquet",
            pa.Table.from_pylist(rows),
        )
    else:
        _jsonl(destination / "meta/episodes.jsonl", rows)
        _jsonl(destination / "meta/episodes_stats.jsonl", stats_rows)
    splits = {}
    for name, bounds in info.get(
        "splits", {"train": f"0:{source.metadata.total_episodes}"}
    ).items():
        start, end = (int(value) for value in bounds.split(":"))
        splits[name] = (
            f"{sum(output['source_index'] < start for output in outputs)}:"
            f"{sum(output['source_index'] < end for output in outputs)}"
        )
    info.update(
        total_episodes=len(outputs),
        total_frames=global_offset,
        splits=splits,
        bodypipeline_revision=str(time.time_ns()),
    )
    if version == "v2.1":
        info.update(
            total_chunks=(len(outputs) + chunks_size - 1) // chunks_size,
            total_videos=len(outputs) * len(source.metadata.video_keys),
        )
    _write_metadata(destination / "meta/info.json", info)
    common = set.intersection(*[set(stats) for stats in moments]) if moments else set()
    _write_metadata(
        destination / "meta/stats.json",
        aggregate_episode_stats(
            [
                {key: value for key, value in stats.items() if key in common}
                for stats in moments
            ]
        )
        if moments
        else {},
    )

    report = validate_dataset(destination, deep=True)
    if not report.valid:
        raise ValueError("裁剪后数据集校验失败：" + "; ".join(report.errors[:5]))
    checked = open_dataset(destination)
    offset = 0
    for episode in checked.episodes:
        table = checked.read_episode(episode)
        if table.num_rows != episode.length:
            raise ValueError(f"Episode {episode.index} 行数与元数据不一致")
        if "frame_index" in table.column_names and table[
            "frame_index"
        ].to_pylist() != list(range(episode.length)):
            raise ValueError(f"Episode {episode.index} 的 frame_index 不连续")
        if "index" in table.column_names and table["index"].to_pylist() != list(
            range(offset, offset + episode.length)
        ):
            raise ValueError("裁剪后全局帧索引不连续")
        if "timestamp" in table.column_names:
            expected = [frame / fps for frame in range(episode.length)]
            actual = table["timestamp"].to_pylist()
            if len(actual) != len(expected) or any(
                abs(left - right) > 1e-4
                for left, right in zip(actual, expected, strict=True)
            ):
                raise ValueError(f"Episode {episode.index} 的时间戳没有重建")
        offset += episode.length
    return {
        "validated": True,
        "version": version,
        "episodes": len(outputs),
        "source_episodes": source.metadata.total_episodes,
        "frames": global_offset,
        "frames_before": source.metadata.total_frames,
        "frames_removed": source.metadata.total_frames - global_offset,
        "mapping": mapping,
        "episodes_detail": details,
        "video_jobs": len(video_jobs),
        "video_workers": workers,
        "video_threads": threads,
    }


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _integer(value, label: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise ValueError(f"{label} 必须为整数且 ≥ {minimum}")
    return value


def _confined_relative(root: Path, relative, label: str) -> Path:
    if not isinstance(relative, str) or not relative:
        raise ValueError(f"{label} 路径模板无效")
    candidate = Path(relative)
    _require(
        not candidate.is_absolute()
        and "\\" not in relative
        and all(part not in ("", ".", "..") for part in candidate.parts),
        f"{label} 路径越界：{relative}",
    )
    return root / candidate


def _stats_match_frames(value, frames: int) -> bool:
    if isinstance(value, (list, tuple)):
        return bool(value) and all(
            type(item) is int and item == frames for item in value
        )
    return type(value) is int and value == frames


def _verify_stats(root: Path, info: dict, version: str, plans: list[dict], fps: float):
    import numpy as np

    features = info.get("features") or {}
    numeric = {
        name: feature
        for name, feature in features.items()
        if isinstance(feature, dict)
        and feature.get("dtype") in {"float32", "float64", "int64", "int32", "bool"}
    }

    def check_entry(name: str, entry, frames: int):
        feature = numeric[name]
        shape = feature.get("shape") or [1]
        dimension = 1
        for value in shape:
            dimension *= value
        _require(isinstance(entry, dict), f"统计缺少特征 {name}")
        _require(
            _stats_match_frames(entry.get("count"), frames),
            f"统计 {name}/count 与帧数不一致",
        )
        for statistic in ("min", "max", "mean", "std"):
            values = entry.get(statistic)
            _require(
                isinstance(values, list)
                and (len(values) == dimension or (dimension == 1 and len(values) == 1))
                and bool(np.isfinite(np.asarray(values, dtype=float)).all()),
                f"统计 {name}/{statistic} 无效",
            )

    if version == "v3.0":
        stats_path = root / "meta/stats.json"
        _require(stats_path.is_file(), "缺少 meta/stats.json")
        stats = _read_json(stats_path)
        _require(bool(stats), "meta/stats.json 不能为空")
        for name in ("observation.state", "action"):
            if name in numeric:
                check_entry(
                    name, stats.get(name), sum(p["output_frames"] for p in plans)
                )
        for name, entry in stats.items():
            if name in numeric:
                check_entry(name, entry, sum(p["output_frames"] for p in plans))
        return

    stats_path = root / "meta/episodes_stats.jsonl"
    _require(stats_path.is_file(), "缺少 meta/episodes_stats.jsonl")
    rows = [
        json.loads(line)
        for line in stats_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    _require(len(rows) == len(plans), "逐集统计数量与 Episode 数量不一致")
    rows.sort(key=lambda row: _integer(row.get("episode_index"), "episode_index"))
    for row, plan in zip(rows, plans, strict=True):
        _require(
            row["episode_index"] == plan["episode_index"],
            "逐集统计的 episode_index 不连续",
        )
        stats = row.get("stats")
        _require(isinstance(stats, dict), "逐集统计缺少 stats 对象")
        for name in ("observation.state", "action"):
            if name in numeric:
                check_entry(name, stats.get(name), plan["output_frames"])


def verify_pretrimmed(spec: dict) -> dict:
    """Validate a pre-encode trimmed dataset without rewriting any file."""

    import av
    import numpy as np
    import pyarrow.parquet as pq
    from letools.plugins import open_dataset
    from letools.validation import validate_dataset

    from pipeline.shared.video import video_frame_size

    root = Path(spec["dataset"]).resolve()
    version = spec.get("version")
    _require(version in {"v2.1", "v3.0"}, "不支持的 LeRobot 版本")
    fps = float(spec["fps"])
    _require(fps > 0 and np.isfinite(fps), "FPS 无效")
    raw_plans = spec.get("plans")
    _require(isinstance(raw_plans, list) and raw_plans, "缺少前置裁剪计划")
    plans = sorted(
        raw_plans, key=lambda plan: _integer(plan.get("episode_index"), "episode_index")
    )
    expected_ids = list(range(len(plans)))
    _require(
        [plan["episode_index"] for plan in plans] == expected_ids,
        "前置裁剪计划的 Episode 编号不连续",
    )
    for plan in plans:
        _integer(plan.get("frames"), "frames", 1)
        _integer(plan.get("output_frames"), "output_frames", 1)
        ranges = plan.get("ranges")
        _require(isinstance(ranges, list) and ranges, "前置裁剪计划缺少保留区间")
    expected_episodes = len(plans)
    expected_frames = sum(plan["output_frames"] for plan in plans)
    source_frames = sum(plan["frames"] for plan in plans)
    _require(expected_frames > 0, "前置裁剪计划没有保留帧")

    report = validate_dataset(root, deep=True)
    _require(report.valid, "数据集结构校验失败：" + "; ".join(report.errors[:5]))
    source = open_dataset(root)
    metadata = source.metadata
    info = metadata.info
    _require(metadata.version == version, "数据集版本与任务快照不一致")
    _require(
        metadata.total_episodes == expected_episodes,
        "Episode 数量与前置裁剪计划不一致",
    )
    _require(
        metadata.total_frames == expected_frames,
        "总帧数与前置裁剪计划不一致",
    )
    _require(
        abs(float(info.get("fps")) - fps) <= 1e-9,
        "FPS 与前置裁剪任务不一致",
    )
    features = info.get("features") or {}
    chunks_size = _integer(int(info.get("chunks_size", 1000)), "chunks_size", 1)
    cameras = {
        name: feature
        for name, feature in features.items()
        if isinstance(feature, dict) and feature.get("dtype") == "video"
    }

    meta_rows = _original_rows(source, version)
    _require(
        set(meta_rows) == set(expected_ids),
        "Episode 元数据编号与前置裁剪计划不一致",
    )
    episodes = list(source.episodes)
    _require(
        [episode.index for episode in episodes] == expected_ids,
        "Episode 索引不连续",
    )
    plans_by_id = {plan["episode_index"]: plan for plan in plans}
    data_segments: dict[Path, list[dict]] = defaultdict(list)
    video_ranges: dict[Path, list[dict]] = defaultdict(list)
    offset = 0
    for eid in expected_ids:
        plan = plans_by_id[eid]
        length = plan["output_frames"]
        episode = episodes[eid]
        _require(episode.length == length, f"Episode {eid} 帧数与计划不一致")
        row = meta_rows[eid]
        _require(
            row.get("episode_index") == eid
            and _integer(row.get("length"), "length", 1) == length,
            f"Episode {eid} 元数据长度不一致",
        )
        if version == "v3.0":
            start, end = row.get("dataset_from_index"), row.get("dataset_to_index")
            _require(
                type(start) is int
                and type(end) is int
                and start == offset
                and end - start == length,
                f"Episode {eid} 的全局切片边界不连续",
            )
            data_chunk = _integer(row.get("data/chunk_index"), "data/chunk_index")
            data_file = _integer(row.get("data/file_index"), "data/file_index")
            data_path = _confined_relative(
                root,
                info["data_path"].format(chunk_index=data_chunk, file_index=data_file),
                "data",
            )
            data_segments[data_path].append(
                {
                    "episode_index": eid,
                    "start": start,
                    "length": length,
                    "first_in_file": not data_segments[data_path],
                }
            )
            for camera in cameras:
                prefix = f"videos/{camera}/"
                video_chunk = _integer(
                    row.get(prefix + "chunk_index"), prefix + "chunk_index"
                )
                video_file = _integer(
                    row.get(prefix + "file_index"), prefix + "file_index"
                )
                started = row.get(prefix + "from_timestamp")
                stopped = row.get(prefix + "to_timestamp")
                _require(
                    type(started) in (int, float)
                    and type(stopped) in (int, float)
                    and np.isfinite(started)
                    and np.isfinite(stopped)
                    and 0 <= started < stopped
                    and abs((stopped - started) * fps - length) <= 0.1,
                    f"Episode {eid} 的 {camera} 视频区间与帧数不一致",
                )
                video_path = _confined_relative(
                    root,
                    info["video_path"].format(
                        video_key=camera,
                        chunk_index=video_chunk,
                        file_index=video_file,
                    ),
                    "video",
                )
                video_ranges[video_path].append(
                    {
                        "camera": camera,
                        "start": float(started),
                        "end": float(stopped),
                        "frames": length,
                        "episode_index": eid,
                    }
                )
        else:
            episode_chunk = eid // chunks_size
            data_path = _confined_relative(
                root,
                info["data_path"].format(
                    episode_index=eid, episode_chunk=episode_chunk
                ),
                "data",
            )
            data_segments[data_path].append(
                {
                    "episode_index": eid,
                    "start": offset,
                    "length": length,
                    "first_in_file": True,
                }
            )
            for camera in cameras:
                video_path = _confined_relative(
                    root,
                    info["video_path"].format(
                        video_key=camera,
                        episode_index=eid,
                        episode_chunk=episode_chunk,
                    ),
                    "video",
                )
                video_ranges[video_path].append(
                    {
                        "camera": camera,
                        "start": 0.0,
                        "end": length / fps,
                        "frames": length,
                        "episode_index": eid,
                    }
                )
        offset += length
    _require(offset == expected_frames, "逐集帧数总和不等于数据集总帧数")

    for segments in data_segments.values():
        segments.sort(key=lambda segment: segment["start"])

    referenced_data = set(data_segments)
    actual_data = (
        {path.resolve() for path in (root / "data").rglob("*.parquet")}
        if (root / "data").is_dir()
        else set()
    )
    _require(
        actual_data == referenced_data,
        "存在未索引或缺失的数据分片",
    )
    for path, segments in data_segments.items():
        _require(path.is_file(), f"缺少数据分片：{path.relative_to(root)}")
        parquet = pq.ParquetFile(path)
        total = sum(segment["length"] for segment in segments)
        _require(
            parquet.metadata.num_rows == total,
            f"数据分片行数不匹配：{path.relative_to(root)}",
        )
        names = set(parquet.schema_arrow.names)
        required = {"index", "frame_index", "episode_index", "timestamp"}
        _require(required <= names, f"数据分片缺少必要列：{path.relative_to(root)}")
        segment_index = segment_position = seen = 0
        for batch in parquet.iter_batches(
            batch_size=4096,
            columns=["index", "frame_index", "episode_index", "timestamp"],
        ):
            columns = {
                name: batch.column(position).to_pylist()
                for position, name in enumerate(batch.schema.names)
            }
            for row_index in range(batch.num_rows):
                while (
                    segment_index < len(segments)
                    and segment_position >= segments[segment_index]["length"]
                ):
                    segment_index += 1
                    segment_position = 0
                _require(
                    segment_index < len(segments),
                    "数据分片实际行数超过 Episode 元数据",
                )
                segment = segments[segment_index]
                global_index = segment["start"] + segment_position
                _require(
                    columns["index"][row_index] == global_index,
                    "数据分片全局 index 不连续",
                )
                _require(
                    columns["frame_index"][row_index] == segment_position,
                    "数据分片 frame_index 不连续",
                )
                _require(
                    columns["episode_index"][row_index] == segment["episode_index"],
                    "数据分片 episode_index 与元数据不一致",
                )
                _require(
                    abs(float(columns["timestamp"][row_index]) - segment_position / fps)
                    <= 1e-4,
                    "数据分片时间戳与固定采样时钟不一致",
                )
                segment_position += 1
                seen += 1
        _require(
            seen == total and segment_index == len(segments) - 1,
            "数据分片行数与元数据不一致",
        )

    _verify_stats(root, info, version, plans, fps)

    referenced_videos = set(video_ranges)
    actual_videos = (
        {path.resolve() for path in (root / "videos").rglob("*.mp4")}
        if (root / "videos").is_dir()
        else set()
    )
    _require(
        actual_videos == referenced_videos,
        "存在未索引或缺失的视频分片",
    )
    decoded_video_frames = 0
    for path, ranges in video_ranges.items():
        ranges.sort(key=lambda entry: entry["start"])
        camera = ranges[0]["camera"]
        _require(
            all(entry["camera"] == camera for entry in ranges),
            "同一视频文件被多个相机索引",
        )
        feature = cameras[camera]
        height, width = video_frame_size(camera, feature)
        cursor = 0.0
        ranges_expected = []
        for entry in ranges:
            _require(
                abs(entry["start"] - cursor) * fps <= 0.1,
                f"{path.relative_to(root)} 的视频区间有重叠或空洞",
            )
            ranges_expected.append(
                {
                    "start_frame": round(entry["start"] * fps),
                    "length": entry["frames"],
                    "seen": 0,
                }
            )
            cursor = entry["end"]
        _require(path.is_file(), f"缺少视频文件：{path.relative_to(root)}")
        file_frames = 0
        with av.open(str(path)) as container:
            _require(
                len(container.streams.video) == 1 and not container.streams.audio,
                f"{path.relative_to(root)} 必须是单视频流且无音频",
            )
            stream = container.streams.video[0]
            _require(
                stream.codec_context.name == "h264"
                and stream.codec_context.format is not None
                and stream.codec_context.format.name == "yuv420p",
                f"{path.relative_to(root)} 必须为 H.264 yuv420p",
            )
            _require(
                stream.width == width and stream.height == height,
                f"{path.relative_to(root)} 分辨率与 features 不一致",
            )
            _require(
                stream.average_rate is not None
                and abs(float(stream.average_rate) - fps) <= 1e-3,
                f"{path.relative_to(root)} 的 FPS 与数据集不一致",
            )
            range_index = 0
            for frame in container.decode(stream):
                _require(
                    frame.pts is not None,
                    f"{path.relative_to(root)} 存在缺少时间戳的视频帧",
                )
                position = float(frame.pts * frame.time_base) * fps
                _require(
                    abs(position - file_frames) <= 0.1,
                    f"{path.relative_to(root)} 的视频帧时间戳不连续",
                )
                while (
                    range_index < len(ranges_expected)
                    and ranges_expected[range_index]["seen"]
                    >= ranges_expected[range_index]["length"]
                ):
                    range_index += 1
                _require(
                    range_index < len(ranges_expected),
                    f"{path.relative_to(root)} 的实际解码帧数超过元数据",
                )
                ranges_expected[range_index]["seen"] += 1
                file_frames += 1
                decoded_video_frames += 1
        _require(
            all(entry["seen"] == entry["length"] for entry in ranges_expected),
            f"{path.relative_to(root)} 的相机实际帧数与 Episode 不一致",
        )

    return {
        "validated": True,
        "deep_validated": True,
        "deep_validation_coverage": (
            "metadata+rows+index+frame_index+timestamps+chunks+videos+stats"
        ),
        "version": version,
        "episodes": expected_episodes,
        "frames": expected_frames,
        "source_frames": source_frames,
        "video_files": len(video_ranges),
        "decoded_video_frames": decoded_video_frames,
    }


def _write_internal_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        temporary.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _normalize_cuts(raw, length: int) -> list[tuple[int, int]]:
    """Validate manually entered frame ranges and merge touching/overlapping ones."""

    if not isinstance(raw, list) or not raw:
        raise ValueError("至少需要一个删除区间")
    if len(raw) > 100:
        raise ValueError("删除区间不能超过 100 段")
    cuts: list[tuple[int, int]] = []
    for value in raw:
        if not isinstance(value, (list, tuple)) or len(value) != 2:
            raise ValueError("删除区间必须是 [start, stop] 两元数组")
        start, stop = value
        for item in (start, stop):
            if isinstance(item, bool) or not isinstance(item, int):
                raise ValueError("删除区间必须使用整数帧号")
        if not 0 <= start < stop <= length:
            raise ValueError(
                f"删除区间 [{start}, {stop}) 超出 Episode 范围 [0, {length})"
            )
        cuts.append((start, stop))
    cuts.sort()
    merged: list[tuple[int, int]] = []
    for start, stop in cuts:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], stop))
        else:
            merged.append((start, stop))
    return merged


def manual_plan(spec: dict) -> list[dict]:
    """Build a join plan from manually removed frame ranges.

    The plan keeps the source episode count: the target episode is written as
    the complement of the removed ranges, so its remaining frames are joined
    into one continuous output episode.
    """

    from letools.plugins import open_dataset

    if spec.get("uniform") is not None:
        result = uniform_preflight(spec)
        if not result["valid"]:
            invalid = [
                str(row["episode_index"]) for row in result["episodes"] if row["error"]
            ]
            raise ValueError("统一裁剪会越界或裁空 Episode：" + ", ".join(invalid))
        return result["episodes"]

    index = spec.get("episode_index")
    if isinstance(index, bool) or not isinstance(index, int) or index < 0:
        raise ValueError("episode_index 必须是非负整数")
    source = open_dataset(Path(spec["source"]))
    episode = next((item for item in source.episodes if item.index == index), None)
    if episode is None:
        raise ValueError(f"找不到 Episode {index}")
    length = episode.length
    cuts = _normalize_cuts(spec.get("remove_ranges"), length)
    keep: list[list[int]] = []
    cursor = 0
    for start, stop in cuts:
        if cursor < start:
            keep.append([cursor, start])
        cursor = stop
    if cursor < length:
        keep.append([cursor, length])
    if not keep:
        raise ValueError("删除后会得到空 Episode；请至少保留一帧")
    if keep == [[0, length]]:
        raise ValueError("没有需要删除的时间段")
    kept = sum(stop - start for start, stop in keep)
    rows = []
    for item in source.episodes:
        if item.index == index:
            rows.append(
                {
                    "episode_index": item.index,
                    "frames": item.length,
                    "keep_ranges": keep,
                    "keep_frames": kept,
                    "removed_frames": item.length - kept,
                    "status": "trimmed",
                    "reason": f"手动删除 {len(cuts)} 段时间，保留片段前后直接相连",
                }
            )
        else:
            rows.append(
                {
                    "episode_index": item.index,
                    "frames": item.length,
                    "keep_ranges": [[0, item.length]],
                    "keep_frames": item.length,
                    "removed_frames": 0,
                    "status": "unchanged",
                    "reason": "未修改",
                }
            )
    return rows


def trim_manual(spec: dict) -> dict:
    """Remove manually selected ranges and join the remaining frames."""

    rows = manual_plan(spec)
    return trim({**spec, "mode": "trim", "episodes": rows})


def uniform_preflight(spec: dict) -> dict:
    from letools.plugins import open_dataset

    from pipeline.server.uniform_trim import uniform_plan

    source = open_dataset(Path(spec["source"]))
    result = uniform_plan(source.episodes, source.metadata.fps, spec["uniform"])
    if (
        result["frames"] != source.metadata.total_frames
        or result["episode_count"] != source.metadata.total_episodes
    ):
        raise ValueError("数据集总帧数或 Episode 数与明细不一致，请先修复元数据")
    return result


def _write_metadata(path: Path, value: dict) -> None:
    from pipeline.server.storage import share_data_path
    from pipeline.shared.core import atomic_json

    atomic_json(path, value)
    share_data_path(path)


def run(spec_path: str) -> dict:
    spec = _read_json(Path(spec_path))
    mode = spec.get("mode")
    if mode == "detect":
        return detect(spec)
    if mode == "detect-static":
        return detect_static(spec)
    if mode == "trim":
        return trim(spec)
    if mode == "trim-manual":
        return trim_manual(spec)
    if mode == "verify-pretrimmed":
        return verify_pretrimmed(spec)
    raise ValueError("未知的裁剪任务模式")


def main() -> None:
    if sys.argv[1:] == ["--uniform-preflight"]:
        try:
            print(
                json.dumps(
                    uniform_preflight(json.load(sys.stdin)),
                    ensure_ascii=False,
                    allow_nan=False,
                )
            )
        except Exception as exc:
            print(str(exc), file=sys.stderr)
            raise SystemExit(1) from None
        return
    parser = argparse.ArgumentParser()
    parser.add_argument("spec")
    args = parser.parse_args()
    try:
        print(
            json.dumps(
                run(args.spec), ensure_ascii=False, allow_nan=False, default=list
            )
        )
    except Exception as exc:  # noqa: BLE001 - surfaced to the Server as job error
        print(f"静止帧裁剪失败：{exc}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
