"""Non-destructive LeRobot v3.0 subset exporter for universal QC filtering.

Exports only the kept episodes into a brand-new standalone LeRobot v3.0 dataset
directory (via atomic staging + rename) without ever modifying the source dataset.
Unmixed MP4 shards are copied losslessly; mixed MP4 shards slice-encode only the
kept clips using PyAV or ffmpeg.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from fractions import Fraction
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from pipeline.shared.core import DomainError, confined

SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _find_ffmpeg() -> str | None:
    for candidate in (
        "/data/share/bodypipeline/toolchain/bin/ffmpeg",
        shutil.which("ffmpeg"),
    ):
        if candidate and Path(candidate).is_file():
            return str(candidate)
    return None


def _int64_col_stats(arr: np.ndarray) -> dict[str, list[Any]]:
    return {
        "min": [int(arr.min())],
        "max": [int(arr.max())],
        "mean": [float(arr.mean())],
        "std": [float(arr.std())],
        "count": [int(len(arr))],
        "q01": [float(np.quantile(arr, 0.01))],
        "q10": [float(np.quantile(arr, 0.10))],
        "q50": [float(np.quantile(arr, 0.50))],
        "q90": [float(np.quantile(arr, 0.90))],
        "q99": [float(np.quantile(arr, 0.99))],
    }


def _aggregate_episode_stats(
    episodes: list[dict[str, dict[str, Any]]],
) -> dict[str, dict[str, list[Any]]]:
    result: dict[str, dict[str, list[Any]]] = {}
    for feature in sorted({key for ep in episodes for key in ep}):
        values = [ep[feature] for ep in episodes if feature in ep]
        if not values:
            continue
        means = np.stack([np.asarray(v["mean"], dtype=float) for v in values])
        variances = np.stack([np.asarray(v["std"], dtype=float) ** 2 for v in values])
        counts = np.stack([np.asarray(v["count"], dtype=float) for v in values])
        total_count = counts.sum(axis=0)
        expanded_counts = counts
        while expanded_counts.ndim < means.ndim:
            expanded_counts = np.expand_dims(expanded_counts, axis=-1)
        safe_total = np.where(total_count > 0, total_count, 1.0)
        mean = (means * expanded_counts).sum(axis=0) / safe_total
        variance = (
            ((variances + (means - mean) ** 2) * expanded_counts).sum(axis=0)
            / safe_total
        )
        aggregated: dict[str, Any] = {
            "min": np.min(np.stack([np.asarray(v["min"]) for v in values]), axis=0),
            "max": np.max(np.stack([np.asarray(v["max"]) for v in values]), axis=0),
            "mean": mean,
            "std": np.sqrt(np.maximum(0.0, variance)),
            "count": total_count.astype(np.int64),
        }
        quantiles = [
            key
            for key in values[0]
            if key.startswith("q")
            and key[1:].isdigit()
            and all(key in v for v in values)
        ]
        for key in quantiles:
            stacked = np.stack([np.asarray(v[key]) for v in values])
            aggregated[key] = (
                np.min(stacked, axis=0)
                if int(key[1:]) <= 50
                else np.max(stacked, axis=0)
            )
        result[feature] = {
            key: np.asarray(val).tolist() for key, val in aggregated.items()
        }
    return result


def _extract_episode_stats_from_row(row: dict[str, Any]) -> dict[str, dict[str, Any]]:
    stats: dict[str, dict[str, Any]] = defaultdict(dict)
    for key, val in row.items():
        if key.startswith("stats/"):
            feature, stat = key[6:].rsplit("/", 1)
            stats[feature][stat] = val
    return dict(stats)


def _load_episodes_metadata(dataset_dir: Path) -> tuple[pa.Schema, list[dict[str, Any]]]:
    ep_files = sorted((dataset_dir / "meta" / "episodes").glob("chunk-*/*.parquet"))
    if not ep_files:
        raise DomainError(
            f"未找到 LeRobot v3.0 meta/episodes 元数据：{dataset_dir}", 400
        )
    tables = [pq.read_table(fp) for fp in ep_files]
    combined = pa.concat_tables(tables)
    rows = combined.to_pylist()
    rows.sort(key=lambda r: int(r["episode_index"]))
    return combined.schema, rows


def _reencode_clip(
    src_video: Path,
    dst_video: Path,
    from_ts: float,
    to_ts: float,
    expected_frames: int,
    fps: int,
) -> None:
    """Slice-encode [from_ts, to_ts) as a standalone H.264 MP4 using PyAV or ffmpeg."""
    dst_video.parent.mkdir(parents=True, exist_ok=True)
    try:
        import av  # type: ignore[import-not-found]
    except ImportError:
        av = None

    if av is not None:
        encoded = 0
        with av.open(str(src_video)) as inp, av.open(str(dst_video), mode="w") as out:
            stream = out.add_stream("libx264", rate=fps)
            stream.width = inp.streams.video[0].codec_context.width
            stream.height = inp.streams.video[0].codec_context.height
            stream.pix_fmt = "yuv420p"
            stream.time_base = Fraction(1, fps)
            stream.options = {"crf": "16", "preset": "medium", "g": str(fps), "threads": "2"}
            inp.seek(
                int(max(0.0, from_ts - 0.5) * 1_000_000),
                any_frame=False,
                backward=True,
            )
            for frame in inp.decode(video=0):
                t = float(frame.time)
                if t + 1e-4 < from_ts:
                    continue
                if t + 1e-4 >= to_ts:
                    break
                frame.pts = encoded
                frame.time_base = Fraction(1, fps)
                for packet in stream.encode(frame):
                    out.mux(packet)
                encoded += 1
            for packet in stream.encode():
                out.mux(packet)
        if encoded != expected_frames:
            raise RuntimeError(
                f"视频切片帧数不匹配 {src_video.name}: got {encoded}, expected {expected_frames}"
            )
        return

    ffmpeg = _find_ffmpeg()
    if ffmpeg is None:
        raise RuntimeError("缺少 PyAV 或 ffmpeg，无法切片重编码混合视频分片")
    cmd = [
        ffmpeg,
        "-y",
        "-v",
        "error",
        "-ss",
        f"{max(0.0, from_ts):.6f}",
        "-i",
        str(src_video),
        "-frames:v",
        str(expected_frames),
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
        "-r",
        str(fps),
        "-crf",
        "16",
        "-preset",
        "medium",
        "-g",
        str(fps),
        str(dst_video),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg 切片失败：{proc.stderr[-400:]}")


def export_subset_dataset(
    src_dir: Path,
    dst_dir: Path,
    excluded_indices: list[int],
    *,
    workers: int = 8,
    progress_cb=None,
) -> dict[str, Any]:
    """Export a brand-new LeRobot v3.0 dataset excluding ``excluded_indices``.

    Never modifies ``src_dir``. Writes to a temporary sibling staging directory and
    atomically renames to ``dst_dir``.
    """
    src_dir = src_dir.resolve()
    dst_dir = dst_dir.resolve()
    if src_dir == dst_dir or src_dir in dst_dir.parents or dst_dir in src_dir.parents:
        raise DomainError("导出目录不能与源数据集路径重叠", 400)
    if dst_dir.exists():
        raise DomainError(f"目标导出目录已存在：{dst_dir.name}", 409)

    info_path = src_dir / "meta" / "info.json"
    if not info_path.is_file():
        raise DomainError("源目录缺少 meta/info.json", 400)
    info = json.loads(info_path.read_text(encoding="utf-8"))
    total_episodes = int(info.get("total_episodes", 0))
    fps = int(round(float(info.get("fps", 30))))
    chunks_size = int(info.get("chunks_size", 1000))
    video_keys = [
        k for k, v in (info.get("features") or {}).items() if v.get("dtype") == "video"
    ]

    excluded_set = {
        int(i) for i in excluded_indices if isinstance(i, int) and 0 <= i < total_episodes
    }
    kept_indices = [i for i in range(total_episodes) if i not in excluded_set]
    if not kept_indices:
        raise DomainError("至少需要保留 1 条 Episode 才能导出新数据集", 400)

    em_schema, em_rows = _load_episodes_metadata(src_dir)
    kept_set = set(kept_indices)
    kept_rows = [r for r in em_rows if int(r["episode_index"]) in kept_set]
    if len(kept_rows) != len(kept_set):
        raise DomainError("部分保留的 episode_index 未在 meta/episodes 中找到", 400)

    dst_dir.parent.mkdir(parents=True, exist_ok=True)
    staging = dst_dir.with_name(f".{dst_dir.name}.tmp-{uuid.uuid4().hex[:8]}")
    staging.mkdir(parents=True, exist_ok=True)

    try:
        if progress_cb:
            progress_cb("writing_parquet", 0.15)

        tasks_src = src_dir / "meta" / "tasks.parquet"
        if tasks_src.is_file():
            tasks_dst = staging / "meta" / "tasks.parquet"
            tasks_dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(tasks_src, tasks_dst)

        new_rows: list[dict[str, Any]] = []
        global_offset = 0
        parquet_tasks: list[tuple[int, int, Path, Path, int, int]] = []
        data_tpl = info.get(
            "data_path", "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet"
        )
        for new_ep, row in enumerate(kept_rows):
            old_ep = int(row["episode_index"])
            length = int(row["length"])
            src_pq = confined(src_dir, data_tpl.format(
                chunk_index=int(row["data/chunk_index"]),
                file_index=int(row["data/file_index"]),
            ))
            new_ci, new_fi = divmod(new_ep, chunks_size)
            dst_pq = confined(staging, data_tpl.format(chunk_index=new_ci, file_index=new_fi))
            parquet_tasks.append(
                (old_ep, new_ep, src_pq, dst_pq, global_offset, global_offset + length)
            )

            updated = dict(row)
            updated["episode_index"] = new_ep
            updated["data/chunk_index"] = new_ci
            updated["data/file_index"] = new_fi
            updated["dataset_from_index"] = global_offset
            updated["dataset_to_index"] = global_offset + length
            if "meta/episodes/chunk_index" in updated:
                updated["meta/episodes/chunk_index"] = 0
            if "meta/episodes/file_index" in updated:
                updated["meta/episodes/file_index"] = 0

            for stat_name, val in _int64_col_stats(
                np.full(length, new_ep, dtype=np.int64)
            ).items():
                key = f"stats/episode_index/{stat_name}"
                if key in updated:
                    updated[key] = val
            for stat_name, val in _int64_col_stats(
                np.arange(global_offset, global_offset + length, dtype=np.int64)
            ).items():
                key = f"stats/index/{stat_name}"
                if key in updated:
                    updated[key] = val

            new_rows.append(updated)
            global_offset += length

        def _write_one_parquet(task: tuple[int, int, Path, Path, int, int]) -> None:
            old_ep, new_ep, src_pq, dst_pq, g_from, g_to = task
            dst_pq.parent.mkdir(parents=True, exist_ok=True)
            tbl = pq.read_table(src_pq)
            tbl = tbl.filter(pc.equal(tbl["episode_index"], old_ep))
            n = tbl.num_rows
            if n != (g_to - g_from):
                raise RuntimeError(
                    f"Episode {old_ep} 帧数不匹配: {n} != {g_to - g_from}"
                )
            ep_idx_col = tbl.schema.get_field_index("episode_index")
            idx_col = tbl.schema.get_field_index("index")
            if ep_idx_col >= 0:
                tbl = tbl.set_column(
                    ep_idx_col,
                    "episode_index",
                    pa.array(np.full(n, new_ep, dtype=np.int64)),
                )
            if idx_col >= 0:
                tbl = tbl.set_column(
                    idx_col,
                    "index",
                    pa.array(np.arange(g_from, g_to, dtype=np.int64)),
                )
            pq.write_table(tbl, dst_pq)

        with ThreadPoolExecutor(max_workers=min(workers, len(parquet_tasks) or 1)) as pool:
            list(pool.map(_write_one_parquet, parquet_tasks))

        if progress_cb:
            progress_cb("processing_videos", 0.45)

        copied_shards = 0
        reencoded_clips = 0
        if video_keys:
            row_by_old_ep = {int(r["episode_index"]): r for r in em_rows}
            new_row_by_new_ep = {int(r["episode_index"]): r for r in new_rows}
            old_to_new = {
                int(old_r["episode_index"]): idx for idx, old_r in enumerate(kept_rows)
            }
            video_tpl = info.get(
                "video_path",
                "videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4",
            )
            copy_jobs: list[tuple[Path, Path]] = []
            encode_jobs: list[tuple[Path, Path, float, float, int]] = []

            for vkey in video_keys:
                prefix = f"videos/{vkey}"
                if f"{prefix}/chunk_index" not in em_rows[0]:
                    continue
                by_shard: dict[tuple[int, int], list[int]] = defaultdict(list)
                for r in em_rows:
                    by_shard[
                        (int(r[f"{prefix}/chunk_index"]), int(r[f"{prefix}/file_index"]))
                    ].append(int(r["episode_index"]))

                next_file_num = 0
                for (old_ci, old_fi), shard_eps in sorted(by_shard.items()):
                    kept_in_shard = [ep for ep in shard_eps if ep in kept_set]
                    if not kept_in_shard:
                        continue
                    src_mp4 = confined(src_dir, video_tpl.format(
                        video_key=vkey, chunk_index=old_ci, file_index=old_fi
                    ))
                    if len(kept_in_shard) == len(shard_eps):
                        new_ci, new_fi = divmod(next_file_num, chunks_size)
                        next_file_num += 1
                        dst_mp4 = confined(staging, video_tpl.format(
                            video_key=vkey, chunk_index=new_ci, file_index=new_fi
                        ))
                        copy_jobs.append((src_mp4, dst_mp4))
                        if vkey == video_keys[0]:
                            copied_shards += 1
                        for old_ep in kept_in_shard:
                            nr = new_row_by_new_ep[old_to_new[old_ep]]
                            nr[f"{prefix}/chunk_index"] = new_ci
                            nr[f"{prefix}/file_index"] = new_fi
                    else:
                        for old_ep in kept_in_shard:
                            new_ci, new_fi = divmod(next_file_num, chunks_size)
                            next_file_num += 1
                            dst_mp4 = confined(staging, video_tpl.format(
                                video_key=vkey, chunk_index=new_ci, file_index=new_fi
                            ))
                            old_r = row_by_old_ep[old_ep]
                            ft = float(old_r[f"{prefix}/from_timestamp"])
                            tt = float(old_r[f"{prefix}/to_timestamp"])
                            length = int(old_r["length"])
                            encode_jobs.append((src_mp4, dst_mp4, ft, tt, length))
                            if vkey == video_keys[0]:
                                reencoded_clips += 1
                            nr = new_row_by_new_ep[old_to_new[old_ep]]
                            nr[f"{prefix}/chunk_index"] = new_ci
                            nr[f"{prefix}/file_index"] = new_fi
                            nr[f"{prefix}/from_timestamp"] = 0.0
                            nr[f"{prefix}/to_timestamp"] = length / float(fps)

            def _do_copy(job: tuple[Path, Path]) -> None:
                src_p, dst_p = job
                dst_p.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(src_p, dst_p)

            with ThreadPoolExecutor(max_workers=min(workers, len(copy_jobs) or 1)) as pool:
                list(pool.map(_do_copy, copy_jobs))

            if encode_jobs:
                if progress_cb:
                    progress_cb("encoding_mixed_clips", 0.70)
                with ThreadPoolExecutor(
                    max_workers=min(workers, len(encode_jobs) or 1)
                ) as pool:
                    list(
                        pool.map(
                            lambda j: _reencode_clip(j[0], j[1], j[2], j[3], j[4], fps),
                            encode_jobs,
                        )
                    )

        if progress_cb:
            progress_cb("writing_metadata", 0.90)

        ep_out = staging / "meta" / "episodes" / "chunk-000" / "file-000.parquet"
        ep_out.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(new_rows, schema=em_schema), ep_out)

        ep_stats = [_extract_episode_stats_from_row(r) for r in new_rows]
        if any(ep_stats):
            (staging / "meta" / "stats.json").write_text(
                json.dumps(_aggregate_episode_stats(ep_stats), indent=4),
                encoding="utf-8",
            )

        new_info = dict(info)
        new_info["total_episodes"] = len(new_rows)
        new_info["total_frames"] = global_offset
        new_info["splits"] = {"train": f"0:{len(new_rows)}"}
        (staging / "meta" / "info.json").write_text(
            json.dumps(new_info, indent=4), encoding="utf-8"
        )

        manifest = {
            "source_dataset": str(src_dir),
            "destination": str(dst_dir),
            "created_at": time.time(),
            "source_total_episodes": total_episodes,
            "kept_count": len(kept_rows),
            "excluded_count": len(excluded_set),
            "kept_episode_indices": kept_indices,
            "excluded_episode_indices": sorted(excluded_set),
            "total_frames": global_offset,
            "lossless_copied_video_shards_per_cam": copied_shards,
            "reencoded_mixed_clips_per_cam": reencoded_clips,
        }
        (staging / "meta" / "qc_export_manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        staging.replace(dst_dir)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise

    if progress_cb:
        progress_cb("completed", 1.0)
    return manifest


class SubsetExportManager:
    """Manages asynchronous non-destructive dataset subset exports for the Viewer."""

    def __init__(self, settings, store, registry):
        self.settings = settings
        self.store = store
        self.registry = registry
        self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="qc-export")
        self.lock = threading.RLock()

    def close(self) -> None:
        self.pool.shutdown(wait=False, cancel_futures=True)

    def _export_root(self) -> Path:
        root = self.settings.root / "exports"
        root.mkdir(parents=True, exist_ok=True)
        return root

    def _sanitize_name(self, raw_name: str | None, dataset_id: str) -> str:
        stamp = time.strftime("%Y%m%d_%H%M%S")
        base = (raw_name or "").strip() or f"{dataset_id}_cleaned_{stamp}"
        cleaned = SAFE_NAME_RE.sub("_", base).strip("._-")
        if not cleaned:
            cleaned = f"{dataset_id}_cleaned_{stamp}"
        return cleaned[:96]

    def _lookup_source_job(self, dataset_id: str, src_dir: Path) -> dict[str, Any]:
        try:
            row = self.store.get("job", dataset_id)
            if isinstance(row, dict):
                return row
        except Exception:
            pass
        try:
            src_resolved = str(src_dir.resolve())
            for row in self.store.all("job"):
                if not isinstance(row, dict):
                    continue
                dp = row.get("dataset_path")
                if dp and str(Path(dp).resolve()) == src_resolved:
                    return row
        except Exception:
            pass
        return {}

    def _detect_dataset_meta(self, dataset_dir: Path) -> tuple[str, str]:
        info_path = dataset_dir / "meta" / "info.json"
        if info_path.is_file():
            try:
                info = json.loads(info_path.read_text(encoding="utf-8"))
                robot_type = str(info.get("robot_type") or "").strip()
                fmt = str(info.get("codebase_version") or "v3.0").strip() or "v3.0"
                return robot_type, fmt
            except Exception:
                pass
        return "", "v3.0"

    def _resolve_destination(
        self,
        result_job_id: str,
        safe_name: str,
        robot_type: str,
    ) -> tuple[Path, Path | None, str | None]:
        data_root = getattr(self.settings, "data_root", None)
        if data_root is not None:
            from .storage import ROBOT_LAYOUT, storage_path

            if os.statvfs(data_root).f_flag & os.ST_RDONLY:
                work_dir = storage_path(self.settings, {}, "work", result_job_id)
                return work_dir / "dataset", work_dir, None
            stub = {
                "id": result_job_id,
                "robot_type": robot_type or "unknown",
                "data_layout": ROBOT_LAYOUT,
            }
            work_dir = storage_path(self.settings, stub, "work", result_job_id)
            return work_dir / "dataset", work_dir, ROBOT_LAYOUT
        dst_dir = self._export_root() / safe_name
        if dst_dir.exists():
            dst_dir = self._export_root() / f"{safe_name}_{uuid.uuid4().hex[:6]}"
        return dst_dir, None, None

    def start(
        self,
        dataset_id: str,
        excluded_episodes: list[int],
        output_name: str | None = None,
    ) -> dict[str, Any]:
        preview = self.registry.lookup(f"bp/{dataset_id}")
        if preview is None:
            raise DomainError("预览已过期或不存在，请重新打开数据集", 404)
        src_dir = Path(preview["dataset_path"]).resolve()
        source_job = self._lookup_source_job(dataset_id, src_dir)
        info_robot, info_fmt = self._detect_dataset_meta(src_dir)
        robot_type = str(source_job.get("robot_type") or info_robot or "unknown")
        source_format = str(
            source_job.get("target_format")
            or source_job.get("source_format")
            or info_fmt
            or "v3.0"
        )

        safe_name = self._sanitize_name(output_name, dataset_id)
        result_job_id = str(uuid.uuid4())
        dst_dir, work_dir, data_layout = self._resolve_destination(
            result_job_id, safe_name, robot_type
        )
        if work_dir is None and dst_dir.name != safe_name:
            safe_name = dst_dir.name

        job_id = uuid.uuid4().hex[:12]
        created_at = time.time()
        record: dict[str, Any] = {
            "job_id": job_id,
            "result_job_id": result_job_id,
            "dataset_id": dataset_id,
            "state": "QUEUED",
            "stage": "queued",
            "progress": 0.0,
            "output_name": safe_name,
            "destination": str(dst_dir),
            "source_dataset": str(src_dir),
            "excluded_count": len(set(excluded_episodes)),
            "created_at": created_at,
            "finished_at": None,
            "error": None,
            "result": None,
            "preview_url": None,
        }
        with self.lock:
            self.store.put("qc-export", job_id, record)

        self.pool.submit(
            self._run,
            job_id,
            result_job_id,
            dataset_id,
            src_dir,
            dst_dir,
            work_dir,
            data_layout,
            source_job,
            robot_type,
            source_format,
            list(excluded_episodes),
            safe_name,
            created_at,
        )
        return record

    def get(self, job_id: str) -> dict[str, Any]:
        try:
            return self.store.get("qc-export", job_id)
        except DomainError as exc:
            if exc.code == 404:
                raise DomainError("导出任务不存在", 404) from None
            raise

    def _register_workbench_job(
        self,
        *,
        result_job_id: str,
        dataset_id: str,
        src_dir: Path,
        dst_dir: Path,
        data_layout: str | None,
        source_job: dict[str, Any],
        robot_type: str,
        source_format: str,
        safe_name: str,
        manifest: dict[str, Any],
        created_at: float,
        finished_at: float,
    ) -> dict[str, Any]:
        kept = int(manifest.get("kept_count", 0))
        excluded = int(manifest.get("excluded_count", 0))
        source_count = int(manifest.get("source_total_episodes", kept + excluded))
        kept_frames = int(manifest.get("total_frames", 0))
        job: dict[str, Any] = {
            "id": result_job_id,
            "key": f"qc-subset-export:{result_job_id}",
            "operation": "qc_subset_export",
            "source_kind": "lerobot_qc_subset",
            "source_job_id": source_job.get("id") or dataset_id,
            "source_dataset_name": source_job.get("dataset_name") or dataset_id,
            "source_path": str(src_dir),
            "source_format": source_format,
            "target_format": source_format,
            "dataset_name": safe_name,
            "instruction": source_job.get("instruction") or "",
            "state": "CONVERTED",
            "stage": f"质检筛选数据集已生成（保留 {kept} 条 / 剔除 {excluded} 条）",
            "dataset_ready": True,
            "dataset_path": str(dst_dir),
            "created_at": created_at,
            "finished_at": finished_at,
            "error": None,
            "robot_type": robot_type,
            "capture_mode": (
                "mock"
                if source_job.get("capture_mode") == "mock"
                else "qc_subset_export"
            ),
            "processing_mode": "real",
            "run_doctor": False,
            "source_count": source_count,
            "episode_count": kept,
            "frame_count": kept_frames,
            "excluded_count": excluded,
            "qc_export_manifest": manifest,
        }
        for field in (
            "runtime_id",
            "provider",
            "profile",
            "profile_hash",
            "submitted_as",
            "submitted_by",
            "submitted_uid",
            "execution_node",
        ):
            if source_job.get(field) is not None:
                job[field] = source_job[field]
        if data_layout is not None:
            job["data_layout"] = data_layout
        self.store.put("job", result_job_id, job)
        return job

    def _run(
        self,
        job_id: str,
        result_job_id: str,
        dataset_id: str,
        src_dir: Path,
        dst_dir: Path,
        work_dir: Path | None,
        data_layout: str | None,
        source_job: dict[str, Any],
        robot_type: str,
        source_format: str,
        excluded_episodes: list[int],
        safe_name: str,
        created_at: float,
    ) -> None:
        def _update(**fields: Any) -> None:
            with self.lock:
                rec = self.store.get("qc-export", job_id)
                rec.update(fields)
                self.store.put("qc-export", job_id, rec)

        _update(state="RUNNING", stage="starting", progress=0.05)
        try:
            manifest = export_subset_dataset(
                src_dir,
                dst_dir,
                excluded_episodes,
                workers=8,
                progress_cb=lambda stage, prog: _update(stage=stage, progress=prog),
            )
            if work_dir is not None and data_layout is not None:
                try:
                    from .storage import share_data_tree

                    share_data_tree(work_dir)
                except Exception:
                    pass
            finished_at = time.time()
            self._register_workbench_job(
                result_job_id=result_job_id,
                dataset_id=dataset_id,
                src_dir=src_dir,
                dst_dir=dst_dir,
                data_layout=data_layout,
                source_job=source_job,
                robot_type=robot_type,
                source_format=source_format,
                safe_name=safe_name,
                manifest=manifest,
                created_at=created_at,
                finished_at=finished_at,
            )
            preview_row = self.registry.register(result_job_id, dst_dir)
            page_path = preview_row.get("page_path") or f"/bp/{preview_row['id']}/episode_0"
            _update(
                state="COMPLETED",
                stage="completed",
                progress=1.0,
                finished_at=finished_at,
                result=manifest,
                result_job_id=result_job_id,
                preview_url=f"{page_path}?tab=filtering",
            )
        except Exception as exc:
            _update(
                state="FAILED",
                stage="failed",
                finished_at=time.time(),
                error=str(exc),
            )
