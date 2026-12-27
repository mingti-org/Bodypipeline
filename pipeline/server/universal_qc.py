"""Robot-agnostic universal quality screening for LeRobot datasets.

Computes four AI-free universal QC dimensions in a single read-only pass:
  1. Frame drops & duplicate frames (alignment-report.json via lineage + direct state duplicate/jump checks)
  2. Episode duration & mid-task stall distribution (unified with viewer episode-length stats)
  3. Operator / collector fingerprinting (lineage source attribution + robust 2D PCA & z-score distance)
  4. Key-region jitter & micro-oscillation (auto-detected gripper transitions + low-speed precision zones)

Strictly read-only and robot-agnostic: never assumes fixed DOF counts or robot-specific joint indices.
"""

from __future__ import annotations

import json
import math
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq

GRIPPER_NAME_TOKENS = ("grip", "hand", "finger", "claw")


def _finite_float(value: Any, digits: int = 4) -> float | None:
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, digits)


def _detect_gripper_indices(info: dict[str, Any], feature_name: str, dim: int) -> list[int]:
    features = info.get("features") or {}
    meta = features.get(feature_name) or {}
    names = meta.get("names")
    if isinstance(names, dict):
        # Some schemas wrap names in {"motors": [...]}
        for val in names.values():
            if isinstance(val, list):
                names = val
                break
    if not isinstance(names, list) or len(names) != dim:
        return []
    indices: list[int] = []
    for idx, name in enumerate(names):
        if isinstance(name, str) and any(tok in name.lower() for tok in GRIPPER_NAME_TOKENS):
            indices.append(idx)
    return indices


def _load_stationary_trim_map(
    dataset_dir: Path, job_dir: Path
) -> dict[int, tuple[int, list[list[int]], int]]:
    """Return {output_episode_index: (source_episode_index, keep_ranges, source_length)}."""
    for cand in (
        dataset_dir / "meta" / "bodypipeline-stationary-trim.json",
        job_dir / "trim-lineage.json",
    ):
        if not cand.is_file():
            continue
        try:
            data = json.loads(cand.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        eps = data.get("episodes")
        if not isinstance(eps, list) or not eps:
            continue
        mapping: dict[int, tuple[int, list[list[int]], int]] = {}
        for item in eps:
            if not isinstance(item, dict) or "episode_index" not in item:
                continue
            out_idx = int(item["episode_index"])
            src_idx = int(item.get("source_episode_index", out_idx))
            keep_ranges = item.get("keep_ranges")
            if not isinstance(keep_ranges, list):
                keep_ranges = []
            src_len = int(item.get("source_length") or item.get("length") or 0)
            mapping[out_idx] = (src_idx, keep_ranges, src_len)
        if mapping:
            return mapping
    return {}


def _resolve_raw_episode_hdf5(
    job_dir: Path,
    collection_id: str | None,
    upload_id: str | None,
    source_package: str | None,
) -> Path | None:
    if not collection_id or not upload_id:
        return None
    pkg = source_package or "episode.hdf5"
    try:
        robot_root = job_dir.parent.parent
    except IndexError:
        return None
    raw_root = robot_root / "raw"
    if not raw_root.is_dir():
        return None
    direct = raw_root / "default" / "collections" / collection_id / "episodes" / upload_id / "data" / pkg
    if direct.is_file():
        return direct
    for owner_dir in raw_root.iterdir():
        if not owner_dir.is_dir() or owner_dir.name == "default":
            continue
        cand = owner_dir / "collections" / collection_id / "episodes" / upload_id / "data" / pkg
        if cand.is_file():
            return cand
    return None


def _active_body_slice_end(ts_stream: np.ndarray) -> int:
    """Exclude trailing frozen-timestamp shutdown suffix (e.g. arm topic stopping before camera)."""
    n = len(ts_stream)
    if n <= 4:
        return n
    max_tail = min(30, max(1, n // 5))
    last_val = ts_stream[-1]
    cut = n
    while cut > n - max_tail and cut > 1 and ts_stream[cut - 1] == last_val and ts_stream[cut - 2] == last_val:
        cut -= 1
    return cut if cut < n else n


def _refine_episode_alignment(
    job_dir: Path,
    ep: dict[str, Any],
    pre_ep_idx: int,
    keep_ranges: list[list[int]] | None,
    source_length: int,
    collection_id: str | None,
) -> dict[str, Any]:
    """Compute post-trim, per-sensor alignment metrics (camera vs arm skew, P95, all-camera reuse)."""
    raw_reused = int(ep.get("reused_output_frames", 0))
    raw_skew = _finite_float(ep.get("max_sensor_skew_ms", 0.0), 3)
    raw_gap = _finite_float(ep.get("max_capture_gap_ms", 0.0), 3)

    result: dict[str, Any] = {
        "reused_output_frames": raw_reused,
        "camera_reused_frames": raw_reused,
        "max_sensor_skew_ms": raw_skew,
        "camera_max_sensor_skew_ms": None,
        "arm_max_sensor_skew_ms": None,
        "p95_sensor_skew_ms": None,
        "max_capture_gap_ms": raw_gap,
    }

    try:
        import h5py  # type: ignore[import-not-found]
    except Exception:
        return result

    aligned_len = source_length if source_length > 0 else int(ep.get("frames") or 0)
    keep_mask: np.ndarray | None = None
    if keep_ranges and aligned_len > 0:
        mask = np.zeros(aligned_len, dtype=bool)
        for pair in keep_ranges:
            if isinstance(pair, (list, tuple)) and len(pair) == 2:
                s0 = max(0, min(aligned_len, int(pair[0])))
                s1 = max(0, min(aligned_len, int(pair[1])))
                if s1 > s0:
                    mask[s0:s1] = True
        if mask.any():
            keep_mask = mask

    kept_sfi: np.ndarray | None = None
    aligned_path = job_dir / "aligned" / f"episode{pre_ep_idx:03d}.hdf5"
    if aligned_path.is_file():
        try:
            with h5py.File(aligned_path, "r") as af:
                if "source_frame_index" in af:
                    sfi = np.asarray(af["source_frame_index"][:], dtype=np.int64)
                    kept_sfi = sfi[keep_mask] if (keep_mask is not None and len(keep_mask) == len(sfi)) else sfi
                    kept_head_reused = int(len(kept_sfi) - len(np.unique(kept_sfi)))
                    result["reused_output_frames"] = kept_head_reused
                    result["camera_reused_frames"] = kept_head_reused
                if "source_sensor_skew_ms" in af:
                    sk = np.asarray(af["source_sensor_skew_ms"][:], dtype=np.float64)
                    aligned_skew_kept = sk[keep_mask] if (keep_mask is not None and len(keep_mask) == len(sk)) else sk
                    finite_sk = aligned_skew_kept[np.isfinite(aligned_skew_kept)]
                    if finite_sk.size > 0:
                        result["p95_sensor_skew_ms"] = _finite_float(np.percentile(finite_sk, 95), 3)
                        result["max_sensor_skew_ms"] = _finite_float(float(np.max(finite_sk)), 3)
        except Exception:
            pass

    raw_h5 = _resolve_raw_episode_hdf5(
        job_dir,
        collection_id,
        str(ep.get("upload_id") or "") or None,
        str(ep.get("source_package") or "") or None,
    )
    if raw_h5 is None:
        return result

    try:
        with h5py.File(raw_h5, "r") as rf:
            if "timestamps/source" not in rf:
                return result
            ts_grp = rf["timestamps/source"]
            available_streams = list(ts_grp.keys())
            if not available_streams:
                return result

            ref_stream = None
            raw_rep_str = rf.attrs.get("raw_alignment_report")
            if raw_rep_str:
                try:
                    raw_rep = json.loads(
                        raw_rep_str.decode("utf-8") if isinstance(raw_rep_str, bytes) else str(raw_rep_str)
                    )
                    cand_ref = raw_rep.get("reference")
                    if isinstance(cand_ref, str) and cand_ref in ts_grp:
                        ref_stream = cand_ref
                except Exception:
                    pass

            camera_streams: set[str] = set()
            ep_streams = ep.get("streams")
            if isinstance(ep_streams, dict):
                for key in ep_streams:
                    if isinstance(key, str) and key.startswith("observation.images."):
                        cam_name = key.split("observation.images.", 1)[1]
                        if cam_name in ts_grp:
                            camera_streams.add(cam_name)
            if not camera_streams and "observations/images" in rf:
                for cam_name in rf["observations/images"].keys():
                    if cam_name in ts_grp:
                        camera_streams.add(cam_name)

            if ref_stream is None:
                if "head" in ts_grp:
                    ref_stream = "head"
                elif camera_streams:
                    ref_stream = sorted(camera_streams)[0]
                else:
                    ref_stream = available_streams[0]

            t_ref_all = np.asarray(ts_grp[ref_stream][:], dtype=np.float64)
            n_raw = len(t_ref_all)
            if n_raw == 0:
                return result

            if kept_sfi is not None and kept_sfi.size > 0:
                kept_raw_idx = np.clip(kept_sfi, 0, n_raw - 1)
            else:
                fps = float(ep.get("fps") or rf.attrs.get("fps") or 30.0)
                n_grid = aligned_len if aligned_len > 0 else n_raw
                grid_t = t_ref_all[0] + np.arange(n_grid, dtype=np.float64) / fps
                pos = np.clip(np.searchsorted(t_ref_all, grid_t), 0, n_raw - 1)
                prev_pos = np.clip(pos - 1, 0, n_raw - 1)
                choose_prev = np.abs(t_ref_all[prev_pos] - grid_t) <= np.abs(t_ref_all[pos] - grid_t)
                aligned_idx = np.where(choose_prev, prev_pos, pos)
                kept_raw_idx = aligned_idx[keep_mask] if (keep_mask is not None and len(keep_mask) == len(aligned_idx)) else aligned_idx
                kept_head_reused = int(len(kept_raw_idx) - len(np.unique(kept_raw_idx)))
                result["reused_output_frames"] = kept_head_reused

            t_ref_kept = t_ref_all[kept_raw_idx]
            n_kept = len(t_ref_kept)
            if n_kept == 0:
                return result

            if n_kept > 1:
                unique_ref_t = np.unique(t_ref_kept)
                if unique_ref_t.size > 1:
                    result["max_capture_gap_ms"] = _finite_float(
                        float(np.max(np.diff(unique_ref_t)) * 1000.0), 3
                    )

            cam_reused_max = int(result["reused_output_frames"] or 0)
            cam_skew_vals: list[float] = []
            arm_skew_vals: list[float] = []
            per_frame_skews: list[np.ndarray] = []

            for stream_name in available_streams:
                ts_all = np.asarray(ts_grp[stream_name][:], dtype=np.float64)
                if len(ts_all) != n_raw:
                    continue
                ts_kept = ts_all[kept_raw_idx]
                is_cam = stream_name in camera_streams or stream_name == ref_stream
                if is_cam:
                    reused_cam = int(n_kept - len(np.unique(ts_kept)))
                    if reused_cam > cam_reused_max:
                        cam_reused_max = reused_cam
                    if stream_name != ref_stream:
                        sk = np.abs(ts_kept - t_ref_kept) * 1000.0
                        per_frame_skews.append(sk)
                        finite = sk[np.isfinite(sk)]
                        if finite.size:
                            cam_skew_vals.append(float(np.max(finite)))
                else:
                    sk = np.abs(ts_kept - t_ref_kept) * 1000.0
                    per_frame_skews.append(sk)
                    body_end = _active_body_slice_end(ts_kept)
                    body_sk = sk[:body_end]
                    finite = body_sk[np.isfinite(body_sk)]
                    if finite.size:
                        arm_skew_vals.append(float(np.max(finite)))

            result["camera_reused_frames"] = cam_reused_max
            if cam_skew_vals:
                result["camera_max_sensor_skew_ms"] = _finite_float(max(cam_skew_vals), 3)
            if arm_skew_vals:
                result["arm_max_sensor_skew_ms"] = _finite_float(max(arm_skew_vals), 3)
            if per_frame_skews:
                combined = np.maximum.reduce(per_frame_skews)
                finite_comb = combined[np.isfinite(combined)]
                if finite_comb.size:
                    result["p95_sensor_skew_ms"] = _finite_float(float(np.percentile(finite_comb, 95)), 3)
            body_max_candidates = [v for v in (result["camera_max_sensor_skew_ms"], result["arm_max_sensor_skew_ms"]) if v is not None]
            if body_max_candidates:
                result["max_sensor_skew_ms"] = _finite_float(max(body_max_candidates), 3)
    except Exception:
        pass

    return result


def _load_alignment_and_sources_recursive(
    dataset_dir: Path,
    offset: int = 0,
    source_tag: str = "",
    visited: set[Path] | None = None,
) -> dict[int, dict[str, Any]]:
    """Resolve per-episode alignment metrics & source provenance via lineage/merge metadata."""
    if visited is None:
        visited = set()
    resolved = dataset_dir.resolve()
    if resolved in visited:
        return {}
    visited.add(resolved)

    job_dir = dataset_dir.parent
    report_path = job_dir / "alignment-report.json"
    lineage_path = job_dir / "lineage.json"
    merge_meta_path = dataset_dir / "meta" / "bodypipeline-merge.json"

    out: dict[int, dict[str, Any]] = {}
    if report_path.is_file():
        try:
            data = json.loads(report_path.read_text(encoding="utf-8"))
            collection_id: str | None = None
            if lineage_path.is_file():
                try:
                    lin_meta = json.loads(lineage_path.read_text(encoding="utf-8"))
                    cid = lin_meta.get("collection_id")
                    if isinstance(cid, str) and cid:
                        collection_id = cid
                except (OSError, ValueError):
                    pass

            trim_map = _load_stationary_trim_map(dataset_dir, job_dir)
            ep_by_pre: dict[int, dict[str, Any]] = {
                int(ep["episode_index"]): ep for ep in data.get("episodes", [])
            }

            if trim_map:
                items = [
                    (out_idx, src_idx, keep_ranges, src_len)
                    for out_idx, (src_idx, keep_ranges, src_len) in sorted(trim_map.items())
                    if src_idx in ep_by_pre
                ]
            else:
                items = [
                    (pre_idx, pre_idx, None, int(ep.get("frames") or 0))
                    for pre_idx, ep in sorted(ep_by_pre.items())
                ]

            for out_idx, pre_idx, keep_ranges, src_len in items:
                ep = ep_by_pre[pre_idx]
                refined = _refine_episode_alignment(
                    job_dir, ep, pre_idx, keep_ranges, src_len, collection_id
                )
                ep_idx = offset + out_idx
                out[ep_idx] = {
                    **refined,
                    "source_tag": source_tag or job_dir.name,
                    "source_episode_index": int(ep.get("source_episode_index", pre_idx)),
                }
            return out
        except (OSError, ValueError, KeyError, TypeError):
            pass

    for meta_path in (merge_meta_path, lineage_path):
        if not meta_path.is_file():
            continue
        try:
            lin = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        sources = lin.get("sources")
        if not isinstance(sources, list) or not sources:
            continue
        running_offset = offset
        for src in sources:
            if not isinstance(src, dict):
                continue
            src_start = (
                offset + int(src["episode_start"])
                if "episode_start" in src
                else running_offset
            )
            ep_count = int(src.get("episode_count", 0))
            tag = str(src.get("dataset_name") or src.get("job_id") or source_tag or "unknown")
            src_path_raw = src.get("dataset_path")
            sub_map: dict[int, dict[str, Any]] = {}
            if isinstance(src_path_raw, str) and src_path_raw:
                src_dir = Path(src_path_raw)
                if src_dir.is_dir():
                    sub_map = _load_alignment_and_sources_recursive(
                        src_dir, offset=src_start, source_tag=tag, visited=visited
                    )
            if sub_map:
                out.update(sub_map)
            elif ep_count > 0:
                for local_i in range(ep_count):
                    out[src_start + local_i] = {
                        "reused_output_frames": None,
                        "camera_reused_frames": None,
                        "max_sensor_skew_ms": None,
                        "camera_max_sensor_skew_ms": None,
                        "arm_max_sensor_skew_ms": None,
                        "p95_sensor_skew_ms": None,
                        "max_capture_gap_ms": None,
                        "source_tag": tag,
                        "source_episode_index": local_i,
                    }
            running_offset = src_start + ep_count
        if out:
            return out

    return out


def _moving_average(arr: np.ndarray, window: int) -> np.ndarray:
    if len(arr) == 0 or window <= 1:
        return arr.copy()
    w = min(window, len(arr))
    if w % 2 == 0 and w > 1:
        w -= 1
    pad = w // 2
    kernel = np.ones(w, dtype=float) / float(w)
    if arr.ndim == 1:
        padded = np.pad(arr, (pad, pad), mode="edge")
        return np.convolve(padded, kernel, mode="valid")
    out = np.empty_like(arr, dtype=float)
    for col in range(arr.shape[1]):
        padded = np.pad(arr[:, col], (pad, pad), mode="edge")
        out[:, col] = np.convolve(padded, kernel, mode="valid")
    return out


def _longest_true_run(mask: np.ndarray) -> int:
    if mask.size == 0:
        return 0
    best = 0
    cur = 0
    for flag in mask:
        if flag:
            cur += 1
            if cur > best:
                best = cur
        else:
            cur = 0
    return best


def _extract_episode_signals(
    root: Path,
    total_episodes: int,
) -> tuple[dict[int, np.ndarray], str]:
    """Read primary trajectory array (observation.state preferred, fallback action) per episode."""
    parquet_files = sorted((root / "data").rglob("*.parquet"))
    if not parquet_files:
        return {}, ""

    sample_names = pq.read_schema(parquet_files[0]).names
    if "observation.state" in sample_names:
        feature_name = "observation.state"
    elif "action" in sample_names:
        feature_name = "action"
    else:
        return {}, ""

    parts: dict[int, list[np.ndarray]] = defaultdict(list)
    frames: dict[int, list[int]] = defaultdict(list)

    for path in parquet_files:
        if any(p.is_symlink() for p in [path, *path.parents]):
            raise ValueError("通用质检输入不允许包含符号链接")
        names = pq.read_schema(path).names
        if "episode_index" not in names or "frame_index" not in names or feature_name not in names:
            continue
        table = pq.read_table(path, columns=["episode_index", "frame_index", feature_name])
        ep_ids = table.column("episode_index").to_pylist()
        row_positions: dict[int, list[int]] = defaultdict(list)
        for pos, eid in enumerate(ep_ids):
            if isinstance(eid, int) and 0 <= eid < total_episodes:
                row_positions[eid].append(pos)
        for eid, positions in row_positions.items():
            sub = table.take(positions)
            frames[eid].extend(sub.column("frame_index").to_pylist())
            try:
                vals = np.asarray(sub.column(feature_name).to_pylist(), dtype=float)
            except (TypeError, ValueError):
                continue
            if vals.ndim == 1:
                vals = vals[:, None]
            parts[eid].append(vals)

    trajectories: dict[int, np.ndarray] = {}
    for eid in range(total_episodes):
        if not parts[eid]:
            continue
        try:
            arr = np.concatenate(parts[eid], axis=0)
        except ValueError:
            continue
        if arr.ndim != 2 or not arr.shape[1] or not np.isfinite(arr).all():
            continue
        try:
            idx = np.asarray(frames[eid], dtype=int)
        except (TypeError, ValueError, OverflowError):
            continue
        if len(idx) != len(arr):
            continue
        order = np.argsort(idx, kind="mergesort")
        trajectories[eid] = arr[order]
    return trajectories, feature_name


def _count_gripper_transitions(
    arr: np.ndarray,
    fps: float,
    global_span: float,
) -> int:
    """Count real open/close transitions using per-episode adaptive hysteresis + noise deadband."""
    if arr.size < 4 or not np.isfinite(arr).all():
        return 0
    # Light 3-frame smoothing to suppress single-frame encoder glitches
    smooth = _moving_average(arr, max(3, int(round(fps * 0.10))))
    lo_ep = float(np.min(smooth))
    hi_ep = float(np.max(smooth))
    ep_span = hi_ep - lo_ep
    min_valid_span = max(0.05, 0.12 * global_span)
    if ep_span < min_valid_span:
        return 0
    lo_thr = lo_ep + 0.30 * ep_span
    hi_thr = lo_ep + 0.70 * ep_span
    mid = 0.5 * (lo_ep + hi_ep)
    state = 1 if smooth[0] > mid else 0
    transitions = 0
    for v in smooth[1:]:
        if state == 0 and v > hi_thr:
            state = 1
            transitions += 1
        elif state == 1 and v < lo_thr:
            state = 0
            transitions += 1
    return transitions


def _analyze_single_trajectory(
    traj: np.ndarray,
    fps: float,
    gripper_indices: list[int],
    align_info: dict[str, Any],
    global_gripper_spans: dict[int, float] | None = None,
) -> tuple[dict[str, Any], np.ndarray | None]:
    """Compute per-episode universal QC metrics and raw behavioral fingerprint vector."""
    n_frames, dim = traj.shape
    dur_s = n_frames / fps

    motion_indices = [i for i in range(dim) if i not in gripper_indices]
    if not motion_indices:
        motion_indices = list(range(dim))

    base = {
        "source_tag": str(align_info.get("source_tag") or "default"),
        "source_episode_index": align_info.get("source_episode_index"),
        "reused_output_frames": align_info.get("reused_output_frames"),
        "camera_reused_frames": align_info.get("camera_reused_frames"),
        "max_sensor_skew_ms": align_info.get("max_sensor_skew_ms"),
        "camera_max_sensor_skew_ms": align_info.get("camera_max_sensor_skew_ms"),
        "arm_max_sensor_skew_ms": align_info.get("arm_max_sensor_skew_ms"),
        "p95_sensor_skew_ms": align_info.get("p95_sensor_skew_ms"),
        "max_capture_gap_ms": align_info.get("max_capture_gap_ms"),
        "duration_s": _finite_float(dur_s, 3),
        "duplicate_state_frames": None,
        "max_duplicate_run": None,
        "max_step_jump": None,
        "mid_stall_s": None,
        "mid_stall_ratio": None,
        "global_jitter_rms": None,
        "key_jitter_rms": None,
        "key_jitter_peak": None,
        "key_oscillation_rate": None,
        "key_region_ratio": None,
        "fp_x": None,
        "fp_y": None,
        "fp_cluster": None,
        "fingerprint_zscore": None,
        "gripper_transitions": None,
        "gripper_pattern": None,
    }

    if n_frames < 5 or not np.isfinite(traj).all():
        return base, None

    q_all = traj
    q_mot = traj[:, motion_indices]

    # 1. Direct frame-duplicate & step-jump checks (always available even without alignment-report.json)
    diffs_all = np.diff(q_all, axis=0)
    dup_mask = np.max(np.abs(diffs_all), axis=1) < 1e-6
    duplicate_frames = int(np.sum(dup_mask))
    max_dup_run = _longest_true_run(dup_mask)

    step_norms = np.linalg.norm(np.diff(q_mot, axis=0), axis=1)
    max_step_jump = float(np.max(step_norms)) if step_norms.size else 0.0

    # Smoothed speed profile (rad/s or unit/s)
    v_raw = step_norms * fps
    smooth_win = max(3, int(round(fps * 0.30)))
    v_smooth = _moving_average(v_raw, smooth_win)

    # Adaptive activity threshold based on motion scale (floor 0.04 so tiny sensor noise is idle)
    v_p90 = float(np.percentile(v_smooth, 90)) if v_smooth.size else 0.0
    active_thr = max(0.05, 0.08 * v_p90)
    stall_thr = max(0.035, 0.05 * v_p90)

    active_idx = np.where(v_smooth > active_thr)[0]
    if active_idx.size >= 10:
        t0, t1 = int(active_idx[0]), int(active_idx[-1]) + 1
    else:
        t0, t1 = 0, len(v_smooth)

    # 2. Mid-episode stall / hesitation inside active task window [t0, t1]
    v_act = v_smooth[t0:t1]
    stall_mask = v_act < stall_thr
    mid_stall_s = _longest_true_run(stall_mask) / fps
    mid_stall_ratio = float(np.mean(stall_mask)) if stall_mask.size else 0.0

    # 3. High-frequency jitter (> ~2.5Hz) residual on motion channels
    hf_win = max(5, int(round(fps * 0.37)))
    q_smooth = _moving_average(q_mot, hf_win)
    hf_res = q_mot - q_smooth
    hf_norm = np.linalg.norm(hf_res, axis=1)
    pad = min(hf_win // 2 + 1, max(1, n_frames // 4))
    global_jitter_rms = (
        float(np.sqrt(np.mean(hf_norm[pad:-pad] ** 2)))
        if n_frames > 2 * pad + 2
        else float(np.sqrt(np.mean(hf_norm**2)))
    )

    # 4. Auto-detected key manipulation regions (gripper transitions + low-speed precision zones)
    key_mask = np.zeros(n_frames, dtype=bool)
    half_win = max(5, int(round(1.5 * fps)))
    for g_idx in gripper_indices:
        g = traj[:, g_idx]
        g_span = float(np.max(g) - np.min(g))
        if g_span < 1e-3:
            continue
        mid = 0.5 * (float(np.max(g)) + float(np.min(g)))
        state_bin = g > mid
        crossings = np.where(state_bin[1:] != state_bin[:-1])[0]
        for c in crossings:
            lo = max(0, int(c) - half_win)
            hi = min(n_frames, int(c) + half_win + 1)
            key_mask[lo:hi] = True

    # Low-speed precision manipulation zones inside [t0, t1]
    prec_lo = max(0.02, 0.03 * v_p90)
    prec_hi = max(0.12, 0.25 * v_p90)
    prec_frames = np.zeros(n_frames, dtype=bool)
    if t1 > t0:
        prec_sub = (v_smooth[t0:t1] >= prec_lo) & (v_smooth[t0:t1] <= prec_hi)
        # Keep runs >= 0.5s
        min_run = max(3, int(round(0.5 * fps)))
        i = 0
        while i < len(prec_sub):
            if not prec_sub[i]:
                i += 1
                continue
            j = i + 1
            while j < len(prec_sub) and prec_sub[j]:
                j += 1
            if j - i >= min_run:
                prec_frames[t0 + i : t0 + j] = True
            i = j
    key_mask |= prec_frames

    # Restrict to interior of active window (avoid convolve edge artifacts)
    act_mask = np.zeros(n_frames, dtype=bool)
    act_mask[max(t0, pad) : max(max(t0, pad), min(t1, n_frames - pad))] = True
    key_eval_mask = key_mask & act_mask
    if int(np.sum(key_eval_mask)) < max(10, int(round(0.5 * fps))):
        key_eval_mask = act_mask if int(np.sum(act_mask)) >= 5 else np.ones(n_frames, dtype=bool)

    key_region_ratio = (
        float(np.sum(key_eval_mask) / max(1, int(np.sum(act_mask))))
        if int(np.sum(act_mask)) > 0
        else 1.0
    )

    key_hf = hf_norm[key_eval_mask]
    key_jitter_rms = float(np.sqrt(np.mean(key_hf**2))) if key_hf.size else 0.0

    # 1-second rolling peak jitter evaluated at key-region frames
    win_1s = max(3, int(round(fps)))
    hf_1s = _moving_average(hf_norm, win_1s)
    key_jitter_peak = float(np.max(hf_1s[key_eval_mask])) if np.any(key_eval_mask) else 0.0

    # Micro-oscillation rate: velocity sign reversals per second inside key region
    dq_mot = np.diff(_moving_average(q_mot, max(3, int(round(fps * 0.15)))), axis=0) * fps
    vel_deadband = max(0.03, 0.03 * v_p90)
    key_diff_mask = key_eval_mask[:-1] & key_eval_mask[1:]
    key_dur_s = float(np.sum(key_diff_mask)) / fps
    if key_dur_s > 0.2 and dq_mot.shape[0] > 2:
        # Count sign flips per motion joint where magnitude exceeds deadband, then average per active joint
        signs = np.where(dq_mot > vel_deadband, 1, np.where(dq_mot < -vel_deadband, -1, 0))
        flips = 0
        for col in range(signs.shape[1]):
            s_col = signs[:, col]
            last_s = 0
            for idx_t in range(len(s_col)):
                if not key_diff_mask[idx_t]:
                    last_s = 0
                    continue
                cur_s = int(s_col[idx_t])
                if cur_s != 0:
                    if last_s != 0 and cur_s != last_s:
                        flips += 1
                    last_s = cur_s
        key_oscillation_rate = float(flips / (key_dur_s * max(1, signs.shape[1])))
    else:
        key_oscillation_rate = 0.0

    # Behavioral fingerprint vector (9 robot-agnostic scalar features)
    mean_speed = float(np.mean(v_act)) if v_act.size else 0.0
    speed_std = float(np.std(v_act)) if v_act.size else 0.0
    state_range_mean = float(np.mean(np.ptp(q_mot, axis=0)))
    if gripper_indices:
        start_grip_or_norm = float(np.mean(traj[0, gripper_indices]))
        end_grip_or_norm = float(np.mean(traj[-1, gripper_indices]))
    else:
        start_grip_or_norm = float(np.linalg.norm(q_mot[0]))
        end_grip_or_norm = float(np.linalg.norm(q_mot[-1]))

    fp_vec = np.array(
        [
            dur_s,
            mean_speed,
            v_p90,
            speed_std,
            mid_stall_ratio,
            global_jitter_rms,
            start_grip_or_norm,
            end_grip_or_norm,
            state_range_mean,
        ],
        dtype=float,
    )

    gripper_transitions: int | None = None
    gripper_pattern: str | None = None
    if gripper_indices:
        spans = global_gripper_spans or {}
        per_arm = [
            _count_gripper_transitions(traj[:, gi], fps, spans.get(gi, 0.0))
            for gi in gripper_indices
        ]
        gripper_transitions = int(sum(per_arm))
        gripper_pattern = "/".join(str(c) for c in per_arm)

    base.update(
        duplicate_state_frames=duplicate_frames,
        max_duplicate_run=max_dup_run,
        max_step_jump=_finite_float(max_step_jump, 4),
        mid_stall_s=_finite_float(mid_stall_s, 3),
        mid_stall_ratio=_finite_float(mid_stall_ratio, 4),
        global_jitter_rms=_finite_float(global_jitter_rms, 5),
        key_jitter_rms=_finite_float(key_jitter_rms, 5),
        key_jitter_peak=_finite_float(key_jitter_peak, 5),
        key_oscillation_rate=_finite_float(key_oscillation_rate, 3),
        key_region_ratio=_finite_float(key_region_ratio, 4),
        gripper_transitions=gripper_transitions,
        gripper_pattern=gripper_pattern,
    )
    return base, fp_vec


def _kmeans_2d_robust(pts: np.ndarray, k: int, iters: int = 30) -> tuple[np.ndarray, np.ndarray]:
    """Deterministic K-Medians clustering in 2D PCA space, immune to single extreme outliers."""
    n = len(pts)
    if k <= 1 or n <= k:
        center = np.median(pts, axis=0, keepdims=True)
        return np.zeros(n, dtype=int), center
    med = np.median(pts, axis=0)
    d0 = np.linalg.norm(pts - med, axis=1)
    q75 = float(np.percentile(d0, 75))
    core = np.where(d0 <= max(q75 * 2.5, 1e-6))[0]
    if len(core) < k:
        core = np.arange(n)
    order = np.argsort(pts[core, 0], kind="mergesort")
    idxs = [core[order[min(len(core) - 1, max(0, int(round((i + 0.5) * len(core) / k)) - 1))]] for i in range(k)]
    centers = pts[idxs].copy()
    labels = np.zeros(n, dtype=int)
    for _ in range(iters):
        dists = np.linalg.norm(pts[:, None, :] - centers[None, :, :], axis=2)
        new_labels = np.argmin(dists, axis=1)
        if np.array_equal(new_labels, labels):
            break
        labels = new_labels
        for c in range(k):
            mask = labels == c
            if np.any(mask):
                centers[c] = np.median(pts[mask], axis=0)
    return labels, centers


def _silhouette_2d(pts: np.ndarray, labels: np.ndarray) -> float:
    if len(pts) > 1024:
        sample = np.random.default_rng(0).choice(len(pts), 1024, replace=False)
        pts, labels = pts[sample], labels[sample]
    uniq = sorted(set(int(x) for x in labels))
    if len(uniq) < 2 or len(pts) <= len(uniq):
        return 0.0
    D = np.linalg.norm(pts[:, None, :] - pts[None, :, :], axis=2)
    scores: list[float] = []
    for i in range(len(pts)):
        li = int(labels[i])
        same = labels == li
        n_same = int(np.sum(same))
        if n_same <= 1:
            scores.append(0.0)
            continue
        a = float(np.sum(D[i, same]) / (n_same - 1))
        b = min(
            float(np.mean(D[i, labels == c]))
            for c in uniq
            if c != li and np.any(labels == c)
        )
        scores.append((b - a) / max(a, b, 1e-9))
    return float(np.mean(scores))


def _auto_cluster_2d(pts: np.ndarray) -> np.ndarray:
    """Unsupervised clustering over standardized fingerprint PCA coordinates."""
    n = len(pts)
    if n < 8:
        return np.zeros(n, dtype=int)
    best_labels = np.zeros(n, dtype=int)
    best_sil = 0.25  # minimum separation threshold to split into multiple clusters
    for k in (2, 3, 4):
        if n < k * 3:
            continue
        labels, _ = _kmeans_2d_robust(pts, k)
        if len(set(int(x) for x in labels)) < k:
            continue
        sil = _silhouette_2d(pts, labels)
        if sil > best_sil:
            best_sil = sil
            best_labels = labels
    # Relabel clusters deterministically by descending cluster size
    counts = defaultdict(int)
    for c in best_labels:
        counts[int(c)] += 1
    remap = {old: new for new, (old, _) in enumerate(sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))}
    return np.array([remap[int(c)] for c in best_labels], dtype=int)


def _compute_fingerprints(
    episode_rows: dict[int, dict[str, Any]],
    fp_vectors: dict[int, np.ndarray],
) -> list[dict[str, Any]]:
    """Compute unified standardized 2D PCA coordinates, unsupervised clusters, and per-cluster z-score distances."""
    if len(fp_vectors) < 2:
        for eid in fp_vectors:
            episode_rows[eid]["fp_x"] = 0.0
            episode_rows[eid]["fp_y"] = 0.0
            episode_rows[eid]["fp_cluster"] = 0
            episode_rows[eid]["fingerprint_zscore"] = 0.0
    else:
        eids = sorted(fp_vectors.keys())
        X = np.stack([fp_vectors[e] for e in eids], axis=0)
        med = np.median(X, axis=0)
        q25 = np.percentile(X, 25, axis=0)
        q75 = np.percentile(X, 75, axis=0)
        iqr = q75 - q25
        std = np.std(X, axis=0)
        scale = np.where(iqr > 1e-6, iqr / 1.349, np.where(std > 1e-6, std, 1.0))
        Z = (X - med) / scale
        # Clip extreme single-feature spikes only for PCA projection stability
        Z_pca = np.clip(Z, -8.0, 8.0)
        Z_centered = Z_pca - np.mean(Z_pca, axis=0)
        _, _, vt = np.linalg.svd(Z_centered, full_matrices=False)
        coords = Z_centered @ vt[:2].T
        if coords.shape[1] == 1:
            coords = np.hstack([coords, np.zeros((len(coords), 1))])
        # Unsupervised clustering purely from unified behavioral fingerprint (independent of source_tag)
        cluster_ids = _auto_cluster_2d(coords)
        # Measure each episode's deviation from its assigned cluster's robust center
        z_dist = np.zeros(len(eids), dtype=float)
        for c in set(int(x) for x in cluster_ids):
            mask = cluster_ids == c
            c_center = np.median(Z[mask], axis=0) if int(np.sum(mask)) >= 5 else np.zeros(Z.shape[1])
            z_dist[mask] = np.sqrt(np.mean((Z[mask] - c_center) ** 2, axis=1))
        for i, eid in enumerate(eids):
            episode_rows[eid]["fp_x"] = _finite_float(coords[i, 0], 4)
            episode_rows[eid]["fp_y"] = _finite_float(coords[i, 1], 4)
            episode_rows[eid]["fp_cluster"] = int(cluster_ids[i])
            episode_rows[eid]["fingerprint_zscore"] = _finite_float(z_dist[i], 3)

    # Aggregate per-source summaries
    by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in episode_rows.values():
        by_source[str(row.get("source_tag") or "default")].append(row)

    summaries: list[dict[str, Any]] = []
    for tag, items in sorted(by_source.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        durs = [r["duration_s"] for r in items if isinstance(r.get("duration_s"), (int, float))]
        zscores = [r["fingerprint_zscore"] for r in items if isinstance(r.get("fingerprint_zscore"), (int, float))]
        xs = [r["fp_x"] for r in items if isinstance(r.get("fp_x"), (int, float))]
        ys = [r["fp_y"] for r in items if isinstance(r.get("fp_y"), (int, float))]
        jitters = [r["key_jitter_peak"] for r in items if isinstance(r.get("key_jitter_peak"), (int, float))]
        summaries.append(
            {
                "source_tag": tag,
                "count": len(items),
                "mean_duration_s": _finite_float(np.mean(durs), 2) if durs else None,
                "median_duration_s": _finite_float(np.median(durs), 2) if durs else None,
                "mean_fingerprint_zscore": _finite_float(np.mean(zscores), 3) if zscores else None,
                "mean_key_jitter_peak": _finite_float(np.mean(jitters), 5) if jitters else None,
                "centroid_x": _finite_float(np.mean(xs), 4) if xs else None,
                "centroid_y": _finite_float(np.mean(ys), 4) if ys else None,
            }
        )
    return summaries


def _summarize_durations(episode_rows: dict[int, dict[str, Any]]) -> dict[str, Any] | None:
    items = [
        (eid, float(row["duration_s"]))
        for eid, row in episode_rows.items()
        if isinstance(row.get("duration_s"), (int, float)) and math.isfinite(float(row["duration_s"]))
    ]
    if not items:
        return None
    vals = np.array([d for _, d in items], dtype=float)
    ordered = sorted(items, key=lambda x: (x[1], x[0]))
    return {
        "count": len(items),
        "mean_s": _finite_float(np.mean(vals), 2),
        "median_s": _finite_float(np.median(vals), 2),
        "std_s": _finite_float(np.std(vals), 2),
        "min_s": _finite_float(np.min(vals), 2),
        "max_s": _finite_float(np.max(vals), 2),
        "p05_s": _finite_float(np.percentile(vals, 5), 2),
        "p95_s": _finite_float(np.percentile(vals, 95), 2),
        "shortest_episodes": [
            {"episode_index": eid, "duration_s": round(d, 2)} for eid, d in ordered[:5]
        ],
        "longest_episodes": [
            {"episode_index": eid, "duration_s": round(d, 2)} for eid, d in ordered[-5:][::-1]
        ],
    }


def analyze_dataset(root: Path) -> dict[str, Any]:
    """Run all 4 universal QC modules read-only on a LeRobot dataset root."""
    info = json.loads((root / "meta" / "info.json").read_text(encoding="utf-8"))
    total_episodes = int(info.get("total_episodes", 0))
    fps = float(info.get("fps") or 30.0)
    if total_episodes < 1 or not math.isfinite(fps) or fps <= 0:
        return {
            "version": "universal-qc-v2",
            "has_alignment_report": False,
            "feature_used": "",
            "gripper_indices": [],
            "duration_summary": None,
            "source_summaries": [],
            "episodes": {},
        }

    align_map = _load_alignment_and_sources_recursive(root)
    has_alignment_report = any(
        isinstance(v.get("reused_output_frames"), int) for v in align_map.values()
    )
    trajectories, feature_name = _extract_episode_signals(root, total_episodes)

    sample_dim = next((arr.shape[1] for arr in trajectories.values() if arr.ndim == 2), 0)
    gripper_indices = (
        _detect_gripper_indices(info, feature_name, sample_dim)
        if feature_name and sample_dim > 0
        else []
    )

    global_gripper_spans: dict[int, float] = {}
    for gi in gripper_indices:
        vals = [arr[:, gi] for arr in trajectories.values() if arr.ndim == 2 and arr.shape[1] > gi]
        if vals:
            cat = np.concatenate(vals)
            finite = cat[np.isfinite(cat)]
            if finite.size:
                global_gripper_spans[gi] = float(np.percentile(finite, 98) - np.percentile(finite, 2))

    episode_rows: dict[int, dict[str, Any]] = {}
    fp_vectors: dict[int, np.ndarray] = {}

    for eid in range(total_episodes):
        align_info = align_map.get(eid, {})
        traj = trajectories.get(eid)
        if traj is None:
            episode_rows[eid] = {
                "source_tag": str(align_info.get("source_tag") or "default"),
                "source_episode_index": align_info.get("source_episode_index"),
                "reused_output_frames": align_info.get("reused_output_frames"),
                "camera_reused_frames": align_info.get("camera_reused_frames"),
                "max_sensor_skew_ms": align_info.get("max_sensor_skew_ms"),
                "camera_max_sensor_skew_ms": align_info.get("camera_max_sensor_skew_ms"),
                "arm_max_sensor_skew_ms": align_info.get("arm_max_sensor_skew_ms"),
                "p95_sensor_skew_ms": align_info.get("p95_sensor_skew_ms"),
                "max_capture_gap_ms": align_info.get("max_capture_gap_ms"),
                "duration_s": None,
                "duplicate_state_frames": None,
                "max_duplicate_run": None,
                "max_step_jump": None,
                "mid_stall_s": None,
                "mid_stall_ratio": None,
                "global_jitter_rms": None,
                "key_jitter_rms": None,
                "key_jitter_peak": None,
                "key_oscillation_rate": None,
                "key_region_ratio": None,
                "fp_x": None,
                "fp_y": None,
                "fp_cluster": None,
                "fingerprint_zscore": None,
                "gripper_transitions": None,
                "gripper_pattern": None,
            }
            continue
        metrics, fp_vec = _analyze_single_trajectory(
            traj, fps, gripper_indices, align_info, global_gripper_spans
        )
        episode_rows[eid] = metrics
        if fp_vec is not None and np.isfinite(fp_vec).all():
            fp_vectors[eid] = fp_vec

    source_summaries = _compute_fingerprints(episode_rows, fp_vectors)
    duration_summary = _summarize_durations(episode_rows)

    return {
        "version": "universal-qc-v2",
        "has_alignment_report": has_alignment_report,
        "feature_used": feature_name,
        "gripper_indices": gripper_indices,
        "duration_summary": duration_summary,
        "source_summaries": source_summaries,
        "episodes": episode_rows,
    }
