from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipeline.server.universal_qc import analyze_dataset


def _write_synthetic_dataset(
    root: Path,
    trajectories: list[np.ndarray],
    *,
    fps: int = 30,
    names: list[str] | None = None,
    alignment_episodes: list[dict] | None = None,
    merge_sources: list[dict] | None = None,
) -> None:
    (root / "meta").mkdir(parents=True, exist_ok=True)
    (root / "data" / "chunk-000").mkdir(parents=True, exist_ok=True)

    dim = trajectories[0].shape[1]
    if names is None:
        names = [f"joint_{i}" for i in range(dim - 1)] + ["gripper"]

    total_frames = sum(len(t) for t in trajectories)
    info = {
        "codebase_version": "v3.0",
        "fps": fps,
        "total_episodes": len(trajectories),
        "total_frames": total_frames,
        "features": {
            "observation.state": {
                "dtype": "float32",
                "shape": [dim],
                "names": names,
            },
            "action": {
                "dtype": "float32",
                "shape": [dim],
                "names": names,
            },
        },
    }
    (root / "meta" / "info.json").write_text(json.dumps(info), encoding="utf-8")

    ep_ids: list[int] = []
    frame_ids: list[int] = []
    states: list[list[float]] = []
    for eid, traj in enumerate(trajectories):
        for fid, row in enumerate(traj):
            ep_ids.append(eid)
            frame_ids.append(fid)
            states.append([float(x) for x in row])

    table = pa.table(
        {
            "episode_index": pa.array(ep_ids, type=pa.int64()),
            "frame_index": pa.array(frame_ids, type=pa.int64()),
            "observation.state": pa.array(states, type=pa.list_(pa.float32(), dim)),
            "action": pa.array(states, type=pa.list_(pa.float32(), dim)),
        }
    )
    pq.write_table(table, root / "data" / "chunk-000" / "file-000.parquet")

    if alignment_episodes is not None:
        (root.parent / "alignment-report.json").write_text(
            json.dumps({"episodes": alignment_episodes}), encoding="utf-8"
        )
    if merge_sources is not None:
        (root / "meta" / "bodypipeline-merge.json").write_text(
            json.dumps({"sources": merge_sources}), encoding="utf-8"
        )


def _make_smooth_episode(
    n_frames: int = 180,
    dim: int = 7,
    *,
    start_grip: float = -2.0,
    amp: float = 1.0,
    stall_frames: int = 0,
    key_jitter_amp: float = 0.0,
    duplicate_run: int = 0,
    jump_size: float = 0.0,
) -> np.ndarray:
    t = np.linspace(0.0, 1.0, n_frames)
    traj = np.zeros((n_frames, dim), dtype=float)
    for j in range(dim - 1):
        traj[:, j] = amp * np.sin(np.pi * t + 0.2 * j)
    # Gripper closes around midpoint
    grip = np.full(n_frames, start_grip, dtype=float)
    mid = n_frames // 2
    grip[mid - 20 : mid + 20] = -0.1
    traj[:, -1] = grip

    if stall_frames > 0 and mid + stall_frames < n_frames - 10:
        traj[mid : mid + stall_frames, :] = traj[mid, :]

    if duplicate_run > 0:
        traj[30 : 30 + duplicate_run, :] = traj[30, :]

    if jump_size > 0:
        traj[45:, 0] += jump_size

    if key_jitter_amp > 0:
        # High-frequency alternating shake around the gripper transition window
        for k in range(mid - 25, mid + 25):
            traj[k, 0] += key_jitter_amp * (1.0 if k % 2 == 0 else -1.0)
    return traj


def test_universal_qc_detects_all_four_dimensions(tmp_path: Path):
    ds = tmp_path / "job" / "dataset"
    ep0 = _make_smooth_episode(180, dim=7, start_grip=-2.0)  # clean reference
    ep1 = _make_smooth_episode(180, dim=7, start_grip=-2.0, duplicate_run=12, jump_size=0.45)  # dup + jump
    ep2 = _make_smooth_episode(270, dim=7, start_grip=-2.0, stall_frames=90)  # long + mid stall
    ep3 = _make_smooth_episode(180, dim=7, start_grip=-2.0, key_jitter_amp=0.06)  # key-region jitter
    ep4 = _make_smooth_episode(120, dim=7, start_grip=-0.05, amp=2.2)  # distinct operator style

    _write_synthetic_dataset(
        ds,
        [ep0, ep1, ep2, ep3, ep4],
        alignment_episodes=[
            {"episode_index": 0, "reused_output_frames": 0, "max_sensor_skew_ms": 5.0},
            {"episode_index": 1, "reused_output_frames": 25, "max_sensor_skew_ms": 88.5},
            {"episode_index": 2, "reused_output_frames": 0, "max_sensor_skew_ms": 4.0},
            {"episode_index": 3, "reused_output_frames": 0, "max_sensor_skew_ms": 6.0},
            {"episode_index": 4, "reused_output_frames": 0, "max_sensor_skew_ms": 7.0},
        ],
    )

    report = analyze_dataset(ds)
    eps = report["episodes"]
    assert report["has_alignment_report"] is True
    assert report["gripper_indices"] == [6]
    assert report["duration_summary"]["min_s"] == pytest.approx(4.0, abs=0.05)
    assert report["duration_summary"]["max_s"] == pytest.approx(9.0, abs=0.05)

    # 1. Frame drops & duplicate frames
    assert eps[1]["reused_output_frames"] == 25
    assert eps[1]["max_sensor_skew_ms"] == pytest.approx(88.5, abs=0.1)
    assert eps[1]["duplicate_state_frames"] >= 11
    assert eps[1]["max_step_jump"] > 0.40

    # 2. Duration & mid-task stall
    assert eps[2]["duration_s"] == pytest.approx(9.0, abs=0.05)
    assert eps[2]["mid_stall_s"] >= 2.5

    # 3. Key-region jitter clearly separates ep3 from clean ep0
    assert eps[3]["key_jitter_peak"] > eps[0]["key_jitter_peak"] * 3.0

    # 4. Operator fingerprint: distinct style ep4 has higher z-score than reference ep0
    assert eps[4]["fingerprint_zscore"] > eps[0]["fingerprint_zscore"]
    assert eps[4]["fp_x"] is not None and eps[4]["fp_y"] is not None

    # JSON strictness (no NaN / Inf)
    json.dumps(report, allow_nan=False)


def test_universal_qc_robot_agnostic_without_gripper_or_alignment(tmp_path: Path):
    ds = tmp_path / "plain_job" / "dataset"
    ep0 = _make_smooth_episode(150, dim=6)
    ep1 = _make_smooth_episode(150, dim=6, key_jitter_amp=0.05)
    _write_synthetic_dataset(
        ds,
        [ep0, ep1],
        names=["j0", "j1", "j2", "j3", "j4", "j5"],
        merge_sources=[
            {"dataset_name": "collector_A", "episode_start": 0, "episode_count": 1},
            {"dataset_name": "collector_B", "episode_start": 1, "episode_count": 1},
        ],
    )

    report = analyze_dataset(ds)
    assert report["has_alignment_report"] is False
    assert report["gripper_indices"] == []
    assert report["episodes"][0]["reused_output_frames"] is None
    assert report["episodes"][0]["source_tag"] == "collector_A"
    assert report["episodes"][1]["source_tag"] == "collector_B"
    assert len(report["source_summaries"]) == 2
    assert report["episodes"][1]["key_jitter_peak"] > report["episodes"][0]["key_jitter_peak"]


def test_universal_qc_post_trim_per_sensor_alignment(tmp_path: Path):
    h5py = pytest.importorskip("h5py")

    robot_root = tmp_path / "ARX_X5"
    job_dir = robot_root / "work" / "job-1"
    ds = job_dir / "dataset"

    # Two episodes: after stationary trim each keeps 100 frames out of 120 aligned frames
    ep0 = _make_smooth_episode(100, dim=7)
    ep1 = _make_smooth_episode(100, dim=7)
    _write_synthetic_dataset(
        ds,
        [ep0, ep1],
        fps=30,
        alignment_episodes=[
            {
                "episode_index": 0,
                "frames": 120,
                "reused_output_frames": 0,
                "max_sensor_skew_ms": 500.0,
                "max_capture_gap_ms": 33.3,
                "upload_id": "up0",
                "source_package": "episode.hdf5",
                "streams": {
                    "observation.images.head": {},
                    "observation.images.left_wrist": {},
                    "observation.images.right_wrist": {},
                    "observation.state": {},
                },
            },
            {
                "episode_index": 1,
                "frames": 120,
                "reused_output_frames": 0,
                "max_sensor_skew_ms": 120.0,
                "max_capture_gap_ms": 33.3,
                "upload_id": "up1",
                "source_package": "episode.hdf5",
                "streams": {
                    "observation.images.head": {},
                    "observation.images.left_wrist": {},
                    "observation.images.right_wrist": {},
                    "observation.state": {},
                },
            },
        ],
    )

    (job_dir / "lineage.json").write_text(
        json.dumps({"collection_id": "col-1"}), encoding="utf-8"
    )
    (ds / "meta" / "bodypipeline-stationary-trim.json").write_text(
        json.dumps(
            {
                "episodes": [
                    {
                        "episode_index": 0,
                        "source_episode_index": 0,
                        "keep_ranges": [[10, 110]],
                        "length": 100,
                        "source_length": 120,
                    },
                    {
                        "episode_index": 1,
                        "source_episode_index": 1,
                        "keep_ranges": [[10, 110]],
                        "length": 100,
                        "source_length": 120,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    aligned_dir = job_dir / "aligned"
    aligned_dir.mkdir(parents=True, exist_ok=True)
    for idx in (0, 1):
        with h5py.File(aligned_dir / f"episode{idx:03d}.hdf5", "w") as af:
            af.create_dataset("source_frame_index", data=np.arange(120, dtype=np.int64))

    # Raw HDF5 for ep0: head & wrists clean (<15ms skew), but left_arm stops publishing for last 15 frames
    # (both inside trimmed tail and last 5 kept frames -> 500ms shutdown artifact)
    t_base = np.arange(120, dtype=np.float64) / 30.0
    raw0 = robot_root / "raw" / "default" / "collections" / "col-1" / "episodes" / "up0" / "data" / "episode.hdf5"
    raw0.parent.mkdir(parents=True, exist_ok=True)
    with h5py.File(raw0, "w") as rf:
        rf.attrs["raw_alignment_report"] = json.dumps({"reference": "head"})
        rf.create_dataset("timestamps/source/head", data=t_base)
        rf.create_dataset("timestamps/source/left_wrist", data=t_base + 0.010)
        rf.create_dataset("timestamps/source/right_wrist", data=t_base + 0.012)
        t_arm = t_base + 0.002
        t_arm[100:] = t_arm[99]  # frozen arm topic across last 10 kept frames + 10 trimmed frames
        rf.create_dataset("timestamps/source/left_arm", data=t_arm)
        rf.create_dataset("timestamps/source/right_arm", data=t_base + 0.002)

    # Raw HDF5 for ep1: head clean (0 reused), right_wrist drops 16 frames in active window,
    # and left_arm has a genuine mid-episode 90ms hiccup at frame 50
    raw1 = robot_root / "raw" / "default" / "collections" / "col-1" / "episodes" / "up1" / "data" / "episode.hdf5"
    raw1.parent.mkdir(parents=True, exist_ok=True)
    with h5py.File(raw1, "w") as rf:
        rf.attrs["raw_alignment_report"] = json.dumps({"reference": "head"})
        rf.create_dataset("timestamps/source/head", data=t_base)
        rf.create_dataset("timestamps/source/left_wrist", data=t_base + 0.008)
        t_rw = t_base.copy()
        t_rw[30:46] = t_rw[29]  # 16 reused right_wrist frames inside kept [10, 110)
        rf.create_dataset("timestamps/source/right_wrist", data=t_rw)
        t_arm1 = t_base + 0.002
        t_arm1[50] = t_base[50] - 0.090  # mid-episode arm skew must be preserved
        rf.create_dataset("timestamps/source/left_arm", data=t_arm1)
        rf.create_dataset("timestamps/source/right_arm", data=t_base + 0.002)

    report = analyze_dataset(ds)
    assert report["version"] == "universal-qc-v2"
    e0 = report["episodes"][0]
    e1 = report["episodes"][1]

    # ep0: tail shutdown artifact eliminated, camera metrics clean
    assert e0["reused_output_frames"] == 0
    assert e0["camera_reused_frames"] == 0
    assert e0["camera_max_sensor_skew_ms"] == pytest.approx(12.0, abs=0.2)
    assert e0["arm_max_sensor_skew_ms"] == pytest.approx(2.0, abs=0.2)
    assert e0["max_sensor_skew_ms"] == pytest.approx(12.0, abs=0.2)

    # ep1: wrist-only drop surfaced in camera_reused_frames; mid-episode arm hiccup preserved
    assert e1["reused_output_frames"] == 0
    assert e1["camera_reused_frames"] == 16
    assert e1["camera_max_sensor_skew_ms"] > 500.0
    assert e1["arm_max_sensor_skew_ms"] == pytest.approx(90.0, abs=0.5)
    assert e1["p95_sensor_skew_ms"] is not None
    json.dumps(report, allow_nan=False)
