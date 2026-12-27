"""Synthetic LeRobot datasets for built-in Viewer browser regressions.

Every video frame carries a machine-readable episode/frame code so a browser
can prove which source frame is presented, independent of styling or OCR.
Run with a Python that has PyAV, NumPy and PyArrow:

    python tests/fixtures/viewer_fixture_scenarios.py <output-root>

Only writes inside ``<output-root>``. No user data, model or robot is used.
"""

from __future__ import annotations

import json
import shutil
import sys
from fractions import Fraction
from pathlib import Path

import av
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

FPS = 30
WIDTH, HEIGHT = 320, 180
CODE_BITS = 16
CAMERAS = ("observation.images.head", "observation.images.left_wrist")
NUMERIC_KEYS = (
    "observation.state",
    "action",
    "observation.velocity",
    "observation.effort",
)


def frame_image(episode: int, frame: int, camera: int, frames: int) -> np.ndarray:
    image = np.empty((HEIGHT, WIDTH, 3), dtype=np.uint8)
    image[:, :] = (24 + camera * 70, 36 + (episode % 4) * 18, 72)
    progress = max(1, int(WIDTH * (frame + 1) / max(frames, 1)))
    image[10:30, :progress] = (236, 160, 42)
    marker_x = 286 if camera == 0 else 286
    image[40:60, marker_x : marker_x + 18] = (
        (224, 48, 48) if camera == 0 else (48, 224, 96)
    )
    code = (frame & 0xFFF) | ((episode & 0xF) << 12)
    for bit in range(CODE_BITS):
        start = bit * 20
        value = 244 if (code >> bit) & 1 else 12
        image[130:166, start : start + 16] = (value, value, value)
    return image


def encode_video(path: Path, total: int, builder) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with av.open(str(path), "w") as container:
        stream = container.add_stream("libx264", rate=FPS)
        stream.width, stream.height, stream.pix_fmt = WIDTH, HEIGHT, "yuv420p"
        stream.options = {"crf": "16", "preset": "veryfast", "g": "30", "bf": "2"}
        stream.thread_count = 1
        for index in range(total):
            image = builder(index)
            frame = av.VideoFrame.from_ndarray(image, format="rgb24")
            frame.pts, frame.time_base = index, Fraction(1, FPS)
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)


def numeric_values(keys: tuple[str, ...], episode: int, frame: int) -> dict:
    values = {
        "observation.state": [frame / 10.0 + episode, -frame / 20.0],
        "action": [frame / 12.0 + episode, frame / 30.0 + 1.0],
        "observation.velocity": [frame / 15.0, -frame / 25.0],
        "observation.effort": [frame / 18.0, frame / 22.0],
    }
    return {key: values[key] for key in keys}


def write_features(
    info: dict,
    numeric_keys: tuple[str, ...],
    cameras: tuple[str, ...],
) -> None:
    features = info["features"]
    for key in ("index", "episode_index", "frame_index", "task_index"):
        features[key] = {"dtype": "int64", "shape": [1], "names": None}
    features["timestamp"] = {"dtype": "float32", "shape": [1], "names": None}
    for key in numeric_keys:
        features[key] = {
            "dtype": "float32",
            "shape": [2],
            "names": ["j0", "j1"],
        }
    for key in cameras:
        features[key] = {
            "dtype": "video",
            "shape": [HEIGHT, WIDTH, 3],
            "names": None,
        }


def write_base_files(dataset: Path, info: dict, label: str) -> None:
    meta = dataset / "meta"
    meta.mkdir(parents=True, exist_ok=True)
    info_path = meta / "info.json"
    (meta / "info.json").write_text(json.dumps(info, sort_keys=True))
    (meta / "stats.json").write_text("{}")
    pq.write_table(
        pa.table({"task_index": [0], "task": [label]}),
        meta / "tasks.parquet",
    )
    (meta / "tasks.jsonl").write_text(
        json.dumps({"task_index": 0, "task": label}) + "\n"
    )
    return info_path


def write_rows_parquet(
    path: Path,
    rows: list[dict],
    numeric_keys: tuple[str, ...],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = {
        "index": pa.array([row["index"] for row in rows], type=pa.int64()),
        "episode_index": pa.array(
            [row["episode_index"] for row in rows], type=pa.int64()
        ),
        "frame_index": pa.array(
            [row["frame_index"] for row in rows], type=pa.int64()
        ),
        "task_index": pa.array([row["task_index"] for row in rows], type=pa.int64()),
        "timestamp": pa.array([row["timestamp"] for row in rows], type=pa.float64()),
    }
    for key in numeric_keys:
        columns[key] = pa.array(
            [row[key] for row in rows], type=pa.list_(pa.float32())
        )
    pq.write_table(pa.table(columns), path)


def write_v3_dataset(
    dataset: Path,
    *,
    episodes: int,
    frames: int,
    chunk_episodes: int,
    camera_offsets: dict[str, int],
    numeric_keys: tuple[str, ...] = NUMERIC_KEYS,
    missing_first: bool = False,
    label: str = "viewer fixture",
) -> Path:
    cameras = tuple(camera_offsets)
    info = {
        "codebase_version": "v3.0",
        "robot_type": "sim_viewer_fixture",
        "total_episodes": episodes,
        "total_frames": episodes * frames,
        "total_tasks": 1,
        "chunks_size": 1000,
        "fps": FPS,
        "splits": {"train": f"0:{episodes}"},
        "data_path": "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet",
        "video_path": (
            "videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4"
        ),
        "features": {},
    }
    write_features(info, numeric_keys, cameras)
    write_base_files(dataset, info, label)

    chunks = (episodes + chunk_episodes - 1) // chunk_episodes
    for chunk in range(chunks):
        first_episode = chunk * chunk_episodes
        last_episode = min(episodes, first_episode + chunk_episodes)
        rows: list[dict] = []
        for episode in range(first_episode, last_episode):
            for frame in range(frames):
                miss = missing_first and frame == 0
                row = {
                    "index": episode * frames + frame,
                    "episode_index": episode,
                    "frame_index": frame,
                    "task_index": 0,
                    "timestamp": 5.0 + episode + frame / FPS,
                }
                row.update(
                    {
                        key: (None if miss else values)
                        for key, values in numeric_values(
                            numeric_keys, episode, frame
                        ).items()
                    }
                )
                rows.append(row)
        write_rows_parquet(
            dataset / f"data/chunk-{chunk:03d}/file-000.parquet",
            rows,
            numeric_keys,
        )
        for camera, key in enumerate(cameras):
            offset = camera_offsets[key]
            chunk_frames = (last_episode - first_episode) * frames

            def build(index: int, camera=camera, offset=offset, first=first_episode):
                local = max(0, index - offset)
                episode = first + min(local // frames, last_episode - first - 1)
                frame = local % frames
                return frame_image(episode, frame, camera, frames)

            encode_video(
                dataset
                / f"videos/{key}/chunk-{chunk:03d}/file-000.mp4",
                offset + chunk_frames,
                build,
            )
    episode_rows = []
    for episode in range(episodes):
        chunk = episode // chunk_episodes
        first_episode = chunk * chunk_episodes
        local_episode = episode - first_episode
        row = {
            "episode_index": episode,
            "tasks": [label],
            "length": frames,
            "data/chunk_index": chunk,
            "data/file_index": 0,
            "dataset_from_index": episode * frames,
            "dataset_to_index": (episode + 1) * frames,
        }
        for key in cameras:
            offset = camera_offsets[key]
            row.update(
                {
                    f"videos/{key}/chunk_index": chunk,
                    f"videos/{key}/file_index": 0,
                    f"videos/{key}/from_timestamp": (
                        offset + local_episode * frames
                    )
                    / FPS,
                    f"videos/{key}/to_timestamp": (
                        offset + (local_episode + 1) * frames
                    )
                    / FPS,
                }
            )
        episode_rows.append(row)
    episodes_path = dataset / "meta/episodes/chunk-000/file-000.parquet"
    episodes_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(episode_rows), episodes_path)
    return dataset


def write_v2_dataset(
    dataset: Path,
    *,
    episodes: int,
    frames: int,
    camera_offsets: dict[str, int],
    numeric_keys: tuple[str, ...] = NUMERIC_KEYS,
    label: str = "v2.1 viewer fixture",
) -> Path:
    cameras = tuple(camera_offsets)
    info = {
        "codebase_version": "v2.1",
        "robot_type": "sim_viewer_fixture",
        "total_episodes": episodes,
        "total_frames": episodes * frames,
        "total_tasks": 1,
        "chunks_size": 1000,
        "fps": FPS,
        "splits": {"train": f"0:{episodes}"},
        "data_path": (
            "data/chunk-{episode_chunk:03d}/episode_{episode_index:06d}.parquet"
        ),
        "video_path": (
            "videos/chunk-{episode_chunk:03d}/{video_key}/"
            "episode_{episode_index:06d}.mp4"
        ),
        "features": {},
    }
    write_features(info, numeric_keys, cameras)
    write_base_files(dataset, info, label)
    episode_meta = []
    for episode in range(episodes):
        rows = []
        for frame in range(frames):
            row = {
                "index": episode * frames + frame,
                "episode_index": episode,
                "frame_index": frame,
                "task_index": 0,
                "timestamp": frame / FPS,
            }
            row.update(numeric_values(numeric_keys, episode, frame))
            rows.append(row)
        write_rows_parquet(
            dataset
            / f"data/chunk-000/episode_{episode:06d}.parquet",
            rows,
            numeric_keys,
        )
        for camera, key in enumerate(cameras):
            offset = camera_offsets[key]

            def build(index: int, camera=camera, episode=episode, offset=offset):
                frame = max(0, index - offset)
                return frame_image(episode, frame, camera, frames)

            encode_video(
                dataset
                / f"videos/chunk-000/{key}/episode_{episode:06d}.mp4",
                offset + frames,
                build,
            )
        episode_meta.append(
            {"episode_index": episode, "tasks": [label], "length": frames}
        )
    (dataset / "meta/episodes.jsonl").write_text(
        "\n".join(json.dumps(row) for row in episode_meta) + "\n"
    )
    return dataset


def create(root: Path) -> Path:
    datasets = root / "datasets"
    if datasets.exists():
        shutil.rmtree(datasets)
    datasets.mkdir(parents=True)

    write_v3_dataset(
        datasets / "v3_two_cam",
        episodes=3,
        frames=60,
        chunk_episodes=3,
        camera_offsets={
            "observation.images.head": 0,
            "observation.images.left_wrist": 7,
        },
        label="two camera shared shard",
    )
    write_v3_dataset(
        datasets / "v3_cross_shard",
        episodes=4,
        frames=45,
        chunk_episodes=2,
        camera_offsets={
            "observation.images.head": 0,
            "observation.images.left_wrist": 5,
        },
        label="cross shard",
    )
    write_v3_dataset(
        datasets / "v3_missing_first",
        episodes=2,
        frames=45,
        chunk_episodes=2,
        camera_offsets={
            "observation.images.head": 0,
            "observation.images.left_wrist": 6,
        },
        missing_first=True,
        label="missing first frame sample",
    )
    write_v3_dataset(
        datasets / "v3_no_signal",
        episodes=1,
        frames=30,
        chunk_episodes=1,
        camera_offsets={"observation.images.head": 0},
        numeric_keys=(),
        label="no numeric signal",
    )
    write_v3_dataset(
        datasets / "v3_long",
        episodes=1,
        frames=1200,
        chunk_episodes=1,
        camera_offsets={"observation.images.head": 0},
        label="long episode",
    )
    write_v2_dataset(
        datasets / "v2_1",
        episodes=2,
        frames=45,
        camera_offsets={
            "observation.images.head": 0,
            "observation.images.left_wrist": 0,
        },
    )
    shutil.copytree(datasets / "v3_two_cam", datasets / "v3_recycle")
    info_path = datasets / "v3_recycle/meta/info.json"
    info = json.loads(info_path.read_text())
    info["bodypipeline_revision"] = "viewer-fixture-recycle"
    info_path.write_text(json.dumps(info, sort_keys=True))
    return datasets


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: viewer_fixture_scenarios.py <output-root>")
    print(create(Path(sys.argv[1]).resolve()))
