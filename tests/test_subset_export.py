from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipeline.server.subset_export import export_subset_dataset
from pipeline.shared.core import DomainError


def _create_lerobot_v3_dataset(root: Path, ep_lengths: list[int]) -> None:
    (root / "meta" / "episodes" / "chunk-000").mkdir(parents=True, exist_ok=True)
    (root / "data" / "chunk-000").mkdir(parents=True, exist_ok=True)

    total_frames = sum(ep_lengths)
    info = {
        "codebase_version": "v3.0",
        "fps": 30,
        "chunks_size": 1000,
        "data_path": "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet",
        "total_episodes": len(ep_lengths),
        "total_frames": total_frames,
        "splits": {"train": f"0:{len(ep_lengths)}"},
        "features": {
            "observation.state": {
                "dtype": "float32",
                "shape": [4],
                "names": ["j0", "j1", "j2", "gripper"],
            },
            "action": {
                "dtype": "float32",
                "shape": [4],
                "names": ["j0", "j1", "j2", "gripper"],
            },
        },
    }
    (root / "meta" / "info.json").write_text(json.dumps(info), encoding="utf-8")
    pq.write_table(
        pa.table({"task_index": pa.array([0], type=pa.int64()), "task": ["demo"]}),
        root / "meta" / "tasks.parquet",
    )

    meta_rows = []
    offset = 0
    for eid, length in enumerate(ep_lengths):
        states = np.full((length, 4), float(eid), dtype=np.float32)
        tbl = pa.table(
            {
                "episode_index": pa.array(np.full(length, eid, dtype=np.int64)),
                "frame_index": pa.array(np.arange(length, dtype=np.int64)),
                "index": pa.array(np.arange(offset, offset + length, dtype=np.int64)),
                "observation.state": pa.array(
                    states.tolist(), type=pa.list_(pa.float32(), 4)
                ),
                "action": pa.array(states.tolist(), type=pa.list_(pa.float32(), 4)),
            }
        )
        pq.write_table(tbl, root / f"data/chunk-000/file-{eid:03d}.parquet")
        meta_rows.append(
            {
                "episode_index": eid,
                "length": length,
                "data/chunk_index": 0,
                "data/file_index": eid,
                "dataset_from_index": offset,
                "dataset_to_index": offset + length,
                "meta/episodes/chunk_index": 0,
                "meta/episodes/file_index": 0,
            }
        )
        offset += length

    pq.write_table(
        pa.Table.from_pylist(meta_rows),
        root / "meta" / "episodes" / "chunk-000" / "file-000.parquet",
    )


def test_export_subset_dataset_is_non_destructive_and_renumbers(tmp_path: Path):
    src = tmp_path / "source_ds"
    dst = tmp_path / "cleaned_ds"
    _create_lerobot_v3_dataset(src, [10, 20, 15, 12])

    src_info_before = (src / "meta" / "info.json").read_text(encoding="utf-8")
    manifest = export_subset_dataset(src, dst, excluded_indices=[1, 3], workers=2)

    # Source dataset must remain completely untouched
    assert (src / "meta" / "info.json").read_text(encoding="utf-8") == src_info_before
    assert manifest["kept_count"] == 2
    assert manifest["excluded_count"] == 2
    assert manifest["kept_episode_indices"] == [0, 2]
    assert manifest["total_frames"] == 25

    # Exported dataset has renumbered episodes 0..1 and contiguous global indices 0..24
    new_info = json.loads((dst / "meta" / "info.json").read_text(encoding="utf-8"))
    assert new_info["total_episodes"] == 2
    assert new_info["total_frames"] == 25
    assert new_info["splits"] == {"train": "0:2"}

    pq0 = pq.read_table(dst / "data/chunk-000/file-000.parquet")
    pq1 = pq.read_table(dst / "data/chunk-000/file-001.parquet")
    assert pq0.column("episode_index").to_pylist() == [0] * 10
    assert pq1.column("episode_index").to_pylist() == [1] * 15
    assert pq1.column("index").to_pylist() == list(range(10, 25))
    assert (dst / "meta" / "qc_export_manifest.json").is_file()


def test_export_rejects_same_dir_or_empty_kept(tmp_path: Path):
    src = tmp_path / "source_ds"
    _create_lerobot_v3_dataset(src, [10, 10])
    with pytest.raises(DomainError):
        export_subset_dataset(src, src, excluded_indices=[0])
    with pytest.raises(DomainError):
        export_subset_dataset(src, tmp_path / "empty_ds", excluded_indices=[0, 1])


@pytest.mark.parametrize("read_only", [False, True])
def test_subset_export_manager_registers_workbench_job(tmp_path, monkeypatch, read_only):
    import time
    from types import SimpleNamespace

    from pipeline.server.subset_export import SubsetExportManager
    from pipeline.shared.core import Store as FileStore

    src = tmp_path / "src_dataset"
    _create_lerobot_v3_dataset(src, [6, 6, 6, 6])

    runtime_root = tmp_path / "runtime"
    data_root = tmp_path / "data_root"
    data_root.mkdir()
    if read_only:
        statvfs = os.statvfs
        monkeypatch.setattr(os, "statvfs", lambda path: SimpleNamespace(f_flag=os.ST_RDONLY) if path == data_root else statvfs(path))
    store = FileStore(runtime_root / "state")
    source_job_id = "src-job-001"
    store.put(
        "job",
        source_job_id,
        {
            "id": source_job_id,
            "dataset_name": "orig-screw",
            "dataset_path": str(src),
            "robot_type": "ARX_X5",
            "runtime_id": "arx_direct_teaching",
            "provider": "arx_direct_teaching",
            "state": "CONVERTED",
            "dataset_ready": True,
        },
    )

    registered = {}

    class _FakeRegistry:
        def lookup(self, repo_id):
            if repo_id == f"bp/{source_job_id}":
                return {"id": source_job_id, "dataset_path": str(src)}
            key = repo_id.removeprefix("bp/")
            return registered.get(key)

        def register(self, dataset_id, dataset_path):
            row = {
                "id": dataset_id,
                "dataset_path": str(dataset_path),
                "page_path": f"/bp/{dataset_id}/episode_0",
            }
            registered[dataset_id] = row
            return row

    settings = SimpleNamespace(root=runtime_root, data_root=data_root)
    mgr = SubsetExportManager(settings, store, _FakeRegistry())
    try:
        rec = mgr.start(source_job_id, excluded_episodes=[1], output_name="cleaned-screw-v1")
        deadline = time.time() + 15
        while time.time() < deadline:
            cur = mgr.get(rec["job_id"])
            if cur["state"] in ("COMPLETED", "FAILED"):
                break
            time.sleep(0.1)
        assert cur["state"] == "COMPLETED", cur
        result_job_id = cur["result_job_id"]
        assert result_job_id in registered

        job = store.get("job", result_job_id)
        assert job["operation"] == "qc_subset_export"
        assert job["state"] == "CONVERTED"
        assert job["dataset_ready"] is True
        assert job["dataset_name"] == "cleaned-screw-v1"
        assert job["robot_type"] == "ARX_X5"
        assert job["runtime_id"] == "arx_direct_teaching"
        assert job["episode_count"] == 3
        assert job["excluded_count"] == 1
        assert Path(job["dataset_path"]).is_dir()
        if read_only:
            assert Path(job["dataset_path"]) == runtime_root / "work" / result_job_id / "dataset"
            assert not list(data_root.iterdir())
        else:
            assert Path(job["dataset_path"]).is_relative_to(data_root / "ARX_X5" / "work")
    finally:
        mgr.close()
