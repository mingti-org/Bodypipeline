"""Standalone LeTools worker; invoked in its Python environment or Slurm step."""

import json
import sys
import tempfile
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def _normalized_v30_source(source, target):
    """Expose a legacy pandas-index task table through a lightweight view."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = Path(source).resolve()
    tasks_path = source / "meta/tasks.parquet"
    if not tasks_path.is_file():
        return source
    table = pq.read_table(tasks_path)
    if "task" in table.column_names:
        return source
    text_column = next(
        (
            name
            for name in ("__index_level_0__", "task_text", "language_instruction")
            if name in table.column_names
        ),
        None,
    )
    if "task_index" not in table.column_names or text_column is None:
        raise ValueError(f"tasks.parquet 缺少 task 或可识别的任务文本列：{tasks_path}")

    target.mkdir()
    for child in source.iterdir():
        if child.name != "meta":
            (target / child.name).symlink_to(child, target_is_directory=child.is_dir())
    meta = target / "meta"
    meta.mkdir()
    for child in (source / "meta").iterdir():
        if child.name != "tasks.parquet":
            (meta / child.name).symlink_to(child, target_is_directory=child.is_dir())
    normalized = pa.table(
        {
            "task_index": table["task_index"].cast(pa.int64()),
            "task": table[text_column].cast(pa.string()),
        }
    )
    pq.write_table(normalized, meta / "tasks.parquet")
    return target


def run(spec_path):
    from letools.merge import merge_datasets

    from pipeline.server.merge_annotations import annotated_view, verify_preservation
    from pipeline.server.merge_flags import FLAGS

    spec_path = Path(spec_path).resolve()
    spec = json.loads(spec_path.read_text())
    keys = sorted(
        set().union(
            *(
                set(
                    json.loads(
                        (Path(s["dataset_path"]) / "meta/info.json").read_text()
                    )["features"]
                )
                & FLAGS.keys()
                for s in spec["sources"]
            )
        )
    )
    with tempfile.TemporaryDirectory(
        prefix=".merge-normalized-", dir=spec_path.parent
    ) as temporary:
        sources = []
        for index, source in enumerate(spec["sources"]):
            path = Path(source["dataset_path"])
            if keys:
                path = annotated_view(path, Path(temporary) / f"flags-{index}", keys)
            if source.get("target_format") == "v3.0":
                path = _normalized_v30_source(path, Path(temporary) / f"source-{index}")
            sources.append(path)
        result = merge_datasets(
            sources,
            spec["destination"],
            auto=False,
            use_cache=False,
            overwrite=False,
            validate=True,
        )
        preservation = verify_preservation(spec["sources"], spec["destination"], keys)
    return {
        "validated": True,
        "version": result.version,
        "episodes": result.episodes,
        "frames": result.frames,
        "tasks": result.tasks,
        "elapsed_seconds": result.elapsed_seconds,
        "cloned_files": result.cloned_files,
        "copied_files": result.copied_files,
        "copied_bytes": result.copied_bytes,
        "preservation": preservation,
    }


if __name__ == "__main__":
    try:
        print(json.dumps(run(sys.argv[1]), ensure_ascii=False, allow_nan=False))
    except Exception as exc:
        print(f"数据集合并失败：{exc}", file=sys.stderr)
        raise SystemExit(1) from None
