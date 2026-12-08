"""Private merge views and exhaustive preservation checks; never write sources."""

import hashlib
import json
from pathlib import Path

from pipeline.server.merge_flags import FLAGS, core_features, output_features


def boolean_column(column):
    import pyarrow as pa

    if pa.types.is_boolean(column.type):
        return column
    # Older exporters can wrap a scalar in a length-one vector.
    if pa.types.is_list(column.type) or pa.types.is_fixed_size_list(column.type):
        values = column.to_pylist()
        if not pa.types.is_boolean(column.type.value_type) or any(
            v is not None and len(v) != 1 for v in values
        ):
            raise ValueError("可选标记必须为布尔标量或单元素布尔向量")
        return pa.chunked_array(
            [pa.array([None if v is None else v[0] for v in values], type=pa.bool_())]
        )
    raise ValueError("可选标记物理类型必须是 bool，不能自动转换数值或文本")


def _json(path, value):
    path.write_text(
        json.dumps(value, ensure_ascii=False, allow_nan=False), encoding="utf-8"
    )


def annotated_view(source, target, keys):
    """Rewrite only private Parquet copies; reference unchanged source media."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    source, target = Path(source).resolve(), Path(target)
    info = json.loads((source / "meta/info.json").read_text())
    core_features(info["features"])
    present = set(info["features"]) & FLAGS.keys()
    target.mkdir()
    for path in sorted(source.rglob("*")):
        relative = path.relative_to(source)
        output = target / relative
        if path.is_dir():
            output.mkdir(exist_ok=True)
            continue
        if relative.as_posix() == "meta/info.json":
            updated = {**info, "features": output_features(info["features"], keys)}
            _json(output, updated)
        elif relative.parts[0] == "data" and path.suffix == ".parquet":
            writer = None
            try:
                for batch in pq.ParquetFile(path).iter_batches(batch_size=65536):
                    table = pa.Table.from_batches([batch])
                    for key in keys:
                        if (key in table.column_names) != (key in present):
                            raise ValueError(f"{path}: {key} 的元数据与物理列不一致")
                    columns = [k for k in table.column_names if k not in FLAGS]
                    original = table
                    table = table.select(columns)
                    for key in sorted(keys):
                        values = (
                            boolean_column(original[key])
                            if key in present
                            else pa.nulls(table.num_rows, type=pa.bool_())
                        )
                        table = table.append_column(
                            pa.field(key, pa.bool_(), nullable=True), values
                        )
                    if writer is None:
                        writer = pq.ParquetWriter(output, table.schema)
                    writer.write_table(table)
            finally:
                if writer is not None:
                    writer.close()
        elif relative.parts[:2] == ("meta", "episodes") and path.suffix == ".parquet":
            table = pq.read_table(path)
            # Unknown labels have no numeric distribution. Keep all core stats,
            # and report observed true/false/null counts separately after merge.
            table = table.select(
                [
                    k
                    for k in table.column_names
                    if not any(k.startswith(f"stats/{flag}/") for flag in FLAGS)
                ]
            )
            pq.write_table(table, output)
        elif relative.as_posix() == "meta/episodes_stats.jsonl":
            rows = [
                json.loads(line)
                for line in path.read_text().splitlines()
                if line.strip()
            ]
            for row in rows:
                row["stats"] = {k: v for k, v in row["stats"].items() if k not in FLAGS}
            output.write_text(
                "".join(json.dumps(row, allow_nan=False) + "\n" for row in rows),
                encoding="utf-8",
            )
        elif relative.as_posix() == "meta/stats.json":
            _json(
                output,
                {
                    k: v
                    for k, v in json.loads(path.read_text()).items()
                    if k not in FLAGS
                },
            )
        else:
            output.symlink_to(path)
    return target


def verify_preservation(sources, destination, keys):
    """Check every frame value and whole video byte stream before publication."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from letools import open_dataset

    output = open_dataset(destination)
    offset, frames = 0, 0
    hashes, media_pairs = {}, set()
    provenance = []
    totals = {k: {"true": 0, "false": 0, "unknown": 0} for k in keys}

    def sha(path):
        path = Path(path).resolve()
        if path not in hashes:
            h = hashlib.sha256()
            with path.open("rb") as handle:
                for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                    h.update(chunk)
            hashes[path] = h.hexdigest()
        return hashes[path]

    for spec in sources:
        source = open_dataset(spec["dataset_path"])
        present = set(source.metadata.features) & FLAGS.keys()
        provenance.append(
            {
                "job_id": spec.get("job_id"),
                "episode_start": offset,
                "episode_end": offset + len(source.episodes),
                "recorded_fields": sorted(present),
                "unrecorded_fields": sorted(set(keys) - present),
            }
        )
        for ep in source.episodes:
            target_ep = output.episodes[offset + ep.index]
            before, after = source.read_episode(ep), output.read_episode(target_ep)
            if ep.length != target_ep.length or ep.tasks != target_ep.tasks:
                raise ValueError("合并改变了 Episode 长度或任务语义")
            for name in before.column_names:
                if name in {"episode_index", "index", "task_index"} or name in FLAGS:
                    continue
                if name not in after.column_names or not before[name].equals(
                    after[name]
                ):
                    raise ValueError(
                        f"Episode {offset + ep.index}: 原始列 {name} 发生变化"
                    )
            # Task IDs may be remapped, but every frame must retain its text.
            task_map = {i: text for i, text in source.metadata.tasks.items()}
            output_tasks = output.metadata.tasks
            if [task_map[i] for i in before["task_index"].to_pylist()] != [
                output_tasks[i] for i in after["task_index"].to_pylist()
            ]:
                raise ValueError("合并改变了逐帧任务语义")
            for key in keys:
                actual = boolean_column(after[key])
                expected = (
                    boolean_column(before[key])
                    if key in present
                    else pa.chunked_array([pa.nulls(ep.length, type=pa.bool_())])
                )
                if not actual.equals(expected):
                    raise ValueError(
                        f"Episode {offset + ep.index}: 标记 {key} 未原样保留"
                    )
                unknown = actual.null_count
                true = pc.sum(pc.cast(actual, pa.int64())).as_py() or 0
                totals[key]["true"] += true
                totals[key]["false"] += ep.length - unknown - true
                totals[key]["unknown"] += unknown
            for key in source.metadata.video_keys:
                old, new = ep.videos[key], target_ep.videos[key]
                if (
                    old.start != new.start
                    or old.end != new.end
                    or sha(old.path) != sha(new.path)
                ):
                    raise ValueError(
                        f"Episode {offset + ep.index}: 视频 {key} 字节或时间范围发生变化"
                    )
                media_pairs.add((str(old.path), str(new.path)))
            frames += ep.length
        offset += len(source.episodes)
    if offset != len(output.episodes) or frames != output.metadata.total_frames:
        raise ValueError("合并总数与来源不一致")
    evidence = {
        "policy": "nullable_boolean_v1",
        "missing_value": None,
        "missing_meaning": "not_recorded_unknown_or_not_applicable",
        "statistics": "observed true/false and null counts; unknown excluded from numeric statistics",
        "fields": totals,
        "sources": provenance,
        "verified_episodes": offset,
        "verified_frames": frames,
        "verified_video_files": len(media_pairs),
        "trajectory_values_unchanged": True,
        "video_bytes_unchanged": True,
    }
    _json(Path(destination) / "meta/bodypipeline-optional-flags.json", evidence)
    return evidence
