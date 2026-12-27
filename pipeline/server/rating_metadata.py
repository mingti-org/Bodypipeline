"""Read and publish human ratings in LeRobot episode metadata."""

from __future__ import annotations

import json
import os
import stat
import tempfile
from contextlib import ExitStack, contextmanager
from functools import lru_cache
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from pipeline.shared.core import DomainError, confined, fsync_dir

FIELD = "human_rating"


@lru_cache(maxsize=4096)
def _cached_parquet_records(path_text, device, inode, size, mtime_ns, ctime_ns):
    del device, inode, size, mtime_ns, ctime_ns
    return _read_parquet_records(Path(path_text))


def _read_parquet_records(path):
    with pq.ParquetFile(path) as source:
        names = source.schema_arrow.names
        if names.count("episode_index") != 1 or names.count(FIELD) > 1:
            raise DomainError("Episode 元数据字段缺失或重复", 409)
        columns = ["episode_index"]
        has_rating = FIELD in names
        if has_rating:
            columns.append(FIELD)
        records = source.read(columns=columns).to_pylist()
    return tuple(
        (record["episode_index"], record.get(FIELD), has_rating) for record in records
    )


def _parquet_records(path):
    metadata = path.stat()
    signature = (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )
    return _cached_parquet_records(str(path), *signature)


def _shards(root, version):
    if version == "v2.1":
        path = confined(root, "meta/episodes.jsonl")
        with path.open(encoding="utf-8") as source:
            records = [json.loads(line) for line in source if line.strip()]
        yield path, records
        return
    directory = confined(root, "meta/episodes")
    for path in sorted(directory.rglob("*.parquet")):
        path = confined(root, path.relative_to(root).as_posix())
        yield (
            path,
            [
                {"episode_index": index, FIELD: score}
                if has_rating
                else {"episode_index": index}
                for index, score, has_rating in _parquet_records(path)
            ],
        )


def read_metadata(root, info):
    shards = {}
    scores = {}
    seen = set()
    for path, records in _shards(root, info["codebase_version"]):
        for record in records:
            if not isinstance(record, dict):
                raise DomainError("Episode 元数据格式无效", 409)
            index = record.get("episode_index")
            score = record.get(FIELD)
            if type(index) is not int or index in seen:
                raise DomainError("Episode 元数据编号无效或重复", 409)
            seen.add(index)
            if score is not None and (type(score) is not int or not 0 <= score <= 4):
                raise DomainError("已有 human_rating 字段与 0–4 分制不兼容", 409)
            if FIELD in record:
                scores[index] = score
        shards[path] = records
    if seen != set(range(int(info["total_episodes"]))):
        raise DomainError("Episode 元数据与数据集编号范围不一致", 409)
    return shards, scores


def _write_shard(path, records, values, output):
    if path.suffix == ".jsonl":
        for record, score in zip(records, values, strict=True):
            line = json.dumps(
                {**record, FIELD: score}, ensure_ascii=False, allow_nan=False
            )
            output.write((line + "\n").encode())
        return
    table = pq.read_table(path, partitioning=None)
    if table["episode_index"].to_pylist() != [row["episode_index"] for row in records]:
        raise DomainError("Episode 编号在保存时发生变化，请刷新后重试", 409)
    column = pa.array(values, type=pa.int64())
    if FIELD in table.column_names:
        table = table.set_column(table.schema.get_field_index(FIELD), FIELD, column)
    else:
        table = table.append_column(FIELD, column)
    pq.write_table(table, output)


def prepare_ratings(shards, ratings, cleanup, *, directory=None):
    pending = []
    for path, records in shards.items():
        if not any(record["episode_index"] in ratings for record in records):
            continue
        values = [
            ratings.get(record["episode_index"], record.get(FIELD))
            for record in records
        ]
        if all(FIELD in record for record in records) and values == [
            record[FIELD] for record in records
        ]:
            continue
        with tempfile.NamedTemporaryFile(
            dir=directory or path.parent, delete=False
        ) as output:
            temporary = Path(output.name)
            cleanup.callback(temporary.unlink, missing_ok=True)
            _write_shard(path, records, values, output)
            output.flush()
            os.fchmod(output.fileno(), stat.S_IMODE(path.stat().st_mode) & 0o777)
            os.fsync(output.fileno())
        pending.append((temporary, path))
    return pending


@contextmanager
def stage_ratings(shards, ratings):
    with ExitStack() as cleanup:
        pending = prepare_ratings(shards, ratings, cleanup)
        yield [path for _, path in pending]
        for temporary, path in pending:
            os.replace(temporary, path)
            fsync_dir(path.parent)
