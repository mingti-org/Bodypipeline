import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from test_recycle import setup_bin

from pipeline.server import rating_metadata
from pipeline.server.episode_ratings import EpisodeRatings, RatingWrite
from pipeline.server.viewer import create_gateway
from pipeline.shared.core import DomainError


def write_parquet(path, indices):
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table({"episode_index": indices, "tasks": [["test"]] * len(indices)})
    pq.write_table(table.replace_schema_metadata({b"origin": b"fixture"}), path)


def vote(score, revision=0):
    return RatingWrite(score=score, revision=revision, generation=0)


def test_rating_metadata_cache_reuses_unchanged_shards_and_invalidates_replacements(
    tmp_path, monkeypatch
):
    path = tmp_path / "meta/episodes/chunk-000/file-000.parquet"
    write_parquet(path, [0, 1])
    rating_metadata._cached_parquet_records.cache_clear()
    first = rating_metadata._parquet_records(path)
    second = rating_metadata._parquet_records(path)
    assert first == second
    assert rating_metadata._cached_parquet_records.cache_info().hits == 1

    replacement = path.with_suffix(".tmp")
    pq.write_table(
        pa.table({"episode_index": [0, 1], "human_rating": [4, None]}),
        replacement,
    )
    replacement.replace(path)
    updated = rating_metadata._parquet_records(path)
    assert [record[1] for record in updated] == [4, None]
    assert rating_metadata._cached_parquet_records.cache_info().misses == 2
    rating_metadata._cached_parquet_records.cache_clear()


def test_rating_api_updates_v3_shards(settings_factory, tmp_path):
    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    first = root / "meta/episodes/chunk-000/file-000.parquet"
    second = root / "meta/episodes/chunk-001/file-000.parquet"
    write_parquet(first, [2, 0])
    write_parquet(second, [1])
    key = hashlib.sha256(b"example").hexdigest()
    store.put(
        "episode_rating",
        key,
        {
            "id": key,
            "generation": 0,
            "dataset_id": "example",
            "retired": [],
            "episodes": {"1": {"score": 3, "revision": 1}},
        },
    )
    url = "/api/episode-ratings/example/0"
    with TestClient(create_gateway(settings)) as client:
        client.post("/api/login", json={"token": settings.token})
        client.headers.update({"Origin": "http://testserver"})
        assert client.get(url).json()["rating"]["score"] is None
        response = client.put(url, json=vote(0).model_dump())
        assert response.status_code == 200, response.text
        assert response.json()["storage"] == "lerobot"
        table = pq.read_table(first)
        assert table["human_rating"].to_pylist() == [None, 0]
        assert table.schema.field("human_rating").type == pa.int64()
        assert table.schema.metadata[b"origin"] == b"fixture"
        assert table["tasks"].to_pylist() == [["test"], ["test"]]
        assert "human_rating" not in pq.read_schema(second).names
        assert (
            client.get("/api/episode-ratings/example/1").json()["storage"]
            == "server_only"
        )
        inode = second.stat().st_ino
        assert client.put(url, json=vote(4).model_dump()).status_code == 409
        assert client.put(url, json=vote(4, 1).model_dump()).status_code == 200
        assert (
            client.get(url.replace("example", "alias")).json()["rating"]["score"] == 4
        )
        assert client.put(url, json=vote(None, 2).model_dump()).status_code == 200
        assert pq.read_table(first)["human_rating"].to_pylist() == [None, None]
        assert second.stat().st_ino == inode


def test_aliased_edits_keep_other_episode_scores(settings_factory, tmp_path):
    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    path = root / "meta/episodes/chunk-000/file-000.parquet"
    write_parquet(path, [0, 1, 2])
    ratings = EpisodeRatings(store, recycle)
    ratings.access("example", 0, vote(1))
    ratings.access("alias", 0, vote(2))
    ratings.access("example", 1, vote(3))
    assert ratings.access("example", 0)["rating"]["score"] == 2
    assert pq.read_table(path)["human_rating"].to_pylist() == [2, 3, None]


def test_jsonl_rating_and_read_only_delivery(settings_factory, tmp_path):
    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    info = recycle._info(root)
    info["codebase_version"] = "v2.1"
    (root / "meta/info.json").write_text(json.dumps(info))
    path = root / "meta/episodes.jsonl"
    path.write_text(
        "".join(
            json.dumps({"episode_index": index, "length": 6}) + "\n"
            for index in [2, 0, 1]
        )
    )
    ratings = EpisodeRatings(store, recycle)
    ratings.access("example", 1, vote(4))
    records = [json.loads(line) for line in path.read_text().splitlines()]
    assert [record["human_rating"] for record in records] == [None, None, 4]
    assert all(record["length"] == 6 for record in records)
    original = path.read_bytes()
    store.put(
        "job", "external", {"immutable_delivery": True, "dataset_path": str(root)}
    )
    result = ratings.access("example", 1, vote(0, 1))
    assert result["storage"] == "server_only"
    assert ratings.access("example", 1)["rating"]["score"] == 0
    assert original == path.read_bytes()


def test_read_only_normal_dataset_keeps_ratings_on_server(
    settings_factory, tmp_path, monkeypatch
):
    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    shard = root / "meta/episodes/chunk-000/file-000.parquet"
    write_parquet(shard, [0, 1, 2])
    key = hashlib.sha256(b"example").hexdigest()
    store.put(
        "episode_rating",
        key,
        {
            "id": key,
            "generation": 0,
            "dataset_id": "example",
            "retired": [],
            "episodes": {"0": {"score": 3, "revision": 1}},
        },
    )
    monkeypatch.setattr(
        "pipeline.server.episode_ratings._can_write_ratings",
        lambda *args, **kwargs: False,
    )
    ratings = EpisodeRatings(store, recycle)

    listed = ratings.access("example")
    assert listed["storage"] == "server_only"
    assert listed["ratings"][0]["score"] == 3
    saved = ratings.access("example", 1, vote(4))
    assert saved["storage"] == "server_only"
    assert saved["rating"]["score"] == 4
    assert ratings.access("example", 1)["rating"]["score"] == 4
    assert "human_rating" not in pq.read_schema(shard).names


def test_failed_publish_requires_explicit_retry(
    settings_factory, tmp_path, monkeypatch
):
    from pipeline.server.merges import source_snapshot

    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    first = root / "meta/episodes/chunk-000/file-000.parquet"
    second = first.with_name("file-001.parquet")
    write_parquet(first, [1, 2])
    write_parquet(second, [0])
    key = hashlib.sha256(str(root).encode()).hexdigest()
    original = source_snapshot(root)["signature"]
    store.put(
        "instruction_draft",
        key,
        {
            "id": key,
            "dataset_path": str(root),
            "source_signature": original,
            "revision": 0,
            "template": {"parts": [], "variables": {}},
            "episodes": {},
        },
    )
    ratings = EpisodeRatings(store, recycle)
    replace = rating_metadata.os.replace

    def interrupt(source, destination):
        if Path(destination) == second:
            raise OSError("publish interrupted")
        replace(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(rating_metadata.os, "replace", interrupt)
        with pytest.raises(DomainError, match="同步失败"):
            ratings.access("example", 0, vote(3))
    recovered = EpisodeRatings(store, recycle).access("example", 0)
    assert recovered["rating"]["revision"] == 1
    assert recovered["storage"] == "pending"
    assert "human_rating" not in pq.read_schema(second).names
    retried = ratings.access("example", 0, vote(3, 1))
    assert retried["storage"] == "lerobot"
    assert retried["rating"]["revision"] == 1
    assert pq.read_table(second)["human_rating"].to_pylist() == [3]
    assert len(list(first.parent.iterdir())) == 2
    rebased = store.get("instruction_draft", key)
    assert rebased["source_signature"] == source_snapshot(root)["signature"]
    assert rebased["revision"] == 1
    assert rebased["last_rating_rebase"]["old_source_signature"] == original


def _registered_delivery(settings_factory, tmp_path, monkeypatch):
    from test_deliveries import publish, setup_scanner

    from pipeline.server.recycle import RecycleBin

    root, settings, app = setup_scanner(settings_factory, tmp_path, monkeypatch)
    batch = publish(root)
    scanner = app.state.deliveries
    scanner.tick()
    store = app.state.ingest.store
    job_id = store.all("job")[0]["id"]
    delivery_id = store.all("delivery")[0]["id"]
    dataset = batch / "lerobot"
    app.state.viewer.registry.register(job_id, dataset)
    ratings = EpisodeRatings(
        store, RecycleBin(settings, store, app.state.viewer.registry)
    )
    return batch, dataset, scanner, store, job_id, ratings, delivery_id


def test_rating_delivery_updates_inventory_and_rejects_drift(
    settings_factory, tmp_path, monkeypatch
):
    from pipeline.shared.core import file_hash

    batch, dataset, scanner, store, job_id, ratings, delivery_id = _registered_delivery(
        settings_factory, tmp_path, monkeypatch
    )
    shard = next((dataset / "meta/episodes").rglob("*.parquet"))
    result = ratings.access(job_id, 0, vote(0))
    assert result["storage"] == "lerobot"
    assert pq.read_table(shard)["human_rating"].to_pylist() == [0, None]
    manifest_hash = file_hash(batch / "delivery.json")
    assert json.loads((batch / "READY").read_text())["manifest_sha256"] == manifest_hash
    assert store.get("job", job_id)["delivery_manifest_sha256"] == manifest_hash
    scanner.request()
    scanner.tick()
    delivery = store.get("delivery", delivery_id)
    assert delivery["manifest_sha256"] == manifest_hash
    assert not delivery.get("conflict")
    write_parquet(shard, [0, 1])
    original = shard.read_bytes()
    with pytest.raises(DomainError, match="交付清单"):
        ratings.access(job_id, 0, vote(2, 1))
    assert shard.read_bytes() == original
    assert file_hash(batch / "delivery.json") == manifest_hash


def test_rating_write_rebases_saved_subtask_draft(settings_factory, tmp_path):
    from pipeline.server.merges import source_snapshot

    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    shard = root / "meta/episodes/chunk-000/file-000.parquet"
    write_parquet(shard, [0, 1, 2])
    key = hashlib.sha256(str(root).encode()).hexdigest()
    segments = [{"start_frame": 0, "end_frame": 6, "text": "grasp"}]
    store.put(
        "subtask_draft",
        key,
        {
            "id": key,
            "dataset_path": str(root),
            "source_signature": source_snapshot(root)["signature"],
            "revision": 2,
            "episodes": {"0": segments},
        },
    )

    result = EpisodeRatings(store, recycle).access("example", 0, vote(3))

    assert result["storage"] == "lerobot"
    current = source_snapshot(root)["signature"]
    rebased = store.get("subtask_draft", key)
    assert rebased["source_signature"] == current
    assert rebased["revision"] == 3
    assert rebased["episodes"] == {"0": segments}
    assert rebased["last_rating_rebase"]["old_source_signature"] != current
    history = [
        row
        for row in store.all("subtask_draft_history")
        if row.get("draft_id") == key and row["revision"] == 3
    ]
    assert len(history) == 1 and history[0]["source_signature"] == current


def test_rating_write_keeps_preexisting_stale_draft_blocked(settings_factory, tmp_path):
    from pipeline.server.merges import source_snapshot

    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    shard = root / "meta/episodes/chunk-000/file-000.parquet"
    write_parquet(shard, [0, 1, 2])
    key = hashlib.sha256(str(root).encode()).hexdigest()
    original = source_snapshot(root)["signature"]
    store.put(
        "instruction_draft",
        key,
        {
            "id": key,
            "dataset_path": str(root),
            "source_signature": original,
            "revision": 5,
            "template": {"parts": [], "variables": {}},
            "episodes": {},
        },
    )
    (root / "meta/info.json").write_text((root / "meta/info.json").read_text() + "\n")

    EpisodeRatings(store, recycle).access("example", 0, vote(3))

    saved = store.get("instruction_draft", key)
    assert saved["source_signature"] == original
    assert saved["revision"] == 5
    assert "last_rating_rebase" not in saved


def test_rating_rebase_rejects_concurrent_non_rating_source_change(
    settings_factory, tmp_path
):
    from pipeline.server.merges import source_snapshot
    from pipeline.server.rating_drafts import apply_rating_rebase, prepare_rating_rebase

    settings, store, registry, recycle = setup_bin(settings_factory, tmp_path)
    root = recycle.resolve("bp/example")[1]
    shard = root / "meta/episodes/chunk-000/file-000.parquet"
    write_parquet(shard, [0, 1, 2])
    key = hashlib.sha256(str(root).encode()).hexdigest()
    original = source_snapshot(root)["signature"]
    store.put(
        "instruction_draft",
        key,
        {
            "id": key,
            "dataset_path": str(root),
            "source_signature": original,
            "revision": 1,
            "template": {"parts": [], "variables": {}},
            "episodes": {},
        },
    )
    plan = prepare_rating_rebase(store, root)
    (root / "meta/stats.json").write_text("{}")

    assert (
        apply_rating_rebase(
            store,
            root,
            plan,
            changed_files=["meta/episodes/chunk-000/file-000.parquet"],
        )
        is False
    )
    assert store.get("instruction_draft", key)["revision"] == 1
    assert store.get("instruction_draft", key)["source_signature"] == original
