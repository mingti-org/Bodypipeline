"""Publish human ratings together with a registered delivery's checksums."""

import hashlib
import os
import stat
import tempfile
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path

from pipeline.shared.core import (
    DomainError,
    canonical,
    confined,
    digest,
    file_hash,
    fsync_dir,
)

from .delivery_validation import read_json
from .rating_drafts import apply_rating_rebase, prepare_rating_rebase
from .recycle import dataset_lock


def _signature(path):
    entry = path.stat()
    return [
        entry.st_dev,
        entry.st_ino,
        entry.st_size,
        entry.st_mtime_ns,
        entry.st_ctime_ns,
    ]


def _stage_json(path, data, cleanup):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        cleanup.callback(temporary.unlink, missing_ok=True)
        stream.write(canonical(data))
        stream.flush()
        os.fchmod(stream.fileno(), stat.S_IMODE(path.stat().st_mode) & 0o777)
        os.fsync(stream.fileno())
    return temporary, path


def _finish(store, batch, journal):
    """Replay only the exact bytes prepared before the first rename."""
    delivery = store.get("delivery", journal["delivery"])
    job = store.get("job", delivery["job_id"])
    allowed = (journal["before"], journal["after"])
    if (
        delivery["batch_path"] != str(batch)
        or delivery["manifest_sha256"] not in allowed
        or job["delivery_manifest_sha256"] not in allowed
        or job["dataset_path"] != str(batch / "lerobot")
    ):
        raise DomainError("交付登记已变更，请核对评分同步记录")
    inventory = {item[0]: item for item in delivery["inventory"]}
    for item in journal["files"]:
        name = item["path"]
        target = confined(batch, name)
        temporary = confined(batch, item["temporary"])
        actual = file_hash(target)
        if actual != item["after"]:
            if actual != item["before"] or file_hash(temporary) != item["after"]:
                raise DomainError("交付文件在评分写回期间发生变化")
            os.replace(temporary, target)
            fsync_dir(target.parent)
        else:
            temporary.unlink(missing_ok=True)
        if name in inventory:
            inventory[name][1:] = _signature(target)
    fsync_dir(batch)
    delivery.setdefault("source_manifest_sha256", journal["before"])
    delivery["manifest_sha256"] = journal["after"]
    job["delivery_manifest_sha256"] = journal["after"]
    store.put("delivery", delivery["id"], delivery)
    store.put("job", job["id"], job)
    rating = journal["rating"]
    store.put("episode_rating", rating["id"], rating)
    apply_rating_rebase(
        store,
        Path(job["dataset_path"]),
        journal.get("rating_rebase"),
        operation_id=journal["id"],
        changed_files=[
            item["path"].removeprefix("lerobot/")
            for item in journal["files"]
            if item["path"].startswith("lerobot/")
        ],
    )
    store.delete("rating_publish", journal["id"])


@contextmanager
def delivery_lock(store, batch, *, dataset_locked=False, recover=True):
    batch = Path(batch)
    dataset_guard = (
        nullcontext()
        if dataset_locked
        else dataset_lock(
            store,
            hashlib.sha256(str((batch / "lerobot").resolve()).encode()).hexdigest(),
            wait=True,
        )
    )
    key = digest(str(batch))
    with dataset_guard, dataset_lock(store, "delivery-" + key, wait=True):
        try:
            journal = store.get("rating_publish", key)
        except DomainError as exc:
            if exc.code != 404:
                raise
        else:
            if not recover:
                raise DomainError("交付评分正在恢复，请稍后刷新", 409)
            _finish(store, batch, journal)
        yield


def writable_delivery(root, shards):
    return os.access(root.parent, os.W_OK) and all(
        os.access(path.parent, os.W_OK) for path in shards
    )


def publish_delivery(settings, store, root, row, shards, updates):
    from .rating_metadata import prepare_ratings

    batch = root.parent
    if not any(
        root.is_relative_to(source["root"]) for source in settings.delivery_sources
    ):
        return False
    if not writable_delivery(root, shards):
        return False
    try:
        job = store.get("job", row["dataset_id"])
    except DomainError as exc:
        if exc.code == 404:
            return False
        raise
    if not (
        job.get("immutable_delivery")
        and job.get("delivery_id")
        and job.get("dataset_path") == str(root)
        and root.name == "lerobot"
    ):
        return False
    key = digest({"delivery_id": job["delivery_id"]})[:32]
    delivery = store.get("delivery", key)
    before = delivery["manifest_sha256"]
    manifest_path = batch / "delivery.json"
    ready_path = batch / "READY"
    manifest = read_json(manifest_path, settings.max_manifest_bytes)
    ready = read_json(ready_path, 4096)
    if (
        delivery["state"] != "REGISTERED"
        or delivery.get("superseded_by_delivery_id")
        or delivery["job_id"] != job["id"]
        or delivery["batch_path"] != str(batch)
        or not (job["delivery_id"] == ready["delivery_id"] == manifest["delivery_id"])
        or not (
            before
            == job["delivery_manifest_sha256"]
            == ready["manifest_sha256"]
            == file_hash(manifest_path)
        )
    ):
        raise DomainError("交付清单或登记信息不一致，无法写入评分")
    ids = manifest["episode_ids"]
    if delivery.get("episode_ids") != ids or any(
        not 0 <= index < len(ids)
        or row["episodes"][str(index)].get("episode_id", ids[index]) != ids[index]
        for index in updates
    ):
        raise DomainError("评分对应的 episode_id 已变化，无法写入评分", 409)
    for index in updates:
        row["episodes"][str(index)]["episode_id"] = ids[index]
    if delivery.get("conflict"):
        raise DomainError("交付登记存在冲突，未写入评分，请先核对交付清单", 409)
    signatures = {item[0]: item[1:] for item in delivery["inventory"]}
    entries = {item["path"]: item for item in manifest["files"]}
    originals = {name: item["sha256"] for name, item in entries.items()}
    originals["delivery.json"] = before
    originals["READY"] = file_hash(ready_path)
    with ExitStack() as cleanup:
        for target in shards:
            name = target.relative_to(batch).as_posix()
            entry = entries.get(name)
            recorded = signatures.get(name)
            if (
                not name.startswith("lerobot/meta/episodes/")
                or not entry
                or recorded is None
                or _signature(target)[:4] != recorded[:4]
                or file_hash(target) != entry["sha256"]
            ):
                raise DomainError("Episode 文件与交付清单不一致，无法写入评分")
        files = prepare_ratings(shards, updates, cleanup, directory=batch)
        for temporary, target in files:
            entry = entries[target.relative_to(batch).as_posix()]
            entry.update(
                size_bytes=temporary.stat().st_size, sha256=file_hash(temporary)
            )
        row["storage"] = "lerobot"
        for index in updates:
            row["episodes"][str(index)]["synced"] = True
        if not files:
            store.put("episode_rating", row["id"], row)
            return True
        rebase_plan = prepare_rating_rebase(store, root)
        ready["manifest_sha256"] = digest(manifest)
        files.append(_stage_json(manifest_path, manifest, cleanup))
        files.append(_stage_json(ready_path, ready, cleanup))
        journal = {
            "id": digest(str(batch)),
            "delivery": key,
            "before": before,
            "after": ready["manifest_sha256"],
            "rating": row,
            "rating_rebase": rebase_plan,
            "files": [
                {
                    "temporary": temp.name,
                    "path": path.relative_to(batch).as_posix(),
                    "before": originals[path.relative_to(batch).as_posix()],
                    "after": file_hash(temp),
                }
                for temp, path in files
            ],
        }
        fsync_dir(batch)
        store.put("rating_publish", journal["id"], journal)
        cleanup.pop_all()
    _finish(store, batch, journal)
    return True
