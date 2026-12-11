"""Receive and verify captures under the root fixed by Orion's SSH key."""

import fcntl
import hashlib
import json
import os
import re
import sys
import tempfile
from pathlib import Path

COMMAND = "grus-capture-archive-v1"
MANIFEST = "archive-manifest.json"
CHUNK_BYTES = 1024 * 1024
MAX_EPISODE_BYTES = 100 * 1024**3


def manifest_bytes(manifest):
    return json.dumps(
        manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def safe_path(path):
    if path.resolve() != path:
        raise ValueError("archive path contains a symlink")
    return path


def read_request(stream, root):
    line = stream.readline(64 * 1024)
    if not line.endswith(b"\n"):
        raise ValueError("invalid archive request")
    request = json.loads(line)
    if request == {"probe": True}:
        return None, None, "probe"
    parts = request["path"].split("/")
    if (
        any(not part or part.startswith(".") or "\\" in part or "\x00" in part for part in parts)
        or not re.fullmatch(r"episode[1-9][0-9]*", parts[-1])
    ):
        raise ValueError("invalid archive path")
    target = safe_path(root.joinpath(*parts))
    operation = request.get("operation", "upload")
    if operation == "upload":
        manifest = request["manifest"]
    elif operation in {"verify", "restore"}:
        stored = safe_path(target / MANIFEST).read_bytes()
        if hashlib.sha256(stored).hexdigest() != request["manifest_hash"]:
            raise ValueError("archive manifest checksum differs")
        manifest = json.loads(stored)
    else:
        raise ValueError("unknown archive operation")
    if manifest["archive_version"] != 1 or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", manifest["session_id"]
    ):
        raise ValueError("invalid archive manifest")
    files = manifest["files"]
    allowed = {parts[-1] + suffix for suffix in (".raw", ".hdf5")}
    names = {item["path"] for item in files}
    if not names or names - allowed or len(names) != len(files):
        raise ValueError("invalid archive file names")
    for item in files:
        if (
            type(item["size_bytes"]) is not int
            or not 0 < item["size_bytes"] <= MAX_EPISODE_BYTES
            or not re.fullmatch(r"[a-f0-9]{64}", item["sha256"])
        ):
            raise ValueError("invalid archive file metadata")
    return target, manifest, operation


def transfer(source, spec, sink=None):
    remaining = spec["size_bytes"]
    checksum = hashlib.sha256()
    while remaining:
        block = source.read(min(remaining, CHUNK_BYTES))
        if not block:
            raise ValueError(f"truncated archive file {spec['path']}")
        checksum.update(block)
        if sink is not None:
            sink.write(block)
        remaining -= len(block)
    if checksum.hexdigest() != spec["sha256"]:
        raise ValueError(f"SHA-256 mismatch for {spec['path']}")


def verify_existing(target, manifest):
    stored = safe_path(target / MANIFEST).read_bytes()
    if stored != manifest_bytes(manifest):
        raise ValueError("existing archive has a different manifest")
    for spec in manifest["files"]:
        path = safe_path(target / spec["path"])
        if not path.is_file() or path.stat().st_size != spec["size_bytes"]:
            raise ValueError(f"invalid archived file {spec['path']}")
        with path.open("rb") as source:
            transfer(source, spec)


def respond(**payload):
    print(json.dumps(payload), flush=True)


def receive(root, stream):
    safe_path(root)
    incoming = safe_path(root / ".incoming")
    target, manifest, operation = read_request(stream, root)
    if operation in {"verify", "restore"}:
        verify_existing(target, manifest)
        respond(state="VERIFIED")
        if operation == "restore":
            for spec in manifest["files"]:
                with safe_path(target / spec["path"]).open("rb") as source:
                    transfer(source, spec, sys.stdout.buffer)
            sys.stdout.buffer.flush()
        return
    incoming.mkdir(mode=0o700, exist_ok=True)
    if target is None:
        with tempfile.TemporaryFile(dir=incoming) as probe:
            probe.write(b"ok")
            probe.flush()
            os.fsync(probe.fileno())
        respond(state="READY", path=str(root))
        return
    if target.exists():
        verify_existing(target, manifest)
        sync_directory(target.parent)
    else:
        with tempfile.TemporaryDirectory(prefix="episode-", dir=incoming) as directory:
            staging = Path(directory)
            respond(state="UPLOAD")
            for spec in manifest["files"]:
                with (staging / spec["path"]).open("xb") as sink:
                    transfer(stream, spec, sink)
                    sink.flush()
                    os.fsync(sink.fileno())
            if stream.read(1):
                raise ValueError("unexpected additional archive bytes")
            with (staging / MANIFEST).open("xb") as output:
                output.write(manifest_bytes(manifest))
                output.flush()
                os.fsync(output.fileno())
            sync_directory(staging)
            with safe_path(incoming / "commit.lock").open("ab") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                safe_path(target)
                target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                if target.exists():
                    verify_existing(target, manifest)
                else:
                    staging.rename(target)
                for parent in target.parents:
                    sync_directory(parent)
                    if parent == root:
                        break
                sync_directory(incoming)
    respond(
        state="COMMITTED",
        path=str(target),
        manifest_hash=hashlib.sha256(manifest_bytes(manifest)).hexdigest(),
    )


if __name__ == "__main__":
    os.umask(0o077)
    if os.environ.get("SSH_ORIGINAL_COMMAND") != COMMAND:
        sys.exit("SSH key only allows capture archive uploads")
    try:
        receive(Path(sys.argv[1]), sys.stdin.buffer)
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        sys.exit(f"Archive rejected: {exc}")
