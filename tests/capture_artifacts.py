"""Build offline artifacts for Server ingest tests, without a Client transfer flow."""

from pathlib import Path

from pipeline.client.adapters.registry import backend_for_record
from pipeline.shared.core import atomic_json, digest, file_hash


def package_capture(service, cid):
    row = service.store.get("capture", cid)
    assert row["state"] == "SAVED"
    raw = Path(row["raw_root"])
    backend = backend_for_record(row)
    package = raw.parent / backend.filename
    metadata = {
        "session_id": cid,
        "robot_id": row["robot_id"],
        "project_id": row["project_id"],
        "instruction": row["instruction"],
        "dataset_name": row["dataset_name"],
        "started_at": row["started_at"],
        "stopped_at": row.get("stopped_at"),
        "capture_mode": row["mode"],
        "profile_hash": row["profile_hash"],
    }
    stats = backend.package(raw, package, row["profile"], metadata=metadata)
    manifest = {
        **metadata,
        "manifest_version": 1,
        "raw_format": backend.raw_format,
        "control_mode": "teleoperation",
        "profile": row["profile"],
        "complete": True,
        "files": [{"path": backend.filename, "size_bytes": stats["size_bytes"],
                   "sha256": file_hash(package)}],
    }
    atomic_json(raw.parent / "manifest.json", manifest)
    return {**row, "package_path": str(package), "manifest_hash": digest(manifest)}
