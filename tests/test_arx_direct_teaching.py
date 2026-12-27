import copy
import hashlib
import io
import json
import stat
import subprocess
from pathlib import Path

import h5py
import numpy as np
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from pipeline.server import conversion_trim, stationary_trim
from pipeline.server.app import create_app
from pipeline.server.episode_prepare import _snapshot_input, prepare_episode
from pipeline.server.ingest import IngestService
from pipeline.server.providers.arx_direct_teaching import (
    CAMERAS,
    RAW_FORMAT,
    RAW_SCHEMA,
    SOURCES,
    ARXDirectTeachingProvider,
    capture_contract_hash,
)
from pipeline.shared.core import DomainError, digest


@pytest.fixture
def profile():
    value = json.loads(Path("configs/arx-x5-direct-teaching-v1.json").read_text())
    value["minimum_frames"] = 2
    return value


def write_capture(path, profile, *, gap=False, gap_seconds=1.0):
    n = 4
    times = np.arange(n, dtype=np.float64) / 30
    if gap:
        times[2:] += gap_seconds
    exact = 1793070494000000000 + np.round(times * 1e9).astype(np.int64)
    metadata = dict(
        session_id="arx-test-session",
        robot_id="arx-x5-001",
        project_id="teleop",
        dataset_name="test-arx",
        task_name="test",
        collector_name="tester",
        instruction="",
        profile_hash=digest(profile),
        schema=RAW_SCHEMA,
        raw_format=RAW_FORMAT,
    )
    with h5py.File(path, "w") as h:
        h.attrs.update(
            schema=RAW_SCHEMA,
            raw_format=RAW_FORMAT,
            complete=True,
            profile_hash=digest(profile),
            capture_contract_hash=capture_contract_hash(profile),
            fps=30,
            frame_count=n,
            session_id=metadata["session_id"],
            recording_mode="raw_first",
            alignment_clock="source",
        )
        values = np.arange(n * 14, dtype=np.float32).reshape(n, 14) / 100
        for key in (
            "observations/qpos",
            "observations/qvel",
            "observations/effort",
            "observations/eef",
            "action",
            "action_eef",
        ):
            h.create_dataset(key, data=values)
        h.create_dataset("timestamps/monotonic", data=times + 1000)
        h.create_dataset("timestamps/reference_source_ns", data=exact)
        source = np.repeat(exact[:, None], 5, axis=1)
        h.create_dataset("timestamps/source_ns", data=source)
        h.create_dataset("timestamps/received_monotonic_ns", data=source)
        h.create_dataset(
            "source_sample_id", data=np.repeat(np.arange(1, n + 1)[:, None], 5, axis=1)
        )
        for i, name in enumerate(SOURCES):
            h.create_dataset(
                f"timestamps/source/{name}", data=source[:, i].astype(np.float64) / 1e9
            )
        for name in CAMERAS:
            ds = h.create_dataset(
                f"observations/images/{name}",
                shape=(n,),
                dtype=h5py.vlen_dtype(np.dtype("uint8")),
            )
            for index in range(n):
                payload = io.BytesIO()
                Image.new("RGB", (32, 24), (index * 50, 40, 60)).save(
                    payload, format="JPEG"
                )
                ds[index] = np.frombuffer(payload.getvalue(), dtype=np.uint8)
        h.create_dataset(
            "metadata", data=json.dumps(metadata), dtype=h5py.string_dtype()
        )
    return metadata


def manifest(path, profile, metadata):
    return {
        **metadata,
        "manifest_version": 1,
        "complete": True,
        "control_mode": "teleoperation",
        "capture_mode": "ros2",
        "profile": profile,
        "files": [
            {
                "path": "episode.hdf5",
                "size_bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        ],
    }


def write_sequence_capture(
    path,
    profile,
    *,
    times,
    state,
    skew_offsets_ns=None,
    fps=30,
):
    """Write a raw ARX capture with explicit timestamps and motion signal."""

    times = np.asarray(times, dtype=np.float64)
    n = len(times)
    state = np.asarray(state, dtype=np.float32).reshape(n, 14)
    exact = 1793070494000000000 + np.round(times * 1e9).astype(np.int64)
    source = np.repeat(exact[:, None], 5, axis=1)
    if skew_offsets_ns is not None:
        offsets = np.asarray(skew_offsets_ns, dtype=np.int64)
        source = source.copy()
        source[:, 4] += offsets
    metadata = dict(
        session_id="arx-test-session",
        robot_id="arx-x5-001",
        project_id="teleop",
        dataset_name="test-arx",
        task_name="test",
        collector_name="tester",
        instruction="",
        profile_hash=digest(profile),
        schema=RAW_SCHEMA,
        raw_format=RAW_FORMAT,
    )
    with h5py.File(path, "w") as h:
        h.attrs.update(
            schema=RAW_SCHEMA,
            raw_format=RAW_FORMAT,
            complete=True,
            profile_hash=digest(profile),
            capture_contract_hash=capture_contract_hash(profile),
            fps=fps,
            frame_count=n,
            session_id=metadata["session_id"],
            recording_mode="raw_first",
            alignment_clock="source",
        )
        for key in (
            "observations/qpos",
            "observations/qvel",
            "observations/effort",
            "observations/eef",
            "action",
            "action_eef",
        ):
            h.create_dataset(key, data=state)
        h.create_dataset("timestamps/monotonic", data=times + 1000)
        h.create_dataset("timestamps/reference_source_ns", data=exact)
        h.create_dataset("timestamps/source_ns", data=source)
        h.create_dataset("timestamps/received_monotonic_ns", data=source)
        h.create_dataset(
            "source_sample_id",
            data=np.repeat(np.arange(1, n + 1)[:, None], 5, axis=1),
        )
        for i, name in enumerate(SOURCES):
            h.create_dataset(
                f"timestamps/source/{name}",
                data=source[:, i].astype(np.float64) / 1e9,
            )
        for name in CAMERAS:
            ds = h.create_dataset(
                f"observations/images/{name}",
                shape=(n,),
                dtype=h5py.vlen_dtype(np.dtype("uint8")),
            )
            for index in range(n):
                payload = io.BytesIO()
                Image.new(
                    "RGB", (32, 24), (index * 3 % 255, 40, 60)
                ).save(payload, format="JPEG")
                ds[index] = np.frombuffer(payload.getvalue(), dtype=np.uint8)
        h.create_dataset(
            "metadata", data=json.dumps(metadata), dtype=h5py.string_dtype()
        )
    return metadata


def server(settings_factory, monkeypatch, profile):
    token = "arx-test-" + "a" * 32
    monkeypatch.setenv("ARX_TEST_TOKEN", token)
    settings = settings_factory(
        "server",
        profiles={
            "arx_test": {
                "provider": "arx_direct_teaching",
                "profile": profile,
                "raw_formats": [RAW_FORMAT],
            }
        },
        default_profile="arx_test",
        devices=[
            {
                "robot_id": "arx-x5-001",
                "project_id": "teleop",
                "token_env": "ARX_TEST_TOKEN",
                "runtime_id": "arx_test",
                "targets": ["default"],
            }
        ],
    )
    return settings, {"Authorization": "Bearer " + token}


def test_http_resume_commit_and_persistence(
    settings_factory, monkeypatch, tmp_path, profile
):
    path = tmp_path / "episode.hdf5"
    metadata = write_capture(path, profile)
    m = manifest(path, profile, metadata)
    data = path.read_bytes()
    settings, headers = server(settings_factory, monkeypatch, profile)
    with TestClient(create_app(settings, background=False)) as http:
        response = http.post(
            "/device/uploads",
            headers=headers,
            json={"manifest": m, "target": "default"},
        )
        assert response.status_code == 201, response.text
        uid = response.json()["id"]
        chunk = data[:100]
        response = http.put(
            f"/device/uploads/{uid}/files/0?offset=0",
            content=chunk,
            headers={**headers, "X-Chunk-SHA256": hashlib.sha256(chunk).hexdigest()},
        )
        assert response.status_code == 200
        assert (
            http.post(f"/device/uploads/{uid}/complete", headers=headers).status_code
            == 422
        )
    app = create_app(settings, background=False)
    with TestClient(app) as http:
        assert http.get(f"/device/uploads/{uid}", headers=headers).json()[
            "offsets"
        ] == [100]
        chunk = data[100:]
        assert (
            http.put(
                f"/device/uploads/{uid}/files/0?offset=100",
                content=chunk,
                headers={
                    **headers,
                    "X-Chunk-SHA256": hashlib.sha256(chunk).hexdigest(),
                },
            ).status_code
            == 200
        )
        response = http.post(f"/device/uploads/{uid}/complete", headers=headers)
        assert response.status_code == 200, response.text
        receipt = response.json()
        assert receipt["state"] == "COMMITTED"
        assert receipt["manifest_hash"] == digest(m)
        assert receipt["runtime_id"] == "arx_test"
        assert receipt["robot_id"] == "arx-x5-001"
        assert "image_validation_v1" not in receipt
        assert Path(receipt["raw_path"], "episode.hdf5").read_bytes() == data
        stored = app.state.ingest.store.get("upload", uid)
        evidence = stored["image_validation_v1"]
        assert evidence["version"] == 1
        assert evidence["provider"] == "arx_direct_teaching"
        assert set(evidence["cameras"]) == set(CAMERAS)
        assert evidence["upload_id"] == uid
        assert evidence["manifest_hash"] == stored["manifest_hash"]
        assert "image_validation_v1" not in http.get(
            f"/device/uploads/{uid}", headers=headers
        ).json()
        assert (
            http.post(f"/device/uploads/{uid}/complete", headers=headers).json()
            == receipt
        )
        assert (
            app.state.ingest.store.get("upload", uid)["image_validation_v1"]
            == evidence
        )
        rows = http.get(
            "/api/uploads", headers={"Authorization": "Bearer " + settings.token}
        ).json()
        assert any(row["id"] == uid and not row["conversion_blockers"] for row in rows)
        assert all("image_validation_v1" not in row for row in rows)
    restarted = create_app(settings, background=False)
    with TestClient(restarted) as http:
        assert (
            restarted.state.ingest.store.get("upload", uid)["image_validation_v1"]
            == evidence
        )
        assert "image_validation_v1" not in http.post(
            f"/device/uploads/{uid}/complete", headers=headers
        ).json()


def test_committing_recovery_revalidates_image_evidence(
    settings_factory, monkeypatch, tmp_path, profile
):
    settings, _ = server(settings_factory, monkeypatch, profile)
    ingest, stored, manifest_doc = _commit_capture(
        settings, tmp_path / "raw/episode.hdf5", profile
    )
    expected = copy.deepcopy(stored["image_validation_v1"])
    row = ingest.store.get("upload", stored["id"])
    row["state"] = "COMMITTING"
    row["image_validation_v1"] = {"version": 1, "forged": True}
    ingest.store.put("upload", row["id"], row)

    IngestService(settings, store=ingest.store).reconcile()

    recovered = ingest.store.get("upload", stored["id"])
    assert recovered["state"] == "COMMITTED"
    assert recovered["image_validation_v1"] == expected


def test_trusted_import_accepts_original_episode_basenames(
    settings_factory, monkeypatch, tmp_path, profile
):
    path = tmp_path / "episode1.hdf5"
    write_capture(path, profile)
    with h5py.File(path, "r+") as handle:
        handle.attrs["capture_contract_hash"] = "legacy-client-contract"
        del handle["metadata"]
    settings, _ = server(settings_factory, monkeypatch, profile)
    settings.import_roots = [tmp_path]
    app = create_app(settings, background=False)
    admin = {"Authorization": "Bearer " + settings.token}
    with TestClient(app) as http:
        response = http.post(
            "/api/imports",
            headers=admin,
            json={"path": str(tmp_path), "runtime_id": "arx_test"},
        )
        assert response.status_code == 201, response.text
        result = response.json()
        assert result["episode_count"] == 1
        assert result["provider"] == "arx_direct_teaching"
        rows = http.get("/api/uploads", headers=admin).json()
        imported = next(
            row for row in rows if row["collection_id"] == result["collection_id"]
        )
        assert app.state.ingest.manifest(imported)["raw_format"] == RAW_FORMAT
        assert imported["state"] == "COMMITTED"
        report = ARXDirectTeachingProvider().prepare(
            path, tmp_path / "aligned", profile
        )
        assert report["capture_contract_match"] is False


@pytest.mark.parametrize(
    "change", ["robot", "format", "hash", "filename", "multiple", "token"]
)
def test_upload_binding_rejections(
    settings_factory, monkeypatch, tmp_path, profile, change
):
    path = tmp_path / "episode.hdf5"
    metadata = write_capture(path, profile)
    m = manifest(path, profile, metadata)
    settings, headers = server(settings_factory, monkeypatch, profile)
    if change == "robot":
        m["robot_id"] = "agx-001"
    elif change == "format":
        m["raw_format"] = "aloha_hdf5_episodes_v1"
    elif change == "hash":
        m["profile"] = {**profile, "notes": "changed"}
        m["profile_hash"] = digest(m["profile"])
    elif change == "filename":
        m["files"][0]["path"] = "episode0/episode.hdf5"
    elif change == "multiple":
        m["files"].append(copy.deepcopy(m["files"][0]))
    else:
        headers = {"Authorization": "Bearer invalid"}
    with TestClient(create_app(settings, background=False)) as http:
        assert http.post(
            "/device/uploads",
            headers=headers,
            json={"manifest": m, "target": "default"},
        ).status_code in {400, 401, 403, 422}


@pytest.mark.parametrize(
    "corruption",
    [
        "schema",
        "complete",
        "profile_hash",
        "capture_contract_hash",
        "action",
        "link",
        "metadata",
        "late_jpeg",
        "timestamps",
    ],
)
def test_invalid_raw_cannot_commit(
    settings_factory, monkeypatch, tmp_path, profile, corruption
):
    path = tmp_path / "episode.hdf5"
    metadata = write_capture(path, profile)
    with h5py.File(path, "r+") as h:
        if corruption in {"schema", "profile_hash", "capture_contract_hash"}:
            h.attrs[corruption] = "bad"
        elif corruption == "complete":
            h.attrs["complete"] = False
        elif corruption == "action":
            h["action"][1, 0] = 99
        elif corruption == "link":
            h["external"] = h5py.ExternalLink("/etc/passwd", "/")
        elif corruption == "metadata":
            changed = {**metadata, "robot_id": "other"}
            h["metadata"][()] = json.dumps(changed)
        elif corruption == "late_jpeg":
            h["observations/images/head"][3] = np.frombuffer(
                b"invalid JPEG", dtype=np.uint8
            )
        else:
            h["timestamps/reference_source_ns"][2] = 1
    m = manifest(path, profile, metadata)
    data = path.read_bytes()
    settings, headers = server(settings_factory, monkeypatch, profile)
    with TestClient(create_app(settings, background=False)) as http:
        response = http.post(
            "/device/uploads",
            headers=headers,
            json={"manifest": m, "target": "default"},
        )
        uid = response.json()["id"]
        assert (
            http.put(
                f"/device/uploads/{uid}/files/0?offset=0",
                content=data,
                headers={**headers, "X-Chunk-SHA256": hashlib.sha256(data).hexdigest()},
            ).status_code
            == 200
        )
        assert (
            http.post(f"/device/uploads/{uid}/complete", headers=headers).status_code
            == 422
        )
        assert (
            http.get(f"/device/uploads/{uid}", headers=headers).json()["state"]
            == "UPLOADING"
        )


def test_alignment_preserves_source_and_does_not_approve(profile, tmp_path):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile)
    original = path.read_bytes()
    provider = ARXDirectTeachingProvider()
    report = provider.prepare(path, tmp_path / "aligned", profile)
    json.dumps(report)
    assert report["frames"] == 4
    assert report["alignment_clock"] == "source"
    assert path.read_bytes() == original
    with h5py.File(report["aligned_path"], "r") as h:
        np.testing.assert_allclose(h["timestamp"][:], np.arange(4) / 30)
        np.testing.assert_array_equal(h["source_frame_index"][:], np.arange(4))
        np.testing.assert_array_equal(h["action"][:], h["observation.state"][:])
    assert provider.profile_blockers(profile) == []
    unapproved = {
        **profile,
        "semantics_approved": False,
        "clock_verified": False,
    }
    assert {b["field"] for b in provider.profile_blockers(unapproved)} == {
        "semantics_approved",
        "clock_verified",
    }


def test_server_conversion_config_does_not_change_capture_contract(profile, tmp_path):
    changed = copy.deepcopy(profile)
    changed["conversion"]["gripper_closure"]["default_increase_percent"] = 15
    changed["max_capture_gap_ms"] = 500
    assert capture_contract_hash(changed) == capture_contract_hash(profile)
    provider = ARXDirectTeachingProvider()
    assert provider.conversion_capabilities(profile)["gripper_closure"] == {
        "correction": "additive_shift_v1",
        "minimum_increase_percent": 0,
        "maximum_increase_percent": 100,
        "default_increase_percent": 10,
        "algorithm": "closing_hold_plateaus_v4",
        "calibration_id": "arx_x5_nominal_motor_travel_v1",
        "percentage_definition": "nominal_motor_travel",
    }
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile)
    report = provider.prepare(
        path,
        tmp_path / "adjusted",
        profile,
        options={"gripper_closure": {"increase_percent": 10}},
    )
    assert "gripper_closure" in report["action_corrections"]


def test_long_capture_gaps_are_not_filled(profile, tmp_path):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile, gap=True)
    with pytest.raises(DomainError, match="间隙"):
        ARXDirectTeachingProvider().prepare(path, tmp_path / "aligned", profile)


def test_sensor_skew_is_reported_without_rejecting_aligned_capture(profile, tmp_path):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile)
    with h5py.File(path, "r+") as handle:
        source = np.asarray(handle["timestamps/source_ns"]).copy()
        source[:, 4] += 100_000_000
        handle["timestamps/source_ns"][:] = source
        handle["timestamps/source/right_arm"][:] = source[:, 4].astype(np.float64) / 1e9
    provider = ARXDirectTeachingProvider()
    report = provider.prepare(path, tmp_path / "aligned", profile)
    json.dumps(report)
    assert report["sensor_skew_exceeded"] is True
    assert report["quality_warnings"]
    quality = provider.quality(Path(report["aligned_path"]), profile)
    assert quality["status"] == "WARN"
    assert quality["max_sensor_skew_ms"] > profile["max_sensor_skew_ms"]


def test_bounded_capture_gap_is_repeated_with_warning(profile, tmp_path):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile, gap=True, gap_seconds=0.06)
    provider = ARXDirectTeachingProvider()
    report = provider.prepare(path, tmp_path / "aligned", profile)
    json.dumps(report)
    assert report["capture_gap_exceeded"] is True
    assert report["max_capture_gap_ms"] > 2 * profile["max_frame_skew_ms"]
    assert report["quality_warnings"]
    assert provider.quality(Path(report["aligned_path"]), profile)["status"] == "WARN"


def test_resampling_uses_source_clock_instead_of_row_numbers(profile, tmp_path):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile)
    with h5py.File(path, "r+") as h:
        reference = 1793070494000000000 + np.array([0, 10000000, 34000000, 67000000])
        source = np.repeat(reference[:, None], 5, axis=1)
        h["timestamps/reference_source_ns"][:] = reference
        h["timestamps/source_ns"][:] = source
        h["timestamps/received_monotonic_ns"][:] = source
        for i, name in enumerate(SOURCES):
            h[f"timestamps/source/{name}"][:] = source[:, i].astype(np.float64) / 1e9
    report = ARXDirectTeachingProvider().prepare(path, tmp_path / "aligned", profile)
    assert report["source_frames"] == 4
    assert report["frames"] == 3
    with h5py.File(report["aligned_path"], "r") as h:
        np.testing.assert_array_equal(h["source_frame_index"][:], [0, 2, 3])


@pytest.mark.parametrize("version", ["v2.1", "v3.0"])
def test_letools_mapping(profile, tmp_path, version):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile)
    provider = ARXDirectTeachingProvider()
    source = tmp_path / "aligned"
    provider.prepare(path, source / "episode0", profile)
    args = provider.conversion_args(
        executable="letools",
        source=source,
        destination=tmp_path / "dataset",
        profile=profile,
        job={"instruction": "test", "target_format": version},
    )
    assert args[args.index("--to") + 1] == version
    preset = json.loads(Path(args[args.index("--preset") + 1]).read_text())
    assert preset["mapping"]["robot_type"] == "ARX_X5"
    assert len(preset["mapping"]["numeric_fields"][0]["names"]) == 14
    assert len(preset["mapping"]["video_fields"]) == 3


def test_conversion_args_pass_parallelism_from_job(profile, tmp_path):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile)
    provider = ARXDirectTeachingProvider()
    source = tmp_path / "aligned"
    provider.prepare(path, source / "episode0", profile)
    args = provider.conversion_args(
        executable="letools",
        source=source,
        destination=tmp_path / "dataset",
        profile=profile,
        job={
            "instruction": "test",
            "target_format": "v3.0",
            "convert_workers": 8,
            "video_workers": 16,
            "video_codec_threads": 2,
        },
    )
    assert args[args.index("--workers") + 1] == "8"
    assert args[args.index("--video-workers") + 1] == "16"
    assert args[args.index("--video-codec-threads") + 1] == "2"
    default = provider.conversion_args(
        executable="letools",
        source=source,
        destination=tmp_path / "dataset2",
        profile=profile,
        job={"instruction": "test", "target_format": "v3.0"},
    )
    assert default[default.index("--video-codec-threads") + 1] == "1"


@pytest.mark.parametrize("version", ["v2.1", "v3.0"])
def test_real_letools_conversion(profile, tmp_path, version, letools_binary):
    path = tmp_path / "episode.hdf5"
    write_capture(path, profile)
    provider = ARXDirectTeachingProvider()
    source, destination = tmp_path / "aligned", tmp_path / "dataset"
    provider.prepare(path, source / "episode0", profile)
    args = provider.conversion_args(
        executable=letools_binary,
        source=source,
        destination=destination,
        profile=profile,
        job={"instruction": "test", "target_format": version},
    )
    result = subprocess.run(args, capture_output=True, text=True, timeout=180)
    assert result.returncode == 0, (result.stdout + result.stderr)[-3000:]
    provider.patch_dataset_info(destination, profile)
    info = json.loads((destination / "meta/info.json").read_text())
    assert info["total_episodes"] == 1
    assert info["total_frames"] == 4
    assert info["codebase_version"] == version
    assert info["robot_type"] == "ARX_X5"
    assert info["features"]["action"]["names"] == profile["joint_names"]
    assert len(list(destination.rglob("*.mp4"))) == 3


def _trim_sequence_values(count=70):
    state = np.zeros((count, 14), dtype=np.float32)
    moving = np.cumsum(np.full(40, 0.05, dtype=np.float32))
    state[10:50, 0] = moving
    state[50:, 0] = moving[-1]
    return state


def _trim_capture(profile, path, *, skew_offsets=None):
    times = np.arange(70, dtype=np.float64) / 30
    write_sequence_capture(
        path,
        profile,
        times=times,
        state=_trim_sequence_values(),
        skew_offsets_ns=skew_offsets,
        fps=30,
    )
    raw_dir = path.parent
    return raw_dir


def _stationary_conversion_policy():
    features = {
        "observation.state": {
            "dtype": "float32",
            "shape": [14],
            "units": ["rad"] * 14,
        }
    }
    normalized = stationary_trim.normalize_policy(
        {
            "feature": "observation.state",
            "candidate_features": ["observation.state"],
            "default_threshold": 0.02,
            "min_idle_seconds": 0.2,
            "min_active_seconds": 0.1,
            "padding_before_seconds": 0.0,
            "padding_after_seconds": 0.0,
            "remove_fully_static": False,
        }
    )
    resolved = stationary_trim.resolve_policy(normalized, features, 30)
    return json.loads(json.dumps(resolved))


def _trim_execution():
    return {
        "version": 1,
        "mode": conversion_trim.MODE_STATIONARY,
        "policy": _stationary_conversion_policy(),
        "target_format": "v3.0",
        "provider": "arx_direct_teaching",
        "provider_version": 1,
        "signal_version": 1,
    }


def _source_from_upload(stored, manifest_doc, index=0):
    return {
        "index": index,
        "raw_path": stored["raw_path"],
        "files": manifest_doc["files"],
        "digest": digest(manifest_doc["files"]),
        "upload_id": stored["id"],
        "manifest_hash": stored["manifest_hash"],
        "capture_profile_hash": manifest_doc["profile_hash"],
        "image_validation": stored["image_validation_v1"],
    }


def _evidence_context(stored, manifest_doc, profile, *, evidence=None, index=0):
    return {
        "source_episode_index": index,
        "source_digest": digest(manifest_doc["files"]),
        "upload_id": stored["id"],
        "manifest_hash": stored["manifest_hash"],
        "capture_profile_hash": manifest_doc["profile_hash"],
        "runtime_profile_hash": digest(profile),
        "image_validation": (
            evidence
            if evidence is not None
            else stored["image_validation_v1"]
        ),
        "target_format": "v3.0",
    }


def _commit_capture(settings, path, profile, *, sequence=False):
    from pipeline.server.providers import RuntimeCatalog

    path.parent.mkdir(parents=True, exist_ok=True)
    if sequence:
        metadata = write_sequence_capture(
            path,
            profile,
            times=np.arange(70, dtype=np.float64) / 30,
            state=_trim_sequence_values(),
            fps=30,
        )
    else:
        metadata = write_capture(path, profile)
    manifest_doc = manifest(path, profile, metadata)
    data = path.read_bytes()
    runtime = RuntimeCatalog(settings).get("arx_test")
    ingest = IngestService(settings)
    row = ingest.create(
        manifest_doc,
        "default",
        "",
        identity={
            "robot_id": manifest_doc["robot_id"],
            "project_id": manifest_doc["project_id"],
        },
        runtime=runtime,
    )
    ingest.chunk(
        row["id"], 0, 0, hashlib.sha256(data).hexdigest(), data
    )
    ingest.complete(row["id"])
    return (
        ingest,
        ingest.store.get("upload", row["id"]),
        manifest_doc,
    )


def test_prepare_for_conversion_trims_before_encode_and_matches_legacy(
    profile, tmp_path
):
    offsets = np.zeros(70, dtype=np.int64)
    offsets[50:60] = 5_000_000
    offsets[60:] = 40_000_000
    path = tmp_path / "raw/episode.hdf5"
    path.parent.mkdir()
    raw_dir = _trim_capture(profile, path, skew_offsets=offsets)
    provider = ARXDirectTeachingProvider()
    legacy = provider.prepare(path, tmp_path / "legacy", profile)
    assert legacy["frames"] == 70 and legacy["output_frames"] == 70

    source_files = [
        {
            "path": "episode.hdf5",
            "size_bytes": path.stat().st_size,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
    ]
    context = {
        "source_episode_index": 0,
        "source_digest": digest(source_files),
        "target_format": "v3.0",
        "trim_execution": _trim_execution(),
    }
    report = provider.prepare_for_conversion(
        raw_dir, tmp_path / "new", profile, options=None, context=context
    )
    metrics = provider.pop_prepare_metrics()
    assert metrics["image_validation_reused"] is False
    assert metrics["image_decoded_frames"] == 70 * len(CAMERAS)
    assert report["frames"] == 70
    assert report["output_frames"] == 40
    assert report["frame_plan"]["source_episode_index"] == 0
    assert report["frame_plan"]["ranges"] == [[10, 50]]
    assert report["max_sensor_skew_ms"] >= 40
    json.dumps(report)

    quality = provider.quality(Path(report["aligned_path"]), profile)
    # The retained frames have no skew at all; the full-length warning still
    # belongs to this episode and must not be replaced by the trimmed maximum.
    assert quality["status"] == "WARN"
    assert quality["max_sensor_skew_ms"] > profile["max_sensor_skew_ms"]

    with h5py.File(legacy["aligned_path"], "r") as old, h5py.File(
        report["aligned_path"], "r"
    ) as new:
        assert set(old.keys()) == set(new.keys())
        for key in old.keys():
            assert len(new[key]) == 40, key
        assert old["observation.state"].dtype == new["observation.state"].dtype
        assert old["action"].dtype == new["action"].dtype
        np.testing.assert_array_equal(
            new["observation.state"][:], old["observation.state"][10:50]
        )
        np.testing.assert_array_equal(new["action"][:], old["action"][10:50])
        np.testing.assert_array_equal(
            new["source_frame_index"][:], old["source_frame_index"][10:50]
        )
        np.testing.assert_allclose(
            new["timestamp"][:], np.arange(40, dtype=np.float64) / 30
        )
        for name in CAMERAS:
            key = f"observation.images.{name}"
            for index in (0, 17, 39):
                assert np.array_equal(
                    np.asarray(new[key][index]),
                    np.asarray(old[key][10 + index]),
                )


def test_write_aligned_maps_repeated_indices_and_reference_skew(profile, tmp_path):
    times = np.asarray([0, 1.5, 2.7, 3.0, 4.0, 4.2, 5.6]) / 30
    state = np.zeros((7, 14), dtype=np.float32)
    state[:, 0] = np.asarray([0.0, 0.1, 0.15, 0.2, 0.4, 0.45, 0.6])
    path = tmp_path / "episode.hdf5"
    write_sequence_capture(path, profile, times=times, state=state, fps=30)
    provider = ARXDirectTeachingProvider()
    capture = provider._align_capture_with_profile(path, profile, None)
    assert capture["count"] == 6
    assert capture["indices"].tolist() == [0, 1, 1, 3, 4, 6]

    keep = [1, 2, 4, 5]
    aligned = tmp_path / "aligned.hdf5"
    provider._write_aligned(aligned, capture, profile, keep=keep)
    selected = np.asarray([1, 1, 4, 6])
    with h5py.File(aligned, "r") as output:
        np.testing.assert_array_equal(
            output["observation.state"][:, 0],
            state[selected, 0],
        )
        np.testing.assert_array_equal(
            output["source_frame_index"][:], selected
        )
        np.testing.assert_allclose(
            output["timestamp"][:], np.arange(4, dtype=np.float64) / 30
        )
        np.testing.assert_allclose(
            output["source_frame_skew_ms"][:],
            capture["frame_skew"][keep],
        )
        np.testing.assert_allclose(
            output["source_sensor_skew_ms"][:],
            capture["sensor_skew_ms"][keep],
        )
        assert len(output["action"]) == len(output["timestamp"]) == 4
        assert len(output["observation.images.head"]) == 4
        assert len(output["rollout_result"]) == 4
        if "is_success" in output:
            assert len(output["is_success"]) == 4
            assert bool(output["is_success"][0]) is bool(capture["is_success"])

    report = provider._prepare_result(capture, aligned, keep=keep)
    assert report["frames"] == 6 and report["output_frames"] == 4
    assert report["max_frame_skew_ms"] == float(capture["frame_skew"].max())
    assert provider.quality(aligned, profile)["status"] in {"PASS", "WARN"}
    for bad_keep in ([2, 1], [0, 6], [0, 0]):
        with pytest.raises(DomainError):
            provider._write_aligned(
                tmp_path / "bad.hdf5", capture, profile, keep=bad_keep
            )


def test_image_evidence_is_server_private_and_reused(
    settings_factory, monkeypatch, tmp_path, profile
):
    from pipeline.server.ingest import public_upload

    settings, _ = server(settings_factory, monkeypatch, profile)
    path = tmp_path / "raw/episode.hdf5"
    path.parent.mkdir()
    metadata = write_capture(path, profile)
    m = manifest(path, profile, metadata)
    m["image_validation_v1"] = {
        "version": 999,
        "provider": "client-forged",
        "cameras": {},
    }
    data = path.read_bytes()
    from pipeline.server.providers import RuntimeCatalog

    runtime = RuntimeCatalog(settings).get("arx_test")
    ingest = IngestService(settings)
    row = ingest.create(
        m,
        "default",
        "",
        identity={"robot_id": m["robot_id"], "project_id": m["project_id"]},
        runtime=runtime,
    )
    ingest.chunk(row["id"], 0, 0, hashlib.sha256(data).hexdigest(), data)
    receipt = public_upload(ingest.complete(row["id"]))
    uid = row["id"]
    assert "image_validation_v1" not in receipt
    stored = ingest.store.get("upload", uid)
    evidence = stored["image_validation_v1"]
    assert evidence["version"] == 1
    assert evidence["provider"] == "arx_direct_teaching"
    assert set(evidence["cameras"]) == set(CAMERAS)
    assert all(
        camera["frames"] == 4
        and camera["width"] == 32
        and camera["height"] == 24
        for camera in evidence["cameras"].values()
    )
    assert evidence["upload_id"] == uid
    assert evidence["manifest_hash"] == stored["manifest_hash"]
    assert evidence["files"] == [
        {
            "path": "episode.hdf5",
            "size_bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        }
    ]
    assert evidence["decoder"] == provider_decoder_versions()
    assert "image_validation_v1" not in public_upload(stored)
    assert stored["image_validation_v1"] == evidence
    first_evidence = json.dumps(evidence, sort_keys=True)
    assert public_upload(ingest.complete(uid)) == receipt
    assert (
        json.dumps(
            ingest.store.get("upload", uid)["image_validation_v1"],
            sort_keys=True,
        )
        == first_evidence
    )
    assert ingest.store.get("upload", uid)["image_validation_v1"] == evidence

    source = _source_from_upload(stored, m)
    work = tmp_path / "work"
    work.mkdir()
    provider = ARXDirectTeachingProvider()
    prepared = prepare_episode(
        source,
        work,
        provider,
        profile,
        {},
        False,
        context={"target_format": "v3.0"},
    )
    assert prepared["passed"] is True
    assert prepared["frame_plan"] is None
    assert prepared["report"]["frames"] == 4
    assert prepared["metrics"]["source_snapshot_bytes"] == len(data)
    assert prepared["metrics"]["source_snapshot_seconds"] > 0
    assert prepared["metrics"]["provider"]["image_validation_reused"] is True
    assert prepared["metrics"]["provider"]["image_decoded_frames"] == 0
    assert not (work / "sources/0/input").exists()

    context = _evidence_context(stored, m, profile)
    direct = ARXDirectTeachingProvider()
    report = direct.prepare_for_conversion(
        Path(stored["raw_path"]),
        tmp_path / "direct",
        profile,
        options=None,
        context=context,
    )
    direct_metrics = direct.pop_prepare_metrics()
    assert direct_metrics["image_validation_reused"] is True
    assert direct_metrics["image_decoded_frames"] == 0
    assert report["output_frames"] == 4

    without = dict(context, image_validation=None)
    full = ARXDirectTeachingProvider()
    full_report = full.prepare_for_conversion(
        Path(stored["raw_path"]),
        tmp_path / "full",
        profile,
        options=None,
        context=without,
    )
    full_metrics = full.pop_prepare_metrics()
    assert full_metrics["image_validation_reused"] is False
    assert full_metrics["image_decoded_frames"] == 4 * len(CAMERAS)
    assert {
        key: value for key, value in report.items() if key != "aligned_path"
    } == {
        key: value for key, value in full_report.items() if key != "aligned_path"
    }


def provider_decoder_versions():
    import PIL

    return {"h5py": h5py.__version__, "numpy": np.__version__, "pillow": PIL.__version__}


@pytest.mark.parametrize(
    "mutation",
    [
        "version",
        "rules_version",
        "decoder",
        "provider",
        "upload_id",
        "manifest_hash",
        "capture_profile_hash",
        "runtime_profile_hash",
        "files",
        "missing_camera",
        "context_runtime_profile",
        "context_source_digest",
    ],
)
def test_image_evidence_rejections_force_full_decode(
    settings_factory, monkeypatch, tmp_path, profile, mutation
):
    settings, _ = server(settings_factory, monkeypatch, profile)
    path = tmp_path / "raw/episode.hdf5"
    path.parent.mkdir()
    metadata = write_capture(path, profile)
    m = manifest(path, profile, metadata)
    data = path.read_bytes()
    from pipeline.server.providers import RuntimeCatalog

    runtime = RuntimeCatalog(settings).get("arx_test")
    ingest = IngestService(settings)
    row = ingest.create(
        m,
        "default",
        "",
        identity={"robot_id": m["robot_id"], "project_id": m["project_id"]},
        runtime=runtime,
    )
    ingest.chunk(row["id"], 0, 0, hashlib.sha256(data).hexdigest(), data)
    ingest.complete(row["id"])
    stored = ingest.store.get("upload", row["id"])
    evidence = copy.deepcopy(stored["image_validation_v1"])
    context = _evidence_context(stored, m, profile, evidence=evidence)
    if mutation == "version":
        evidence["version"] = 2
    elif mutation == "rules_version":
        evidence["rules_version"] = 99
    elif mutation == "decoder":
        evidence["decoder"] = {**evidence["decoder"], "pillow": "0"}
    elif mutation == "provider":
        evidence["provider"] = "other_provider"
    elif mutation == "upload_id":
        evidence["upload_id"] = "another-upload"
    elif mutation == "manifest_hash":
        evidence["manifest_hash"] = "0" * 64
    elif mutation == "capture_profile_hash":
        evidence["capture_profile_hash"] = "0" * 64
    elif mutation == "runtime_profile_hash":
        evidence["runtime_profile_hash"] = "0" * 64
    elif mutation == "files":
        evidence["files"][0]["sha256"] = "0" * 64
    elif mutation == "missing_camera":
        evidence["cameras"].pop(next(iter(CAMERAS)))
    elif mutation == "context_runtime_profile":
        context["runtime_profile_hash"] = "0" * 64
    elif mutation == "context_source_digest":
        context["source_digest"] = "0" * 64

    provider = ARXDirectTeachingProvider()
    assert provider._usable_image_evidence(profile, context) is None
    report = provider.prepare_for_conversion(
        Path(stored["raw_path"]),
        tmp_path / "out",
        profile,
        options=None,
        context=context,
    )
    metrics = provider.pop_prepare_metrics()
    assert metrics["image_validation_reused"] is False
    assert metrics["image_decoded_frames"] == 4 * len(CAMERAS)
    assert report["output_frames"] == 4


def test_evidence_hit_still_checks_non_image_fields(profile, tmp_path):
    valid = tmp_path / "valid/episode.hdf5"
    valid.parent.mkdir()
    metadata = write_capture(valid, profile)
    provider = ARXDirectTeachingProvider()
    valid_manifest = manifest(valid, profile, metadata)
    evidence = provider.validate_upload(valid.parent, valid_manifest, profile)
    assert evidence["provider"] == "arx_direct_teaching"

    bad = tmp_path / "bad/episode.hdf5"
    bad.parent.mkdir()
    write_sequence_capture(
        bad,
        profile,
        times=np.arange(4, dtype=np.float64) / 30,
        state=np.zeros((4, 14), dtype=np.float32),
    )
    with h5py.File(bad, "r+") as handle:
        state = np.asarray(handle["observations/qpos"]).copy()
        state[0, 0] = 1.0
        handle["observations/qpos"][:] = state
    bad_bytes = bad.read_bytes()
    bad_files = [
        {
            "path": "episode.hdf5",
            "size_bytes": len(bad_bytes),
            "sha256": hashlib.sha256(bad_bytes).hexdigest(),
        }
    ]
    forged = {
        **copy.deepcopy(evidence),
        "files": bad_files,
        "upload_id": "u",
        "manifest_hash": "m",
        "capture_profile_hash": "c",
        "runtime_profile_hash": digest(profile),
    }
    context = {
        "source_episode_index": 0,
        "source_digest": digest(bad_files),
        "upload_id": "u",
        "manifest_hash": "m",
        "capture_profile_hash": "c",
        "runtime_profile_hash": digest(profile),
        "image_validation": forged,
        "target_format": "v3.0",
    }
    # The recovered server-private evidence is accepted, so image decoding is
    # skipped, yet the non-image checks must still reject the mismatched action.
    assert provider._usable_image_evidence(profile, context) is not None
    with pytest.raises(DomainError, match="实测动作"):
        provider.prepare_for_conversion(
            bad.parent,
            tmp_path / "out",
            profile,
            options=None,
            context=context,
        )


def test_corrupt_last_frame_is_rejected_at_upload_validation(profile, tmp_path):
    path = tmp_path / "raw/episode.hdf5"
    path.parent.mkdir()
    metadata = write_capture(path, profile)
    with h5py.File(path, "r+") as handle:
        dataset = handle[f"observations/images/{CAMERAS[0]}"]
        dataset[len(dataset) - 1] = np.frombuffer(
            b"not-a-jpeg", dtype=np.uint8
        )
    m = manifest(path, profile, metadata)
    provider = ARXDirectTeachingProvider()
    with pytest.raises(DomainError) as caught:
        provider.validate_upload(path.parent, m, profile)
    assert caught.value.code == 422


def test_source_snapshot_rejects_same_size_replacement_and_symlinks(
    settings_factory, monkeypatch, tmp_path, profile
):
    settings, _ = server(settings_factory, monkeypatch, profile)
    ingest, stored, manifest_doc = _commit_capture(
        settings, tmp_path / "raw/episode.hdf5", profile
    )
    del ingest
    source = _source_from_upload(stored, manifest_doc)
    attempt = tmp_path / "attempt"
    snapshot = _snapshot_input(source, attempt)
    copied = snapshot / "episode.hdf5"
    assert copied.is_file()
    assert stat.S_IMODE(copied.stat().st_mode) == 0o400
    assert copied.read_bytes() == (Path(stored["raw_path"]) / "episode.hdf5").read_bytes()

    raw_file = Path(stored["raw_path"]) / "episode.hdf5"
    size = raw_file.stat().st_size
    raw_file.write_bytes(b"\0" * size)
    work = tmp_path / "work"
    work.mkdir()
    provider = ARXDirectTeachingProvider()
    with pytest.raises(DomainError, match="原始文件摘要变化"):
        prepare_episode(
            source,
            work,
            provider,
            profile,
            {},
            False,
            context={"target_format": "v3.0"},
        )
    assert not (work / "sources/0/input").exists()

    link_source = dict(source)
    link = tmp_path / "raw/link.hdf5"
    link.symlink_to(raw_file)
    link_source["files"] = [
        {
            "path": "link.hdf5",
            "size_bytes": size,
            "sha256": hashlib.sha256(b"\0" * size).hexdigest(),
        }
    ]
    with pytest.raises(DomainError, match="原始文件无效"):
        _snapshot_input(link_source, tmp_path / "attempt2")


def test_source_snapshot_rejects_file_mutated_during_copy(monkeypatch, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    source_file = raw / "episode.bin"
    original = b"A" * (1024 * 1024 + 128)
    source_file.write_bytes(original)
    source = {
        "raw_path": str(raw),
        "files": [
            {
                "path": "episode.bin",
                "size_bytes": len(original),
                "sha256": hashlib.sha256(original).hexdigest(),
            }
        ],
    }
    real_open = Path.open
    reads = 0

    class MutatingReader:
        def __init__(self, handle):
            self.handle = handle

        def read(self, size=-1):
            nonlocal reads
            chunk = self.handle.read(size)
            reads += 1
            if reads == 1:
                with real_open(source_file, "r+b") as writer:
                    writer.write(b"B" * len(original))
            return chunk

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return self.handle.__exit__(*args)

    def patched_open(self, mode="r", *args, **kwargs):
        handle = real_open(self, mode, *args, **kwargs)
        if self == source_file and mode == "rb":
            return MutatingReader(handle)
        return handle

    monkeypatch.setattr(Path, "open", patched_open)
    attempt = tmp_path / "attempt"
    with pytest.raises(DomainError, match="原始文件摘要变化"):
        _snapshot_input(source, attempt)
    assert reads >= 2
    assert not (attempt / "input").exists()


def test_prepare_episode_cleans_private_snapshot_on_provider_and_quality_errors(
    settings_factory, monkeypatch, tmp_path, profile
):
    settings, _ = server(settings_factory, monkeypatch, profile)
    ingest, stored, manifest_doc = _commit_capture(
        settings, tmp_path / "raw/episode.hdf5", profile
    )
    del ingest
    source = _source_from_upload(stored, manifest_doc)

    work = tmp_path / "work-prepare-error"
    work.mkdir()
    provider = ARXDirectTeachingProvider()

    def fail_prepare(*args, **kwargs):
        raise DomainError("prepare failed")

    monkeypatch.setattr(provider, "prepare_for_conversion", fail_prepare)
    with pytest.raises(DomainError, match="prepare failed"):
        prepare_episode(
            source,
            work,
            provider,
            profile,
            {},
            False,
            context={"target_format": "v3.0"},
        )
    assert not (work / "sources/0/input").exists()

    work_quality = tmp_path / "work-quality-error"
    work_quality.mkdir()
    provider_quality = ARXDirectTeachingProvider()

    def fail_quality(*args, **kwargs):
        raise DomainError("quality failed")

    monkeypatch.setattr(provider_quality, "quality", fail_quality)
    with pytest.raises(DomainError, match="quality failed"):
        prepare_episode(
            source,
            work_quality,
            provider_quality,
            profile,
            {},
            False,
            context={"target_format": "v3.0"},
        )
    assert not (work_quality / "sources/0/input").exists()


def test_prepare_episode_run_batch_local_and_multiworker_agree(
    profile, tmp_path
):
    from pipeline.server.episode_prepare import run_batch

    def build(name, *, corrupt=False):
        raw = tmp_path / name
        raw.mkdir()
        path = raw / "episode.hdf5"
        times = np.arange(70, dtype=np.float64) / 30
        write_sequence_capture(
            path,
            profile,
            times=times,
            state=_trim_sequence_values(),
            fps=30,
        )
        if corrupt:
            with h5py.File(path, "r+") as handle:
                handle.attrs["schema"] = "broken"
        data = path.read_bytes()
        files = [
            {
                "path": "episode.hdf5",
                "size_bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        ]
        return {
            "index": int(name.rsplit("-", 1)[1]),
            "raw_path": str(raw),
            "files": files,
            "digest": digest(files),
            "upload_id": f"upload-{name}",
            "manifest_hash": f"manifest-{name}",
            "capture_profile_hash": profile["id"],
        }

    sources = [
        build("src-0", corrupt=True),
        build("src-1"),
        build("src-2", corrupt=True),
    ]
    context = {
        "target_format": "v3.0",
        "trim_execution": _trim_execution(),
    }

    def run(workers, work):
        work.mkdir()
        spec = {
            "provider": "arx_direct_teaching",
            "profile": profile,
            "options": {},
            "synthetic": False,
            "workers": workers,
            "context": context,
            "tools": {
                "letools_bin": "",
                "tianji_provider_bin": "",
                "command_timeout": 30,
            },
            "sources": sources,
        }
        progress = []
        result = run_batch(spec, work, progress.append)
        assert progress and progress[-1] == len(sources)
        return result

    one = run(1, tmp_path / "work-one")
    many = run(2, tmp_path / "work-many")
    assert [row["index"] for row in one["episodes"]] == [0, 1, 2]
    assert [row["index"] for row in many["episodes"]] == [0, 1, 2]
    for left, right in zip(one["episodes"], many["episodes"], strict=True):
        assert left["index"] == right["index"]
        assert left["passed"] == right["passed"]
        if left["passed"]:
            assert left["report"]["frames"] == 70
            assert left["output_frames"] == 40
            assert left["frame_plan"]["ranges"] == [[10, 50]]
            assert right["report"]["frames"] == 70
            assert right["output_frames"] == 40
            assert right["frame_plan"]["ranges"] == [[10, 50]]
        else:
            assert left["skippable"] is True
            assert right["skippable"] is True
            assert left["error"] == right["error"]

    # A direct local prepare on the valid source agrees with both batch paths.
    work = tmp_path / "direct"
    work.mkdir()
    direct = prepare_episode(
        sources[1],
        work,
        ARXDirectTeachingProvider(),
        profile,
        {},
        False,
        context=context,
    )
    assert direct["passed"] is True
    assert direct["frame_plan"]["ranges"] == [[10, 50]]
    assert direct["output_frames"] == 40


def test_job_snapshot_and_plan_validation_for_pretrim(
    settings_factory, monkeypatch, tmp_path, profile
):
    from pipeline.server.jobs import JobRunner
    from pipeline.server.providers import RuntimeCatalog

    settings, _ = server(settings_factory, monkeypatch, profile)
    settings.processing_mode = "real"
    ingest, stored, manifest_doc = _commit_capture(
        settings, tmp_path / "raw/episode.hdf5", profile, sequence=True
    )
    runner = JobRunner(settings, ingest)
    collection_id = stored["collection_id"]
    job = runner.enqueue_collection(
        collection_id,
        "test",
        "v3.0",
        False,
        trim_idle_frames=True,
    )
    execution = job["trim_execution"]
    assert execution["mode"] == conversion_trim.MODE_STATIONARY
    assert execution["policy"]["remove_fully_static"] is False
    assert execution["provider"] == "arx_direct_teaching"
    assert execution["version"] == 1
    assert runner.store.get("job", job["id"])["trim_execution"] == execution
    plain = runner.enqueue_collection(collection_id, "test", "v3.0", False)
    assert plain["key"] != job["key"]
    assert "trim_execution" not in plain

    runtime = RuntimeCatalog(settings).get("arx_test")
    source, _ = runner._episode_source(
        job, runtime, profile, 0, stored["id"], upload=stored
    )
    assert "image_validation" in source
    context = {
        "source_episode_index": 0,
        "source_digest": source["digest"],
        "target_format": "v3.0",
        "trim_execution": execution,
        "upload_id": stored["id"],
        "manifest_hash": stored["manifest_hash"],
        "capture_profile_hash": source["capture_profile_hash"],
        "runtime_profile_hash": digest(profile),
        "image_validation": stored["image_validation_v1"],
    }
    provider = ARXDirectTeachingProvider()
    plan = provider.plan_conversion(
        Path(stored["raw_path"]), profile, options=None, context=context
    )
    expected = conversion_trim.plan_episode(
        conversion_trim.MODE_STATIONARY,
        _trim_sequence_values().astype(np.float32).astype(np.float64),
        execution["policy"],
        0,
    )
    assert plan["ranges"] == expected["ranges"]
    assert plan["output_frames"] == expected["output_frames"]
    assert (
        runner._validate_frame_plan(
            plan,
            execution,
            source,
            provider_id=provider.id,
            report_frames=70,
        )
        == expected["output_frames"]
    )
    for broken in (
        {**plan, "version": 2},
        {**plan, "ranges": [[5, 10]]},
        {**plan, "source_digest": "0" * 64},
        {**plan, "provider_version": 99},
    ):
        with pytest.raises(DomainError):
            runner._validate_frame_plan(
                broken,
                execution,
                source,
                provider_id=provider.id,
                report_frames=70,
            )
    with pytest.raises(DomainError, match="帧数"):
        runner._validate_frame_plan(
            plan,
            execution,
            source,
            provider_id=provider.id,
            report_frames=69,
        )


def test_finalize_pretrimmed_writes_lineage_without_rewriting_frames(
    settings_factory, monkeypatch, tmp_path, profile
):
    from pipeline.server.jobs import JobRunner
    from pipeline.server.trims import TrimRunner

    settings, _ = server(settings_factory, monkeypatch, profile)
    ingest, stored, _ = _commit_capture(settings, tmp_path / "raw/episode.hdf5", profile)
    del stored
    runner = JobRunner(settings, ingest)
    trims = TrimRunner(settings, runner)
    work = tmp_path / "work"
    dataset = work / "dataset"
    (dataset / "meta").mkdir(parents=True)
    (dataset / "meta/info.json").write_text(
        json.dumps(
            {
                "codebase_version": "v3.0",
                "total_episodes": 1,
                "total_frames": 40,
                "fps": 30,
            }
        )
    )
    plan = conversion_trim.plan_episode(
        conversion_trim.MODE_STATIONARY,
        _trim_sequence_values().astype(np.float64),
        _stationary_conversion_policy(),
        0,
    )
    plan["episode_index"] = 0
    plan["upload_id"] = "u"
    assert plan["output_frames"] > 0
    info = json.loads((dataset / "meta/info.json").read_text())
    info["total_frames"] = plan["output_frames"]
    (dataset / "meta/info.json").write_text(json.dumps(info))
    execution = _trim_execution()
    calls = []

    def command(args, work_path, name, allocation=None):
        calls.append(name)
        output = work_path / f"{name}.json"
        error = work_path / f"{name}.stderr.log"
        output.write_text(
            json.dumps(
                {
                    "validated": True,
                    "deep_validated": True,
                    "version": "v3.0",
                    "episodes": 1,
                    "frames": plan["output_frames"],
                }
            )
        )
        error.write_text("")
        return 0, output, error

    monkeypatch.setattr(runner, "command", command)
    monkeypatch.setattr(trims, "_tool", lambda: ("letools", "python"))
    result = trims.finalize_pretrimmed(
        {
            "id": "job-1",
            "dataset_name": "ds",
            "target_format": "v3.0",
        },
        work,
        None,
        info,
        [plan],
        execution,
    )
    assert calls == ["verify-pretrimmed"]
    assert result["verified"] is True
    assert result["frames"] == plan["output_frames"]
    assert result["report"]["frames_before"] == 70
    assert result["report"]["mapping"] == {"0": 0}
    assert result["report"]["episodes_detail"][0]["keep_ranges"] == plan["ranges"]
    assert not (work / "trimmed").exists()
    lineage = json.loads(
        (dataset / "meta/bodypipeline-stationary-trim.json").read_text()
    )
    assert lineage["mapping"] == {"0": 0}
    assert lineage["episodes"][0]["episode_index"] == 0
    assert (work / "trim-lineage.json").is_file()
    revised = json.loads((dataset / "meta/info.json").read_text())
    assert "bodypipeline_revision" in revised
