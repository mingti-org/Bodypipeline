import io
import json
import sqlite3
import time
from pathlib import Path
from types import SimpleNamespace

import h5py
import httpx
import numpy as np
import pytest
from fastapi.testclient import TestClient
from PIL import Image
from test_arx_capture import settings_for

from pipeline.client.capture_sources.arx_raw import RawJournal, convert_raw
from pipeline.client.rollout_publication import RolloutPublicationService
from pipeline.client.rollouts import RolloutService
from pipeline.client.service import CaptureService
from pipeline.client.upload import UploadAgent
from pipeline.server.app import create_app as server_app
from pipeline.shared.arx import CAMERAS, SOURCES, validate_capture
from pipeline.shared.core import DomainError, file_hash

BASE = 1_790_000_000_000_000_000
PERIOD = 33_333_333


def make_raw(path, metadata, frames=9, complete=True):
    encoded = io.BytesIO()
    Image.new("RGB", (32, 24), (10, 20, 30)).save(encoded, "JPEG")
    journal = RawJournal(path, metadata)
    for index in range(frames):
        for stream in SOURCES:
            payload = (
                encoded.getvalue()
                if stream in CAMERAS
                else {
                    key: [index / 10 + offset] * 7
                    for key, offset in [
                        ("qpos", 0),
                        ("qvel", 0.01),
                        ("effort", 0.02),
                        ("eef", 0.03),
                    ]
                }
            )
            journal.enqueue(
                (
                    stream,
                    BASE + index * PERIOD,
                    10_000_000_000 + index * PERIOD,
                    payload,
                    stream,
                )
            )
    journal.close(complete=complete)


@pytest.fixture
def publication(settings_factory, tmp_path):
    settings = settings_for(
        settings_factory, local_roots={"default": str(tmp_path / "data")}
    )
    settings.capture.update(
        data_root=str(tmp_path / "data"),
        rollout={
            "enabled": True,
            "provider": "arx_ros2",
            "command": ["unused-observer"],
            "repository": "/unused",
            "min_free_bytes": 0,
        },
    )
    capture = CaptureService(settings)
    rollouts = RolloutService(
        settings, capture.profile, SimpleNamespace(status=lambda: {})
    )
    pub = RolloutPublicationService(settings, capture, rollouts)
    episode_id = "a" * 32
    directory = rollouts.root / episode_id
    directory.mkdir()

    def stamp(frame):
        return (10_000_000_000 + frame * PERIOD) / 1e9

    row = {
        "id": episode_id,
        "state": "SAVED",
        "complete": True,
        "created_at": 100,
        "started_at": 100,
        "ended_at": 101,
        "started_monotonic": 10.0,
        "duration_s": 0.3,
        "frames": 9,
        "prompt": "assemble part",
        "checkpoint_path": "/weights/model/checkpoint-1",
        "backend": "enactive",
        "result": "success",
        "profile": capture.profile,
        "assisted": True,
        "takeovers": 1,
        "path": str(directory),
        "segments": [
            {
                "id": i + 1,
                "mode": mode,
                "started_monotonic": stamp(start),
                "ended_monotonic": stamp(end),
                "training_excluded": mode == "hold",
                "boundary_source": "executor_control_applied",
            }
            for i, (mode, start, end) in enumerate(
                [("policy", 0, 3), ("human", 3, 5), ("hold", 5, 6), ("policy", 6, 9)]
            )
        ],
    }
    # Legacy rollouts have no capture session_id/instruction in raw metadata.
    make_raw(
        directory / "observations.raw",
        {"episode_id": episode_id, "profile": capture.profile},
    )
    rollouts._save(row)
    yield SimpleNamespace(
        settings=settings,
        capture=capture,
        rollouts=rollouts,
        pub=pub,
        row=row,
        directory=directory,
    )
    pub.close()
    capture.adapter.close()


def publish(p):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        p.pub.tick()
        row = p.rollouts.get(p.row["id"])
        if row.get("conversion_state") in {"DONE", "FAILED"}:
            assert row["conversion_state"] == "DONE", row.get("conversion_error")
            return p.capture.store.get("capture", row["capture_id"])
        time.sleep(0.02)
    pytest.fail("conversion worker did not finish")


def inventory(handle):
    result = {}

    def visit(name, obj):
        if isinstance(obj, h5py.Dataset):
            result[name] = (
                obj.dtype.str,
                str(h5py.check_dtype(vlen=obj.dtype)),
                obj.shape,
                obj.maxshape,
                obj.compression,
            )

    handle.visititems(visit)
    return result


def test_full_mixed_rollout_is_identical_to_capture_conversion(publication, tmp_path):
    p = publication
    original_hash = file_hash(p.directory / "observations.raw")
    row = publish(p)
    reference_raw = tmp_path / "ordinary.raw"
    make_raw(
        reference_raw,
        {
            "session_id": row["id"],
            "instruction": p.row["prompt"],
            "profile": p.capture.profile,
        },
    )
    reference = tmp_path / "ordinary.hdf5"
    convert_raw(reference_raw, reference, p.capture.profile)
    with h5py.File(reference) as a, h5py.File(row["published_path"]) as b:
        assert inventory(a) == inventory(b)
        # The trajectory itself stays identical; only the control-source
        # timeline is added next to the shared capture attributes.
        assert set(b.attrs) == set(a.attrs) | {
            "rollout_operation", "control_source_segments", "full_trajectory"}
        for key in a.attrs:
            np.testing.assert_array_equal(a.attrs[key], b.attrs[key])
        assert b.attrs["rollout_operation"] == "start"
        assert json.loads(b.attrs["control_source_segments"])[1]["mode"] == "human"
        for name in inventory(a):
            if name.startswith("observations/images/"):
                for x, y in zip(a[name], b[name]):
                    np.testing.assert_array_equal(x, y)
            else:
                np.testing.assert_array_equal(a[name][:], b[name][:])
        assert validate_capture(b, p.capture.profile)["frames"] == 9
        np.testing.assert_array_equal(b["action"][:], b["observations/qpos"][:])
    assert file_hash(p.directory / "observations.raw") == original_hash
    assert len(p.capture.store.all("capture")) == 1
    assert row["upload_state"] == "QUEUED"
    assert [
        (s["mode"], s["frame_from"], s["frame_to_exclusive"])
        for s in row["rollout_metadata"]["segments"]
    ] == [("policy", 0, 3), ("human", 3, 5), ("hold", 5, 6), ("policy", 6, 9)]
    assert row["rollout_metadata"]["filtered_frames"] == 0


def test_export_and_upload_use_existing_single_hdf5_protocol(
    publication, settings_factory, monkeypatch
):
    p = publication
    row = publish(p)
    uploader = UploadAgent(p.capture)
    server = server_app(settings_for(settings_factory, "server"), background=False)
    original_client = httpx.Client
    with TestClient(server) as receiver:

        def relay(request):
            reply = receiver.request(
                request.method,
                request.url.raw_path.decode(),
                headers=request.headers,
                content=request.content,
            )
            return httpx.Response(reply.status_code, content=reply.content)

        monkeypatch.setattr(
            httpx,
            "Client",
            lambda **kwargs: original_client(
                **kwargs, transport=httpx.MockTransport(relay)
            ),
        )
        assert uploader.process_once()
    done = p.capture.store.get("capture", row["id"])
    assert done["upload_state"] == "ACKED", done.get("upload_error")
    receipt = done["receipt"]
    assert receipt["state"] == "COMMITTED" and receipt["file_count"] == 1
    manifest = json.loads((Path(row["raw_root"]).parent / "manifest.json").read_text())
    assert (
        file_hash(Path(receipt["raw_path"]) / "episode.hdf5")
        == manifest["files"][0]["sha256"]
    )
    with h5py.File(Path(receipt["raw_path"]) / "episode.hdf5") as handle:
        assert validate_capture(handle, p.capture.profile)["frames"] == 9
        metadata = json.loads(handle["metadata"][()])
        assert metadata["rollout"]["full_trajectory"]
        assert any(s["mode"] == "human" for s in metadata["rollout"]["segments"])
    visible = p.rollouts.snapshot()["episodes"][0]
    assert (
        visible["hdf5_available"]
        and visible["upload_state"] == "ACKED"
        and visible["remote_path"] == receipt["raw_path"]
    )


def test_restart_reconciles_completed_capture_without_duplicate_upload(publication):
    p = publication
    row = publish(p)
    row.update(
        upload_state="ACKED", receipt={"state": "COMMITTED", "raw_path": "/h800/test"}
    )
    p.capture.save(row)
    p.pub.update(
        p.row["id"], conversion_state="RUNNING"
    )  # Crash before rollout manifest update.
    p.pub.tick()
    assert p.pub.process is None
    assert len(p.capture.store.all("capture")) == 1
    assert p.capture.store.get("capture", row["id"])["upload_state"] == "ACKED"
    assert p.rollouts.get(p.row["id"])["conversion_state"] == "DONE"


def test_conversion_failure_keeps_raw_and_blocks_upload(publication):
    p = publication
    source = p.directory / "observations.raw"
    with sqlite3.connect(source) as db:
        db.execute("UPDATE metadata SET value='false' WHERE key='complete'")
    digest = file_hash(source)
    p.pub.tick()
    deadline = time.monotonic() + 15
    while p.pub.process and time.monotonic() < deadline:
        time.sleep(0.02)
        p.pub.tick()
    episode = p.rollouts.get(p.row["id"])
    assert episode["conversion_state"] == "FAILED"
    assert file_hash(source) == digest
    assert not UploadAgent(p.capture).process_once()
    assert not list(
        Path(p.capture.store.get("capture", episode["capture_id"])["raw_root"]).glob(
            "episode0/*.hdf5"
        )
    )


def test_deleted_import_is_not_recreated_by_retry(publication):
    p = publication
    row = publish(p)
    row.update(discard_requested=True, state="DISCARDED")
    p.capture.save(row)
    with pytest.raises(DomainError):
        p.pub.retry(p.row["id"])
    assert p.rollouts.snapshot()["episodes"][0]["publication_cancelled"]
    assert len(p.capture.store.all("capture")) == 1


def test_capture_list_retry_routes_to_rollout_converter_without_robot_rpc(publication):
    p = publication
    provider, row, request = p.pub._allocate(p.row)
    row.update(conversion_state="FAILED")
    p.capture.save(row)
    p.pub.update(p.row["id"], conversion_state="FAILED")
    p.capture.adapter.retry_conversion = lambda *_: pytest.fail(
        "must not call the live recorder"
    )
    assert (
        p.capture.retry_conversion_and_upload(row["id"])["conversion_state"] == "QUEUED"
    )


def test_disabled_or_incomplete_rollout_is_never_converted(publication):
    p = publication
    p.pub.update(p.row["id"], state="INTERRUPTED", complete=False)
    p.pub.tick()
    assert p.pub.process is None and p.capture.store.all("capture") == []
    with pytest.raises(DomainError):
        p.pub.retry(p.row["id"])


def test_failed_worker_retry_reuses_episode_and_capture(publication, monkeypatch):
    from pipeline.client.rollout_providers.arx import ArxRolloutProvider

    p = publication
    original = ArxRolloutProvider.export_command
    monkeypatch.setattr(
        ArxRolloutProvider,
        "export_command",
        lambda self, python, request: [python, "-c", "raise SystemExit(1)"],
    )
    p.pub.tick()
    deadline = time.monotonic() + 5
    while p.pub.process and time.monotonic() < deadline:
        time.sleep(0.02)
        p.pub.tick()
    episode = p.rollouts.get(p.row["id"])
    assert episode["conversion_state"] == "FAILED"
    capture_id = episode["capture_id"]
    monkeypatch.setattr(ArxRolloutProvider, "export_command", original)
    p.pub.retry(p.row["id"])
    done = publish(p)
    assert done["id"] == capture_id
    assert len(p.capture.store.all("capture")) == 1


def test_hdf5_download_and_conversion_retry_are_authenticated(publication):
    from pipeline.client.app import create_app

    p = publication
    capture = publish(p)
    app = create_app(p.settings, background=False)
    url = "/api/inference/rollouts/" + p.row["id"]
    with TestClient(app) as http:
        assert http.get(url + "/hdf5").status_code == 401
        http.headers["Authorization"] = "Bearer " + p.settings.token
        result = http.get(url + "/hdf5")
        assert result.status_code == 200 and result.content[:8] == b"\x89HDF\r\n\x1a\n"
        assert http.post(url + "/retry").status_code == 200
        assert (
            app.state.service.store.get("capture", capture["id"])["upload_state"]
            == "QUEUED"
        )


def test_operator_dataset_name_decides_the_published_dataset(tmp_path):
    publication = object.__new__(RolloutPublicationService)
    publication.capture = SimpleNamespace(_capture_root=lambda: tmp_path)
    episode = {"checkpoint_path": "/weights/exp/checkpoint-1", "prompt": "assemble part",
               "started_at": 1_790_000_000}
    task, collector, directory = publication._destination({**episode, "dataset_name": "Pick bracket 4"})
    assert task == "Pick bracket 4" and collector == "rollout"
    assert directory.relative_to(tmp_path).parts[:2] == ("Pick_bracket_4", "rollout")
    automatic, _, automatic_directory = publication._destination(episode)
    assert automatic.startswith("Rollout-exp-checkpoint-1-")
    assert automatic_directory.relative_to(tmp_path).parts[0] == automatic


def test_dagger_session_uses_operator_name_and_dagger_layout(tmp_path):
    publication = object.__new__(RolloutPublicationService)
    publication.capture = SimpleNamespace(_capture_root=lambda: tmp_path)
    episode = {"checkpoint_path": "/mnt/data0/arx_ckpts/checkpoint-7299", "prompt": "Unscrew",
               "started_at": 1_790_000_000, "operation": "dagger"}
    task, collector, directory = publication._destination({**episode, "dataset_name": "拆螺丝第3批"})
    assert (task, collector) == ("拆螺丝第3批", "")
    assert directory.relative_to(tmp_path).parts[:2] == ("DAgger", "拆螺丝第3批")
    automatic, collector, automatic_directory = publication._destination(episode)
    assert automatic == "DAgger-arx_ckpts__checkpoint-7299" and collector == ""
    assert automatic_directory.relative_to(tmp_path).parts[:2] == ("DAgger", automatic)


def test_discard_intent_blocks_publication_even_if_manifest_says_saved(publication, monkeypatch):
    pub, episode = publication.pub, publication.row
    episode.update(discard_requested=True, upload_state="CANCELLED")
    monkeypatch.setattr(pub, "_start_job", lambda _: pytest.fail("discarded episode was queued"))
    pub.tick()
    with pytest.raises(DomainError, match="已丢弃"):
        pub._allocate(episode)
    with pytest.raises(DomainError, match="已丢弃"):
        pub.retry(episode["id"])
    decorated = pub.decorate(pub.rollouts.snapshot())
    row = next(r for r in decorated["episodes"] if r["id"] == episode["id"])
    assert row["publication_cancelled"] and row["upload_state"] == "CANCELLED"


def test_discard_mirrors_to_capture_cancels_network_and_blocks_conversion_completion(publication):
    p = publication
    _, capture, request_path = p.pub._allocate(p.row)
    cancelled = []
    p.capture.uploader = SimpleNamespace(request_cancel=cancelled.append)
    p.row.update(discard_requested=True, conversion_state="CANCELLED", upload_state="CANCELLED")
    p.rollouts._save(p.row)
    p.pub.job = {"episode_id": p.row["id"], "capture_id": capture["id"], "request_path": request_path}
    # Cancellation is checked before opening or trusting any conversion output.
    p.pub._finish_job(0)
    saved = p.capture.store.get("capture", capture["id"])
    assert saved["discard_requested"] and saved["upload_state"] == "CANCELLED"
    assert saved["conversion_state"] == "CANCELLED" and cancelled == [capture["id"]]
    uploader = UploadAgent(p.capture)
    uploader.upload = lambda row: pytest.fail("cancelled capture uploaded")
    uploader.process_once()
    p.pub._failed(p.row["id"], "late conversion error")
    p.pub._sync_receipts()
    assert p.row["upload_state"] == "CANCELLED" and p.row["conversion_state"] == "CANCELLED"
    assert p.capture.store.get("capture", capture["id"])["conversion_state"] == "CANCELLED"
    with pytest.raises(DomainError, match="已丢弃"):
        p.pub.retry(p.row["id"])
    p.pub.job = None
