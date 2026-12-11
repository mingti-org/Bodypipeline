import errno
import os
import time
from pathlib import Path

import h5py
import pytest
from test_arx_capture import ButtonSource, sample, settings_for, wait_for

from pipeline.client.arx_bridge import ArxRecorder
from pipeline.client.service import CaptureService
from pipeline.shared.arx import ArxWriter
from pipeline.shared.core import DomainError, file_hash


def episode(settings_factory, tmp_path):
    settings = settings_for(
        settings_factory, local_roots={"default": str(tmp_path / "data")}
    )
    service = CaptureService(settings, adapter=object())
    directory = service.create_data_path("pour_the_water_r2l", "sam-1")
    row = service.create(
        {
            "dataset_name": "pour_the_water_r2l",
            "collector_name": "sam-1",
            "data_path": directory["path"],
            "idempotency_key": "direct-hdf5-test",
        }
    )
    raw = Path(row["raw_root"])
    (raw / "episode0").mkdir(parents=True)
    source = raw / "episode0/episode.hdf5"
    writer = ArxWriter(source, service.profile, row["id"], row["dataset_name"])
    writer.append(sample(1))
    writer.append(sample(2))
    writer.close(complete=True)
    row.update(state="SAVED", started_at=time.time() - 1, stopped_at=time.time())
    service.save(row)
    return service, row, source, directory


def test_hdf5_is_directly_in_dataset_collector_date_directory(
    settings_factory, tmp_path
):
    service, row, source, directory = episode(settings_factory, tmp_path)
    service._saved_path(row)
    service.save(row)
    destination = Path(row["saved_path"])
    root = service._capture_root()
    assert (
        destination
        == root / "pour_the_water_r2l" / "sam-1" / directory["date"] / "episode1.hdf5"
    )
    assert list(destination.parent.iterdir()) == [destination]
    assert not Path(row["raw_root"]).is_relative_to(destination.parent)
    with h5py.File(destination) as handle:
        assert handle.attrs["session_id"] == row["id"]
        assert handle.attrs["complete"]
    assert file_hash(destination) == file_hash(source)
    restarted = CaptureService(service.settings, adapter=object())
    restarted.recover()
    assert restarted.store.get("capture", row["id"])["saved_path"] == str(destination)
    assert list(destination.parent.iterdir()) == [destination]
    discarded = restarted.stop(row["id"], discard=True)
    assert not destination.exists()
    assert Path(discarded["trash_path"], destination.name).is_file()


def test_cross_filesystem_save_and_restart_keep_identical_hdf5(
    settings_factory, tmp_path, monkeypatch
):
    service, row, source, _ = episode(settings_factory, tmp_path)
    original_link = os.link

    def cross_filesystem(src, destination):
        if Path(src) == source:
            raise OSError(errno.EXDEV, "different filesystems")
        return original_link(src, destination)

    monkeypatch.setattr(os, "link", cross_filesystem)
    service._saved_path(row)
    destination = Path(row["saved_path"])
    assert not destination.samefile(source)
    assert file_hash(destination) == file_hash(source)
    assert list(destination.parent.iterdir()) == [destination]
    # Recover a copy published immediately before its state could be persisted.
    service.save(row)
    service._saved_path(row)
    assert row["saved_path"] == str(destination)


def test_existing_different_hdf5_is_never_overwritten(settings_factory, tmp_path):
    service, row, source, directory = episode(settings_factory, tmp_path)
    destination = Path(directory["path"]) / "episode1.hdf5"
    destination.write_bytes(b"existing unrelated data")
    row["published_path"] = str(destination)
    original_hash = file_hash(source)
    with pytest.raises(DomainError, match="拒绝覆盖"):
        service._saved_path(row)
    assert destination.read_bytes() == b"existing unrelated data"
    assert file_hash(source) == original_hash


def test_continuous_episodes_save_hdf5_directly_and_discard_removes_visible_file(
    settings_factory, tmp_path
):
    settings = settings_for(
        settings_factory, local_roots={"default": str(tmp_path / "data")}
    )
    settings.capture.update(start_trigger="arx_buttons", return_pose_min_frames=3)
    source = ButtonSource()
    source.stale_receipts = False
    recorder = ArxRecorder(settings, source)
    service = CaptureService(settings, recorder)
    try:
        directory = service.create_data_path("pour_the_water_r2l", "gzq")
        row = service.create(
            {
                "dataset_name": "pour_the_water_r2l",
                "collector_name": "gzq",
                "data_path": directory["path"],
                "idempotency_key": "continuous-save-path",
                "continuous": True,
            }
        )
        service.start(row["id"])
        completed = []
        for _ in range(2):
            cid = recorder.status()["session_id"]
            source.press([0, 0])
            source.press([1, 0])
            wait_for(lambda: recorder.status()["frames"] >= 4)
            source.press([0, 1])
            wait_for(lambda: recorder.status()["session_id"] != cid)
            completed.append(cid)
        service.sync_continuous()
        saved = Path(directory["path"])
        assert {path.name for path in saved.iterdir()} == {
            "episode1.hdf5",
            "episode2.hdf5",
        }
        for number, cid in enumerate(completed, 1):
            with h5py.File(saved / f"episode{number}.hdf5") as handle:
                assert handle.attrs["session_id"] == cid
                assert handle.attrs["complete"]
        assert service.store.get("capture", completed[0])["upload_state"] == "QUEUED"
        assert (
            service.store.get("capture", completed[1]).get("upload_state", "NONE")
            == "NONE"
        )
        service.stop(completed[1], discard=True)
        service.sync_continuous()
        assert {path.name for path in saved.iterdir()} == {"episode1.hdf5"}
        assert all(
            not entry["name"].startswith(".")
            for entry in service.browse_data_paths()["entries"]
        )
    finally:
        recorder.close()


def test_existing_episode_names_are_skipped(settings_factory, tmp_path):
    service, row, source, directory = episode(settings_factory, tmp_path)
    existing = Path(directory["path"]) / "episode7.hdf5"
    existing.write_bytes(b"old recording")
    service._saved_path(row)
    assert Path(row["saved_path"]).name == "episode8.hdf5"
    assert existing.read_bytes() == b"old recording"
    assert file_hash(Path(row["saved_path"])) == file_hash(source)
