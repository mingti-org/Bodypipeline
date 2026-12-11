import io
import json
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import h5py
import numpy as np
import pytest
from PIL import Image

from pipeline.client.arx_bridge import ArxRecorder
from pipeline.client.capture_sources.arx_buttons import ArxButtonSequence
from pipeline.client.capture_sources.arx_raw import (
    RAW_FILENAME,
    RawFirstWriter,
    RawJournal,
    RawStreamTap,
    convert_raw,
)
from pipeline.client.service import CaptureService
from pipeline.server.providers.arx import ArxProvider
from pipeline.shared.arx import CAMERAS, SOURCES, validate_capture
from pipeline.shared.core import DomainError

BASE_NS = 1_790_000_000_000_000_000
PERIOD_NS = 33_333_333


@pytest.fixture
def profile():
    result = json.loads(Path("configs/arx-x5-direct-teaching.json").read_text())
    result["minimum_frames"] = 2
    return result


@pytest.fixture
def image():
    output = io.BytesIO()
    Image.new("RGB", (32, 24), (10, 20, 30)).save(output, "JPEG", quality=73)
    return output.getvalue()


def arm(index):
    return {
        key: [index + offset] * 7
        for key, offset in (("qpos", 0), ("qvel", 0.1), ("effort", 0.2), ("eef", 0.3))
    }


def raw(
    tmp_path,
    profile,
    image,
    *,
    frames=8,
    offsets=None,
    missing=None,
    receipt_period=PERIOD_NS,
    reverse=None,
    invalid_image=False,
    complete=True,
):
    path = tmp_path / RAW_FILENAME
    journal = RawJournal(
        path, {"session_id": "raw-session", "instruction": "test", "profile": profile}
    )
    for i in range(frames):
        for name in SOURCES:
            if missing == (name, i):
                continue
            stamp = BASE_NS + i * PERIOD_NS + (offsets or {}).get(name, 0)
            if reverse == (name, i):
                stamp = BASE_NS + (i - 2) * PERIOD_NS
            payload = (
                (b"invalid jpeg" if invalid_image else image)
                if name in CAMERAS
                else arm(i)
            )
            journal.enqueue(
                (name, stamp, 10_000_000_000 + i * receipt_period, payload, name)
            )
    journal.close(complete=complete)
    return path


def read_metadata(path):
    with sqlite3.connect(path) as con:
        return {
            k: json.loads(v) for k, v in con.execute("SELECT key,value FROM metadata")
        }


def test_live_quality_latches_gaps_and_detects_silence(tmp_path):
    journal = RawJournal(tmp_path / "quality.raw", {"start_monotonic": 10})
    try:
        for index in range(3):
            for name in SOURCES:
                journal.enqueue((name, BASE_NS + index * PERIOD_NS,
                                 10_000_000_000 + index * PERIOD_NS, b"frame", name))
        assert journal.live_quality(now_ns=10_070_000_000)["state"] == "ok"
        stalled = journal.live_quality(now_ns=10_250_000_000)
        assert stalled["state"] == "stalled"
        assert all(stream["stalled"] for stream in stalled["streams"])
        # Only the head stream has a source-clock gap. Other messages were
        # received normally, so the warning identifies the affected input.
        for index in range(3, 13):
            for name in SOURCES:
                source_ns = BASE_NS + index * PERIOD_NS
                if name == "head":
                    source_ns += 300_000_000
                journal.enqueue((name, source_ns, 10_000_000_000 + index * PERIOD_NS,
                                 b"frame", name))
        quality = journal.live_quality(now_ns=10_410_000_000)
        assert quality["state"] == "warning"
        head = next(s for s in quality["streams"] if s["id"] == "head")
        assert head["gap_count"] == 1
        assert head["max_gap_ms"] == pytest.approx(333.3)
        assert head["rate_hz"] == 30
        assert not head["stalled"]
        # A silent tail must survive the end boundary without claiming that
        # a completed recording is still waiting for sensor messages.
        final = journal.live_quality(now_ns=10_600_000_000, active=False)
        assert final["state"] == "warning"
        assert all(not s["stalled"] for s in final["streams"])
        assert final["streams"][0]["gap_count"] >= 1
    finally:
        journal.close(complete=False)


def test_live_quality_records_initial_and_receipt_gaps(tmp_path):
    journal = RawJournal(tmp_path / "quality.raw", {"start_monotonic": 10})
    try:
        for name in SOURCES:
            journal.enqueue((name, BASE_NS, 10_200_000_000, b"frame", name))
            journal.enqueue((name, BASE_NS + PERIOD_NS, 10_500_000_000, b"frame", name))
        quality = journal.live_quality(now_ns=10_510_000_000)
        assert quality["state"] == "warning"
        assert all(s["gap_count"] == 2 for s in quality["streams"])
        assert all(s["max_source_gap_ms"] == pytest.approx(33.3) for s in quality["streams"])
        assert all(s["max_receive_gap_ms"] == 300 for s in quality["streams"])
        journal.error = "raw 写盘队列溢出"
        assert journal.live_quality(now_ns=10_510_000_000)["state"] == "error"
    finally:
        journal.close(complete=False)


def test_live_quality_reaches_client_and_resets_for_next_episode():
    quality = {"state": "warning", "threshold_ms": 100, "streams": []}
    recorder = ArxRecorder.__new__(ArxRecorder)
    recorder.mutex = threading.RLock()
    recorder.recording_mode = "raw_first"
    recorder.row = {"session_id": "current", "phase": "RECORDING",
                    "previous_session_id": "previous"}
    recorder.sessions = {"previous": {"session_id": "previous", "phase": "STOPPED",
                                      "capture_quality": quality}}
    recorder.writer = SimpleNamespace(journal=SimpleNamespace(live_quality=lambda: quality))
    service = CaptureService.__new__(CaptureService)
    service.adapter = SimpleNamespace(live_status=recorder.live_status)
    service.store = SimpleNamespace(get=lambda kind, key: {"id": key})
    result = service.live_status()
    assert result["capture"]["capture_quality"] == quality
    assert result["previous_capture"]["capture_quality"] == quality
    recorder.row = {"session_id": "next", "phase": "STARTING"}
    recorder.writer = None
    assert service.live_status()["capture"]["capture_quality"] is None


def test_raw_preserves_each_message_and_original_jpeg(tmp_path, profile, image):
    path = raw(tmp_path, profile, image)
    with sqlite3.connect(path) as con:
        assert con.execute("SELECT COUNT(*) FROM samples").fetchone()[0] == 8 * 5
        assert (
            con.execute(
                "SELECT payload FROM samples WHERE stream='head' LIMIT 1"
            ).fetchone()[0]
            == image
        )
    output = tmp_path / "episode.hdf5"
    report = convert_raw(path, output, profile)
    assert report["frames"] == 8 and report["repeated_frames"] == 0
    with h5py.File(output) as handle:
        validate_capture(handle, profile)
        assert bytes(handle["observations/images/head"][0]) == image
        np.testing.assert_array_equal(handle["observations/qpos"][:, 0], np.arange(8))
        assert np.all(np.diff(handle["source_sample_id"][:], axis=0) > 0)
        assert handle["timestamps/source_ns"].dtype == np.dtype("int64")
        assert handle.attrs["complete"]
    assert read_metadata(path)["complete"]


def test_source_time_alignment_ignores_receipt_jitter_and_different_stream_rates(
    tmp_path, profile, image
):
    path = tmp_path / RAW_FILENAME
    journal = RawJournal(path, {"session_id": "independent", "instruction": "test"})
    # Arms run three times faster, with a leading sample. Row-number pairing
    # would select index 0,1,2...; source matching must select arm values 1,4,7...
    for i in range(25):
        for name in ("left_arm", "right_arm"):
            journal.enqueue(
                (
                    name,
                    BASE_NS + (i - 1) * PERIOD_NS // 3,
                    9_000_000_000 + i * 5_000_000,
                    arm(i),
                    name,
                )
            )
    for i in range(8):
        for c, name in enumerate(CAMERAS):
            journal.enqueue(
                (
                    name,
                    BASE_NS + i * PERIOD_NS + c * 3_000_000,
                    10_000_000_000 + i * 150_000_000 + c * 1_000_000,
                    image,
                    name,
                )
            )
    journal.close(complete=True)
    output = tmp_path / "episode.hdf5"
    report = convert_raw(path, output, profile)
    assert report["complete"]
    with h5py.File(output) as h:
        validate_capture(h, profile)
        assert np.all(h["observations/qpos"][:, 0] == 1 + np.arange(8) * 3)
    # Server conversion also uses the acquisition/source axis, rather than
    # interpreting the delayed callback cadence as the recorded motion speed.
    result = ArxProvider().prepare(output, tmp_path / "aligned", profile)
    assert result["frames"] == 8
    assert result["repeated_frames"] == 0
    assert result["alignment_clock"] == "source"
    with h5py.File(tmp_path / "aligned.hdf5") as h:
        assert "source_reference_timestamp_ns" in h


def test_nearest_alignment_preserves_head_timeline_when_offsets_exceed_reference(
    tmp_path, profile, image
):
    path = raw(
        tmp_path,
        profile,
        image,
        frames=9,
        offsets={"left_wrist": 15_000_000, "right_wrist": -15_000_000},
    )
    report = convert_raw(path, tmp_path / "episode.hdf5", profile)
    assert report["frames"] == 9
    assert report["boundary_trimmed_head_frames"] == 0
    assert report["unmatched_head_frames"] == 0
    assert report["max_sensor_skew_ms"] > 20
    assert report["warnings"] and not report["errors"]
    with h5py.File(tmp_path / "episode.hdf5") as h:
        validate_capture(h, profile)


@pytest.mark.parametrize("problem", ["backwards", "invalid-jpeg", "incomplete"])
def test_bad_streams_keep_raw_and_never_publish_complete_hdf5(
    tmp_path, profile, image, problem
):
    kwargs = {
        "backwards": {"reverse": ("head", 3)},
        "invalid-jpeg": {"invalid_image": True},
        "incomplete": {"complete": False},
    }[problem]
    path = raw(tmp_path, profile, image, **kwargs)
    before = path.read_bytes()
    output = tmp_path / "episode.hdf5"
    with pytest.raises(DomainError):
        convert_raw(path, output, profile)
    assert path.read_bytes() == before
    assert not output.exists()
    report = json.loads((tmp_path / "alignment-report.json").read_text())
    assert not report["complete"] and report["errors"]
    assert not list(tmp_path.glob("*.aligning"))


@pytest.mark.parametrize("problem", ["missing-wrist", "missing-head", "skew"])
def test_timing_anomalies_are_reported_and_remain_convertible(
    tmp_path, profile, image, problem
):
    kwargs = {
        "missing-wrist": {"missing": ("left_wrist", 3)},
        "missing-head": {"missing": ("head", 3)},
        "skew": {"offsets": {"left_wrist": -12_000_000, "right_wrist": 12_000_000}},
    }[problem]
    path = raw(tmp_path, profile, image, **kwargs)
    original = path.read_bytes()
    output = tmp_path / "episode.hdf5"
    report = convert_raw(path, output, profile)
    assert report["complete"] and report["warnings"] and not report["errors"]
    assert path.read_bytes() == original
    with h5py.File(output) as h:
        validate_capture(h, profile)
        assert len(h["observations/images/head"]) == (
            7 if problem == "missing-head" else 8
        )
    result = ArxProvider().prepare(output, tmp_path / "aligned", profile)
    assert result["frames"] == 8
    if problem == "missing-wrist":
        assert report["streams"]["left_wrist"]["reused_frames"] == 1
    if problem == "missing-head":
        assert result["repeated_frames"] == 1


def test_overflow_is_latched_and_raw_is_marked_incomplete(tmp_path, image):
    journal = RawJournal(tmp_path / RAW_FILENAME, {}, max_queue_bytes=1)
    journal.enqueue(("head", BASE_NS, 1, image, "head"))
    with pytest.raises(DomainError, match="溢出"):
        journal.check()
    with pytest.raises(DomainError, match="溢出"):
        journal.close(complete=True)
    metadata = read_metadata(journal.path)
    assert not metadata["complete"]
    assert metadata["rejected_messages"] == 1


def message(i, image=None):
    stamp = BASE_NS + i * PERIOD_NS
    return SimpleNamespace(
        header=SimpleNamespace(
            stamp=SimpleNamespace(sec=stamp // 10**9, nanosec=stamp % 10**9),
            frame_id="sensor",
        ),
        data=image,
        joint_pos=[i] * 7,
        joint_vel=[0] * 7,
        joint_cur=[0] * 7,
        end_pos=[0] * 6,
    )


def test_control_snapshots_never_consume_raw_and_start_boundary_is_respected(
    tmp_path, image
):
    tap = RawStreamTap()
    for i in range(4):
        for name in SOURCES:
            tap.observe(name, message(i, image), (10 + i) * 10**9)
    assert tap.control_sample()["qpos"][0] == 3
    assert tap.control_sample() is None
    journal = RawJournal(tmp_path / RAW_FILENAME, {})
    tap.begin(journal, 11.5)
    for name in SOURCES:
        tap.observe(name, message(4, image), 14 * 10**9)
    tap.end(journal)
    tap.observe("head", message(5, image), 15 * 10**9)
    journal.close(complete=True)
    assert read_metadata(journal.path)["counts"] == dict.fromkeys(SOURCES, 3)


def test_short_start_prebuffer_cannot_silently_lose_messages(tmp_path, image):
    tap = RawStreamTap(history_frames=2)
    for i in range(5):
        tap.observe("head", message(i, image), (10 + i) * 10**9)
    journal = RawJournal(tmp_path / RAW_FILENAME, {})
    try:
        with pytest.raises(DomainError, match="缓冲不足"):
            tap.begin(journal, 10)
        assert tap.sink is None
    finally:
        journal.close(complete=False)


def test_callback_does_not_decode_images(tmp_path):
    tap = RawStreamTap()
    journal = RawJournal(tmp_path / RAW_FILENAME, {})
    tap.begin(journal, 1)
    # Intentionally undecodable bytes are still durably retained as raw.
    tap.observe("head", message(1, b"compressed message"), 2 * 10**9)
    tap.end(journal)
    journal.close(complete=True)
    with sqlite3.connect(journal.path) as con:
        assert (
            con.execute("SELECT payload FROM samples").fetchone()[0]
            == b"compressed message"
        )


def test_raw_writer_abort_never_converts(tmp_path, profile, image):
    tap = RawStreamTap()
    source = SimpleNamespace(begin_raw=tap.begin, end_raw=tap.end)
    writer = RawFirstWriter(
        tmp_path / "episode.hdf5",
        profile,
        {"session_id": "abort", "instruction": "test", "start_monotonic": 1},
        source,
        {},
    )
    tap.observe("head", message(1, image), 2 * 10**9)
    writer.close(complete=False)
    assert not writer.path.exists()
    assert not read_metadata(writer.journal.path)["complete"]


def test_existing_output_is_preserved(tmp_path, profile, image):
    path = raw(tmp_path, profile, image)
    output = tmp_path / "episode.hdf5"
    output.write_bytes(b"do not overwrite")
    with pytest.raises(DomainError, match="拒绝覆盖"):
        convert_raw(path, output, profile)
    assert output.read_bytes() == b"do not overwrite"


def test_raw_first_validation_rejects_backwards_message_ids(tmp_path, profile, image):
    path = raw(tmp_path, profile, image)
    output = tmp_path / "episode.hdf5"
    convert_raw(path, output, profile)
    with h5py.File(output, "r+") as handle:
        handle["source_sample_id"][2, 0] = handle["source_sample_id"][0, 0]
    with h5py.File(output) as handle, pytest.raises(DomainError, match="索引无效"):
        validate_capture(handle, profile)


class IndependentSource:
    def __init__(self, image):
        self.tap = RawStreamTap()
        self.image, self.index, self.available = image, 0, True

    def health(self):
        return {"ready": True}

    def read(self):
        if not self.available:
            return None
        self.index += 1
        for name in SOURCES:
            self.tap.observe(name, message(self.index, self.image), time.monotonic_ns())
        return self.tap.control_sample()

    def begin_raw(self, journal, since):
        self.tap.begin(journal, since)

    def end_raw(self, journal):
        self.tap.end(journal)

    def close(self):
        pass


def wait_for(predicate):
    end = time.monotonic() + 5
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.01)
    assert predicate()


@pytest.mark.parametrize("interrupt", [False, True])
def test_recorder_raw_lifecycle_and_stream_failure(
    settings_factory, tmp_path, profile, image, interrupt
):
    settings = settings_factory(
        "client",
        mode="ros2",
        local_roots={"default": str(tmp_path)},
        profiles={
            "arx": {
                "profile": profile,
                "provider": "arx",
                "raw_formats": ["arx_direct_teaching_hdf5_v1"],
            }
        },
        default_profile="arx",
        capture={
            "recording_mode": "raw_first",
            "start_trigger": "immediate",
            "start_timeout": 2,
            "stale_timeout": 0.1,
            "auto_stop": False,
        },
    )
    source = IndependentSource(image)
    recorder = ArxRecorder(settings, source)
    try:
        recorder.start("raw-lifecycle", tmp_path / "raw", "test")
        wait_for(lambda: recorder.status()["frames"] >= 6)
        assert (tmp_path / "raw/episode0" / RAW_FILENAME).exists()
        assert not (tmp_path / "raw/episode0/episode.hdf5").exists()
        if interrupt:
            source.available = False
            wait_for(lambda: recorder.status()["phase"] == "RECOVERY_REQUIRED")
        result = recorder.stop("raw-lifecycle")
        if result.get("pending"):
            wait_for(
                lambda: recorder.status()["phase"] in {"STOPPED", "RECOVERY_REQUIRED"}
            )
            result = recorder.stop("raw-lifecycle")
        episode = tmp_path / "raw/episode0"
        assert (episode / RAW_FILENAME).exists()
        assert result["fail"] is interrupt
        assert (episode / "episode.hdf5").exists() is (not interrupt)
        if not interrupt:
            assert recorder.status()["raw_alignment_report"]["complete"]
    finally:
        recorder.close()


def test_slow_conversion_keeps_status_responsive(
    settings_factory, tmp_path, profile, image, monkeypatch
):
    import pipeline.client.capture_sources.arx_raw as module

    settings = settings_factory(
        "client",
        mode="ros2",
        local_roots={"default": str(tmp_path)},
        profiles={
            "arx": {
                "profile": profile,
                "provider": "arx",
                "raw_formats": ["arx_direct_teaching_hdf5_v1"],
            }
        },
        default_profile="arx",
        capture={
            "recording_mode": "raw_first",
            "start_trigger": "immediate",
            "start_timeout": 2,
            "stale_timeout": 0.1,
            "auto_stop": False,
        },
    )
    entered, release = threading.Event(), threading.Event()
    original = module.convert_raw

    def slow(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return original(*args, **kwargs)

    monkeypatch.setattr(module, "convert_raw", slow)
    source = IndependentSource(image)
    recorder = ArxRecorder(settings, source)
    try:
        recorder.start("slow", tmp_path / "raw", "test")
        wait_for(lambda: recorder.status()["frames"] >= 6)
        assert recorder.stop("slow")["pending"]
        assert entered.wait(2)
        with ThreadPoolExecutor(max_workers=1) as pool:
            status = pool.submit(recorder.status).result(timeout=0.5)
        assert status["phase"] == "STOPPING"
        assert not recorder.health()["ready"]
        assert recorder.stop("slow")["pending"]
        release.set()
        wait_for(lambda: recorder.status()["phase"] == "STOPPED")
        assert recorder.stop("slow")["stopped"]
    finally:
        release.set()
        recorder.close()


def test_published_raw_and_hdf5_keep_existing_episode_numbering(settings_factory):
    service = CaptureService(settings_factory())
    directory = Path(service.create_data_path("倒水", "张三")["path"])
    assert directory.parts[-3:-1] == ("倒水", "张三")

    def publish(key, hdf5):
        row = service.create(
            {
                "idempotency_key": key,
                "dataset_name": "倒水",
                "collector_name": "张三",
                "data_path": str(directory),
                "local_root": "default",
            }
        )
        episode = Path(row["raw_root"]) / "episode0"
        episode.mkdir(parents=True)
        (episode / RAW_FILENAME).write_bytes(b"closed original raw")
        if hdf5:
            (episode / "episode.hdf5").write_bytes(b"converted hdf5")
        service._saved_path(row)
        service.save(row)
        return row

    first = publish("raw-names-001", True)
    assert Path(first["published_raw_path"]) == directory / "episode1.raw"
    assert Path(first["published_path"]) == directory / "episode1.hdf5"
    assert (directory / "episode1.raw").read_bytes() == b"closed original raw"
    second = publish("raw-names-002", False)
    assert Path(second["published_raw_path"]) == directory / "episode2.raw"
    assert Path(second["saved_path"]) == directory / "episode2.raw"
    service._discard(second)
    assert not (directory / "episode2.raw").exists()
    assert Path(first["published_raw_path"]).exists()
    third = publish("raw-names-003", True)
    assert Path(third["published_raw_path"]) == directory / "episode3.raw"
    assert Path(third["published_path"]) == directory / "episode3.hdf5"


def test_pending_stop_is_observed_before_capture_is_saved(
    settings_factory, monkeypatch
):
    service = CaptureService(settings_factory())
    row = service.create(
        {
            "idempotency_key": "pending-stop-001",
            "local_root": "default",
            "local_prefix": "",
            "instruction": "test",
        }
    )
    row.update(state="RECORDING", started_at=time.time())
    service.save(row)
    phase = "STOPPING"
    monkeypatch.setattr(
        service.adapter,
        "stop",
        lambda _: {"stopped": phase == "STOPPED", "pending": phase == "STOPPING"},
    )
    monkeypatch.setattr(
        service.adapter,
        "status",
        lambda: {"session_id": row["id"], "phase": phase, "fail": False},
    )
    assert service.stop(row["id"])["state"] == "STOPPING"
    service.sync_recording_stops()
    assert service.store.get("capture", row["id"])["state"] == "STOPPING"
    phase = "STOPPED"
    service.sync_recording_stops()
    assert service.store.get("capture", row["id"])["state"] == "SAVED"


@pytest.mark.parametrize("conversion_fails", [False, True])
def test_raw_continuous_recording_waits_for_conversion_and_stops_on_failure(
    settings_factory, tmp_path, profile, image, monkeypatch, conversion_fails
):
    import pipeline.client.capture_sources.arx_raw as module

    class ButtonSource(IndependentSource):
        def __init__(self):
            super().__init__(image)
            self.buttons = ArxButtonSequence()
            self.buttons.observe([0, 0], time.monotonic())

        def arm_recording(self, at):
            self.buttons.arm(at)

        def disarm_recording(self):
            self.buttons.disarm()

        def preparation(self):
            return self.buttons.status()

        def recording_started(self, at):
            self.buttons.recording_started(at)

        def read(self):
            sample = super().read()
            if sample:
                sample["qpos"] = [0] * 14
            return sample

    if conversion_fails:

        def fail(*args, **kwargs):
            raise DomainError("simulated alignment failure")

        monkeypatch.setattr(module, "convert_raw", fail)
    settings = settings_factory(
        "client",
        mode="ros2",
        local_roots={"default": str(tmp_path)},
        profiles={
            "arx": {
                "profile": profile,
                "provider": "arx",
                "raw_formats": ["arx_direct_teaching_hdf5_v1"],
            }
        },
        default_profile="arx",
        capture={
            "recording_mode": "raw_first",
            "start_trigger": "arx_buttons",
            "start_timeout": 2,
            "stale_timeout": 1,
            "return_pose_min_frames": 3,
        },
    )
    source = ButtonSource()
    recorder = ArxRecorder(settings, source)
    raw_root = tmp_path / "sessions/continuous-raw/raw"
    try:
        assert recorder.start("continuous-raw", raw_root, "test", continuous=True)[
            "pending"
        ]
        source.buttons.observe([1, 0], time.monotonic())
        wait_for(lambda: recorder.status()["frames"] >= 6)
        source.buttons.observe([0, 1], time.monotonic())
        if conversion_fails:
            wait_for(lambda: recorder.status()["phase"] == "RECOVERY_REQUIRED")
            assert len(recorder.sessions) == 1
            assert not (raw_root / "episode0/episode.hdf5").exists()
            assert read_metadata(raw_root / "episode0" / RAW_FILENAME)["complete"]
        else:
            wait_for(lambda: recorder.status()["session_id"] != "continuous-raw")
            assert recorder.status()["phase"] == "PREPARING"
            assert recorder.sessions["continuous-raw"]["phase"] == "STOPPED"
            assert (raw_root / "episode0/episode.hdf5").exists()
            assert recorder.stop(recorder.status()["session_id"])["cancelled"]
    finally:
        recorder.close()
