from types import SimpleNamespace

import h5py
import numpy as np
import pytest
from fastapi.testclient import TestClient
from test_arx_capture import create_raw, profile

from pipeline.client.app import create_app
from pipeline.client.replay import ReplayService
from pipeline.client.replay_providers.arx import ArxReplayProvider
from pipeline.shared.capture_formats import ARX_ALIGNED_SCHEMA
from pipeline.shared.core import DomainError


def provider():
    return ArxReplayProvider({}, profile())


def aligned(path, frames=60):
    values = np.zeros((frames, 14))
    values[:, 0] = np.sin(np.arange(frames) / 10)
    values[:, 1] = 1.4
    values[:, 2] = 1.0
    values[:, 6] = -0.7
    values[:, 7:] = values[:, :7]
    with h5py.File(path, "w") as handle:
        handle.attrs.update(schema=ARX_ALIGNED_SCHEMA, fps=30)
        handle["observation.state"] = values
    return values


def test_reference_uses_measured_state_even_with_processed_gripper_commands(tmp_path):
    path = tmp_path / "fixture.hdf5"
    values = aligned(path)
    with h5py.File(path, "a") as h:
        h.attrs["replay_gripper_source"] = "action"
        h["action"] = values + 2
    original = path.read_bytes()
    reference = provider().reference(path)
    np.testing.assert_array_equal(reference["positions"], values)
    assert reference["metadata"]["gripper_source"] == "state"
    assert reference["metadata"]["playback_gripper_source"] == "action"
    assert reference["frame_indices"] == list(range(60))
    assert reference["times"][-1] == pytest.approx(59 / 30)
    assert reference["decimated"] is False
    assert path.read_bytes() == original
    # Existing execution still honors explicit action gripper selection.
    from pipeline.client.replay_providers.arx_formats import trajectory

    replay, _ = trajectory(path, profile())
    assert replay[0, 6] == pytest.approx(1.3)


def test_raw_reference_preserves_actual_timestamps_and_gaps(tmp_path):
    path = create_raw(tmp_path / "raw.hdf5", profile(), count=4)
    with h5py.File(path, "a") as h:
        h["timestamps/monotonic"][:] = [10, 10.04, 11.04, 11.10]
        expected = h["observations/qpos"][:]
    reference = provider().reference(path)
    assert reference["frames"] == 4
    assert reference["times"] == pytest.approx([0, 0.04, 1.04, 1.10])
    assert reference["break_before"] == [False, False, True, False]
    np.testing.assert_array_equal(reference["positions"], expected)


def test_overview_is_bounded_and_keeps_endpoints_and_brief_excursion(tmp_path):
    path = tmp_path / "large.hdf5"
    aligned(path, 15000)
    with h5py.File(path, "a") as h:
        h["observation.state"][7311, 4] = 2.9
    reference = provider().reference(path)
    assert reference["decimated"]
    indices = reference["frame_indices"]
    assert indices[0] == 0 and indices[-1] == 14999
    assert 7311 in indices
    assert len(indices) <= 4096
    assert len(indices) == len(reference["times"]) == len(reference["positions"])
    assert np.all(np.diff(indices) > 0)


def test_reference_api_no_controls_no_preparation_and_path_guards(
    settings_factory, tmp_path, monkeypatch
):
    path = tmp_path / "capture.hdf5"
    aligned(path)
    settings = settings_factory(
        replay={"enabled": False, "roots": {"reference": str(tmp_path)}}
    )
    app = create_app(settings, background=False)
    app.state.replay.provider = provider()

    def forbidden(*args, **kwargs):
        raise AssertionError(
            "Reference preview must not touch robot or prepare execution"
        )

    for name in ["start", "stop", "status"]:
        monkeypatch.setattr(app.state.replay, name, forbidden)
    monkeypatch.setattr(app.state.replay.provider, "prepare", forbidden)
    monkeypatch.setattr(app.state.service.adapter, "joints", forbidden)
    with TestClient(app) as client:
        assert (
            client.get(
                "/api/replay/reference", params={"root": "reference", "path": path.name}
            ).status_code
            == 401
        )
        client.headers["Authorization"] = "Bearer " + settings.token
        response = client.get(
            "/api/replay/reference", params={"root": "reference", "path": path.name}
        )
        assert response.status_code == 200, response.text
        data = response.json()
        assert data["source"]["name"] == path.name and len(data["source"]["id"]) > 10
        assert len(data["positions"]) == 60
        for root, relative, expected in [
            ("wrong", path.name, 400),
            ("reference", "../capture.hdf5", 400),
            ("reference", str(path), 400),
            ("reference", "missing.hdf5", 404),
        ]:
            assert (
                client.get(
                    "/api/replay/reference", params={"root": root, "path": relative}
                ).status_code
                == expected
            )
        linked = tmp_path / "linked.hdf5"
        linked.symlink_to(path)
        assert (
            client.get(
                "/api/replay/reference",
                params={"root": "reference", "path": linked.name},
            ).status_code
            == 400
        )
        assert app.state.replay.row["state"] == "IDLE"
        assert client.get("/api/captures").json() == []


def test_file_changes_during_preview_are_rejected(settings_factory, tmp_path):
    file = tmp_path / "fixture.hdf5"
    aligned(file)
    capture = SimpleNamespace(lock=None, profile=profile(), roots={}, store=None)
    settings = settings_factory(replay={"roots": {"ref": str(tmp_path)}})
    replay = ReplayService(settings, capture)

    def changing(path):
        with path.open("ab") as stream:
            stream.write(b"changed")
        return {}

    replay.provider = SimpleNamespace(reference=changing)
    with pytest.raises(DomainError, match="正在变化"):
        replay.reference("ref", file.name)


def test_invalid_positions_and_unfinished_capture_are_rejected(tmp_path):
    path = tmp_path / "invalid.hdf5"
    aligned(path)
    with h5py.File(path, "a") as h:
        h["observation.state"][2, 0] = float("nan")
    with pytest.raises(DomainError):
        provider().reference(path)
    raw = create_raw(tmp_path / "unfinished.hdf5", profile(), count=3)
    with h5py.File(raw, "a") as h:
        h.attrs["complete"] = False
    with pytest.raises(DomainError):
        provider().reference(raw)
