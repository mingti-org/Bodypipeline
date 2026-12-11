from copy import deepcopy

import pytest
from test_client import request

from pipeline.client.service import CaptureService
from pipeline.client.upload import UploadAgent


def test_idle_background_uses_no_history_scan(settings_factory, monkeypatch):
    settings = settings_factory()
    service = CaptureService(settings)
    row = service.create(request("history-workset"))
    row.update(state="SAVED", upload_state="ACKED")
    service.save(row)
    restarted = CaptureService(settings)

    def history_scan(*args):
        pytest.fail("Idle background work must not scan capture history")

    monkeypatch.setattr(restarted.store, "all", history_scan)
    monkeypatch.setattr(restarted.adapter, "status", lambda: {})
    restarted.sync_continuous()
    restarted.sync_pending_starts()
    restarted.sync_recording_stops()
    assert restarted.background_captures() == []
    assert UploadAgent(restarted).process_once() is False


def test_background_workset_tracks_updates_and_restart(settings_factory):
    settings = settings_factory()
    service = CaptureService(settings)
    row = service.create(request("pending-workset"))
    assert service.background_captures() == []
    row.update(state="SAVED", upload_state="RETRY")
    service.save(row)
    assert [r["id"] for r in service.background_captures()] == [row["id"]]
    restarted = CaptureService(settings)
    assert [r["id"] for r in restarted.background_captures()] == [row["id"]]
    row.update(upload_state="ACKED", conversion_state="RUNNING")
    restarted.save(row)
    assert restarted.background_captures()
    row["conversion_state"] = "DONE"
    restarted.save(row)
    assert restarted.background_captures() == []


def test_unchanged_conversion_is_not_read_or_published_again(
    settings_factory, monkeypatch
):
    service = CaptureService(settings_factory())
    row = service.create(request("conversion-workset"))
    row.update(state="SAVED", conversion_state="RUNNING")
    service.save(row)
    item = {
        "session_id": row["id"], "raw_root": row["raw_root"],
        "conversion_state": "DONE", "conversion_error": None,
        "conversion_finished_at": 1,
        "raw_alignment_report": {"complete": True},
    }
    publications = []
    monkeypatch.setattr(service, "_saved_path", lambda row: publications.append(row["id"]))
    service._sync_conversion_status({"conversion_sessions": [item]})
    original_get = service.store.get
    reads = []

    def get(*args):
        reads.append(args)
        return original_get(*args)

    monkeypatch.setattr(service.store, "get", get)
    service._sync_conversion_status({"conversion_sessions": [deepcopy(item)]})
    assert reads == []
    assert publications == [row["id"]]
    # A local change must invalidate the synchronization result.
    row = original_get("capture", row["id"])
    row["discard_after_stop"] = True
    service.save(row)
    monkeypatch.setattr(service, "_discard", lambda row: publications.append("discard"))
    service._sync_conversion_status({"conversion_sessions": [item]})
    assert publications[-1] == "discard"


def test_interrupted_continuous_sync_is_retried(settings_factory, monkeypatch):
    service = CaptureService(settings_factory())
    item = {"session_id": "episode", "continuous_group_id": "group", "created_at": 1}
    monkeypatch.setattr(service.adapter, "status", lambda: {"continuous_sessions": [item]})
    calls = []

    def synchronize(items, group):
        calls.append(group)
        return len(calls) > 1

    monkeypatch.setattr(service, "_sync_continuous_group", synchronize)
    for _ in range(3):
        service.sync_continuous()
    assert calls == ["group", "group"]
