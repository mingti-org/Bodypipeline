import hashlib
import io
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipeline.client.ssh_upload import upload_destination, upload_package
from pipeline.client.upload import UploadAgent
from pipeline.shared.core import DomainError


def upload_fixture(tmp_path):
    data = tmp_path / "captures"
    public = data / "倒水任务" / "sjm" / "20261023" / "episode7.hdf5"
    session = data / ".bodypipeline" / "sessions" / "capture-id"
    raw = session / "raw"
    raw.mkdir(parents=True)
    package = session / "episode.hdf5"
    package.write_bytes(b"sealed-package" * 100)
    settings = SimpleNamespace(capture={
        "data_root": str(data),
        "upload_ssh": {
            "host": "receiver", "port": 60011, "user": "collector",
            "root": "/data/share/robotsdata/arx",
            "identity_file": "/private/upload-key",
            "known_hosts_file": "/private/upload-hosts",
        },
    })
    row = {
        "id": "capture-id", "raw_root": str(raw),
        "published_path": str(public), "state": "SAVED",
        "upload_state": "UPLOADING",
    }
    manifest = {"files": [{
        "path": "episode.hdf5", "size_bytes": package.stat().st_size,
        "sha256": hashlib.sha256(package.read_bytes()).hexdigest(),
    }]}
    return settings, row, manifest, package


class Process:
    def __init__(self, result=0):
        self.stdout = io.StringIO("  1,400 100% 1.0MB/s 0:00:00\n")
        self.result = result

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def wait(self):
        return self.result


def test_public_name_and_unicode_directory_survive_ssh_upload(tmp_path, monkeypatch):
    settings, row, manifest, package = upload_fixture(tmp_path)
    commands = []

    def start(command, **kwargs):
        commands.append(command)
        return Process()

    monkeypatch.setattr("pipeline.client.ssh_upload.subprocess.Popen", start)
    progress = []
    receipt = upload_package(settings, row, manifest, progress.append)
    expected = "/data/share/robotsdata/arx/倒水任务/sjm/20261023/episode7.hdf5"
    assert receipt["remote_path"] == expected
    assert receipt["state"] == "COMMITTED"
    assert progress[-1] == package.stat().st_size
    command = commands[0]
    assert command[-1] == "collector@receiver:."
    assert "/./倒水任务/sjm/20261023/episode7.hdf5" in command[-2]
    assert "--partial-dir=.rsync-partial" in command
    assert "--delay-updates" in command
    assert "--remove-source-files" not in command
    assert Path(command[-2]).samefile(package)
    assert package.read_bytes() == b"sealed-package" * 100


def test_public_path_outside_capture_root_is_rejected(tmp_path):
    settings, row, _, _ = upload_fixture(tmp_path)
    row["published_path"] = str(tmp_path / "other/episode7.hdf5")
    with pytest.raises(ValueError):
        upload_destination(settings, row)


@pytest.mark.parametrize("exit_code, expected_state", [(0, "ACKED"), (12, "RETRY")])
def test_agent_waits_for_transport_success_and_keeps_source(
    tmp_path, monkeypatch, exit_code, expected_state
):
    settings, row, manifest, package = upload_fixture(tmp_path)
    service = SimpleNamespace(settings=settings)
    agent = UploadAgent(service)
    monkeypatch.setattr(agent, "package", lambda row: manifest)
    monkeypatch.setattr(agent, "update", lambda cid, **changes: row.update(changes))
    monkeypatch.setattr(
        "pipeline.client.ssh_upload.subprocess.Popen",
        lambda *args, **kwargs: Process(exit_code),
    )

    def unexpected_http(*args, **kwargs):
        raise AssertionError("SSH destination must not upload to the HTTP server")

    monkeypatch.setattr("pipeline.client.upload.httpx.Client", unexpected_http)
    agent.upload(row)
    assert row["upload_state"] == expected_state
    assert package.exists()
    assert row["state"] == "SAVED"
    if exit_code:
        assert row.get("receipt") is None
        assert row["retry_at"] > 0
    else:
        assert row["receipt"]["remote_path"].endswith("/episode7.hdf5")


def test_changed_package_never_starts_transfer(tmp_path, monkeypatch):
    settings, row, manifest, package = upload_fixture(tmp_path)
    package.write_bytes(b"changed")
    with pytest.raises(DomainError, match="封存后文件发生变化"):
        upload_package(settings, row, manifest, lambda done: None)
