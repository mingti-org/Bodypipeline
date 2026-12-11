"""Retain identity of a workbench-owned policy process across Client reloads."""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import time
from pathlib import Path

from pipeline.shared.core import atomic_json


def identity(pid):
    root = Path('/proc') / str(pid)
    stat = root.joinpath('stat').read_text().rsplit(')', 1)[1].split()
    if stat[0] == 'Z' or root.stat().st_uid != os.getuid() or os.getpgid(pid) != pid:
        raise ProcessLookupError(pid)
    return {'pid': pid, 'start_ticks': stat[19],
            'command_sha256': hashlib.sha256(root.joinpath('cmdline').read_bytes()).hexdigest()}


class OwnedPolicyProcess:
    def __init__(self, record):
        self.record = record
        self.pid = record['pid']
        self.returncode = None

    @staticmethod
    def remember(path, pid):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        atomic_json(Path(path), identity(pid))

    @classmethod
    def restore(cls, path):
        try:
            record = json.loads(Path(path).read_text())
            if identity(record['pid']) == record:
                return cls(record)
        except (OSError, ValueError, KeyError, TypeError, IndexError):
            pass
        return None

    def poll(self):
        try:
            if identity(self.pid) == self.record:
                return None
        except (OSError, ValueError, IndexError):
            pass
        self.returncode = 0
        return self.returncode

    def wait(self, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout
        while self.poll() is None:
            if deadline is not None and time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(['policy', str(self.pid)], timeout)
            time.sleep(.05)
        return self.returncode
