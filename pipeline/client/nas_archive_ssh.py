"""Send a sealed episode to the forced SSH command on Orion."""

import hashlib
import json
import os
import re
import subprocess
import tempfile
import threading
from pathlib import Path

from pipeline.shared.core import DomainError, digest

COMMAND = "grus-capture-archive-v1"


class SshArchive:
    def __init__(self, config):
        self.host = config.get("host", "")
        user = config.get("user", "")
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*", self.host):
            raise DomainError("NAS SSH host 无效")
        if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_-]*", user):
            raise DomainError("NAS SSH user 无效")
        identity = Path(config.get("identity_file", ""))
        known_hosts = Path(config.get("known_hosts_file", ""))
        if not all(path.is_absolute() and path.is_file() for path in (identity, known_hosts)):
            raise DomainError("NAS SSH 密钥或主机公钥文件不存在")
        self.command = [
            "ssh", "-F", "/dev/null", "-T", "-i", str(identity),
            "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes",
            "-o", "StrictHostKeyChecking=yes",
            "-o", f"UserKnownHostsFile={known_hosts}",
            "-o", "GlobalKnownHostsFile=/dev/null",
            "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=10",
            "-o", "ServerAliveCountMax=3",
            f"{user}@{self.host}", COMMAND,
        ]

    def upload(self, relative, target, manifest, files, chunk_bytes, progress, cancel, stop):
        request = json.dumps({"path": relative.as_posix(), "manifest": manifest})
        receipt = {"state": "COMMITTED", "path": str(target), "manifest_hash": digest(manifest)}
        with tempfile.TemporaryFile() as errors, subprocess.Popen(
            self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
        ) as process:
            finished = threading.Event()

            def watch():
                while not finished.wait(0.2):
                    if cancel.is_set() or stop.is_set():
                        process.kill()
                        return

            watcher = threading.Thread(target=watch, daemon=True)
            watcher.start()
            try:
                process.stdin.write(request.encode("utf-8") + b"\n")
                process.stdin.flush()
                response = self._response(process.stdout)
                if response == {"state": "UPLOAD"}:
                    completed = 0
                    for item in files:
                        with item["source"].open("rb") as stream:
                            remaining = item["size_bytes"]
                            while remaining:
                                block = stream.read(min(remaining, chunk_bytes))
                                if not block:
                                    raise DomainError("源文件在归档时被截断")
                                process.stdin.write(block)
                                remaining -= len(block)
                                completed += len(block)
                                progress(completed)
                    process.stdin.close()
                    response = self._response(process.stdout)
                else:
                    process.stdin.close()
                if process.wait(timeout=10) or response != receipt:
                    raise DomainError("NAS SSH 归档没有返回匹配的提交回执")
            except (OSError, ValueError, DomainError, subprocess.TimeoutExpired) as exc:
                if process.poll() is None:
                    process.kill()
                process.wait()
                if cancel.is_set() or stop.is_set():
                    raise DomainError("NAS 归档已取消") from exc
                errors.seek(0)
                detail = errors.read(2048).decode(errors="replace").strip()
                raise DomainError(f"NAS SSH 归档失败：{detail or exc}") from exc
            finally:
                finished.set()
                watcher.join()

    @staticmethod
    def _response(stream):
        line = stream.readline(4096)
        if not line.endswith(b"\n"):
            raise DomainError("NAS SSH 归档响应不完整")
        return json.loads(line)

    def verify(self, relative, manifest_hash):
        request = dict(operation="verify", path=relative.as_posix(), manifest_hash=manifest_hash)
        result = subprocess.run(
            self.command, input=json.dumps(request) + "\n", text=True,
            capture_output=True, timeout=1800,
        )
        if result.returncode or json.loads(result.stdout) != {"state": "VERIFIED"}:
            raise DomainError("Orion 归档回读失败：" + result.stderr[-2048:].strip())

    def restore(self, relative, manifest_hash, files, directory):
        request = dict(operation="restore", path=relative.as_posix(), manifest_hash=manifest_hash)
        with tempfile.TemporaryFile() as errors, subprocess.Popen(
            self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
        ) as process:
            timer = threading.Timer(1800, process.kill)
            timer.daemon = True
            timer.start()
            try:
                process.stdin.write(json.dumps(request).encode() + b"\n")
                process.stdin.close()
                if self._response(process.stdout) != {"state": "VERIFIED"}:
                    raise DomainError("Orion 未确认可恢复归档")
                for spec in files:
                    remaining = spec["size_bytes"]
                    checksum = hashlib.sha256()
                    with (directory / spec["path"]).open("xb") as output:
                        while remaining:
                            block = process.stdout.read(min(remaining, 1024 * 1024))
                            if not block:
                                raise DomainError("Orion 恢复文件不完整")
                            output.write(block)
                            checksum.update(block)
                            remaining -= len(block)
                        output.flush()
                        os.fsync(output.fileno())
                    if checksum.hexdigest() != spec["sha256"]:
                        raise DomainError("恢复文件 SHA-256 不匹配")
                if process.stdout.read(1) or process.wait(timeout=10):
                    raise DomainError("Orion 恢复响应不完整")
            finally:
                timer.cancel()
                if process.poll() is None:
                    process.kill()
                process.wait()
