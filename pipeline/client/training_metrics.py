"""Bounded, read-only loss history from the training worker's durable journal."""
from __future__ import annotations

import hashlib
import json
import math
import os
import threading
from collections import OrderedDict

FIELDS = (
    "actor/total_loss", "actor/bc_ref_loss", "actor/bc_human_loss", "actor/q1_mean",
    "warmup/critic_updates", "warmup/failed", "replay/trainable_records",
    "warmup/replay_seeded", "warmup/actor_eligible", "schedule/critic_updates",
    "schedule/progress", "train/actor_lr", "train/critic_lr",
    "train/critic_updates", "train/actor_updates", "sac/actor_loss",
    "sac/critic_loss", "actor/bc_loss", "warmup/consecutive_joint_updates",
    "warmup/converged", "episode/success", "replay/episodes",
    "actor/weighted_q", "actor/weighted_bc", "actor/q_pi",
    "actor/q_weight", "actor/bc_weight", "actor/actor_warmup_loss_only",
)


class TrainingMetricHistory:
    def __init__(self, *, byte_limit=2 * 1024 * 1024, row_limit=1000, journal="runs/*/*/training_updates.jsonl"):
        self.byte_limit, self.row_limit = byte_limit, row_limit
        self.journal = journal
        self.cache = OrderedDict()
        self.lock = threading.Lock()

    def _files(self, root):
        files = []
        for candidate in sorted(root.glob(self.journal)):
            try:
                path = candidate.resolve(strict=True)
                if not path.is_relative_to(root) or path != candidate or not path.is_file():
                    continue
                stat = path.stat()
            except FileNotFoundError:
                continue
            files.append((path, stat.st_size, stat.st_mtime_ns, stat.st_dev, stat.st_ino))
        return files

    @staticmethod
    def _row(line, run):
        try:
            value = json.loads(line)
        except (ValueError, UnicodeDecodeError):
            return None
        if not isinstance(value, dict):
            return None
        row = {}
        for field in FIELDS:
            number = value.get(field)
            if (type(number) is int and abs(number) <= 2**53
                    or type(number) is float and math.isfinite(number)):
                row[field] = number
        return {**row, "run": run} if row else None

    def read_page(self, root, cursor=None):
        """Page through every journal, then poll from the last complete line."""
        root = root.resolve()
        files = self._files(root)
        runs = [(path.parent.name if path.parent == root else path.parent.relative_to(root).as_posix()) for path, *_ in files]
        manifest = [(run, dev, ino) for run, (_, _, _, dev, ino) in zip(runs, files)]
        revision = hashlib.sha256(json.dumps(manifest).encode()).hexdigest()[:24]
        index = offset = 0
        reset = False
        if cursor:
            try:
                current, file_index, file_offset = cursor.split(":")
                index, offset = int(file_index), int(file_offset)
                if (current != revision or not 0 <= index < max(1, len(files))
                        or not 0 <= offset <= (files[index][1] if files else 0)):
                    raise ValueError("stale cursor")
            except ValueError:
                index = offset = 0
                reset = True

        rows = []
        budget = self.byte_limit
        more = False
        while files:
            path, size, _, dev, ino = files[index]
            if offset == size:
                if index == len(files) - 1:
                    break
                index, offset = index + 1, 0
                continue
            if budget <= 0 or len(rows) >= self.row_limit:
                more = True
                break
            with path.open("rb") as stream:
                stat = os.fstat(stream.fileno())
                if (stat.st_dev, stat.st_ino) != (dev, ino) or stat.st_size < size:
                    return {"rows": [], "next_cursor": None, "reset": True, "has_more": True}
                if offset:
                    stream.seek(offset - 1)
                    if stream.read(1) != b"\n":
                        return {"rows": [], "next_cursor": None, "reset": True, "has_more": True}
                partial = False
                while offset < size and budget > 0 and len(rows) < self.row_limit:
                    # At most one journal line beyond the page byte budget.
                    line = stream.readline(size - offset)
                    if not line.endswith(b"\n"):
                        # Only the latest run may still be appending this line.
                        if index == len(files) - 1:
                            partial = True
                            break
                        offset = size
                        break
                    offset += len(line)
                    budget -= len(line)
                    row = self._row(line, runs[index])
                    if row:
                        rows.append(row)
            if partial:
                break

        return {
            "rows": rows, "runs": runs, "latest_run": runs[-1] if runs else None,
            "updated_at": max((stamp / 1e9 for _, _, stamp, *_ in files), default=None),
            "next_cursor": f"{revision}:{index}:{offset}", "reset": reset, "has_more": more,
        }

    def read(self, root):
        root = root.resolve()
        files = self._files(root)
        fingerprint = tuple(files)
        key = str(root)
        with self.lock:
            if key in self.cache and self.cache[key][0] == fingerprint:
                self.cache.move_to_end(key)
                return self.cache[key][1]
            rows, truncated = [], len(files) > 8
            for path, size, *_ in files[-8:]:
                with path.open("rb") as stream:
                    start = max(0, size - self.byte_limit)
                    if start:
                        stream.seek(start - 1)
                        if stream.read(1) != b"\n":
                            stream.readline()
                        truncated = True
                    content = stream.read(self.byte_limit)
                # An in-flight final line must not turn into a partial observation.
                lines = content.splitlines()
                if content and not content.endswith(b"\n"):
                    lines = lines[:-1]
                run = (path.parent.name if path.parent == root else path.parent.relative_to(root).as_posix())
                for line in lines:
                    row = self._row(line, run)
                    if row:
                        rows.append(row)
            result = {
                "rows": rows[-self.row_limit:],
                "updated_at": max((stamp / 1e9 for _, _, stamp, *_ in files), default=None),
                "truncated": truncated or len(rows) > self.row_limit,
                "row_limit": self.row_limit,
                "latest_run": (files[-1][0].parent.name if files[-1][0].parent == root else files[-1][0].parent.relative_to(root).as_posix()) if files else None,
            }
            self.cache[key] = (fingerprint, result)
            self.cache.move_to_end(key)
            while len(self.cache) > 8:
                self.cache.popitem(last=False)
            return result
