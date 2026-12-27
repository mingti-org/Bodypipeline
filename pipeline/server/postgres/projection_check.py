"""Projection consistency classification for resumable migrations."""

from __future__ import annotations

from collections import Counter

from pipeline.shared.core import canonical

CONSISTENT = "consistent"
GAP = "gap"
CONFLICT = "conflict"

_RANK = {CONSISTENT: 0, GAP: 1, CONFLICT: 2}


def combine_statuses(*statuses: str) -> str:
    return max(statuses, key=lambda status: _RANK[status], default=CONSISTENT)


def content_hash_status(actual: str | None, expected: str) -> str:
    if actual is None:
        return GAP
    return CONSISTENT if actual == expected else CONFLICT


def _row_key(row, keys: tuple[str, ...]) -> bytes:
    return canonical({key: row.get(key) for key in keys})


def rows_status(actual_rows, expected_rows) -> str:
    expected = [dict(row) for row in expected_rows]
    if not expected:
        return CONSISTENT if not actual_rows else CONFLICT
    keys = tuple(
        sorted(set().union(*(set(row.keys()) for row in expected)))
    )
    expected_counts = Counter(_row_key(row, keys) for row in expected)
    actual_counts = Counter(
        _row_key(dict(row), keys) for row in actual_rows
    )
    if actual_counts == expected_counts:
        return CONSISTENT
    if all(
        expected_counts.get(key, 0) >= count
        for key, count in actual_counts.items()
    ):
        return GAP
    return CONFLICT
