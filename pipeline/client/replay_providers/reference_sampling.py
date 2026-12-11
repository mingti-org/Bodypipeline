"""Bounded read-only reference overview preserving endpoints and joint extrema."""

import numpy as np


def select_reference_indices(values, max_points=4096):
    count, dimensions = values.shape
    if count <= max_points:
        return np.arange(count, dtype=int)
    per_bucket = 2 * dimensions + 2
    buckets = max(1, (max_points - 2) // per_bucket)
    selected = {0, count - 1}
    edges = np.linspace(0, count, buckets + 1, dtype=int)
    for start, end in zip(edges[:-1], edges[1:]):
        block = values[start:end]
        selected.update((start, end - 1))
        selected.update((start + np.argmin(block, axis=0)).tolist())
        selected.update((start + np.argmax(block, axis=0)).tolist())
    return np.array(sorted(selected), dtype=int)
