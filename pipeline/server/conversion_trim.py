"""Shared, dependency-light frame plans for conversion-time trimming.

The standalone LeTools worker and the RobotProvider prepare entry point both
use this module.  It intentionally imports neither Server job runners nor
LeTools/PyAV so it can run inside every conversion worker.
"""

from __future__ import annotations

from . import static_intervals, stationary_trim

PLAN_VERSION = 1
MODE_STATIONARY = "trim_idle_frames"
MODE_STATIC = "trim_static_intervals"
MODES = (MODE_STATIONARY, MODE_STATIC)


def normalize_ranges(item: dict, length: int) -> list[tuple[int, int]]:
    """Return validated, ordered, non-overlapping kept frame ranges."""

    if not isinstance(length, int) or isinstance(length, bool) or length < 0:
        raise ValueError("Episode 帧数无效")
    if item.get("status") == "removed":
        return []
    raw = item.get("keep_ranges")
    if raw is None:
        raw = [[item.get("keep_start", 0), item.get("keep_stop", length)]]
    if not isinstance(raw, (list, tuple)):
        raise ValueError("保留区间必须是 [start, stop] 数组列表")
    ranges: list[tuple[int, int]] = []
    for value in raw:
        if not isinstance(value, (list, tuple)) or len(value) != 2:
            raise ValueError("保留区间必须是 [start, stop] 数组")
        start, stop = value
        if (
            isinstance(start, bool)
            or isinstance(stop, bool)
            or not isinstance(start, int)
            or not isinstance(stop, int)
        ):
            raise ValueError("保留区间端点必须是整数")
        if not 0 <= start < stop <= length:
            raise ValueError("保留区间超出 Episode 帧范围")
        if ranges and start < ranges[-1][1]:
            raise ValueError("保留区间重叠或未排序")
        if ranges and start == ranges[-1][1]:
            ranges[-1] = (ranges[-1][0], stop)
        else:
            ranges.append((start, stop))
    return ranges


def _detector(mode: str):
    if mode == MODE_STATIONARY:
        return stationary_trim
    if mode == MODE_STATIC:
        return static_intervals
    raise ValueError(f"不支持的转换裁剪模式：{mode}")


def plan_episode(mode: str, values, policy: dict, source_index: int) -> dict:
    """Plan one Episode with the exact algorithm used by legacy workers."""

    detector = _detector(mode)
    detection = detector.detect_dataset({source_index: values}, policy)
    rows = detection.get("episodes") or []
    if len(rows) != 1 or rows[0].get("episode_index") != source_index:
        raise ValueError("单集检测结果与输入 Episode 编号不一致")
    row = rows[0]
    ranges = normalize_ranges(row, int(row["frames"]))
    return {
        "version": PLAN_VERSION,
        "mode": mode,
        "source_episode_index": source_index,
        "algorithm": detection["algorithm"],
        "policy": dict(policy),
        "detection_policy": detection.get("policy") or {},
        "row": row,
        "ranges": [[start, stop] for start, stop in ranges],
        "frames": int(row["frames"]),
        "output_frames": sum(stop - start for start, stop in ranges),
    }


def conversion_error(mode: str, plan: dict) -> str | None:
    """Return the legacy entry point's rejection reason, if any."""

    row = plan.get("row") or {}
    if mode == MODE_STATIONARY:
        if row.get("status") == "removed":
            return "转换内的首尾裁剪不允许删除整段 Episode"
        return None
    if mode == MODE_STATIC:
        if row.get("status") in {"invalid", "too_short"}:
            return str(
                row.get("reason")
                or f"Episode {plan.get('source_episode_index')} 无法检测静止帧"
            )
        if not plan.get("ranges"):
            return "转换内的静止帧裁剪不允许删除整段 Episode"
        return None
    raise ValueError(f"不支持的转换裁剪模式：{mode}")


def summarize_plans(mode: str, plans: list[dict], fps: float) -> dict:
    detector = _detector(mode)
    return detector.summarize([plan["row"] for plan in plans], float(fps))


__all__ = [
    "MODES",
    "MODE_STATIONARY",
    "MODE_STATIC",
    "PLAN_VERSION",
    "conversion_error",
    "normalize_ranges",
    "plan_episode",
    "summarize_plans",
]
