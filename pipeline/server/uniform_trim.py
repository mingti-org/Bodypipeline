"""Pure, shared preflight for uniform dataset trimming (half-open intervals)."""

from decimal import Decimal, InvalidOperation, ROUND_HALF_UP


def uniform_plan(episodes, fps, rule):
    if not isinstance(rule, dict) or set(rule) - {"mode", "unit", "head", "tail", "start", "stop"}:
        raise ValueError("统一裁剪参数无效")
    mode, unit = rule.get("mode"), rule.get("unit", "frames")
    if mode not in {"edges", "interval"} or unit not in {"frames", "seconds"}:
        raise ValueError("裁剪方式或单位无效")
    allowed = {"mode", "unit", "head", "tail"} if mode == "edges" else {"mode", "unit", "start", "stop"}
    if set(rule) - allowed:
        raise ValueError("不能混用首尾裁剪与区间裁剪参数")

    def frames(key):
        value = rule.get(key, 0)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("裁剪长度必须是非负数字")
        try:
            amount = Decimal(str(value))
            if not amount.is_finite() or amount < 0:
                raise ValueError("裁剪长度必须是有限非负数")
            if unit == "frames" and amount != amount.to_integral_value():
                raise ValueError("帧数必须是整数")
            return int((amount * (Decimal(str(fps)) if unit == "seconds" else 1)).quantize(Decimal(1), rounding=ROUND_HALF_UP))
        except InvalidOperation as exc:
            raise ValueError("裁剪长度无效") from exc

    a, b = (frames("head"), frames("tail")) if mode == "edges" else (frames("start"), frames("stop"))
    if (mode == "edges" and a + b < 1) or (mode == "interval" and a >= b):
        raise ValueError("裁剪至少需要删除一帧；区间终点须大于起点")
    rows = []
    for episode in episodes:
        index, length = episode.index, episode.length
        error = None
        if mode == "edges":
            keep = [[a, length - b]]
            removed = a + b
            if removed >= length:
                error = "首尾删除长度超过可裁剪范围，必须至少保留一帧"
        else:
            keep = ([[0, a]] if a else []) + ([[b, length]] if b < length else [])
            removed = b - a
            if b > length:
                error = "删除区间超出 Episode 长度"
            elif removed >= length:
                error = "不能删除整个 Episode，必须至少保留一帧"
        rows.append({"episode_index": index, "frames": length, "keep_ranges": [] if error else keep,
                     "keep_frames": max(0, length - removed), "removed_frames": removed,
                     "status": "invalid" if error else "trimmed", "error": error,
                     "reason": "整个数据集统一裁剪"})
    if not rows or [r["episode_index"] for r in rows] != list(range(len(rows))):
        raise ValueError("Episode 编号必须连续；请先处理回收站或修复元数据")
    return {"valid": all(not r["error"] for r in rows), "episodes": rows, "fps": fps,
            "episode_count": len(rows), "frames": sum(r["frames"] for r in rows),
            "frames_removed": sum(r["removed_frames"] for r in rows),
            "frames_kept": sum(r["keep_frames"] for r in rows),
            "resolved": {"mode": mode, "unit": "frames", **(dict(head=a, tail=b) if mode == "edges" else dict(start=a, stop=b))}}
