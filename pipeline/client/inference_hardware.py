"""Measured readiness shared by inference providers."""
import math


def arm_snapshot(capture, config):
    try:
        snapshot = capture.adapter.joints()
        positions = snapshot.get("positions") if isinstance(snapshot, dict) else None
    except Exception as exc:
        return {"state": "unknown", "ready": False, "error": str(exc)}
    ready = bool(snapshot.get("ready")) if isinstance(snapshot, dict) else False
    target = config.get("prepare_pose")
    if not isinstance(positions, list) or not isinstance(target, list) or len(positions) != len(target):
        return {"state": "unknown", "ready": ready, "positions": positions}
    try:
        differences = [abs(float(a) - float(b)) for a, b in zip(positions, target)]
        if not differences or not all(math.isfinite(value) for value in differences):
            raise ValueError("invalid preparation feedback")
    except (TypeError, ValueError):
        return {"state": "unknown", "ready": False, "positions": positions}
    indices = config.get("prepare_pose_indices", list(range(len(target))))
    if (not isinstance(indices, list) or not indices
            or any(type(index) is not int or index < 0 or index >= len(target) for index in indices)
            or len(set(indices)) != len(indices)):
        return {"state": "unknown", "ready": False, "positions": positions,
                "error": "预备位检查维度配置无效"}
    error = max(differences[index] for index in indices)
    return {"state": "prepared" if ready and error <= float(config.get("prepare_pose_tolerance", 0.08)) else "other",
            "ready": ready, "max_error": error, "all_max_error": max(differences),
            "checked_indices": indices, "positions": positions}
