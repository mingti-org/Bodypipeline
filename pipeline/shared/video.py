"""Helpers for LeRobot video feature metadata."""

from __future__ import annotations


def video_frame_size(name: str, feature: dict) -> tuple[int, int]:
    """Return ``(height, width)`` for an RGB video feature.

    LeTools emits LeRobot v3 features in CHW order (``[3, H, W]``) while
    imported datasets may still use HWC (``[H, W, 3]``). Use ``names`` when
    present and otherwise accept either axis that places channels at 3.
    """

    shape = feature.get("shape") if isinstance(feature, dict) else None
    if (
        not isinstance(shape, list)
        or len(shape) != 3
        or not all(type(value) is int and value > 0 for value in shape)
    ):
        raise ValueError(f"{name} 视频特征 shape 无效")
    names = feature.get("names")
    if (
        isinstance(names, list)
        and len(names) == 3
        and all(isinstance(value, str) for value in names)
    ):
        positions = {value: index for index, value in enumerate(names)}
        if all(key in positions for key in ("channels", "height", "width")):
            channels = shape[positions["channels"]]
            if channels != 3:
                raise ValueError(f"{name} 视频特征 shape 无效")
            return _checked_size(
                name,
                feature,
                shape[positions["height"]],
                shape[positions["width"]],
            )
    candidates = []
    if shape[0] == 3:
        candidates.append((shape[1], shape[2]))
    if shape[2] == 3:
        candidates.append((shape[0], shape[1]))
    if not candidates:
        raise ValueError(f"{name} 视频特征 shape 无效")
    for height, width in candidates:
        try:
            return _checked_size(name, feature, height, width)
        except ValueError:
            continue
    raise ValueError(f"{name} 视频特征 shape 无效")


def _checked_size(name: str, feature: dict, height: int, width: int) -> tuple[int, int]:
    info = feature.get("info") if isinstance(feature.get("info"), dict) else {}
    declared_height = info.get("video.height")
    declared_width = info.get("video.width")
    declared_channels = info.get("video.channels")
    if (
        (declared_height is not None and declared_height != height)
        or (declared_width is not None and declared_width != width)
        or (declared_channels is not None and declared_channels != 3)
    ):
        raise ValueError(f"{name} 视频特征 shape 无效")
    if type(height) is not int or type(width) is not int or height <= 0 or width <= 0:
        raise ValueError(f"{name} 视频特征 shape 无效")
    return height, width
