"""Timestamp-aware conversion for the grus ARX direct-teaching recorder."""

from __future__ import annotations

import io
import json
import math
import os
import time
from pathlib import Path

import h5py
import numpy as np
from PIL import Image

from pipeline.shared.core import DomainError, atomic_json, digest
from pipeline.shared.hdf5 import AGILEX_ALIGNED_SCHEMA

from ..conversion_options import normalize_options
from ..episode_validation import (
    ROLLOUT_RESULT_CODES,
    EpisodeValidationError,
    rollout_result,
)
from ..quality import validate_robot_policy
from .aloha_hdf5 import AlohaHDF5Provider
from .gripper_closure import capabilities, correct_actions
from .hdf5_images import inspect_images, write_images
from .hdf5_preset import write_hdf5_preset
from .raw_contract import RawFileContract

RAW_FORMAT = "arx_direct_teaching_hdf5_v1"
RAW_SCHEMA = "bodypipeline.arx.direct_teaching.raw.v1"
CAMERAS = ("head", "left_wrist", "right_wrist")
SOURCES = (*CAMERAS, "left_arm", "right_arm")
# RLinf RECAP reads this per-frame column from rollout datasets and uses the
# last frame of each episode to assign the terminal failure reward.
IS_SUCCESS = "is_success"
ACTION_VALID = "action_valid"
ROLLOUT_RESULT = "rollout_result"
VLA_ACTION_SOURCE = "vla_selected_joint_target_v1"
ROLLOUT_TARGET_MAPPING = "rollout_measured_targets_gripper_uplift_v2"
_RESULT_TO_SUCCESS = {"success": True, "failed": False, "aborted": False}
CONVERSION_PLANNING_VERSION = 1
IMAGE_VALIDATION_RULES_VERSION = 1


def _decoder_versions() -> dict:
    """Dependencies whose decoding semantics produced the upload evidence."""

    import PIL

    return {
        "h5py": h5py.__version__,
        "numpy": np.__version__,
        "pillow": PIL.__version__,
    }


def _inspect_camera(dataset, name: str, frames: int):
    """Fully decode one camera in bounded batches and keep source order."""

    if dataset.ndim not in (1, 2) or len(dataset) != frames:
        raise EpisodeValidationError(f"ARX 相机帧数不匹配：{name}")

    def inspect_frame(row):
        payload = np.asarray(row, dtype=np.uint8).reshape(-1).tobytes()
        try:
            with Image.open(io.BytesIO(payload)) as image:
                image.load()
                if image.format != "JPEG" or image.mode != "RGB":
                    raise EpisodeValidationError(
                        f"ARX 相机不是 RGB JPEG：{name}"
                    )
                return image.size
        except EpisodeValidationError:
            raise
        except Exception as exc:  # noqa: BLE001 - classified for the caller
            raise EpisodeValidationError(
                f"ARX 原始文件或图像无法读取：{Path(str(name)).name}"
            ) from exc

    size = None
    for frame_size in inspect_images(dataset, inspect_frame):
        if size is not None and size != frame_size:
            raise EpisodeValidationError(f"ARX 相机分辨率变化：{name}")
        size = frame_size
    return size


def _image_validation_block(frames: int, cameras: dict) -> dict:
    return {
        "version": 1,
        "rules_version": IMAGE_VALIDATION_RULES_VERSION,
        "decoder": _decoder_versions(),
        "cameras": {
            name: {
                "frames": frames,
                "width": int(size[0]),
                "height": int(size[1]),
                "encoding": "JPEG",
                "mode": "RGB",
            }
            for name, size in cameras.items()
        },
    }


def _quality_flags(
    profile: dict,
    maximum_sensor_skew: float,
    maximum_capture_gap: float,
    maximum_frame_skew: float,
) -> dict:
    return {
        "sensor_skew_exceeded": (
            maximum_sensor_skew > profile["max_sensor_skew_ms"]
        ),
        "capture_gap_exceeded": (
            maximum_capture_gap > 2 * profile["max_frame_skew_ms"]
        ),
        "frame_skew_exceeded": (
            maximum_frame_skew > profile["max_frame_skew_ms"]
        ),
    }


def _quality_metrics(
    report: dict,
    profile: dict,
    *,
    maximum_sensor_skew: float | None,
    maximum_capture_gap: float,
    maximum_frame_skew: float,
) -> dict:
    """Apply the legacy skew/gap warnings to an aligned quality report.

    ``maximum_sensor_skew`` is ``None`` when the aligned file carries no
    sensor-skew series.  The pre-trim path passes the full-capture scalars so
    retained frames cannot hide a warning that the untrimmed input raised.
    """

    warnings = list(report.get("warnings", []))
    if maximum_sensor_skew is None:
        if (
            maximum_capture_gap <= 2 * profile["max_frame_skew_ms"]
            and maximum_frame_skew <= profile["max_frame_skew_ms"]
        ):
            return report
        return {
            **report,
            "status": "WARN",
            "max_capture_gap_ms": maximum_capture_gap,
            "max_frame_skew_ms": maximum_frame_skew,
            "warnings": warnings
            + (
                [f"源采集最大间隙 {maximum_capture_gap:.3f} ms，已使用有限重复帧"]
                if maximum_capture_gap > 2 * profile["max_frame_skew_ms"]
                else []
            )
            + (
                [f"源帧对齐误差最大 {maximum_frame_skew:.3f} ms"]
                if maximum_frame_skew > profile["max_frame_skew_ms"]
                else []
            ),
        }
    if (
        maximum_sensor_skew <= profile["max_sensor_skew_ms"]
        and maximum_capture_gap <= 2 * profile["max_frame_skew_ms"]
        and maximum_frame_skew <= profile["max_frame_skew_ms"]
    ):
        return {
            **report,
            "max_sensor_skew_ms": maximum_sensor_skew,
            "max_capture_gap_ms": maximum_capture_gap,
            "max_frame_skew_ms": maximum_frame_skew,
        }
    if maximum_sensor_skew > profile["max_sensor_skew_ms"]:
        warnings.append(
            f"跨传感器源时间差最大 {maximum_sensor_skew:.3f} ms，超过提示阈值 "
            f"{profile['max_sensor_skew_ms']} ms"
        )
    if maximum_capture_gap > 2 * profile["max_frame_skew_ms"]:
        warnings.append(f"源采集最大间隙 {maximum_capture_gap:.3f} ms，已使用有限重复帧")
    if maximum_frame_skew > profile["max_frame_skew_ms"]:
        warnings.append(
            f"源帧对齐误差最大 {maximum_frame_skew:.3f} ms，已使用最近完整快照"
        )
    return {
        **report,
        "status": "WARN",
        "max_sensor_skew_ms": maximum_sensor_skew,
        "max_capture_gap_ms": maximum_capture_gap,
        "max_frame_skew_ms": maximum_frame_skew,
        "warnings": warnings,
    }


def _uses_rollout_measured_targets(report: dict) -> bool:
    """Require consistent recorded provenance, never a dataset ID or filename."""
    valid = report["action_valid"]
    rollout = report["metadata"].get("rollout")
    declared_vla = (
        isinstance(rollout, dict)
        and rollout.get("action_definition") == VLA_ACTION_SOURCE
    )
    if valid is None:
        if declared_vla:
            raise EpisodeValidationError(
                "Rollout 元数据声明 VLA 动作，但缺少对应来源标记或 action_valid"
            )
        return False
    # _read already validates the HDF5 source attribute, boolean mask shape,
    # metadata/session consistency, and measured fallback rows. Recheck the
    # Rollout metadata here even for historical imports (exact_profile=False).
    if (
        not declared_vla
        or type(rollout.get("action_valid_frames")) is not int
        or rollout["action_valid_frames"] != int(valid.sum())
    ):
        raise EpisodeValidationError("Rollout 来源信息缺失或冲突，拒绝生成实测训练目标")
    return True


def _rollout_training_targets(state, action, profile, options=None):
    """Use measured positions for every target; uplift only configured grippers.

    Observations always remain measured. VLA predictions and fallback markers
    never select target frames or determine correction headroom. Baseline
    replacement also applies when gripper correction is disabled.
    """
    baseline = state.copy()
    if options is not None:
        target, report = correct_actions(state, baseline, profile, options)
    else:
        target = baseline.copy()
        report = {"channels": {}, "warnings": [], "changed_frames_any_channel": 0}
    report["action_base_source"] = "observation.state"
    report["input_action_source"] = VLA_ACTION_SOURCE
    report["export_mapping_version"] = ROLLOUT_TARGET_MAPPING
    report["changed_features"] = ["action"]
    report["gripper_closure_enabled"] = options is not None
    report["output_mapping"] = {
        "scope": "all_joint_dimensions",
        "action": "measured_trajectory_plus_optional_gripper_closure_uplift",
        "observation.state": "original_measured_trajectory",
    }
    report["uplift_changed_frames_any_channel"] = report["changed_frames_any_channel"]
    report["baseline_changed_frames_any_channel"] = int(
        np.any(baseline != action, axis=1).sum()
    )
    report["changed_frames_by_feature"] = {
        "action": int(np.any(target != action, axis=1).sum()),
        "observation.state": 0,
    }
    report["changed_frames_any_channel"] = report["changed_frames_by_feature"]["action"]
    for channel in report["channels"].values():
        dimension = channel["dimension"]
        changed = target[:, dimension] != action[:, dimension]
        edges = np.flatnonzero(np.diff(np.r_[False, changed, False]))
        channel["uplift_changed_frames"] = channel["changed_frames"]
        channel["uplift_changed_intervals"] = channel["changed_intervals"]
        channel["baseline_changed_frames"] = int(
            (baseline[:, dimension] != action[:, dimension]).sum()
        )
        channel["changed_frames"] = int(changed.sum())
        channel["changed_intervals"] = [
            {"from_frame": int(start), "to_frame_exclusive": int(stop)}
            for start, stop in zip(edges[::2], edges[1::2])
        ]
    report["warnings"] = [
        warning.replace("动作保持原值", "未额外上抬；导出的训练目标以实测轨迹为基准")
        for warning in report["warnings"]
    ]
    return state, target, report


def _episode_is_success(metadata: dict) -> bool | None:
    """Return the rollout success label, or None for non-rollout/unknown data.

    SFT captures have no ``rollout`` block and must keep their existing schema.
    Explicit ``unknown`` is also left unlabelled rather than guessed.
    """

    rollout = metadata.get("rollout") if isinstance(metadata, dict) else None
    if not isinstance(rollout, dict):
        return None
    result = rollout.get("result_at_export")
    if result in (None, "", "unknown"):
        return None
    if result not in _RESULT_TO_SUCCESS:
        raise EpisodeValidationError(f"未知的 Rollout 结果标记：{result!r}")
    return _RESULT_TO_SUCCESS[result]


def capture_contract_hash(profile: dict) -> str:
    return digest(
        {
            k: v
            for k, v in profile.items()
            if k
            not in {
                "semantics_approved",
                "clock_verified",
                "verification",
                "notes",
                "conversion",
                "max_capture_gap_ms",
            }
        }
    )


def _self_contained(group, seen=None):
    seen = set() if seen is None else seen
    address = h5py.h5o.get_info(group.id).addr
    if address in seen:
        raise EpisodeValidationError("ARX HDF5 包含循环或别名链接")
    seen.add(address)
    if isinstance(group, h5py.Dataset):
        if group.is_virtual or group.external:
            raise EpisodeValidationError("ARX HDF5 必须自包含")
        return
    for key in group:
        if not isinstance(group.get(key, getlink=True), h5py.HardLink):
            raise EpisodeValidationError("ARX HDF5 不允许外部或软链接")
        _self_contained(group[key], seen)


def _read(
    path: Path,
    profile: dict,
    *,
    exact_profile=False,
    require_capture_contract=True,
    metrics: dict | None = None,
    image_evidence: dict | None = None,
) -> dict:
    read_started = time.perf_counter_ns()
    image_started = None
    decoded_frames = 0
    try:
        with h5py.File(path, "r") as h:
            _self_contained(h)
            if (
                h.attrs.get("schema") != RAW_SCHEMA
                or h.attrs.get("raw_format") != RAW_FORMAT
                or h.attrs.get("complete") != np.bool_(True)
            ):
                raise EpisodeValidationError("ARX HDF5 schema、格式或完成标记无效")
            capture_contract_match = h.attrs.get(
                "capture_contract_hash"
            ) == capture_contract_hash(profile)
            if require_capture_contract and not capture_contract_match:
                raise EpisodeValidationError("ARX HDF5 采集契约与可信 Profile 不一致")
            if exact_profile and h.attrs.get("profile_hash") != digest(profile):
                raise EpisodeValidationError("ARX HDF5 Profile 摘要不一致")
            if h.attrs.get("fps") != profile["output_fps"]:
                raise EpisodeValidationError("ARX HDF5 FPS 与 Profile 不一致")
            times = np.asarray(h["timestamps/monotonic"], dtype=np.float64)
            if (
                times.ndim != 1
                or len(times) < profile["minimum_frames"]
                or not np.isfinite(times).all()
                or np.any(np.diff(times) <= 0)
            ):
                raise EpisodeValidationError("ARX 帧时间戳无效或帧数不足")
            n = len(times)
            if h.attrs.get("frame_count") != n:
                raise EpisodeValidationError("ARX frame_count 与实际帧数不一致")
            arrays = {}
            for key in (
                "observations/qpos",
                "observations/qvel",
                "observations/effort",
                "observations/eef",
                "action",
                "action_eef",
            ):
                value = np.asarray(h[key], dtype=np.float32)
                if value.shape != (n, 14) or not np.isfinite(value).all():
                    raise EpisodeValidationError(f"ARX 字段维度或数值无效：{key}")
                arrays[key] = value
            action_source = h.attrs.get("rollout_action_source")
            action_valid = None
            if action_source == VLA_ACTION_SOURCE and ACTION_VALID in h:
                action_valid = h[ACTION_VALID][:]
                if action_valid.shape != (n,) or action_valid.dtype.kind != "b":
                    raise EpisodeValidationError("ARX Rollout action_valid 无效")
            elif action_source is not None or ACTION_VALID in h:
                raise EpisodeValidationError(
                    "ARX Rollout action 来源与 action_valid 不匹配"
                )
            measured = slice(None) if action_valid is None else ~action_valid
            if not np.array_equal(
                arrays["action"][measured], arrays["observations/qpos"][measured]
            ) or not np.array_equal(arrays["action_eef"], arrays["observations/eef"]):
                raise EpisodeValidationError("ARX 实测动作字段必须与同帧实测轨迹一致")
            raw_first = h.attrs.get("recording_mode") == "raw_first"
            source = np.stack(
                [
                    np.asarray(h[f"timestamps/source/{s}"], dtype=np.float64)
                    for s in SOURCES
                ],
                axis=1,
            )
            if (
                source.shape != (n, 5)
                or not np.isfinite(source).all()
                or np.any(source <= 0)
                or np.any(np.diff(source, axis=0) < (0 if raw_first else 1e-12))
            ):
                raise EpisodeValidationError("ARX 传感器源时间戳无效")
            skew_ms = np.ptp(source, axis=1) * 1000
            if raw_first:
                if h.attrs.get("alignment_clock") != "source":
                    raise EpisodeValidationError("ARX raw_first 未声明源时间轴")
                reference = np.asarray(h["timestamps/reference_source_ns"])
                if (
                    reference.shape != (n,)
                    or reference.dtype.kind != "i"
                    or np.any(reference <= 0)
                    or np.any(np.diff(reference) <= 0)
                ):
                    raise EpisodeValidationError("ARX 参考相机源时间戳无效")
                exact = None
                for key in (
                    "timestamps/source_ns",
                    "timestamps/received_monotonic_ns",
                    "source_sample_id",
                ):
                    value = np.asarray(h[key])
                    if (
                        value.shape != (n, 5)
                        or value.dtype.kind != "i"
                        or np.any(value <= 0)
                        or np.any(np.diff(value, axis=0) < 0)
                    ):
                        raise EpisodeValidationError(
                            f"ARX 原始时间戳或消息索引无效：{key}"
                        )
                    if key == "timestamps/source_ns":
                        exact = value
                if not np.array_equal(exact[:, 0], reference) or not np.allclose(
                    exact.astype(np.float64) / 1e9, source, rtol=0, atol=1e-6
                ):
                    raise EpisodeValidationError("ARX 精确时间戳与参考或兼容字段不一致")
                times = (reference - reference[0]).astype(np.float64) / 1e9
                skew_ms = np.ptp(exact, axis=1).astype(np.float64) / 1e6
            else:
                times = times - times[0]
            cameras = {}
            reused_images = image_evidence is not None
            trusted_cameras = (
                image_evidence.get("cameras") or {}
                if isinstance(image_evidence, dict)
                else {}
            )
            if reused_images and set(trusted_cameras) != set(CAMERAS):
                raise EpisodeValidationError("ARX 图像校验证据缺少相机")
            for name in CAMERAS:
                ds = h[f"observations/images/{name}"]
                if ds.ndim not in (1, 2) or len(ds) != n:
                    raise EpisodeValidationError(f"ARX 相机帧数不匹配：{name}")
                if reused_images:
                    item = trusted_cameras[name]
                    if (
                        not isinstance(item, dict)
                        or item.get("frames") != n
                        or item.get("encoding") != "JPEG"
                        or item.get("mode") != "RGB"
                        or type(item.get("width")) is not int
                        or type(item.get("height")) is not int
                        or item["width"] <= 0
                        or item["height"] <= 0
                    ):
                        raise EpisodeValidationError("ARX 图像校验证据与输入不一致")
                    size = (item["width"], item["height"])
                else:
                    if image_started is None:
                        image_started = time.perf_counter_ns()
                    size = _inspect_camera(ds, name, n)
                    decoded_frames += n
                cameras[name] = size
            metadata = {}
            if "metadata" in h:
                metadata = json.loads(h["metadata"][()])
                if not isinstance(metadata, dict) or (
                    metadata.get("schema") != RAW_SCHEMA
                    or metadata.get("raw_format") != RAW_FORMAT
                    or metadata.get("session_id") != h.attrs.get("session_id")
                    or metadata.get("profile_hash") != h.attrs.get("profile_hash")
                ):
                    raise EpisodeValidationError("ARX 文件元数据与采集属性不一致")
            elif exact_profile:
                raise EpisodeValidationError("ARX HTTP 采集缺少 metadata")
            if action_valid is not None and exact_profile:
                rollout = metadata.get("rollout")
                if (
                    not isinstance(rollout, dict)
                    or rollout.get("action_definition") != VLA_ACTION_SOURCE
                    or rollout.get("action_valid_frames") != int(action_valid.sum())
                ):
                    raise EpisodeValidationError(
                        "ARX Rollout 的动作来源与上传元数据不匹配"
                    )
    except DomainError:
        raise
    except (KeyError, ValueError, TypeError, OSError) as exc:
        raise EpisodeValidationError(
            f"ARX 原始文件或图像无法读取：{path.name}"
        ) from exc
    if metrics is not None:
        finished = time.perf_counter_ns()
        metrics["read_seconds"] = round((finished - read_started) / 1e9, 6)
        metrics["image_validation_seconds"] = round(
            max(0, finished - (image_started or finished)) / 1e9, 6
        )
        metrics["image_decoded_frames"] = decoded_frames
        metrics["image_validation_reused"] = image_evidence is not None
    return {
        "frames": n,
        "dimensions": 14,
        "times": times,
        "skew_ms": skew_ms,
        "cameras": cameras,
        "state": arrays["observations/qpos"],
        "action": arrays["action"],
        "action_valid": action_valid,
        "metadata": metadata,
        "clock": "source" if raw_first else "monotonic",
        "capture_contract_match": capture_contract_match,
        "image_validation": _image_validation_block(n, cameras),
    }


class ARXDirectTeachingProvider(AlohaHDF5Provider):
    id = "arx_direct_teaching"
    source_format = RAW_FORMAT
    raw_formats = (RAW_FORMAT,)

    def raw_file_contract(self, raw_format: str) -> RawFileContract:
        if raw_format not in self.raw_formats:
            raise DomainError("ARX Provider 不接受该原始格式", 400)
        # HTTP clients use episode.hdf5; trusted historical imports retain
        # their original episodeN.hdf5 basename.
        return RawFileContract(single_file=True, basename_only=True)

    def validate_layout(self, profile: dict) -> None:
        validate_robot_policy(profile, expected_dimensions=14)
        if (
            profile.get("robot_type") != "ARX_X5"
            or profile.get("control_mode") != "teleoperation"
        ):
            raise DomainError("ARX Provider 需要 ARX_X5 遥操作 Profile")
        if [c.get("id") for c in profile.get("cameras", [])] != list(CAMERAS):
            raise DomainError("ARX 需要 head / left_wrist / right_wrist 三路相机")
        if (
            profile.get("action_semantics", {}).get("representation")
            != "measured_joint_position_as_demonstration_target"
        ):
            raise DomainError("ARX Profile 必须声明同帧实测位置作为示教目标")
        if (
            type(profile.get("output_fps")) is not int
            or not 1 <= profile["output_fps"] <= 240
        ):
            raise DomainError("ARX output_fps 无效")
        if (
            type(profile.get("minimum_frames")) is not int
            or profile["minimum_frames"] < 1
        ):
            raise DomainError("ARX minimum_frames 无效")
        for key in (
            "max_frame_skew_ms",
            "max_sensor_skew_ms",
            "max_capture_gap_ms",
        ):
            value = profile.get(key)
            if (
                type(value) not in (int, float)
                or not math.isfinite(value)
                or not 0 < value <= 1000
            ):
                raise DomainError(f"ARX {key} 无效")

    def conversion_capabilities(self, profile: dict) -> dict:
        return {**capabilities(profile), "rollout_result_filter": True}

    def episode_metadata(self, path: Path, profile: dict) -> dict:
        self.validate_profile(profile)
        report = _read(path, profile, require_capture_contract=False)
        return {
            "frames": report["frames"],
            "dimensions": report["dimensions"],
            "cameras": {k: list(v) for k, v in report["cameras"].items()},
            "clock": report["clock"],
            "max_sensor_skew_ms": float(report["skew_ms"].max()),
            "max_frame_gap_ms": float(np.diff(report["times"]).max(initial=0) * 1000),
            "metadata": report["metadata"],
            "capture_contract_match": report["capture_contract_match"],
        }

    def validate_upload(self, raw: Path, manifest: dict, profile: dict) -> dict:
        self.validate_profile(profile)
        try:
            report = _read(
                raw / "episode.hdf5", manifest["profile"], exact_profile=True
            )
        except EpisodeValidationError as exc:
            raise DomainError(str(exc), 422) from exc
        for key in (
            "session_id",
            "robot_id",
            "project_id",
            "profile_hash",
            "dataset_name",
            "task_name",
            "collector_name",
            "instruction",
        ):
            if report["metadata"].get(key) != manifest.get(key):
                raise DomainError(f"ARX 文件元数据与 Manifest 不一致：{key}", 422)
        return {
            **report["image_validation"],
            "provider": self.id,
        }

    def _align_capture(
        self,
        package: Path,
        profile: dict,
        options: dict | None,
        *,
        metrics: dict | None = None,
        image_evidence: dict | None = None,
    ) -> dict:
        """Read, correct and align one capture once for both prepare paths."""

        self.validate_profile(profile)
        normalized_options = normalize_options(
            options, self.conversion_capabilities(profile)
        )
        report = _read(
            package,
            profile,
            require_capture_contract=False,
            metrics=metrics,
            image_evidence=image_evidence,
        )
        aligned_started = time.perf_counter_ns()
        is_success = _episode_is_success(report["metadata"])
        corrections = {}
        if _uses_rollout_measured_targets(report):
            report["state"], report["action"], target_report = (
                _rollout_training_targets(
                    report["state"],
                    report["action"],
                    profile,
                    normalized_options.get("gripper_closure"),
                )
            )
            corrections["rollout_training_target"] = target_report
            if "gripper_closure" in normalized_options:
                corrections["gripper_closure"] = target_report
        elif "gripper_closure" in normalized_options:
            # Ordinary teaching captures retain their existing conversion path.
            report["action"], corrections["gripper_closure"] = correct_actions(
                report["state"],
                report["action"],
                profile,
                normalized_options["gripper_closure"],
            )
        times, fps = report["times"], profile["output_fps"]
        count = int(math.floor(times[-1] * fps + 1e-7)) + 1
        if count < profile["minimum_frames"]:
            raise EpisodeValidationError("ARX 时间轴不足以生成最低帧数")
        max_gap_ms = float(np.max(np.diff(times), initial=0) * 1000)
        if max_gap_ms > profile["max_capture_gap_ms"]:
            raise EpisodeValidationError(
                "ARX 采集间隙超过帧对齐容差", code="temporal_gap"
            )
        grid = np.arange(count, dtype=np.float64) / fps
        right = np.clip(np.searchsorted(times, grid), 0, len(times) - 1)
        left = np.maximum(right - 1, 0)
        indices = np.where(
            abs(times[left] - grid) <= abs(times[right] - grid), left, right
        )
        frame_skew = abs(times[indices] - grid) * 1000
        sensor_skew_ms = report["skew_ms"][indices]
        if metrics is not None:
            metrics["alignment_seconds"] = round(
                (time.perf_counter_ns() - aligned_started) / 1e9, 6
            )
        return {
            "package": package,
            "options": normalized_options,
            "report": report,
            "is_success": is_success,
            "corrections": corrections,
            "fps": fps,
            "count": count,
            "times": times,
            "max_gap_ms": max_gap_ms,
            "grid": grid,
            "indices": indices,
            "frame_skew": frame_skew,
            "sensor_skew_ms": sensor_skew_ms,
            "image_validation_used": image_evidence is not None,
        }

    def _write_aligned(
        self,
        aligned: Path,
        capture: dict,
        profile: dict,
        *,
        keep: list[int] | None = None,
    ) -> int:
        report = capture["report"]
        count = capture["count"]
        fps = capture["fps"]
        if keep is None:
            positions = np.arange(count, dtype=np.int64)
        else:
            positions = np.asarray(keep, dtype=np.int64)
            if positions.ndim != 1:
                raise DomainError("转换裁剪位置必须是一维数组")
            if len(positions) and (
                positions[0] < 0
                or positions[-1] >= count
                or np.any(np.diff(positions) <= 0)
            ):
                raise DomainError("转换裁剪位置越界或未按原顺序排列")
        selected = capture["indices"][positions]
        output_count = len(positions)
        output_grid = np.arange(output_count, dtype=np.float64) / fps
        frame_skew = capture["frame_skew"][positions]
        sensor_skew_ms = capture["sensor_skew_ms"][positions]
        aligned.parent.mkdir(parents=True, exist_ok=True)
        temporary = aligned.with_name(f".{aligned.name}.{os.getpid()}.tmp")
        temporary.unlink(missing_ok=True)
        try:
            with h5py.File(
                temporary, "x"
            ) as output, h5py.File(capture["package"], "r") as source:
                output.attrs.update(
                    schema=AGILEX_ALIGNED_SCHEMA,
                    fps=fps,
                    frame_count=output_count,
                    source_format=RAW_FORMAT,
                    source_max_capture_gap_ms=capture["max_gap_ms"],
                )
                output.create_dataset(
                    "observation.state",
                    data=report["state"][selected],
                    compression="gzip",
                )
                output.create_dataset(
                    "action",
                    data=report["action"][selected],
                    compression="gzip",
                )
                if report["action_valid"] is not None:
                    # This attribute and mask describe the RAW VLA source only.
                    # Exported action values follow the measured-target contract.
                    output.attrs["rollout_action_source"] = VLA_ACTION_SOURCE
                    output.attrs["training_target_mapping"] = ROLLOUT_TARGET_MAPPING
                    output.create_dataset(
                        ACTION_VALID,
                        data=report["action_valid"][selected],
                        compression="gzip",
                    )
                if capture["is_success"] is not None:
                    # One scalar bool per frame. LeRobot declares scalar
                    # features as shape [1] but stores them as plain columns;
                    # a (N, 1) array would become list<bool> and RLinf's
                    # ``bool(is_success_col[-1])`` would treat [False] as True.
                    output.create_dataset(
                        IS_SUCCESS,
                        data=np.full(
                            output_count, capture["is_success"], dtype=bool
                        ),
                        compression="gzip",
                    )
                # Keep the four-way result available when labelled and
                # unlabelled episodes share a single converted schema.
                output.create_dataset(
                    ROLLOUT_RESULT,
                    data=np.full(
                        output_count,
                        ROLLOUT_RESULT_CODES[
                            rollout_result(report["metadata"])
                        ],
                        dtype=np.int64,
                    ),
                    compression="gzip",
                )
                output.create_dataset("timestamp", data=output_grid)
                output.create_dataset("source_frame_index", data=selected)
                output.create_dataset(
                    "source_frame_skew_ms",
                    data=frame_skew,
                    compression="gzip",
                )
                output.create_dataset(
                    "source_sensor_skew_ms",
                    data=sensor_skew_ms,
                    compression="gzip",
                )
                for name, (width, height) in report["cameras"].items():
                    ds = write_images(
                        output,
                        f"observation.images.{name}",
                        source[f"observations/images/{name}"],
                        selected,
                    )
                    ds.attrs.update(
                        width=width, height=height, encoded_format="jpeg"
                    )
            os.replace(temporary, aligned)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
        return output_count

    def _prepare_result(
        self,
        capture: dict,
        aligned: Path,
        *,
        keep: list[int] | None = None,
        frame_plan: dict | None = None,
    ) -> dict:
        report = capture["report"]
        frame_skew = capture["frame_skew"]
        maximum_frame_skew = float(frame_skew.max())
        maximum_sensor_skew = float(report["skew_ms"].max())
        profile = capture.get("profile")
        if profile is None:
            raise RuntimeError("capture profile missing")
        flags = _quality_flags(
            profile,
            maximum_sensor_skew,
            capture["max_gap_ms"],
            maximum_frame_skew,
        )
        positions = (
            np.arange(capture["count"], dtype=np.int64)
            if keep is None
            else np.asarray(keep, dtype=np.int64)
        )
        output_count = len(positions)
        warnings = []
        if flags["sensor_skew_exceeded"]:
            warnings.append(
                "ARX 跨传感器源时间差超过 Profile 提示阈值；已保留逐帧偏差，"
                "未宣称所有传感器严格同步"
            )
        if flags["capture_gap_exceeded"]:
            warnings.append(
                f"ARX 源采集最大间隙 {capture['max_gap_ms']:.3f} ms，转换时按最近"
                "完整快照有限重复；原始帧未删除"
            )
        if flags["frame_skew_exceeded"]:
            warnings.append(
                f"ARX 帧对齐最大误差 {maximum_frame_skew:.3f} ms，超过提示阈值"
            )
        result = {
            "fps": capture["fps"],
            "frames": capture["count"],
            "output_frames": output_count,
            "source_frames": report["frames"],
            "method": "bounded nearest complete snapshot on recorded timestamps",
            "alignment_clock": report["clock"],
            "capture_contract_match": report["capture_contract_match"],
            "max_frame_skew_ms": maximum_frame_skew,
            "frame_skew_exceeded": flags["frame_skew_exceeded"],
            "max_sensor_skew_ms": maximum_sensor_skew,
            "max_capture_gap_ms": capture["max_gap_ms"],
            "capture_gap_exceeded": flags["capture_gap_exceeded"],
            "sensor_skew_exceeded": flags["sensor_skew_exceeded"],
            "quality_warnings": warnings,
            "reused_output_frames": capture["count"]
            - len(np.unique(capture["indices"])),
            "streams": {
                "observation.state": {"dimensions": 14},
                "action": {"dimensions": 14},
                **{
                    f"observation.images.{k}": {"dimensions": [h, w, 3]}
                    for k, (w, h) in report["cameras"].items()
                },
            },
            "errors": [],
            "aligned_path": str(aligned),
            "aligned_kind": "hdf5",
            "source_package": capture["package"].name,
            **(
                {"action_corrections": capture["corrections"]}
                if capture["corrections"]
                else {}
            ),
        }
        if frame_plan is not None:
            result["frame_plan"] = frame_plan
        self._pending_quality = {
            "path": os.path.abspath(str(aligned)),
            "maximum_sensor_skew": maximum_sensor_skew,
            "maximum_capture_gap": float(capture["max_gap_ms"]),
            "maximum_frame_skew": maximum_frame_skew,
        }
        return result

    def _align_capture_with_profile(
        self,
        package: Path,
        profile: dict,
        options: dict | None,
        *,
        metrics=None,
        context: dict | None = None,
    ) -> dict:
        evidence = (
            self._usable_image_evidence(profile, context)
            if isinstance(context, dict)
            else None
        )
        capture = self._align_capture(
            package,
            profile,
            options,
            metrics=metrics,
            image_evidence=evidence,
        )
        capture["profile"] = profile
        return capture

    def _usable_image_evidence(self, profile: dict, context: dict) -> dict | None:
        """Accept only server-bound evidence for this exact immutable input."""

        evidence = context.get("image_validation")
        if not isinstance(evidence, dict):
            return None
        if (
            evidence.get("version") != 1
            or evidence.get("rules_version") != IMAGE_VALIDATION_RULES_VERSION
            or evidence.get("provider") != self.id
            or evidence.get("decoder") != _decoder_versions()
        ):
            return None
        if (
            evidence.get("upload_id") != context.get("upload_id")
            or evidence.get("manifest_hash") != context.get("manifest_hash")
            or evidence.get("capture_profile_hash")
            != context.get("capture_profile_hash")
            or evidence.get("runtime_profile_hash") != digest(profile)
            or context.get("runtime_profile_hash") != digest(profile)
        ):
            return None
        files = evidence.get("files")
        if not isinstance(files, list) or digest(files) != context.get("source_digest"):
            return None
        cameras = evidence.get("cameras")
        if not isinstance(cameras, dict) or set(cameras) != set(CAMERAS):
            return None
        return evidence

    def prepare(
        self, raw: Path, dest: Path, profile: dict, *, options: dict | None = None
    ) -> dict:
        started = time.perf_counter_ns()
        provider_metrics: dict = {}
        package = raw if raw.is_file() else raw / "episode.hdf5"
        capture = self._align_capture_with_profile(
            package, profile, options, metrics=provider_metrics
        )
        aligned = dest.with_suffix(".hdf5")
        write_started = time.perf_counter_ns()
        self._write_aligned(aligned, capture, profile)
        provider_metrics["alignment_write_seconds"] = round(
            (time.perf_counter_ns() - write_started) / 1e9, 6
        )
        provider_metrics["total_seconds"] = round(
            (time.perf_counter_ns() - started) / 1e9, 6
        )
        self._last_prepare_metrics = provider_metrics
        return self._prepare_result(capture, aligned)

    def conversion_signal_spec(
        self, profile: dict, target_format: str, options: dict | None
    ) -> dict | None:
        self.validate_profile(profile)
        if target_format not in {"v2.1", "v3.0"}:
            return None
        normalize_options(options, self.conversion_capabilities(profile))
        dimensions = len(profile["joint_names"])
        units = list(profile.get("joint_units") or [])
        if len(units) != dimensions:
            units = ["unknown"] * dimensions
        from .. import conversion_trim

        features = {
            "observation.state": {
                "dtype": "float32",
                "shape": [dimensions],
                "units": units,
            },
            "action": {
                "dtype": "float32",
                "shape": [dimensions],
                "units": units,
            },
        }
        return {
            "version": 1,
            "provider": self.id,
            "provider_version": CONVERSION_PLANNING_VERSION,
            "target_format": target_format,
            "fps": profile["output_fps"],
            "features": features,
            "modes": list(conversion_trim.MODES),
        }

    def _conversion_matrix(self, capture: dict, feature: str):
        if feature in {"observation.state", "state"}:
            source = capture["report"]["state"]
        elif feature == "action":
            source = capture["report"]["action"]
        else:
            raise DomainError(f"ARX 转换裁剪不支持特征 {feature}")
        # The legacy path writes float32 HDF5 values and the LeTools worker
        # reads the preset's float32 column before promoting to float64.
        values = np.asarray(
            source[capture["indices"]], dtype=np.float32
        ).astype(np.float64)
        if values.ndim == 1:
            return values.reshape(-1, 1)
        return values.reshape(values.shape[0], -1)

    def _conversion_plan(
        self,
        capture: dict,
        profile: dict,
        context: dict,
    ) -> dict | None:
        execution = context.get("trim_execution")
        if execution is None:
            return None
        if (
            not isinstance(execution, dict)
            or execution.get("version") != 1
            or execution.get("provider") != self.id
            or execution.get("provider_version")
            != CONVERSION_PLANNING_VERSION
        ):
            raise DomainError("转换裁剪计划版本或 Provider 不匹配")
        mode = execution.get("mode")
        policy = execution.get("policy")
        target_format = execution.get("target_format") or context.get(
            "target_format"
        )
        spec = self.conversion_signal_spec(
            profile, target_format, capture["options"]
        )
        if spec is None or mode not in spec["modes"]:
            raise DomainError("ARX Provider 不支持该转换裁剪组合")
        if not isinstance(policy, dict):
            raise DomainError("转换裁剪策略缺失")
        feature = policy.get("feature")
        if feature not in spec["features"]:
            raise DomainError(f"ARX 转换裁剪特征不可用：{feature}")
        from .. import conversion_trim

        source_index = context.get("source_episode_index")
        if type(source_index) is not int:
            raise DomainError("转换裁剪缺少 Episode 序号")
        values = self._conversion_matrix(capture, feature)
        plan = conversion_trim.plan_episode(mode, values, policy, source_index)
        error = conversion_trim.conversion_error(mode, plan)
        if error:
            raise DomainError(error)
        plan.update(
            {
                "provider": self.id,
                "provider_version": CONVERSION_PLANNING_VERSION,
                "target_format": target_format,
                "source_digest": context.get("source_digest"),
                "policy_digest": digest(policy),
            }
        )
        return plan

    def plan_conversion(
        self,
        raw: Path,
        profile: dict,
        *,
        options: dict | None,
        context: dict,
    ) -> dict:
        """Compute a candidate plan without writing an aligned artifact."""

        package = raw if raw.is_file() else raw / "episode.hdf5"
        capture = self._align_capture_with_profile(
            package, profile, options, context=context
        )
        plan = self._conversion_plan(capture, profile, context)
        if plan is None:
            raise DomainError("缺少转换裁剪上下文")
        return plan

    def prepare_for_conversion(
        self,
        raw: Path,
        dest: Path,
        profile: dict,
        *,
        options: dict | None,
        context: dict,
    ) -> dict:
        started = time.perf_counter_ns()
        metrics: dict = {}
        package = raw if raw.is_file() else raw / "episode.hdf5"
        capture = self._align_capture_with_profile(
            package, profile, options, metrics=metrics, context=context
        )
        plan = self._conversion_plan(capture, profile, context)
        keep = None
        if plan is not None and plan["ranges"] != [[0, plan["frames"]]]:
            keep = [
                position
                for start, stop in plan["ranges"]
                for position in range(start, stop)
            ]
        aligned = dest.with_suffix(".hdf5")
        write_started = time.perf_counter_ns()
        self._write_aligned(aligned, capture, profile, keep=keep)
        metrics["alignment_write_seconds"] = round(
            (time.perf_counter_ns() - write_started) / 1e9, 6
        )
        metrics["total_seconds"] = round(
            (time.perf_counter_ns() - started) / 1e9, 6
        )
        metrics["image_validation_reused"] = bool(
            capture.get("image_validation_used")
        )
        self._last_prepare_metrics = metrics
        return self._prepare_result(
            capture,
            aligned,
            keep=keep,
            frame_plan=plan,
        )

    def pop_prepare_metrics(self) -> dict:
        metrics = getattr(self, "_last_prepare_metrics", {})
        self._last_prepare_metrics = {}
        return dict(metrics)

    def conversion_args(
        self,
        *,
        executable: str,
        source: Path,
        destination: Path,
        profile: dict,
        job: dict,
    ) -> list[str]:
        hdf5_files = sorted(source.glob("*.hdf5"))
        if not hdf5_files:
            raise DomainError("对齐结果中没有可转换的 HDF5 episode")
        labelled = []
        masked = []
        for path in hdf5_files:
            with h5py.File(path, "r") as handle:
                labelled.append(IS_SUCCESS in handle)
                masked.append(ACTION_VALID in handle)
        if any(masked) and not all(masked):
            raise DomainError("请选择具有相同动作来源的 ARX episodes")
        extra_numeric_fields = []
        if all(labelled):
            extra_numeric_fields.append(
                {
                    "source_key": IS_SUCCESS,
                    "target_key": IS_SUCCESS,
                    "dtype": "bool",
                    "names": ["success"],
                }
            )
        elif any(labelled):
            extra_numeric_fields.append(
                dict(
                    source_key=ROLLOUT_RESULT,
                    target_key=ROLLOUT_RESULT,
                    dtype="int64",
                    names=["result"],
                )
            )
        if all(masked):
            extra_numeric_fields.append(
                dict(
                    source_key=ACTION_VALID,
                    target_key=ACTION_VALID,
                    dtype="bool",
                    names=["vla_action_available"],
                )
            )
        preset = write_hdf5_preset(
            source,
            profile,
            job,
            hdf5_files[0],
            # Keep the historical preset name for SFT so its conversion is
            # byte-for-byte identical to before this change.
            name=(
                "bodypipeline_arx_direct_teaching"
                if extra_numeric_fields
                else "bodypipeline_aloha_hdf5"
            ),
            extra_numeric_fields=extra_numeric_fields,
        )
        workers = max(1, int(job.get("convert_workers") or 1))
        video_workers = max(1, int(job.get("video_workers") or workers))
        return [
            executable,
            "convert",
            str(source),
            str(destination),
            "--source-format",
            "hdf5",
            "--preset",
            str(preset),
            "--to",
            job.get("target_format", "v3.0"),
            "--workers",
            str(workers),
            "--video-workers",
            str(video_workers),
            "--video-codec",
            "libx264",
            "--video-pixel-format",
            "yuv420p",
            "--video-codec-threads",
            str(max(1, int(job.get("video_codec_threads") or 1))),
        ]

    def patch_dataset_info(
        self,
        dataset: Path,
        profile: dict,
        *,
        synthetic: bool = False,
    ) -> None:
        if synthetic:
            return
        super().patch_dataset_info(dataset, profile, synthetic=synthetic)
        info_path = dataset / "meta/info.json"
        info = json.loads(info_path.read_text())
        feature = info.get("features", {}).get(IS_SUCCESS)
        action_mask = info.get("features", {}).get(ACTION_VALID)
        if feature is not None:
            feature.update(names=["success"], semantic_type="episode_success")
        if action_mask is not None:
            action_mask.update(
                names=["vla_action_available"], semantic_type="action_validity"
            )
        outcome = info.get("features", {}).get(ROLLOUT_RESULT)
        if outcome is not None:
            outcome.update(
                names=["result"],
                semantic_type="rollout_result",
                value_labels={
                    value: label for label, value in ROLLOUT_RESULT_CODES.items()
                },
            )
        if feature is not None or action_mask is not None or outcome is not None:
            atomic_json(info_path, info)

    def patched_dataset_paths(
        self, profile: dict, *, synthetic: bool = False
    ) -> list[str]:
        return [] if synthetic else ["meta/info.json"]

    def quality(self, aligned: Path, profile: dict, synthetic: bool = False) -> dict:
        report = super().quality(aligned, profile, synthetic=synthetic)
        if synthetic or not aligned.is_file():
            return report
        with h5py.File(aligned, "r") as handle:
            skew = (
                np.asarray(handle["source_sensor_skew_ms"], dtype=np.float64)
                if "source_sensor_skew_ms" in handle
                else np.empty(0, dtype=np.float64)
            )
            maximum_gap = float(handle.attrs.get("source_max_capture_gap_ms", 0))
            maximum_frame_skew = float(
                np.max(handle["source_frame_skew_ms"])
                if "source_frame_skew_ms" in handle
                else 0
            )
            if IS_SUCCESS in handle:
                values = np.asarray(handle[IS_SUCCESS])
                if values.shape != (len(handle["action"]),):
                    raise DomainError("ARX Rollout is_success 维度与帧数不一致")
                if not np.isin(values, (0, 1)).all():
                    raise DomainError("ARX Rollout is_success 只能为 0/1")
            if ACTION_VALID in handle:
                mask = handle[ACTION_VALID]
                if mask.shape != (len(handle["action"]),) or mask.dtype.kind != "b":
                    raise DomainError("ARX Rollout action_valid 无效")
        pending = getattr(self, "_pending_quality", None)
        if pending is not None and pending.get("path") == os.path.abspath(
            str(aligned)
        ):
            # The full capture produced these scalars before any frame was
            # dropped; a trimmed file must not hide a full-length warning.
            maximum_sensor_skew = pending["maximum_sensor_skew"]
            maximum_gap = pending["maximum_capture_gap"]
            maximum_frame_skew = pending["maximum_frame_skew"]
        else:
            maximum_sensor_skew = float(skew.max()) if len(skew) else None
        return _quality_metrics(
            report,
            profile,
            maximum_sensor_skew=maximum_sensor_skew,
            maximum_capture_gap=maximum_gap,
            maximum_frame_skew=maximum_frame_skew,
        )
