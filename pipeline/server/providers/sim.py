"""Simulation provider for processed LeRobot deliveries.

The SARM simulation corpus is delivered as completed LeRobot v2.1/v3.0
datasets, not as raw capture packages. This Provider therefore only declares
the capabilities that actually exist:

* registration / preview / Doctor quality checks: available;
* raw capture -> LeRobot conversion: unavailable (no conversion backend);
* replay / robot execution: unavailable (no execution backend).

Capabilities are declared per Runtime so unknown robot types or Profile
mismatches fail explicitly instead of falling back to another provider.
"""

from __future__ import annotations

import math
from pathlib import Path

from pipeline.shared.core import DomainError, executable_path

from ..quality import robot_profile_blockers, validate_robot_policy
from .base import annotation_rig, configured_trim_policy

SIM_PROVIDER_ID = "sim"
SIM_ROBOT_TYPE = "sim"
SIM_PLATFORM_SCHEMA = "bodypipeline-sim-platform/1"
SIM_FEATURE_SCHEMA = "sim-sarm-joint-target-rgb-wrench-v1"
SIM_RAW_FORMATS = ("lerobot_v3.0", "lerobot_v2.1")
SIM_JOINT_DIMENSIONS = 7
SIM_JOINT_NAMES = (
    "joint_1",
    "joint_2",
    "joint_3",
    "joint_4",
    "joint_5",
    "joint_6",
    "gripper_opening",
)
SIM_JOINT_UNITS = ("rad", "rad", "rad", "rad", "rad", "rad", "normalized")
SIM_CAMERA_IDS = (
    "teleop_camera_spacecraft_overview",
    "teleop_camera_sarm_wrist_cam",
)
SIM_ACTION_SEMANTIC = "absolute_joint_servo_target"

_CONVERSION_UNAVAILABLE = (
    "sim 数据以已处理的 LeRobot 交付格式登记；当前没有原始采集到 LeRobot 的转换后端"
)
_REPLAY_UNAVAILABLE = "未接入 sim 回放后端；当前仅支持数据集登记、预览与质检"
_EXECUTE_UNAVAILABLE = "未接入 sim 执行后端；不会向仿真或真机下发动作"


class SimProvider:
    id = SIM_PROVIDER_ID
    source_format = "lerobot"
    raw_formats = SIM_RAW_FORMATS
    expected_joint_dimensions = SIM_JOINT_DIMENSIONS

    def __init__(self) -> None:
        self._settings = None

    def configure(self, settings) -> None:
        self._settings = settings

    def validate_profile(self, profile: dict) -> None:
        if not isinstance(profile, dict):
            raise DomainError("sim Profile 必须是对象")
        if profile.get("robot_type") != SIM_ROBOT_TYPE:
            raise DomainError("Sim Provider 只接受 robot_type=sim")
        if profile.get("control_mode") != "simulation":
            raise DomainError("sim Profile 必须声明 control_mode=simulation")
        if profile.get("platform_schema") != SIM_PLATFORM_SCHEMA:
            raise DomainError(f"sim Profile 必须声明 platform_schema={SIM_PLATFORM_SCHEMA}")
        if profile.get("feature_schema_id") != SIM_FEATURE_SCHEMA:
            raise DomainError(f"sim Profile 必须声明 feature_schema_id={SIM_FEATURE_SCHEMA}")
        if profile.get("action_semantic") != SIM_ACTION_SEMANTIC:
            raise DomainError(
                f"sim Profile 必须声明 action_semantic={SIM_ACTION_SEMANTIC}"
            )
        validate_robot_policy(profile, expected_dimensions=SIM_JOINT_DIMENSIONS)
        if tuple(profile["joint_names"]) != SIM_JOINT_NAMES:
            raise DomainError(
                "sim Profile 的 joint_names 必须与 SARM 7 维记录顺序一致"
            )
        if tuple(profile["joint_units"]) != SIM_JOINT_UNITS:
            raise DomainError(
                "sim Profile 的 joint_units 必须为 6 个 rad 与 1 个 normalized"
            )
        cameras = profile.get("cameras")
        if not isinstance(cameras, list) or [
            camera.get("id") for camera in cameras if isinstance(camera, dict)
        ] != list(SIM_CAMERA_IDS):
            raise DomainError(
                "sim Profile 需要 spacecraft_overview 与 sarm_wrist_cam 两路相机"
            )
        for camera in cameras:
            mount = camera.get("mounting")
            if not isinstance(mount, str) or not mount.strip():
                raise DomainError("sim Profile 每路相机必须声明 mounting")
        fps = profile.get("output_fps")
        if type(fps) not in (int, float) or not math.isfinite(fps) or fps <= 0:
            raise DomainError("sim Profile output_fps 必须为正数")
        annotation_rig(profile)

    def profile_blockers(self, profile: dict) -> list[dict]:
        blockers = robot_profile_blockers(
            profile, expected_dimensions=SIM_JOINT_DIMENSIONS
        )
        try:
            self.validate_profile(profile)
        except (DomainError, TypeError, ValueError) as exc:
            blockers.append(
                {"field": "provider_profile", "message": "sim 配置无效：" + str(exc)}
            )
        return blockers

    def conversion_capabilities(self, profile: dict) -> dict:
        return {}

    def service_capabilities(self, profile: dict) -> dict:
        tool = "letools"
        if self._settings is not None:
            tool = getattr(self._settings, "letools_bin", tool)
        doctor = bool(executable_path(tool))
        return {
            "conversion": {"available": False, "reason": _CONVERSION_UNAVAILABLE},
            "quality": {
                "available": doctor,
                "reason": "" if doctor else "未安装 letools / Doctor 依赖",
            },
            "replay": {"available": False, "reason": _REPLAY_UNAVAILABLE},
            "execute": {"available": False, "reason": _EXECUTE_UNAVAILABLE},
        }

    def _reject_conversion(self) -> None:
        raise DomainError(_CONVERSION_UNAVAILABLE, 409)

    def prepare(self, raw: Path, dest: Path, profile: dict, *, options=None) -> dict:
        self._reject_conversion()

    def quality(self, aligned: Path, profile: dict, synthetic: bool = False) -> dict:
        self._reject_conversion()

    def conversion_args(
        self,
        *,
        executable: str,
        source: Path,
        destination: Path,
        profile: dict,
        job: dict,
    ) -> list[str]:
        self._reject_conversion()

    def patch_dataset_info(
        self, dataset: Path, profile: dict, *, synthetic: bool = False
    ) -> None:
        self._reject_conversion()

    def lineage_metadata(self, profile: dict) -> dict:
        return {
            "provider": self.id,
            "source_format": self.source_format,
            "raw_formats": list(self.raw_formats),
            "platform_schema": SIM_PLATFORM_SCHEMA,
            "feature_schema_id": SIM_FEATURE_SCHEMA,
            "joint_dimensions": SIM_JOINT_DIMENSIONS,
            "control_mode": "simulation",
        }

    def analysis_context(self, profile: dict) -> dict:
        cameras = {
            camera["id"]: camera["mounting"]
            for camera in profile.get("cameras") or []
            if isinstance(camera, dict)
            and isinstance(camera.get("id"), str)
            and isinstance(camera.get("mounting"), str)
        }
        return {
            "cameras": cameras,
            "joint_names": list(profile.get("joint_names") or []),
            "joint_units": list(profile.get("joint_units") or []),
            "output_fps": profile.get("output_fps"),
            "control_mode": profile.get("control_mode"),
            "feature_schema_id": profile.get("feature_schema_id"),
        }

    def annotation_context(self, profile: dict) -> dict:
        return {"rig": annotation_rig(profile), **self.analysis_context(profile)}

    def stationary_trim_policy(self, profile: dict) -> dict:
        return configured_trim_policy(profile)


__all__ = [
    "SIM_ACTION_SEMANTIC",
    "SIM_CAMERA_IDS",
    "SIM_FEATURE_SCHEMA",
    "SIM_JOINT_DIMENSIONS",
    "SIM_JOINT_NAMES",
    "SIM_JOINT_UNITS",
    "SIM_PLATFORM_SCHEMA",
    "SIM_PROVIDER_ID",
    "SIM_RAW_FORMATS",
    "SIM_ROBOT_TYPE",
    "SimProvider",
]
