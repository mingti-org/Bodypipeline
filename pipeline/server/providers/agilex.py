"""AgileX ALOHA provider.

This intentionally delegates to the already validated AgileX normalizer. The
provider is an isolation boundary, not a second implementation of the alignment
algorithm.
"""

from __future__ import annotations

from pathlib import Path

from pipeline.shared.core import DomainError
from pipeline.shared.hdf5 import (
    AGILEX_ALIGNED_SCHEMA,
    AGILEX_HDF5_FORMAT,
    LEGACY_AGILEX_RAW_FORMAT,
    find_hdf5_capture,
)

from ..alignment import prepare_agilex, prepare_agilex_hdf5
from ..quality import robot_profile_blockers, robot_quality, validate_robot_policy
from .hdf5_common import Hdf5ConversionMixin

AGILEX_JOINT_DIMENSIONS = 14
AGILEX_RAW_FORMATS = (AGILEX_HDF5_FORMAT, LEGACY_AGILEX_RAW_FORMAT)


class AgileXProvider(Hdf5ConversionMixin):
    id = "agilex"
    source_format = "agilex"
    expected_joint_dimensions = AGILEX_JOINT_DIMENSIONS

    def validate_profile(self, profile: dict) -> None:
        if profile.get("robot_type") != "agilex_aloha":
            raise DomainError("AgileX Provider 只接受 robot_type=agilex_aloha")
        validate_robot_policy(profile, expected_dimensions=AGILEX_JOINT_DIMENSIONS)
        self.validate_layout(profile)

    def validate_layout(self, profile: dict) -> None:
        cameras = profile.get("cameras")
        if not isinstance(cameras, list) or [
            camera.get("id") for camera in cameras if isinstance(camera, dict)
        ] != ["left", "front", "right"]:
            raise DomainError("AgileX Profile 需要 left / front / right 三路相机")
        if profile.get("state_streams") != ["puppetLeft", "puppetRight"]:
            raise DomainError(
                "AgileX Profile state_streams 必须为 puppetLeft / puppetRight"
            )
        if profile.get("action_streams") != ["masterLeft", "masterRight"]:
            raise DomainError(
                "AgileX Profile action_streams 必须为 masterLeft / masterRight"
            )

    def profile_blockers(self, profile: dict) -> list[dict]:
        blockers = robot_profile_blockers(
            profile, expected_dimensions=AGILEX_JOINT_DIMENSIONS
        )
        try:
            self.validate_layout(profile)
        except (DomainError, TypeError, ValueError) as exc:
            blockers.append(
                {"field": "provider_profile", "message": "AgileX 配置无效：" + str(exc)}
            )
        return blockers

    def prepare(self, raw: Path, dest: Path, profile: dict) -> dict:
        package = find_hdf5_capture(raw)
        if package is not None:
            aligned = dest.with_suffix(".hdf5")
            report = prepare_agilex_hdf5(package, aligned, profile)
            return {
                **report,
                "aligned_path": str(aligned),
                "aligned_kind": "hdf5",
                "source_package": package.name,
            }
        report = prepare_agilex(raw, dest, profile)
        return {
            **report,
            "aligned_path": str(dest / "episode0"),
            "aligned_kind": "directory",
        }

    def quality(self, aligned: Path, profile: dict, synthetic: bool = False) -> dict:
        report = robot_quality(
            aligned,
            profile,
            synthetic=synthetic,
            expected_dimensions=AGILEX_JOINT_DIMENSIONS,
        )
        if aligned.is_file():
            import h5py
            import numpy as np

            with h5py.File(aligned, "r") as handle:
                if handle.attrs.get("schema") != AGILEX_ALIGNED_SCHEMA:
                    raise DomainError("对齐 HDF5 schema 不兼容")
                lengths = {
                    len(handle["action"]),
                    len(handle["observation.state"]),
                    *(
                        len(handle[f"observation.images.{camera['id']}"])
                        for camera in profile["cameras"]
                    ),
                }
                if len(lengths) != 1:
                    raise DomainError("对齐 HDF5 各字段帧数不一致")
                for key in ("action", "observation.state"):
                    values = np.asarray(handle[key])
                    if (
                        values.ndim != 2
                        or not np.isfinite(values).all()
                        or values.shape[1] != AGILEX_JOINT_DIMENSIONS
                    ):
                        raise DomainError(f"对齐 HDF5 数值字段无效：{key}")
        return report

    def lineage_metadata(self, profile: dict) -> dict:
        return {
            "provider": self.id,
            "source_format": self.source_format,
            "raw_formats": list(AGILEX_RAW_FORMATS),
            "joint_dimensions": AGILEX_JOINT_DIMENSIONS,
        }
