"""ARX direct-teaching frames -> bounded snapshot sampling -> LeTools HDF5."""

from __future__ import annotations

import os
from pathlib import Path

import h5py
import numpy as np

from pipeline.shared.arx import CAMERAS, DIMENSIONS, validate_capture, validate_profile
from pipeline.shared.capture_formats import ARX_ALIGNED_SCHEMA, ARX_HDF5_FORMAT
from pipeline.shared.core import DomainError, fsync_dir
from pipeline.shared.hdf5 import find_hdf5_capture

from ..quality import robot_quality, validate_robot_policy
from .hdf5_common import Hdf5ConversionMixin


class ArxProvider(Hdf5ConversionMixin):
    id = "arx"
    source_format = "hdf5"

    def validate_profile(self, profile):
        validate_profile(profile)
        validate_robot_policy(profile, expected_dimensions=DIMENSIONS)

    def profile_blockers(self, profile):
        # Verification flags describe evidence; they are not a manual approval
        # step in the ARX collection/conversion workflow.
        blockers = []
        try:
            self.validate_profile(profile)
        except (DomainError, KeyError, TypeError, ValueError) as exc:
            blockers.append({"field": "provider_profile", "message": str(exc)})
        return blockers

    def prepare(self, raw: Path, dest: Path, profile: dict):
        self.validate_profile(profile)
        package = find_hdf5_capture(raw)
        if package is None:
            raise DomainError("ARX Provider 需要自包含 HDF5 采集包")
        aligned = dest.with_suffix(".hdf5")
        if aligned.exists():
            raise DomainError("ARX 对齐输出已存在")
        aligned.parent.mkdir(parents=True, exist_ok=True)
        temporary = aligned.with_name(f".{aligned.name}.{os.getpid()}.tmp")
        try:
            with h5py.File(package, "r") as source:
                # The authenticated Runtime already validates the manifest's
                # approved capture hash. This checks the unchanged data contract.
                report = validate_capture(source, profile, require_profile_hash=False)
                times = report.get("alignment_timestamps", report["timestamps"])
                fps = profile["output_fps"]
                count = int(np.floor((times[-1] - times[0]) * fps + 1e-5)) + 1
                if not profile["minimum_frames"] <= count <= 10_000_000:
                    raise DomainError("ARX 有效时间区间过短或过大")
                grid = times[0] + np.arange(count) / fps
                right = np.searchsorted(times, grid).clip(0, len(times) - 1)
                left = (right - 1).clip(0, len(times) - 1)
                indices = np.where(
                    np.abs(times[right] - grid) < np.abs(times[left] - grid),
                    right,
                    left,
                )
                offsets = np.abs(times[indices] - grid) * 1000
                sensor_skew = report.get("sensor_skew_ms")
                if sensor_skew is None:
                    sensor_skew = np.ptp(report["source_times"], axis=0) * 1000
                if (
                    "alignment_timestamps" not in report
                    and np.max(offsets) > profile["max_frame_skew_ms"]
                ):
                    raise DomainError(
                        "ARX 采样缺口超过 max_frame_skew_ms，不能伪造均匀帧率"
                    )
                if (
                    "alignment_timestamps" not in report
                    and np.max(sensor_skew) > profile["max_sensor_skew_ms"]
                ):
                    raise DomainError("ARX 相机与双臂时间偏差超过 max_sensor_skew_ms")
                with h5py.File(temporary, "x") as output:
                    output.attrs.update(
                        schema=ARX_ALIGNED_SCHEMA,
                        fps=fps,
                        frame_count=count,
                        source_format=ARX_HDF5_FORMAT,
                    )
                    for src, dst in (
                        ("observations/qpos", "observation.state"),
                        ("action", "action"),
                    ):
                        values = np.asarray(source[src], dtype=np.float32)
                        output.create_dataset(
                            dst, data=values[indices], compression="gzip"
                        )
                    for name in CAMERAS:
                        target = output.create_dataset(
                            f"observation.images.{name}",
                            shape=(count,),
                            dtype=h5py.vlen_dtype(np.dtype("uint8")),
                        )
                        target.attrs.update(
                            width=report["cameras"][name]["width"],
                            height=report["cameras"][name]["height"],
                            encoded_format="jpeg",
                        )
                        for i, index in enumerate(indices):
                            target[i] = source[f"observations/images/{name}"][
                                int(index)
                            ]
                    output.create_dataset("source_frame_index", data=indices)
                    output.create_dataset(
                        "source_monotonic_timestamp", data=report["timestamps"][indices]
                    )
                    if "alignment_timestamps" in report:
                        output.create_dataset(
                            "source_reference_timestamp_ns",
                            data=np.asarray(source["timestamps/reference_source_ns"])[
                                indices
                            ],
                        )
                        output.attrs["alignment_clock"] = "source"
            with temporary.open("rb") as stream:
                os.fsync(stream.fileno())
            os.replace(temporary, aligned)
            fsync_dir(aligned.parent)
        finally:
            temporary.unlink(missing_ok=True)
        return {
            "aligned_path": str(aligned),
            "aligned_kind": "hdf5",
            "fps": fps,
            "frames": count,
            "source_frames": report["frames"],
            "duration": count / fps,
            "source_start": float(times[0]),
            "source_end": float(times[-1]),
            "method": (
                "nearest snapshot sampling on source time; repeated frames are reported"
                if "alignment_timestamps" in report
                else "bounded nearest direct-teaching snapshot on monotonic acquisition time; sensor-header skew checked independently"
            ),
            "alignment_clock": "source"
            if "alignment_timestamps" in report
            else "monotonic",
            "max_frame_offset_ms": float(np.max(offsets)),
            "max_sensor_skew_ms": float(np.max(sensor_skew)),
            "repeated_frames": int(count - len(np.unique(indices))),
            "streams": {
                name: {
                    "input_frames": report["frames"],
                    "dimensions": [spec["width"], spec["height"]],
                }
                for name, spec in report["cameras"].items()
            },
            "errors": [],
        }

    def quality(self, aligned, profile, synthetic=False):
        self.validate_profile(profile)
        with h5py.File(aligned, "r") as handle:
            if handle.attrs.get("schema") != ARX_ALIGNED_SCHEMA:
                raise DomainError("ARX 对齐 HDF5 schema 不匹配")
            lengths = {len(handle[f"observation.images.{name}"]) for name in CAMERAS}
            for key in ("observation.state", "action"):
                values = np.asarray(handle[key])
                if (
                    values.ndim != 2
                    or values.shape[1] != DIMENSIONS
                    or not np.isfinite(values).all()
                ):
                    raise DomainError(f"ARX 对齐数值字段无效：{key}")
                lengths.add(len(values))
            if len(lengths) != 1 or not next(iter(lengths)):
                raise DomainError("ARX 对齐字段帧数不一致或为空")
        return robot_quality(
            aligned, profile, synthetic=synthetic, expected_dimensions=DIMENSIONS
        )

    def conversion_args(self, **kwargs):
        if not list(kwargs["source"].glob("*.hdf5")):
            raise DomainError("ARX 转换缺少对齐 HDF5")
        return super().conversion_args(**kwargs)

    def lineage_metadata(self, profile):
        return {
            "provider": self.id,
            "source_format": "hdf5",
            "raw_formats": [ARX_HDF5_FORMAT],
            "joint_dimensions": DIMENSIONS,
            "action_semantics": profile["action_semantics"],
            "verification": {
                "semantics_approved": profile.get("semantics_approved") is True,
                "clock_verified": profile.get("clock_verified") is True,
            },
        }
