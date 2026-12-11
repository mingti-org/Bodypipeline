"""Shared LeTools mapping and feature metadata, independent of robot layout."""

from __future__ import annotations

import json
from pathlib import Path

from pipeline.shared.core import atomic_json


class Hdf5ConversionMixin:
    def conversion_args(
        self,
        *,
        executable: str,
        source: Path,
        destination: Path,
        profile: dict,
        job: dict,
    ) -> list[str]:
        common = [
            executable,
            "convert",
            str(source),
            str(destination),
        ]
        hdf5_files = sorted(source.glob("*.hdf5"))
        if hdf5_files:
            preset = self._write_hdf5_preset(source, profile, job, hdf5_files[0])
            source_args = [
                "--source-format",
                "hdf5",
                "--preset",
                str(preset),
            ]
        else:
            source_args = [
                "--source-format",
                self.source_format,
                "--instruction",
                job["instruction"],
                "--fps",
                str(profile["output_fps"]),
                "--robot-type",
                profile["robot_type"],
            ]
        # Conversion is CPU-bound: every episode's frames are re-encoded per
        # camera. A single worker leaves most of an allocation idle, so the
        # worker counts come from configuration and are capped by the CPUs the
        # process can actually use.
        workers = max(1, int(job.get("convert_workers") or 1))
        video_workers = max(1, int(job.get("video_workers") or workers))
        return [
            *common,
            *source_args,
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

    def _write_hdf5_preset(
        self, source: Path, profile: dict, job: dict, episode: Path
    ) -> Path:
        import h5py

        cameras = []
        with h5py.File(episode, "r") as handle:
            for camera in profile["cameras"]:
                key = f"observation.images.{camera['id']}"
                dataset = handle[key]
                cameras.append(
                    {
                        "source_key": key,
                        "target_key": key,
                        "width": int(dataset.attrs["width"]),
                        "height": int(dataset.attrs["height"]),
                        "encoded_format": "jpeg",
                    }
                )
        preset = {
            "schema_version": 1,
            "name": f"bodypipeline_{self.id}",
            "description": "Generated from the trusted Runtime profile",
            "mapping": {
                "fps": profile["output_fps"],
                "episode_glob": "*.hdf5",
                "robot_type": profile["robot_type"],
                "task_key": None,
                "default_task": job["instruction"],
                "numeric_fields": [
                    {
                        "source_key": key,
                        "target_key": key,
                        "dtype": "float32",
                        "names": (
                            list(profile["joint_names"])
                            if isinstance(profile.get("joint_names"), list)
                            else None
                        ),
                    }
                    for key in ("action", "observation.state")
                ],
                "video_fields": cameras,
            },
        }
        path = source.parent / "letools-hdf5-preset.json"
        atomic_json(path, preset)
        return path

    def patch_dataset_info(
        self,
        dataset: Path,
        profile: dict,
        *,
        synthetic: bool = False,
    ) -> None:
        if synthetic:
            return
        info_path = dataset / "meta/info.json"
        info = json.loads(info_path.read_text())
        units = list(profile.get("joint_units") or [])
        for field in ("action", "observation.state"):
            feature = info["features"][field]
            feature["names"] = list(profile["joint_names"])
            # Units are part of the LeRobot feature contract. Downstream tools that
            # qualify a physical layout (for example Argus) refuse to read joint
            # semantics when they are absent, so record what the profile declares.
            if len(units) == len(profile["joint_names"]):
                feature["units"] = units
        atomic_json(info_path, info)

    def analysis_context(self, profile: dict) -> dict:
        """What an analysis engine cannot read from the dataset itself.

        Only facts the profile actually states are returned. A camera without a
        declared ``mounting`` is left out, so the engine reports the checks that
        depend on it as not assessed rather than guessing.
        """

        cameras = {}
        for camera in profile.get("cameras") or []:
            if not isinstance(camera, dict):
                continue
            mounting = camera.get("mounting")
            camera_id = camera.get("id")
            if isinstance(camera_id, str) and isinstance(mounting, str) and mounting:
                cameras[camera_id] = mounting
        return {
            "cameras": cameras,
            "state_streams": list(profile.get("state_streams") or []),
            "action_streams": list(profile.get("action_streams") or []),
            "joint_names": list(profile.get("joint_names") or []),
            "joint_units": list(profile.get("joint_units") or []),
            "output_fps": profile.get("output_fps"),
            "control_mode": profile.get("control_mode"),
        }
