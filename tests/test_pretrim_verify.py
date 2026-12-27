"""Regression tests for video feature layout handling during validation."""

import json
import os
import subprocess
from pathlib import Path

import pytest

from pipeline.shared.video import video_frame_size

SCENARIO = Path(__file__).parent / "fixtures/trim_scenario.py"


@pytest.mark.parametrize(
    ("feature", "expected"),
    [
        (
            {"shape": [3, 480, 640], "names": ["channels", "height", "width"]},
            (480, 640),
        ),
        (
            {"shape": [480, 640, 3], "names": ["height", "width", "channels"]},
            (480, 640),
        ),
        ({"shape": [3, 480, 640], "names": None}, (480, 640)),
        ({"shape": [480, 640, 3], "names": None}, (480, 640)),
        (
            {
                "shape": [3, 480, 3],
                "names": None,
                "info": {"video.height": 480, "video.width": 3},
            },
            (480, 3),
        ),
        (
            {
                "shape": [3, 480, 640],
                "names": ["channels", "height", "width"],
                "info": {
                    "video.height": 480,
                    "video.width": 640,
                    "video.channels": 3,
                },
            },
            (480, 640),
        ),
    ],
)
def test_video_frame_size_accepts_chw_and_hwc(feature, expected):
    assert video_frame_size("observation.images.head", feature) == expected


@pytest.mark.parametrize(
    "feature",
    [
        {"shape": [4, 480, 640], "names": ["channels", "height", "width"]},
        {"shape": [480, 640], "names": ["height", "width"]},
        {"shape": [3, 480, 640], "names": None, "info": {"video.height": 481}},
        {"shape": [480, 640, 4], "names": None},
        {"shape": [0, 480, 3], "names": None},
    ],
)
def test_video_frame_size_rejects_invalid_features(feature):
    with pytest.raises(ValueError):
        video_frame_size("observation.images.head", feature)


@pytest.mark.parametrize("layout", ["hwc", "chw"])
def test_verify_pretrimmed_accepts_both_video_layouts(tmp_path, letools_binary, layout):
    python = str(Path(letools_binary).with_name("python"))
    result = subprocess.run(
        [
            python,
            str(SCENARIO),
            "verify-pretrimmed",
            str(tmp_path),
            "v3.0",
            layout,
        ],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": str(Path.cwd())},
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["validated"] is True
    assert report["deep_validated"] is True
    assert report["episodes"] == 3
    assert report["frames"] == 12
