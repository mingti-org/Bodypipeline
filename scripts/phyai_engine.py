"""Framed PhyAI pi0.5 worker for the BodyPipeline policy service."""

from __future__ import annotations

import argparse
import io
import json
import os
from pathlib import Path
import re
import struct
import sys

# Keep the length-prefixed protocol clean even when PhyAI logs to stdout.
_PROTOCOL_FD = os.dup(1)
os.dup2(2, 1)

import numpy as np
import torch

_venv_bin = str(Path(sys.executable).resolve().parent)
os.environ["PATH"] = os.pathsep.join(
    [part for part in (_venv_bin, os.environ.get("PATH", "")) if part]
)

from phyai import Engine, EngineArgs
from phyai.engine_config import DeviceConfig, EngineConfig, RuntimeConfig
from phyai.models.pi05.configuration_pi05 import PI05Config
from phyai.models.pi05.main_pi05 import PI05Args
from phyai.models.pi05.scheduler_pi05 import PI05Request
from phyai.utils import load_config

# PhyAI's environment bootstrap may replace PATH, so restore its own venv bin
# after importing the package and before any native kernel compilation.
os.environ["PATH"] = os.pathsep.join(
    [part for part in (_venv_bin, os.environ.get("PATH", "")) if part]
)

MAX_FRAME_BYTES = 128 * 1024 * 1024
GENERATOR_PREFIX = "generator.flow_model."
EXPERT_PREFIX = "paligemma_with_expert.gemma_expert.model."
PALIGEMMA_PREFIX = "paligemma_with_expert.paligemma."
DROP_KEYS = frozenset({
    "understander.lm_head.weight",
    "state_proj.weight",
    "state_proj.bias",
    "_abs_scale_step_buf",
    "_abs_loss_scale_buf",
    "action_min",
    "action_max",
    "traj_min",
    "traj_max",
})


def enactive_pi05_weight_remap(name: str) -> str | None:
    """Map Enactive export names onto the pi0.5 loader's parameter names."""
    if name.startswith("rlt_module."):
        return None
    if name in DROP_KEYS:
        return None
    if name == "understander.model.language_model.embed_tokens.weight":
        return PALIGEMMA_PREFIX + "lm_head.weight"
    if name.startswith("understander.model."):
        return PALIGEMMA_PREFIX + name.removeprefix("understander.")
    if not name.startswith(GENERATOR_PREFIX):
        raise ValueError(f"Unsupported Enactive weight: {name}")
    suffix = name.removeprefix(GENERATOR_PREFIX)
    if suffix in DROP_KEYS:
        return None
    if re.fullmatch(r"action_(in|out)_proj\.(weight|bias)", suffix):
        return suffix
    if re.fullmatch(r"action_time_mlp_(in|out)\.(weight|bias)", suffix):
        return suffix.removeprefix("action_")
    match = re.fullmatch(r"adarms_(input|post)_proj\.(\d+)\.(weight|bias)", suffix)
    if match:
        site, layer, parameter = match.groups()
        norm = "input_layernorm" if site == "input" else "post_attention_layernorm"
        return f"{EXPERT_PREFIX}layers.{layer}.{norm}.dense.{parameter}"
    if re.fullmatch(r"adarms_final_proj\.(weight|bias)", suffix):
        return EXPERT_PREFIX + "norm.dense." + suffix.rsplit(".", 1)[1]
    if suffix.startswith("generator_model.layers."):
        return EXPERT_PREFIX + suffix.removeprefix("generator_model.")
    raise ValueError(f"Unsupported Enactive weight: {name}")


def read_exact(size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        part = os.read(0, size - len(data))
        if not part:
            raise EOFError("request pipe closed")
        data.extend(part)
    return bytes(data)


def read_frame() -> bytes | None:
    header = os.read(0, 8)
    if not header:
        return None
    while len(header) < 8:
        part = os.read(0, 8 - len(header))
        if not part:
            raise EOFError("truncated frame header")
        header += part
    size = struct.unpack("!Q", header)[0]
    if size > MAX_FRAME_BYTES:
        raise ValueError("request exceeds the message limit")
    return read_exact(size)


def write_frame(payload: bytes) -> None:
    frame = memoryview(struct.pack("!Q", len(payload)) + payload)
    while frame:
        written = os.write(_PROTOCOL_FD, frame)
        if not written:
            raise RuntimeError("reply pipe closed")
        frame = frame[written:]


def tensor(array: np.ndarray, *, dtype=None) -> torch.Tensor:
    value = np.ascontiguousarray(array)
    result = torch.from_numpy(value)
    return result.to(dtype=dtype) if dtype is not None else result


def load_request(payload: bytes) -> PI05Request:
    with np.load(io.BytesIO(payload), allow_pickle=False) as data:
        missing = {"pixel_values", "input_ids", "lang_lens", "noise"} - set(data.files)
        if missing:
            raise ValueError("request is missing: " + ", ".join(sorted(missing)))
        if "action_prefix" in data.files or "prefix_lengths" in data.files:
            raise ValueError("this PhyAI build does not implement action-prefix RTC")
        return PI05Request(
            pixel_values=tensor(data["pixel_values"]),
            input_ids=tensor(data["input_ids"], dtype=torch.int64),
            lang_lens=tensor(data["lang_lens"], dtype=torch.int64),
            noise=tensor(data["noise"], dtype=torch.float32),
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--checkpoint", type=Path, required=True)
    parser.add_argument("--steps", type=int, required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    checkpoint = args.checkpoint.expanduser().resolve()
    if args.steps <= 0:
        raise ValueError("steps must be positive")
    config = load_config(checkpoint, PI05Config)
    engine = Engine(EngineArgs(
        plugin="pi05",
        plugin_args=PI05Args(
            checkpoint_dir=checkpoint,
            config=config,
            max_batch_size=1,
            weight_remap=enactive_pi05_weight_remap,
            weight_strict=True,
        ),
        config=EngineConfig(
            device=DeviceConfig(target="cuda", params_dtype=torch.bfloat16),
            runtime=RuntimeConfig(use_cuda_graph=True, flashinfer_workspace_bytes=512 * 1024 * 1024),
        ),
    ))
    try:
        write_frame(json.dumps({
            "ready": True,
            "engine": "phyai",
            "checkpoint": str(checkpoint),
            "steps": args.steps,
        }).encode())
        while True:
            payload = read_frame()
            if payload is None:
                break
            try:
                request = load_request(payload)
                with torch.inference_mode():
                    actions = engine.step(request)
                output = actions.detach().float().cpu().contiguous().numpy()
                stream = io.BytesIO()
                np.savez(stream, actions=output)
                write_frame(stream.getvalue())
            except Exception as error:
                write_frame(json.dumps({
                    "error": f"{type(error).__name__}: {error}",
                }).encode())
    finally:
        engine.close()


if __name__ == "__main__":
    try:
        main()
    except BaseException as error:
        try:
            write_frame(json.dumps({
                "ready": False,
                "error": f"{type(error).__name__}: {error}",
            }).encode())
        except Exception:
            pass
        raise
