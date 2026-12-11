"""Launch the checkpoint-compatible native policy service on AGX."""

import json
import os
import sys
from pathlib import Path


checkpoint = Path(sys.argv[1]).expanduser().resolve()
model_config = json.loads((checkpoint / "config.json").read_text())
model_type = str(model_config.get("model_type") or "")

os.environ["ENACTIVE_SIM_MODEL_PATH"] = str(checkpoint)
os.environ.setdefault("ENACTIVE_SIM_HOST", "127.0.0.1")
os.environ.setdefault("ENACTIVE_SIM_PORT", "18185")
os.environ["ENACTIVE_SIM_INFERENCE_RUNTIME"] = str(
    Path.cwd() / "scripts/configs/inference/bf16_compute.yaml"
)

if model_type == "layerwise":
    repo = Path(
        os.environ.get(
            "ENACTIVE_LAYERWISE_REPO",
            "/home/agilex/grus-rlt-sync-20261208/enactive-inference-3ef594a-20261210",
        )
    ).resolve()
    if not (repo / "enactive" / "runtime" / "inference" / "server.py").is_file():
        raise RuntimeError(f"Layerwise inference runtime is missing: {repo}")
    sys.path.insert(0, str(repo))
    from enactive.runtime.inference.server import main
else:
    sys.path.insert(0, str(Path.cwd()))
    from enactive.inference.server import main

main()
