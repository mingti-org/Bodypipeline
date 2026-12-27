"""Isolated fixture server for built-in Viewer browser regressions.

The server uses the real FastAPI application, built-in Viewer routes and a
temporary JSON store under the supplied root. It never reads an existing
service configuration, production database or user dataset.

Run after generating fixtures with ``viewer_fixture_scenarios.py``:

    python tests/fixtures/viewer_fixture_server.py ROOT --port 18892
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import uvicorn

from fastapi import HTTPException

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))


def app_for(root: Path, port: int):
    from pipeline.server.app import create_app
    from pipeline.shared.config import Settings

    fixtures = root / "datasets"
    settings = Settings(
        role="server",
        root=root / "state",
        token="viewer-fixture-" + "x" * 32,
        device_token="viewer-device-" + "x" * 32,
        trusted_network=True,
        viewer_mode="builtin",
        profile_path=str(REPO / "configs/agilex-aloha.json"),
        import_roots=[fixtures],
        min_free_bytes=0,
        processing_mode="demo",
        poll_seconds=0.5,
        server_url=f"http://127.0.0.1:{port}",
        letools_bin=os.environ.get(
            "VIEWER_FIXTURE_LETOOLS_BIN", "letools"
        ),
    )
    app = create_app(settings, background=False)
    store = app.state.ingest.store
    registry = app.state.viewer_transport.registry
    for dataset in sorted(fixtures.iterdir()):
        if not (dataset / "meta/info.json").is_file():
            continue
        key = dataset.name
        info = json.loads((dataset / "meta/info.json").read_text())
        store.put(
            "job",
            key,
            {
                "id": key,
                "state": "CONVERTED",
                "dataset_ready": True,
                "dataset_path": str(dataset),
                "dataset_name": key,
                "created_at": 1,
                "robot_type": info.get("robot_type", "fixture"),
                "target_format": info.get("codebase_version", "v3.0"),
            },
        )
        registry.register(key, dataset)
    recycle = app.state.viewer_transport.recycle
    if (fixtures / "v3_recycle").is_dir():
        status = recycle.status("bp/v3_recycle")
        trashed = {str(entry["episode"]) for entry in status["entries"]}
        if "1" not in trashed:
            recycle.change(
                "bp/v3_recycle", "trash", [1], status["revision"]
            )

    @app.post("/__fixtures__/{dataset}/expire")
    def expire_preview(dataset: str):
        try:
            row = store.get("preview", dataset)
        except Exception as exc:  # DomainError(404) or storage failure
            raise HTTPException(404, detail=str(exc)) from exc
        row["expires_at"] = time.time() - 60
        store.put("preview", dataset, row)
        return {"dataset": dataset, "state": "expired"}

    @app.post("/__fixtures__/{dataset}/invalidate")
    def invalidate_preview(dataset: str):
        info_path = fixtures / dataset / "meta/info.json"
        if not info_path.is_file() or fixtures.resolve() not in info_path.resolve().parents:
            raise HTTPException(404, detail="fixture dataset not found")
        info = json.loads(info_path.read_text())
        info["bodypipeline_fixture_revision"] = f"fixture-{time.time_ns()}"
        info_path.write_text(json.dumps(info, sort_keys=True))
        return {"dataset": dataset, "state": "stale"}

    @app.post("/__fixtures__/{dataset}/restore")
    def restore_preview(dataset: str):
        dataset_path = fixtures / dataset
        if not (dataset_path / "meta/info.json").is_file():
            raise HTTPException(404, detail="fixture dataset not found")
        row = registry.register(dataset, dataset_path)
        return {
            "dataset": dataset,
            "state": "active",
            "asset_generation": row.get("asset_generation"),
        }

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18892)
    args = parser.parse_args()
    uvicorn.run(
        app_for(args.root.resolve(), args.port),
        host=args.host,
        port=args.port,
        access_log=False,
    )
