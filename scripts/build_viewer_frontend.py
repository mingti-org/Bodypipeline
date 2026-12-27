#!/usr/bin/env python3
"""Build the pinned LeRobot Visualizer into an offline static bundle.

Runtime servers never run Node, Bun, Next.js, git or network access. This
build-time script copies the vendored pinned upstream source, applies the
LeTools and BodyPipeline patches, bundles the React app with Vite and writes
the result to ``pipeline/server/viewer_static``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FRONTEND = ROOT / "pipeline/server/viewer_frontend"
UPSTREAM = FRONTEND / "upstream"
PATCHES = FRONTEND / "patches"
APP = FRONTEND / "app"
OUTPUT = ROOT / "pipeline/server/viewer_static"
LOCKFILE = FRONTEND / "package-lock.json"

sys.path.insert(0, str(ROOT))

from pipeline.server import viewer_bootstrap  # noqa: E402


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run(command: list[str], *, cwd: Path | None = None, env: dict | None = None):
    print("+", " ".join(command), flush=True)
    subprocess.run(command, cwd=cwd, env=env, check=True)


def apply_patch_file(source: Path, patch: Path) -> None:
    command = ["git", "-C", str(source), "apply", "--unsafe-paths"]
    result = subprocess.run(
        command + ["--check"],
        input=patch.read_text(),
        text=True,
        capture_output=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"cannot apply {patch.name}: {result.stderr.strip()}")
    subprocess.run(command, input=patch.read_text(), text=True, check=True)


def write_build_package(build: Path) -> None:
    package = {
        "name": "bodypipeline-viewer-static",
        "private": True,
        "version": "0.0.0",
        "type": "module",
        "dependencies": {
            "@huggingface/hub": "^2.11.0",
            "@react-three/drei": "^10.7.7",
            "@react-three/fiber": "^9.5.0",
            "hyparquet": "^1.12.1",
            "react": "^19.0.0",
            "react-dom": "^19.0.0",
            "react-icons": "^5.5.0",
            "recharts": "^2.15.3",
            "three": "^0.182.0",
            "urdf-loader": "^0.12.6",
        },
        "devDependencies": {
            "@tailwindcss/postcss": "^4.0.0",
            "@vitejs/plugin-react": "^5.2.0",
            "tailwindcss": "^4.0.0",
            "typescript": "^5.0.0",
            "vite": "^7.3.8",
        },
    }
    (build / "package.json").write_text(
        json.dumps(package, indent=2) + "\n", encoding="utf-8"
    )


def prepare_source(build: Path) -> Path:
    cache = build / "cache"
    source = cache / "source"
    shutil.copytree(UPSTREAM, source)
    (cache / ".letools-source.json").write_text(
        json.dumps(
            {"upstream_commit": viewer_bootstrap.UPSTREAM}, indent=2
        ),
        encoding="utf-8",
    )
    for patch in sorted(PATCHES.glob("*.patch")):
        apply_patch_file(source, patch)
    viewer_bootstrap.patch_cache(cache)
    viewer_bootstrap.patch_channel_charts(cache)
    viewer_bootstrap.patch_presentation(cache)
    return source


def build(build: Path) -> None:
    source = prepare_source(build)
    # Move the patched source to the build root so Vite and Tailwind resolve
    # `src/` and the generated CSS exactly like the upstream project.
    for name in ("src",):
        shutil.move(str(source / name), str(build / name))
    for name in ("main.tsx", "index.html", "vite.config.mjs"):
        shutil.copy2(APP / name, build / name)
    shutil.copytree(APP / "shims", build / "shims")
    # The standalone BodyPipeline viewer never runs inside huggingface.co.
    # Keep the utility same-origin and silent when there is no parent frame.
    (build / "src/utils/postParentMessage.ts").write_text(
        "export function postParentMessageWithParams(\n"
        "  setParams: (params: URLSearchParams) => void,\n"
        ") {\n"
        "  if (window.parent === window) return;\n"
        "  const searchParams = new URLSearchParams();\n"
        "  setParams(searchParams);\n"
        "  window.parent.postMessage(\n"
        "    { queryString: searchParams.toString() },\n"
        "    window.location.origin,\n"
        "  );\n"
        "}\n",
        encoding="utf-8",
    )
    (build / "postcss.config.mjs").write_text(
        'import tailwindcss from "@tailwindcss/postcss";\n'
        "export default { plugins: [tailwindcss()] };\n",
        encoding="utf-8",
    )
    write_build_package(build)

    install = ["npm", "ci", "--no-audit", "--no-fund"]
    if LOCKFILE.is_file():
        shutil.copy2(LOCKFILE, build / "package-lock.json")
    else:
        install = ["npm", "install", "--no-audit", "--no-fund"]
    run(install, cwd=build)
    run(["npx", "vite", "build"], cwd=build)
    dist = build / "dist"
    if not (dist / "index.html").is_file():
        raise RuntimeError("Vite build produced no index.html")
    index = (dist / "index.html").read_text(encoding="utf-8")
    if "/_viewer/assets/" not in index:
        raise RuntimeError("Built index does not reference /_viewer/assets/")
    if "http://" in index or "https://" in index:
        raise RuntimeError("Built index contains a remote URL")


def publish(build: Path) -> None:
    dist = build / "dist"
    if OUTPUT.exists():
        shutil.rmtree(OUTPUT)
    OUTPUT.mkdir(parents=True)
    shutil.copytree(dist, OUTPUT, dirs_exist_ok=True)
    favicon = UPSTREAM / "src/app/favicon.ico"
    if favicon.is_file():
        shutil.copy2(favicon, OUTPUT / "favicon.ico")
    shutil.copy2(UPSTREAM / "LICENSE", OUTPUT / "LICENSE")
    files = {
        str(path.relative_to(OUTPUT)): sha256(path)
        for path in sorted(OUTPUT.rglob("*"))
        if path.is_file() and path.name != "manifest.json"
    }
    manifest = {
        "upstream": viewer_bootstrap.UPSTREAM,
        "upstream_license": "Apache-2.0",
        "base": "/_viewer/",
        "entry": "index.html",
        "files": files,
    }
    (OUTPUT / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(
        f"Published {len(files)} files to {OUTPUT.relative_to(ROOT)} "
        f"({sum(p.stat().st_size for p in OUTPUT.rglob('*') if p.is_file())} bytes)"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--work-dir",
        help="optional persistent build directory (defaults to a temporary one)",
    )
    parser.add_argument(
        "--keep-work-dir", action="store_true", help="keep the temporary build directory"
    )
    args = parser.parse_args()
    if args.work_dir:
        build_path = Path(args.work_dir).expanduser().resolve()
        if build_path.exists():
            shutil.rmtree(build_path)
        build_path.mkdir(parents=True)
        cleanup = False
    else:
        build_path = Path(tempfile.mkdtemp(prefix="viewer-frontend-"))
        cleanup = not args.keep_work_dir
    try:
        build(build_path)
        publish(build_path)
    finally:
        if cleanup:
            shutil.rmtree(build_path, ignore_errors=True)
        elif not args.work_dir:
            print("Kept build directory:", build_path)


if __name__ == "__main__":
    main()
