"""Frame-thumbnail fixes for the pinned Viewer overview panel."""

from __future__ import annotations

from pathlib import Path

MARKER = "// bodypipeline: decode first-frame thumbnails"


def patch_overview(cache: Path):
    path = cache / "source/src/components/overview-panel.tsx"
    text = path.read_text(encoding="utf-8")
    if MARKER in text:
        return
    anchor = """    const seek = () => {
      if (showLast) {
        video.currentTime =
          info.lastFrameTime ?? Math.max(0, video.duration - 0.05);
      } else {
        video.currentTime = info.firstFrameTime;
      }
    };"""
    replacement = """    const seek = () => {
      // Setting currentTime to 0 is a no-op in Chromium, so metadata-only
      // thumbnail videos never paint a frame. Seek just past zero instead.
      const duration = Number.isFinite(video.duration) ? video.duration : 0;
      const raw = showLast
        ? (info.lastFrameTime ?? Math.max(0, duration - 0.05))
        : info.firstFrameTime;
      const desired = Number.isFinite(raw) ? raw : 0;
      const maxTime = Math.max(0, duration - 0.001);
      const clamped = Math.max(0, Math.min(desired, maxTime));
      video.currentTime = clamped > 0 ? clamped : Math.min(0.001, maxTime);
    };"""
    if text.count(anchor) != 1:
        raise RuntimeError(
            "Unexpected Viewer source; cannot patch frame thumbnails"
        )
    text = text.replace(anchor, replacement, 1)
    marker_anchor = "  useEffect(() => {\n    const video = videoRef.current;"
    if text.count(marker_anchor) != 1:
        raise RuntimeError(
            "Unexpected Viewer source; cannot mark frame thumbnail patch"
        )
    text = text.replace(
        marker_anchor,
        "  " + MARKER + "\n" + marker_anchor,
        1,
    )
    path.write_text(text, encoding="utf-8")
