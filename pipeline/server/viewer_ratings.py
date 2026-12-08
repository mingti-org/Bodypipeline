"""Install shared human-rating UI in every single-Episode tab and batch preview."""

from pathlib import Path

ASSETS = Path(__file__).with_name("viewer_ui")


def patch_ratings(cache: Path):
    from .viewer_batch_preview import patch_batch_preview

    patch_batch_preview(cache)
    source = cache / "source"
    for name in ("episode-rating.tsx", "sidebar-resize.tsx"):
        (source / "src/components" / name).write_bytes((ASSETS / name).read_bytes())
    page = source / "src/app/[org]/[dataset]/[episode]/episode-viewer.tsx"
    text = page.read_text()
    marker = "// bodypipeline: episode human ratings v1"
    if marker not in text:
        anchor = 'import { ThemeToggle } from "@/components/theme-toggle";'
        panel_anchor = "          {isLoading && <Loading />}"
        if text.count(anchor) != 1 or text.count(panel_anchor) != 1:
            raise RuntimeError(
                "Unexpected Viewer source; cannot install Episode ratings"
            )
        text = text.replace(
            anchor,
            anchor
            + "\n"
            + marker
            + '\nimport { EpisodeRatingPanel } from "@/components/episode-rating";',
        )
        text = text.replace(
            panel_anchor,
            panel_anchor
            + "\n          <EpisodeRatingPanel repoId={datasetInfo.repoId} episode={episodeId} />",
        )
        page.write_text(text)
