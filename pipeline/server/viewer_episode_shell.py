"""Stable dataset shell and episode-scoped switching for the pinned Viewer."""

from __future__ import annotations

from pathlib import Path

SHELL_MARKER = "// bodypipeline: stable dataset shell v1"

EPISODE_VIEWER = r'''export default function EpisodeViewer({
  org,
  dataset,
  episodeId,
}: {
  org: string;
  dataset: string;
  episodeId: number;
}) {
  const [data, setData] = useState<EpisodeData | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loadingEpisodeId, setLoadingEpisodeId] = useState<number | null>(null);
  const [retryNonce, setRetryNonce] = useState(0);
  const previewNotice = usePreviewNotice();
  const previewMessage = previewNotice?.detail ?? null;
  const requestIdRef = useRef(0);
  const dataRef = useRef<EpisodeData | null>(null);
  const lastCommittedHrefRef = useRef<string | null>(null);
  dataRef.current = data;
  const datasetKey = `${org}/${dataset}`;

  useEffect(() => {
    if (!Number.isInteger(episodeId) || episodeId < 0) {
      setError("Invalid episode id.");
      setData(null);
      setLoadingEpisodeId(null);
      return;
    }
    const requestId = ++requestIdRef.current;
    const controller = new AbortController();
    setError(null);
    setLoadingEpisodeId(episodeId);
    const load = async () => {
      try {
        await assertEpisodeAvailable(datasetKey, episodeId, controller.signal);
        if (requestIdRef.current !== requestId) return;
        const { data: loaded, error: loadError } = await getEpisodeDataSafe(
          org,
          dataset,
          episodeId,
        );
        if (requestIdRef.current !== requestId) return;
        setLoadingEpisodeId(null);
        if (loadError) {
          setError(loadError);
          if (!dataRef.current) setData(null);
          return;
        }
        if (!loaded) {
          setError("Episode 数据为空");
          return;
        }
        clearPreviewNotice();
        setData(loaded);
        lastCommittedHrefRef.current =
          window.location.pathname +
          window.location.search +
          window.location.hash;
      } catch (err) {
        if (
          controller.signal.aborted ||
          requestIdRef.current !== requestId
        ) {
          return;
        }
        setLoadingEpisodeId(null);
        if (err instanceof EpisodeUnavailableError) {
          if (lastCommittedHrefRef.current) {
            window.history.replaceState({}, "", lastCommittedHrefRef.current);
            window.dispatchEvent(new PopStateEvent("popstate"));
            return;
          }
          if (datasetKey.startsWith("bp/")) {
            window.location.replace(
              `/bp/${encodeURIComponent(datasetKey.slice(3))}/trash`,
            );
            return;
          }
        }
        setError(
          (err instanceof Error ? err.message : String(err)) || "Unknown error",
        );
      }
    };
    void load();
    return () => controller.abort();
  }, [org, dataset, episodeId, datasetKey, retryNonce]);

  const duration = data?.duration ?? 0;
  const maxTime = data?.lastFrameTime ?? duration;
  const visibleError = previewMessage ?? error;
  const episodeKey = data
    ? `${datasetKey}:${data.episodeId}`
    : `${datasetKey}:pending:${episodeId}`;
  const switching =
    data !== null &&
    (loadingEpisodeId === episodeId || data.episodeId !== episodeId);

  let content: ReactNode;
  if (!data && !visibleError) {
    content = (
      <div className="relative h-screen bg-[var(--bg)]">
        <Loading />
      </div>
    );
  } else if (!data && visibleError) {
    content = (
      <div className="flex h-screen items-center justify-center bg-[var(--bg)] text-red-300">
        <div className="panel-raised max-w-xl p-6 border-red-500/40">
          <h2 className="text-xl font-medium mb-3">Something went wrong</h2>
          <p className="text-sm font-mono whitespace-pre-wrap text-red-200/90">
            {visibleError}
          </p>
          <button
            type="button"
            className="mt-4 rounded-md border border-white/15 px-3 py-1.5 text-xs text-slate-200 hover:bg-white/5"
            onClick={() => {
              clearPreviewNotice();
              setRetryNonce((value) => value + 1);
            }}
          >
            重试
          </button>
        </div>
      </div>
    );
  } else {
    content = (
      <>
        <EpisodeBootstrap data={data!} />
        <EpisodeViewerInner
          data={data!}
          org={org}
          dataset={dataset}
          requestedEpisodeId={episodeId}
          switching={switching}
          error={visibleError}
          previewBlocked={previewNotice !== null}
          onRetry={() => {
            clearPreviewNotice();
            setRetryNonce((value) => value + 1);
          }}
        />
      </>
    );
  }

  return (
    <TimeProvider duration={duration} maxTime={maxTime} episodeKey={episodeKey}>
      <FlaggedEpisodesProvider repoId={datasetKey}>
        <AnnotationsProvider>
          <AnnotationNavigationProvider repoId={datasetKey}>
            {content}
          </AnnotationNavigationProvider>
        </AnnotationsProvider>
      </FlaggedEpisodesProvider>
    </TimeProvider>
  );
}
'''


def _replace_once(text: str, before: str, after: str, label: str) -> str:
    if text.count(before) != 1:
        raise RuntimeError(f"Unexpected Viewer shell anchor: {label}")
    return text.replace(before, after, 1)


def patch_episode_shell(cache: Path):
    path = (
        cache
        / "source/src/app/[org]/[dataset]/[episode]/episode-viewer.tsx"
    )
    text = path.read_text()
    if SHELL_MARKER in text:
        return
    before_lengths = "loadAllEpisodeLengthsV3(repoId, version, info.fps)"
    after_lengths = (
        "loadAllEpisodeLengthsV3(repoId, version, info.fps, info.total_episodes)"
    )
    if before_lengths in text:
        text = text.replace(before_lengths, after_lengths)

    text = _replace_once(
        text,
        'import { useState, useEffect, useRef, lazy, Suspense } from "react";',
        'import {\n'
        "  useState,\n"
        "  useEffect,\n"
        "  useRef,\n"
        "  lazy,\n"
        "  Suspense,\n"
        "  type ReactNode,\n"
        '} from "react";\n'
        + SHELL_MARKER,
        "react import",
    )
    text = _replace_once(
        text,
        'import { getDatasetVersionAndInfo } from "@/utils/versionUtils";\n',
        'import { getDatasetVersionAndInfo } from "@/utils/versionUtils";\n'
        "import {\n"
        "  assertEpisodeAvailable,\n"
        "  EpisodeUnavailableError,\n"
        '} from "@/utils/episode-navigation-guard";\n',
        "navigation guard import",
    )
    text = _replace_once(
        text,
        '} from "@/utils/episode-navigation-guard";\n',
        '} from "@/utils/episode-navigation-guard";\n'
        "import {\n"
        "  clearPreviewNotice,\n"
        "  usePreviewNotice,\n"
        '} from "@/utils/preview-session";\n',
        "preview session import",
    )

    text = _replace_once(
        text,
        """  const { currentTime, isPlaying } = useTime();
  const searchParams = useSearchParams();
  const lastUrlSecondRef = useRef<number>(-1);""",
        """  const { currentTime, isPlaying, maxTime } = useTime();
  const searchParams = useSearchParams();
  const clampedTime = Math.max(0, Math.min(currentTime, maxTime));
  const lastUrlSecondRef = useRef<number>(-1);""",
        "url time context",
    )
    text = _replace_once(
        text,
        """    const currentSec = Math.floor(currentTime);
    if (currentTime > 0 && lastUrlSecondRef.current !== currentSec) {
      lastUrlSecondRef.current = currentSec;
      const newParams = new URLSearchParams(searchParams.toString());
      newParams.set("t", currentTime.toFixed(6));""",
        """    const currentSec = Math.floor(clampedTime);
    if (clampedTime > 0 && lastUrlSecondRef.current !== currentSec) {
      lastUrlSecondRef.current = currentSec;
      const newParams = new URLSearchParams(searchParams.toString());
      newParams.set("t", clampedTime.toFixed(6));""",
        "url time clamp",
    )
    text = _replace_once(
        text,
        "  }, [isPlaying, currentTime, searchParams]);",
        "  }, [isPlaying, clampedTime, searchParams]);",
        "url time effect",
    )
    text = _replace_once(
        text,
        """  return (
    <button
      onClick={onClick}
      title={title}""",
        """  return (
    <button
      type="button"
      role="tab"
      aria-selected={active}
      onClick={onClick}
      title={title}""",
        "viewer tab semantics",
    )
    text = _replace_once(
        text,
        '<div className="viewer-tabbar flex items-center border-b border-white/5 bg-[var(--surface-0)] shrink-0">',
        '<div role="tablist" aria-label="数据集视图" className="viewer-tabbar flex items-center border-b border-white/5 bg-[var(--surface-0)] shrink-0">',
        "viewer tablist semantics",
    )

    start = text.index("export default function EpisodeViewer({")
    end = text.index("/** Wires the loaded episode into the AnnotationsProvider. */")
    text = text[:start] + EPISODE_VIEWER + "\n" + text[end:]

    text = _replace_once(
        text,
        """function EpisodeViewerInner({
  data,
  org,
  dataset,
}: {
  data: EpisodeData;
  org?: string;
  dataset?: string;
}) {
  const {
    datasetInfo,
    episodeId,
    videosInfo,
    chartDataGroups,
    episodes,
    task,
  } = data;""",
        """function EpisodeViewerInner({
  data,
  org,
  dataset,
  requestedEpisodeId,
  switching,
  error,
  previewBlocked,
  onRetry,
}: {
  data: EpisodeData;
  org?: string;
  dataset?: string;
  requestedEpisodeId: number;
  switching: boolean;
  error?: string | null;
  previewBlocked?: boolean;
  onRetry?: () => void;
}) {
  const {
    datasetInfo,
    episodeId,
    videosInfo,
    chartDataGroups,
    episodes,
    task,
  } = data;""",
        "inner props",
    )

    text = _replace_once(
        text,
        """  const [videosReady, setVideosReady] = useState(!videosInfo.length);
  const [chartsReady, setChartsReady] = useState(false);""",
        """  const annotations = useAnnotations();
  const annotationsStale =
    annotations.episodeId !== null &&
    annotations.episodeId !== undefined &&
    annotations.episodeId !== episodeId;
  const locked = switching || annotationsStale || Boolean(previewBlocked);
  const [videosReady, setVideosReady] = useState(!videosInfo.length);
  const [chartsReady, setChartsReady] = useState(false);
  const committedEpisodeRef = useRef(data.episodeId);

  useEffect(() => {
    if (committedEpisodeRef.current === data.episodeId) return;
    committedEpisodeRef.current = data.episodeId;
    setVideosReady(!videosInfo.length);
    setChartsReady(false);
  }, [data.episodeId, videosInfo.length]);

  useEffect(() => {
    if (locked) setIsPlaying(false);
  }, [locked, setIsPlaying]);""",
        "episode state reset",
    )

    text = _replace_once(
        text,
        """  const { seek, setIsPlaying } = useTime();""",
        """  const { seek, setIsPlaying } = useTime();""",
        "time hook anchor",
    )

    # setIsPlaying must be declared before the locking effect above.
    text = text.replace(
        """  useEffect(() => {
    if (locked) setIsPlaying(false);
  }, [locked, setIsPlaying]);""",
        "",
        1,
    )
    text = _replace_once(
        text,
        """  const { seek, setIsPlaying } = useTime();""",
        """  const { seek, setIsPlaying } = useTime();

  useEffect(() => {
    if (locked) setIsPlaying(false);
  }, [locked, setIsPlaying]);""",
        "pause on switch",
    )

    text = _replace_once(
        text,
        "  const isLoading = activeTab === \"episodes\" && (!videosReady || !chartsReady);",
        "  const isLoading = activeTab === \"episodes\" && (!videosReady || !chartsReady);\n"
        "  const chartLoading = !chartsReady && !data.chartError;",
        "chart loading state",
    )

    text = _replace_once(
        text,
        """  // Initialize based on URL time parameter
  useEffect(() => {
    const timeParam = searchParams.get("t");
    if (timeParam) {
      const timeValue = parseFloat(timeParam);
      if (!isNaN(timeValue)) {
        seek(timeValue);
      }
    }
  }, [searchParams, seek]);""",
        """  // A changed episode starts at frame 0 unless ?t= selects an in-range time.
  // TimeProvider clamps the seek against the new episode's last frame.
  useEffect(() => {
    const timeParam = searchParams.get("t");
    const parsed = timeParam === null ? Number.NaN : Number.parseFloat(timeParam);
    seek(Number.isFinite(parsed) ? parsed : 0);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data.episodeId]);""",
        "episode time initialization",
    )

    text = _replace_once(
        text,
        "  const keyStateRef = useRef({ activeTab, episodeId, episodes, urdfEpisode });\n"
        "  keyStateRef.current = { activeTab, episodeId, episodes, urdfEpisode };",
        "  const keyStateRef = useRef({\n"
        "    activeTab,\n"
        "    episodeId,\n"
        "    episodes,\n"
        "    urdfEpisode,\n"
        "    locked,\n"
        "  });\n"
        "  keyStateRef.current = { activeTab, episodeId, episodes, urdfEpisode, locked };",
        "keyboard state",
    )
    text = _replace_once(
        text,
        """    const onKeyDown = (e: KeyboardEvent) => {
      const { key } = e;
      const s = keyStateRef.current;""",
        """    const onKeyDown = (e: KeyboardEvent) => {
      const { key } = e;
      const s = keyStateRef.current;
      if (s.locked && [" ", "ArrowUp", "ArrowDown"].includes(key)) return;""",
        "keyboard lock",
    )

    text = _replace_once(
        text,
        """        <div
          className={`viewer-main flex flex-col gap-4 p-4 flex-1 relative ${isLoading ? "overflow-hidden" : "overflow-y-auto"}`}
        >
          {isLoading && <Loading />}
          <EpisodeRatingPanel repoId={datasetInfo.repoId} episode={episodeId} />""",
        """        <div className="viewer-main flex flex-col gap-4 p-4 flex-1 relative overflow-y-auto">
          {locked && (
            <div
              role={error ? "alert" : "status"}
              aria-live="polite"
              className="sticky top-0 z-40 flex items-center justify-between gap-3 rounded-md border border-cyan-400/25 bg-[var(--surface-1)] px-3 py-2 text-xs text-slate-300 shadow-lg"
            >
              {error ? (
                <>
                  <span className="min-w-0 truncate">
                    Episode {requestedEpisodeId} 加载失败：{error}
                  </span>
                  <button
                    type="button"
                    className="shrink-0 rounded border border-white/15 px-2 py-1 text-slate-200 hover:bg-white/5"
                    onClick={onRetry}
                  >
                    重试
                  </button>
                </>
              ) : (
                <>
                  <span className="inline-flex items-center gap-2">
                    <span className="camera-status-spinner" aria-hidden="true" />
                    正在切换到 Episode {requestedEpisodeId}…
                  </span>
                  <span className="text-slate-500">当前画面已暂停并锁定写入</span>
                </>
              )}
            </div>
          )}
          <div
            className={`flex flex-col gap-4 ${
              locked ? "pointer-events-none select-none opacity-50" : ""
            }`}
            inert={locked ? true : undefined}
          >
          <EpisodeRatingPanel repoId={datasetInfo.repoId} episode={episodeId} />""",
        "main content shell",
    )

    player_anchor = """                <SimpleVideosPlayer
                  videosInfo={videosInfo}
                  onVideosReady={() => setVideosReady(true)}
                />"""
    player_replacement = """                <SimpleVideosPlayer
                  videosInfo={videosInfo}
                  fps={datasetInfo.fps}
                  duration={data.duration}
                  lastFrameTime={data.lastFrameTime}
                  episodeId={episodeId}
                  onVideosReady={() => setVideosReady(true)}
                />"""
    if text.count(player_anchor) != 2:
        raise RuntimeError("Unexpected Viewer shell anchor: episode video player")
    text = text.replace(player_anchor, player_replacement)

    text = _replace_once(
        text,
        """                <Suspense fallback={null}>
                  <DataRecharts
                    data={chartDataGroups}
                    onChartsReady={() => setChartsReady(true)}
                  />
                </Suspense>""",
        """                <Suspense
                  fallback={
                    <div className="signal-empty">正在加载曲线组件…</div>
                  }
                >
                  <DataRecharts
                    data={chartDataGroups}
                    error={data.chartError ?? null}
                    loading={chartLoading}
                    onChartsReady={() => setChartsReady(true)}
                  />
                </Suspense>""",
        "charts error and loading",
    )

    tail = """          )}
        </div>
      </div>
    </div>
  );
}
"""
    replacement = """          )}
          </div>
        </div>
      </div>
    </div>
  );
}
"""
    if text.count(tail) != 1:
        raise RuntimeError("Unexpected Viewer shell tail")
    text = text.replace(tail, replacement, 1)

    text = _replace_once(
        text,
        "        .catch(() => {})\n"
        "        .finally(() => {\n"
        "          if (mountedRef.current) setStatsLoading(false);",
        "        .catch(() => {\n"
        "          statsLoadedRef.current = false;\n"
        "        })\n"
        "        .finally(() => {\n"
        "          if (mountedRef.current) setStatsLoading(false);",
        "stats failure retry",
    )
    text = _replace_once(
        text,
        "      .catch(() => {\n"
        "        if (!mountedRef.current) return;\n"
        "        setEpisodeFramesData({ cameras: [], framesByCamera: {} });",
        "      .catch(() => {\n"
        "        framesLoadedRef.current = false;\n"
        "        if (!mountedRef.current) return;\n"
        "        setEpisodeFramesData({ cameras: [], framesByCamera: {} });",
        "frames failure retry",
    )
    text = _replace_once(
        text,
        '      .catch((err) => console.error("[cross-ep] Failed:", err))',
        "      .catch((err) => {\n"
        "        insightsLoadedRef.current = false;\n"
        '        console.error("[cross-ep] Failed:", err);\n'
        "      })",
        "insights failure retry",
    )
    path.write_text(text)
