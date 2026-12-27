"use client";

import Link from "next/link";
import {
  EpisodeCode,
  EpisodeRatingBadge,
  useEpisodeRatings,
} from "@/components/episode-rating";
import {
  SidebarResizeHandle,
  useSidebarResize,
} from "@/components/sidebar-resize";
import React, {
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";

import { AnnotationEpisodeNavigation } from "@/components/annotation-navigation";
import {
  EpisodeScoreBadge,
  EpisodeScorePanel,
  useEpisodeScores,
} from "@/components/episode-scores";
import { useFlaggedEpisodes } from "@/context/flagged-episodes-context";
import {
  readEpisodeScroll,
  writeEpisodePage,
  writeEpisodeScroll,
} from "@/utils/episode-navigation-state";

import type { DatasetDisplayInfo } from "@/app/[org]/[dataset]/[episode]/fetch-data";

interface SidebarProps {
  datasetInfo: DatasetDisplayInfo;
  paginatedEpisodes: number[];
  episodeId: number;
  totalPages: number;
  currentPage: number;
  prevPage: () => void;
  nextPage: () => void;
  showFlaggedOnly: boolean;
  onShowFlaggedOnlyChange: (v: boolean) => void;
  onEpisodeSelect?: (ep: number) => void;
  annotationMode?: boolean;
}

interface BatchSelection {
  revision: number;
  episodes: Set<number>;
}

function TrashIcon() {
  return (
    <svg
      width="15"
      height="15"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.6"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d="M3 6h18M9 6V4h6v2M5 6l1 14h12l1-14M10 10v6M14 10v6" />
    </svg>
  );
}

const Sidebar: React.FC<SidebarProps> = ({
  datasetInfo,
  paginatedEpisodes,
  episodeId,
  totalPages,
  currentPage,
  prevPage,
  nextPage,
  showFlaggedOnly,
  onShowFlaggedOnlyChange,
  onEpisodeSelect,
  annotationMode = false,
}) => {
  const resize = useSidebarResize();
  const [mobileVisible, setMobileVisible] = useState(false);
  const { flagged, count, toggle, remap, canReload, storageError } =
    useFlaggedEpisodes();
  const { result: scores, retry: retryScores } = useEpisodeScores(
    datasetInfo.repoId,
  );
  const ratings = useEpisodeRatings(datasetInfo.repoId);
  const scoreByEpisode = useMemo(
    () =>
      new Map(
        scores.report?.episodes.map((row) => [row.episode_index, row]) || [],
      ),
    [scores.report],
  );
  const [recycle, setRecycle] = useState<{
    entries: { episode: number }[];
    revision: number;
    total_episodes: number;
    operation?: { id: string; state: string; mapping?: Record<string, number> };
  } | null>(null);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const [undo, setUndo] = useState<number | null>(null);
  const [batch, setBatch] = useState<BatchSelection | null>(null);
  const api = `/api/recycle/${encodeURIComponent(datasetInfo.repoId.split("/")[1])}`;

  useEffect(() => {
    let active = true;
    let request = 0;
    const load = async () => {
      const current = ++request;
      try {
        const response = await fetch(api, { cache: "no-store" });
        const result = await response.json();
        if (!response.ok) throw new Error(result.detail || "无法读取回收站");
        if (active && current === request) {
          if (!remap(result)) {
            setNotice("待检查版本已更新，请重试");
            return;
          }
          const operation = result.operation;
          if (operation?.state === "completed") {
            const key = `recycle-generation:${datasetInfo.repoId}`;
            if (sessionStorage.getItem(key) !== operation.id) {
              if (!canReload()) {
                setRecycle(result);
                setNotice(
                  "编号已更新；本页待检查记录尚未保存，暂停自动刷新，请核对浏览器存储",
                );
                return;
              }
              sessionStorage.setItem(key, operation.id);
              window.location.reload();
              return;
            }
          }
          setRecycle(result);
        }
      } catch (error) {
        if (active && current === request) {
          setNotice(String(error instanceof Error ? error.message : error));
        }
      }
    };
    void load();
    const timer = setInterval(load, 5000);
    window.addEventListener("focus", load);
    return () => {
      active = false;
      clearInterval(timer);
      window.removeEventListener("focus", load);
    };
  }, [api, datasetInfo.repoId, remap, canReload]);

  const trashed = useMemo(
    () => new Set(recycle?.entries.map((entry) => entry.episode) || []),
    [recycle],
  );
  const cleaning = ["pending", "running"].includes(
    recycle?.operation?.state || "",
  );
  const canMutate = !!recycle && !busy && !cleaning;
  const batchReady =
    !!batch && batch.revision === recycle?.revision && canMutate;

  useEffect(() => {
    if (batch && recycle && (batch.revision !== recycle.revision || cleaning)) {
      setBatch(null);
      setNotice("回收站列表已更新，请重新选择要删除的 Episode");
    }
  }, [batch, recycle, cleaning]);

  async function changeEpisodes(
    episodes: number[],
    action: "trash" | "restore",
    isBatch = false,
  ) {
    if (!canMutate || !episodes.length || !recycle) return;
    setBusy(true);
    try {
      const response = await fetch(`${api}/${action}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          episodes,
          revision: recycle.revision,
        }),
      });
      const result = await response.json();
      if (!response.ok) {
        if (response.status === 409 && isBatch) setBatch(null);
        throw new Error(result.detail || "操作失败，请刷新重试");
      }
      setRecycle(result);
      if (isBatch) setBatch(null);
      const label =
        episodes.length === 1
          ? `Episode ${episodes[0]}`
          : `${episodes.length} 个 Episode`;
      setNotice(
        action === "trash"
          ? `${label} 已放入回收站`
          : `${label} 已恢复`,
      );
      setUndo(action === "trash" && episodes.length === 1 ? episodes[0] : null);
      if (action === "trash" && episodes.includes(episodeId)) {
        const removed = new Set<number>(
          result.entries.map((entry: { episode: number }) => entry.episode),
        );
        const next =
          Array.from({ length: datasetInfo.total_episodes }, (_, i) => i).find(
            (i) => !removed.has(i) && i > episodeId,
          ) ??
          Array.from({ length: datasetInfo.total_episodes }, (_, i) => i).find(
            (i) => !removed.has(i),
          );
        window.location.assign(
          next === undefined
            ? `/${datasetInfo.repoId}/trash`
            : `/${datasetInfo.repoId}/episode_${next}`,
        );
      }
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "操作失败");
    } finally {
      setBusy(false);
    }
  }

  const displayEpisodes = useMemo(() => {
    const episodes =
      !showFlaggedOnly || count === 0
        ? paginatedEpisodes
        : [...flagged].sort((a, b) => a - b);
    return episodes.filter((episode) => !trashed.has(episode));
  }, [paginatedEpisodes, showFlaggedOnly, flagged, count, trashed]);
  const allVisibleSelected =
    displayEpisodes.length > 0 &&
    displayEpisodes.every((episode) => batch?.episodes.has(episode));
  const selectEpisodes = (episodes: number[], checked: boolean) => {
    if (!batchReady) return;
    setBatch((previous) => {
      if (!previous) return previous;
      const selected = new Set(previous.episodes);
      for (const episode of episodes) {
        if (checked) selected.add(episode);
        else selected.delete(episode);
      }
      return { ...previous, episodes: selected };
    });
  };
  const navRef = useRef<HTMLElement | null>(null);

  useEffect(() => {
    if (typeof window === "undefined") return;
    writeEpisodePage(
      sessionStorage,
      datasetInfo.repoId,
      currentPage,
      episodeId,
    );
  }, [currentPage, datasetInfo.repoId, episodeId]);

  useLayoutEffect(() => {
    const nav = navRef.current;
    if (!nav || typeof window === "undefined") return;

    let frame: number | null = null;
    const saveScroll = () => {
      if (frame !== null) cancelAnimationFrame(frame);
      frame = requestAnimationFrame(() => {
        frame = null;
        writeEpisodeScroll(
          sessionStorage,
          datasetInfo.repoId,
          showFlaggedOnly,
          nav.scrollTop,
          episodeId,
        );
      });
    };
    nav.addEventListener("scroll", saveScroll, { passive: true });

    const saved = readEpisodeScroll(
      sessionStorage,
      datasetInfo.repoId,
      showFlaggedOnly,
      episodeId,
    );
    const maxScroll = Math.max(0, nav.scrollHeight - nav.clientHeight);
    if (saved !== null && saved <= maxScroll) {
      nav.scrollTop = saved;
    } else {
      const active = nav.querySelector<HTMLElement>('[aria-current="page"]');
      if (active) active.scrollIntoView({ block: "nearest" });
      else nav.scrollTop = 0;
    }

    return () => {
      nav.removeEventListener("scroll", saveScroll);
      if (frame !== null) cancelAnimationFrame(frame);
    };
  }, [
    currentPage,
    datasetInfo.repoId,
    displayEpisodes.length,
    episodeId,
    mobileVisible,
    showFlaggedOnly,
  ]);

  const changePage = (action: () => void) => {
    const nav = navRef.current;
    if (nav) {
      nav.scrollTop = 0;
      writeEpisodeScroll(
        sessionStorage,
        datasetInfo.repoId,
        showFlaggedOnly,
        0,
        episodeId,
      );
    }
    action();
  };

  return (
    <div className="bp-sidebar-shell flex z-10 shrink-0" style={resize.style}>
      <nav
        ref={navRef}
        className={`bp-resizable-nav ${annotationMode ? "annotation-sidebar" : ""} shrink-0 overflow-y-auto bg-[var(--surface-0)] border-r border-white/5 p-4 break-words w-60 ${
          mobileVisible ? "block" : "hidden"
        } md:block`}
        aria-label="数据集导航"
      >
        <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-xs text-slate-400 tabular">
          <dt className="uppercase tracking-wide text-[10px] text-slate-500">
            帧数
          </dt>
          <dd className="text-slate-200">
            {datasetInfo.total_frames.toLocaleString()}
          </dd>
          <dt className="uppercase tracking-wide text-[10px] text-slate-500">
            Episode 数
          </dt>
          <dd className="text-slate-200">
            {datasetInfo.total_episodes.toLocaleString()}
          </dd>
          <dt className="uppercase tracking-wide text-[10px] text-slate-500">
            FPS
          </dt>
          <dd className="text-slate-200">{datasetInfo.fps}</dd>
        </dl>

        <EpisodeScorePanel
          result={scores}
          episodeId={episodeId}
          retry={retryScores}
          fps={datasetInfo.fps}
        />

        <Link
          href={`/${datasetInfo.repoId}/batch`}
          className="pipeline-batch-link"
        >
          <span aria-hidden="true">▦</span> 批量视频预览
        </Link>
        {storageError && (
          <p role="alert" className="pipeline-recycle-notice">
            {storageError}
          </p>
        )}

        <a
          href={`/${datasetInfo.repoId}/trash`}
          className="pipeline-recycle-link"
        >
          <TrashIcon /> 回收站 <span>{recycle?.entries.length ?? "…"}</span>
        </a>
        {notice && (
          <div role="status" className="pipeline-recycle-notice">
            {notice}{" "}
            {undo !== null && (
              <button
                disabled={busy || cleaning}
                onClick={() => changeEpisodes([undo], "restore")}
              >
                撤销
              </button>
            )}
          </div>
        )}
        {cleaning && (
          <p className="pipeline-recycle-notice">
            正在永久清理，请等待完成后刷新。
          </p>
        )}

        {annotationMode ? (
          <AnnotationEpisodeNavigation
            repoId={datasetInfo.repoId}
            episodeId={episodeId}
            scores={scoreByEpisode}
            excluded={trashed}
            flagged={flagged}
            showFlaggedOnly={showFlaggedOnly}
            onShowFlaggedOnlyChange={onShowFlaggedOnlyChange}
            renderActions={(episode) => (
              <>
                <button
                  type="button"
                  className="pipeline-trash-button"
                  title={`将 Episode ${episode} 放入回收站`}
                  aria-label={`将 Episode ${episode} 放入回收站`}
                  disabled={!canMutate}
                  onClick={() => changeEpisodes([episode], "trash")}
                >
                  <TrashIcon />
                </button>
                <button
                  type="button"
                  onClick={() => toggle(episode)}
                  title={flagged.has(episode) ? "取消标记" : "标记"}
                  className={
                    flagged.has(episode) ? "text-orange-400" : "text-slate-500"
                  }
                >
                  ⚑
                </button>
              </>
            )}
          />
        ) : (
          <>
            <div className="mt-5 flex items-center justify-between">
              <p className="text-[10px] uppercase tracking-wide text-slate-500">
                Episode 列表
              </p>
              {count > 0 && (
                <button
                  onClick={() => onShowFlaggedOnlyChange(!showFlaggedOnly)}
                  className={`text-[10px] uppercase tracking-wide px-2 py-0.5 rounded-md transition-colors ${
                    showFlaggedOnly
                      ? "bg-orange-500/15 text-orange-300 border border-orange-500/30"
                      : "text-slate-500 hover:text-slate-300 border border-white/10"
                  }`}
                >
                  已标记 · {count}
                </button>
              )}
            </div>

            <div className="pipeline-batch-delete-controls">
              {batch ? (
                <>
                  <label className="pipeline-batch-select-all">
                    <input
                      type="checkbox"
                      checked={allVisibleSelected}
                      disabled={!batchReady || !displayEpisodes.length}
                      onChange={(event) =>
                        selectEpisodes(displayEpisodes, event.target.checked)
                      }
                    />
                    全选当前列表
                  </label>
                  <button
                    type="button"
                    disabled={busy}
                    onClick={() => setBatch(null)}
                  >
                    取消
                  </button>
                </>
              ) : (
                <button
                  type="button"
                  disabled={
                    !canMutate ||
                    trashed.size >= datasetInfo.total_episodes
                  }
                  onClick={() =>
                    recycle &&
                    setBatch({
                      revision: recycle.revision,
                      episodes: new Set(),
                    })
                  }
                >
                  <TrashIcon /> 批量删除
                </button>
              )}
            </div>

            <ul className="mt-2 space-y-px">
              {displayEpisodes.map((episode) => {
                const active = episode === episodeId;
                const itemClass = `group flex items-center justify-between gap-2 px-2 py-1 rounded-md text-xs tabular transition-colors ${
                  active
                    ? "bg-cyan-400/10 text-cyan-300"
                    : "text-slate-300 hover:bg-white/5"
                }`;
                return (
                  <li key={episode}>
                    <div className={itemClass}>
                      {batch && (
                        <input
                          type="checkbox"
                          className="pipeline-episode-select"
                          aria-label={`选择 Episode ${episode}`}
                          checked={batch.episodes.has(episode)}
                          disabled={!batchReady}
                          onChange={(event) =>
                            selectEpisodes([episode], event.target.checked)
                          }
                        />
                      )}
                      {onEpisodeSelect ? (
                        <button
                          onClick={() => onEpisodeSelect(episode)}
                          aria-current={active ? "page" : undefined}
                          className="min-w-0 flex-1 text-left"
                        >
                          Episode {episode}
                          <EpisodeCode
                            repoId={datasetInfo.repoId}
                            episode={episode}
                          />
                        </button>
                      ) : (
                        <Link
                          href={`./episode_${episode}`}
                          aria-current={active ? "page" : undefined}
                          className="min-w-0 flex-1 text-left"
                        >
                          Episode {episode}
                          <EpisodeCode
                            repoId={datasetInfo.repoId}
                            episode={episode}
                          />
                        </Link>
                      )}
                      <div className="pipeline-episode-row-side">
                        <EpisodeRatingBadge score={ratings.get(episode)} />
                        <div className="pipeline-episode-row-actions">
                          <EpisodeScoreBadge
                            score={scoreByEpisode.get(episode)}
                          />
                          {!batch && (
                            <button
                              type="button"
                              className="pipeline-trash-button"
                              title={`将 Episode ${episode} 放入回收站`}
                              aria-label={`将 Episode ${episode} 放入回收站`}
                              disabled={!canMutate}
                              onClick={() =>
                                changeEpisodes([episode], "trash")
                              }
                            >
                              <TrashIcon />
                            </button>
                          )}
                          <button
                            onClick={() => toggle(episode)}
                            className={`text-xs leading-none transition-colors ${
                              flagged.has(episode)
                                ? "text-orange-400 hover:text-orange-300"
                                : "text-slate-600 hover:text-slate-400 opacity-0 group-hover:opacity-100"
                            }`}
                            title={flagged.has(episode) ? "取消标记" : "标记"}
                          >
                            ⚑
                          </button>
                        </div>
                      </div>
                    </div>
                  </li>
                );
              })}
            </ul>

            {!showFlaggedOnly && totalPages > 1 && (
              <div className="mt-3 flex items-center gap-2 text-[10px] uppercase tracking-wide text-slate-400">
                <button
                  onClick={() => changePage(prevPage)}
                  className={`px-2 py-1 rounded-md border border-white/10 transition-colors hover:bg-white/5 hover:text-slate-200 ${
                    currentPage === 1 ? "cursor-not-allowed opacity-40" : ""
                  }`}
                  disabled={currentPage === 1}
                >
                  ‹ 上一页
                </button>
                <span className="tabular text-slate-500">
                  {currentPage} / {totalPages}
                </span>
                <button
                  onClick={() => changePage(nextPage)}
                  className={`ml-auto px-2 py-1 rounded-md border border-white/10 transition-colors hover:bg-white/5 hover:text-slate-200 ${
                    currentPage === totalPages
                      ? "cursor-not-allowed opacity-40"
                      : ""
                  }`}
                  disabled={currentPage === totalPages}
                >
                  下一页 ›
                </button>
              </div>
            )}
            {batch && (
              <div className="pipeline-batch-delete-footer">
                <p role="status">已选择 {batch.episodes.size} 个 Episode</p>
                <button
                  type="button"
                  disabled={!batchReady || !batch.episodes.size}
                  onClick={() =>
                    changeEpisodes(
                      [...batch.episodes].sort((a, b) => a - b),
                      "trash",
                      true,
                    )
                  }
                >
                  <TrashIcon />{" "}
                  {busy ? "正在删除…" : `批量删除 (${batch.episodes.size})`}
                </button>
                <small>放入回收站，可恢复</small>
              </div>
            )}
          </>
        )}
      </nav>
      <SidebarResizeHandle width={resize.width} update={resize.update} />

      <button
        className="mx-1 flex items-center opacity-50 hover:opacity-100 focus:outline-none focus:ring-0 md:hidden"
        onClick={() => setMobileVisible((prev) => !prev)}
        title="展开或收起侧边栏"
      >
        <div className="h-10 w-1 rounded-full bg-white/20" />
      </button>
    </div>
  );
};

export default Sidebar;
