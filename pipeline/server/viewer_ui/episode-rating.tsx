"use client";

import React, { useEffect, useRef, useState } from "react";

export const episodeCode = (repoId: string, episode: number) =>
  `${repoId.replace(/^bp\//, "")}/episode_${episode}`;

export function EpisodeCode({
  repoId,
  episode,
}: {
  repoId: string;
  episode: number;
}) {
  return (
    <small className="bp-episode-code" title={episodeCode(repoId, episode)}>
      {episodeCode(repoId, episode)}
    </small>
  );
}

type Rating = {
  score: number | null;
  revision: number;
  updated_at: number | null;
};
type Payload = {
  generation: number;
  rating: Rating;
  storage?: "lerobot" | "server_only" | "pending" | null;
};
type RatingList = {
  ratings?: { episode: number; score: number | null }[];
};

const EMPTY_RATINGS = new Map<number, number | null>();
const RATING_UPDATED_EVENT = "bodypipeline:episode-rating-updated";

function notifyRatingUpdated(detail: {
  repoId: string;
  episode: number;
  score: number | null;
}) {
  if (typeof window === "undefined") return;
  window.dispatchEvent(new CustomEvent(RATING_UPDATED_EVENT, { detail }));
}

export function useEpisodeRatings(repoId: string) {
  const [entry, setEntry] = useState<{
    repoId: string;
    ratings: Map<number, number | null>;
  }>({ repoId, ratings: EMPTY_RATINGS });
  const datasetId = repoId.startsWith("bp/") ? repoId.slice(3) : "";

  useEffect(() => {
    if (!datasetId) {
      setEntry({ repoId, ratings: new Map() });
      return;
    }
    let active = true;
    let request = 0;
    const controller = new AbortController();
    const load = async () => {
      const current = ++request;
      try {
        const response = await fetch(
          `/api/episode-ratings/${encodeURIComponent(datasetId)}`,
          { cache: "no-store", signal: controller.signal },
        );
        const payload = (await response.json()) as RatingList;
        if (!response.ok || !active || current !== request) return;
        const ratings = new Map<number, number | null>();
        for (const row of payload.ratings || []) {
          if (Number.isSafeInteger(row.episode) && typeof row.score === "number")
            ratings.set(row.episode, row.score);
        }
        setEntry({ repoId, ratings });
      } catch {
        /* Rating badges are optional and must not interrupt review. */
      }
    };
    const updated = (event: Event) => {
      const detail = (
        event as CustomEvent<{
          repoId?: string;
          episode?: number;
          score?: number | null;
        }>
      ).detail;
      if (
        !detail ||
        detail.repoId !== repoId ||
        !Number.isSafeInteger(detail.episode)
      )
        return;
      const episode = detail.episode as number;
      setEntry((previous) => {
        if (previous.repoId !== repoId) return previous;
        const ratings = new Map(previous.ratings);
        if (typeof detail.score === "number") ratings.set(episode, detail.score);
        else ratings.delete(episode);
        return { repoId, ratings };
      });
    };
    void load();
    window.addEventListener(RATING_UPDATED_EVENT, updated);
    window.addEventListener("focus", load);
    return () => {
      active = false;
      controller.abort();
      window.removeEventListener(RATING_UPDATED_EVENT, updated);
      window.removeEventListener("focus", load);
    };
  }, [datasetId, repoId]);

  return entry.repoId === repoId ? entry.ratings : EMPTY_RATINGS;
}

export function EpisodeRatingBadge({ score }: { score?: number | null }) {
  const rated = typeof score === "number" && Number.isFinite(score);
  return (
    <span
      className={`bp-rating-badge${rated ? " is-rated" : ""}`}
      title={rated ? `人工评分 ${score} 分（满分 4 分）` : "尚未人工评分"}
      aria-label={rated ? `人工评分 ${score} 分` : "尚未人工评分"}
    >
      {rated ? `${score} 分` : "未评"}
    </span>
  );
}

function RatingEditor({
  repoId,
  episode,
  compact = false,
}: {
  repoId: string;
  episode: number;
  compact?: boolean;
}) {
  const [data, setData] = useState<Payload | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [saved, setSaved] = useState(false);
  const [reload, setReload] = useState(0);
  const alive = useRef(true);
  const saving = useRef(false);
  const url = `/api/episode-ratings/${encodeURIComponent(repoId.split("/")[1])}/${episode}`;

  useEffect(() => {
    alive.current = true;
    const controller = new AbortController();
    setData(null);
    setError("");
    setSaved(false);
    void fetch(url, { cache: "no-store", signal: controller.signal })
      .then(async (response) => {
        const value = await response.json();
        if (!response.ok) throw new Error(value.detail || "读取评分失败");
        if (alive.current && !controller.signal.aborted) setData(value);
      })
      .catch((err) => {
        if (alive.current && !controller.signal.aborted)
          setError(err.message || "读取评分失败");
      });
    return () => {
      alive.current = false;
      controller.abort();
    };
  }, [url, reload]);

  async function save(score: number | null) {
    if (!data || saving.current) return;
    saving.current = true;
    setBusy(true);
    setError("");
    setSaved(false);
    try {
      const response = await fetch(url, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          score,
          revision: data.rating.revision,
          generation: data.generation,
        }),
      });
      const value = await response.json();
      if (!response.ok) throw new Error(value.detail || "评分未保存，请重试");
      notifyRatingUpdated({
        repoId,
        episode,
        score: value.rating?.score ?? null,
      });
      if (alive.current) {
        setData(value);
        setSaved(true);
      }
    } catch (err) {
      if (alive.current)
        setError(err instanceof Error ? err.message : "评分未保存，请重试");
    } finally {
      saving.current = false;
      if (alive.current) setBusy(false);
    }
  }

  return (
    <section
      className={`bp-rating-panel${compact ? " compact" : ""}`}
      aria-label={`Episode ${episode} 人工评分`}
    >
      {!compact && (
        <div className="bp-rating-identity">
          <span>Episode {episode} · 编码</span>
          <EpisodeCode repoId={repoId} episode={episode} />
        </div>
      )}
      <div className="bp-rating-control">
        <div className="bp-rating-title">
          <strong>人工评分</strong>
          <span>0 最低 · 4 最高</span>
        </div>
        <div
          className="bp-rating-buttons"
          role="group"
          aria-label="选择人工评分"
        >
          {[0, 1, 2, 3, 4].map((score) => (
            <button
              key={score}
              type="button"
              aria-label={`${score} 分`}
              aria-pressed={data?.rating.score === score}
              disabled={!data || busy}
              onClick={() => void save(score)}
            >
              {score}
            </button>
          ))}
        </div>
        <div className="bp-rating-status" aria-live="polite">
          <span>
            {busy
              ? "正在保存…"
              : !data
                ? error
                  ? "评分未读取"
                  : "读取中…"
                : saved
                  ? data.rating.score === null
                    ? "已清除评分"
                    : `已保存 · ${data.rating.score} 分`
                  : data.rating.score === null
                    ? "未评分"
                    : `已评分 · ${data.rating.score} 分`}
            {!busy && data?.storage === "server_only" && " · 仅存服务器，未写入 LeRobot"}
            {!busy && data?.storage === "pending" && " · 同步未完成，请重新提交本集评分"}
            {!busy && data?.storage === "lerobot" && saved && " · 已写入 LeRobot"}
          </span>
          {(data?.rating.score != null || data?.storage === "pending") && (
            <button
              type="button"
              disabled={busy}
              onClick={() => void save(null)}
            >
              清除评分
            </button>
          )}
        </div>
        {error && (
          <p role="alert" className="bp-rating-error">
            {error}{" "}
            <button
              type="button"
              disabled={busy}
              onClick={() => setReload((v) => v + 1)}
            >
              重新读取
            </button>
          </p>
        )}
      </div>
    </section>
  );
}

export function EpisodeRatingPanel(props: {
  repoId: string;
  episode: number;
  compact?: boolean;
}) {
  if (!props.repoId.startsWith("bp/")) return null;
  return <RatingEditor key={`${props.repoId}:${props.episode}`} {...props} />;
}
