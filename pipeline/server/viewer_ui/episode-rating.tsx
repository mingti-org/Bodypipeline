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
type Payload = { generation: number; rating: Rating };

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
      <div className="bp-rating-identity">
        <span>Episode {episode} · 编码</span>
        <EpisodeCode repoId={repoId} episode={episode} />
      </div>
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
          </span>
          {data?.rating.score != null && (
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
