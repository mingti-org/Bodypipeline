"use client";

import { useEffect, useState } from "react";

export interface SourceFingerprintSummary {
  source_tag: string;
  count: number;
  mean_duration_s: number | null;
  median_duration_s: number | null;
  mean_fingerprint_zscore: number | null;
  mean_key_jitter_peak: number | null;
  centroid_x: number | null;
  centroid_y: number | null;
}

export interface DurationSummary {
  count: number;
  mean_s: number | null;
  median_s: number | null;
  std_s: number | null;
  min_s: number | null;
  max_s: number | null;
  p05_s: number | null;
  p95_s: number | null;
  shortest_episodes: { episode_index: number; duration_s: number }[];
  longest_episodes: { episode_index: number; duration_s: number }[];
}

export interface UniversalQcReportSummary {
  has_episode_shards?: boolean;
  version?: string | null;
  has_alignment_report?: boolean;
  feature_used?: string;
  gripper_indices?: number[];
  duration_summary?: DurationSummary | null;
  source_summaries?: SourceFingerprintSummary[];
}

export interface EpisodeScore {
  episode_index: number;
  frames?: number;
  status: "SCORED" | "UNSCORABLE";
  overall_score: number | null;
  smoothness: number | null;
  coverage: number | null;
  consistency: number | null;
  length_score: number | null;
  is_outlier: boolean;
  reasons: string[];
  // Universal QC metrics (optional for backward compatibility)
  source_tag?: string | null;
  source_episode_index?: number | null;
  reused_output_frames?: number | null;
  camera_reused_frames?: number | null;
  max_sensor_skew_ms?: number | null;
  camera_max_sensor_skew_ms?: number | null;
  arm_max_sensor_skew_ms?: number | null;
  p95_sensor_skew_ms?: number | null;
  max_capture_gap_ms?: number | null;
  duration_s?: number | null;
  duplicate_state_frames?: number | null;
  max_duplicate_run?: number | null;
  max_step_jump?: number | null;
  mid_stall_s?: number | null;
  mid_stall_ratio?: number | null;
  global_jitter_rms?: number | null;
  key_jitter_rms?: number | null;
  key_jitter_peak?: number | null;
  key_oscillation_rate?: number | null;
  key_region_ratio?: number | null;
  fp_x?: number | null;
  fp_y?: number | null;
  fp_cluster?: number | null;
  fingerprint_zscore?: number | null;
  gripper_transitions?: number | null;
  gripper_pattern?: string | null;
}

interface ScoreState {
  state: "NONE" | "QUEUED" | "RUNNING" | "COMPLETED" | "FAILED";
  error?: string;
  report?: {
    total_episodes: number;
    scored_episodes: number;
    mean_score: number | null;
    universal_qc?: UniversalQcReportSummary | null;
    episodes: EpisodeScore[];
  };
}

export function scoreText(value: number | null | undefined, digits = 1) {
  return typeof value === "number" && Number.isFinite(value)
    ? value.toFixed(digits)
    : "—";
}

export function useEpisodeScores(repoId: string) {
  const [entry, setEntry] = useState<{ repoId: string; result: ScoreState }>({
    repoId,
    result: { state: "NONE" },
  });
  const [generation, setGeneration] = useState(0);
  useEffect(() => {
    let active = true;
    let retryRequested = generation > 0;
    let timer: ReturnType<typeof setTimeout>;
    const api = `/api/episode-scores/${encodeURIComponent(repoId.split("/")[1])}`;
    setEntry({ repoId, result: { state: "NONE" } });
    const schedule = (delay: number) => {
      clearTimeout(timer);
      if (document.visibilityState === "visible") {
        timer = setTimeout(load, delay);
      }
    };
    const load = async () => {
      try {
        let response = await fetch(api, { cache: "no-store" });
        let payload = await response.json();
        if (!response.ok) throw new Error(payload.detail || "无法读取评分");
        if (!active) return;
        if (
          payload.state === "NONE" ||
          (payload.state === "FAILED" && retryRequested)
        ) {
          retryRequested = false;
          response = await fetch(api, { method: "POST" });
          payload = await response.json();
          if (!response.ok) throw new Error(payload.detail || "无法开始评分");
        }
        if (!active) return;
        setEntry({ repoId, result: payload });
        if (payload.state !== "FAILED") {
          schedule(payload.state === "COMPLETED" ? 15000 : 2000);
        }
      } catch (error) {
        if (active)
          setEntry({
            repoId,
            result: {
              state: "FAILED",
              error: error instanceof Error ? error.message : "评分不可用",
            },
          });
      }
    };
    const handleVisibility = () => {
      if (document.visibilityState === "visible") void load();
      else clearTimeout(timer);
    };
    void load();
    document.addEventListener("visibilitychange", handleVisibility);
    return () => {
      active = false;
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", handleVisibility);
    };
  }, [repoId, generation]);
  // A repo change must never briefly pair the previous dataset's scores with
  // new episode numbers while the effect resets its state.
  const result: ScoreState =
    entry.repoId === repoId ? entry.result : { state: "NONE" };
  return { result, retry: () => setGeneration((v) => v + 1) };
}

export function EpisodeScoreBadge({ score }: { score?: EpisodeScore }) {
  return (
    <span
      className={`episode-score-badge${score?.is_outlier ? " needs-review" : ""}`}
      title={
        score?.status === "UNSCORABLE"
          ? score.reasons.join("；")
          : score
            ? "Doctor 质量分 / 100"
            : "等待评分"
      }
    >
      {scoreText(score?.overall_score)}
    </span>
  );
}

export function EpisodeScorePanel({
  result,
  episodeId,
  retry,
  fps,
}: {
  result: ScoreState;
  episodeId: number;
  retry: () => void;
  fps?: number;
}) {
  const report = result.report;
  const score = report?.episodes.find((row) => row.episode_index === episodeId);
  const duration = score?.duration_s ?? (score?.frames && fps && fps > 0 ? score.frames / fps : null);
  const hasUniversalQc =
    typeof duration === "number" ||
    typeof score?.duplicate_state_frames === "number";
  return (
    <section
      className="episode-score-panel"
      aria-label="Episode 质量评分"
      aria-live="polite"
    >
      <div className="episode-score-heading">
        <span>Episode {episodeId} · 质量分</span>
        <strong>
          {scoreText(score?.overall_score)}
          <small> / 100</small>
        </strong>
      </div>
      {result.state === "FAILED" ? (
        <>
          <p role="alert">{result.error || "评分失败"}</p>
          <button type="button" className="episode-score-retry" onClick={retry}>
            重试评分
          </button>
        </>
      ) : result.state !== "COMPLETED" ? (
        <p>正在计算所有 Episode 的评分，可继续播放。</p>
      ) : (
        <>
          {score?.status === "UNSCORABLE" ? (
            <p>该片段无法评分</p>
          ) : (
            <dl className="episode-score-metrics">
              {(
                [
                  ["平滑度", scoreText(score?.smoothness)],
                  ["动作覆盖", scoreText(score?.coverage)],
                  ["一致性", scoreText(score?.consistency)],
                  ["长度", scoreText(score?.length_score)],
                ] as const
              ).map(([label, value]) => (
                <div key={label}>
                  <dt>{label}</dt>
                  <dd>{value}</dd>
                </div>
              ))}
            </dl>
          )}
          {hasUniversalQc && (
            <dl className="episode-score-metrics">
              {(
                [
                  ["时长", duration == null ? "—" : `${scoreText(duration, 1)}s`],
                  [
                    "全相机掉帧",
                    (score?.camera_reused_frames ?? score?.reused_output_frames) != null
                      ? `${score?.camera_reused_frames ?? score?.reused_output_frames} 帧`
                      : "—",
                  ],
                  [
                    score?.camera_max_sensor_skew_ms != null ? "相机错位" : "传感器错位",
                    (score?.camera_max_sensor_skew_ms ?? score?.max_sensor_skew_ms) != null
                      ? `${scoreText(score?.camera_max_sensor_skew_ms ?? score?.max_sensor_skew_ms, 1)}ms`
                      : "—",
                  ],
                  ...(score?.p95_sensor_skew_ms != null
                    ? ([["P95 错位", `${scoreText(score.p95_sensor_skew_ms, 1)}ms`]] as const)
                    : []),
                  ...(score?.arm_max_sensor_skew_ms != null
                    ? ([["臂主体错位", `${scoreText(score.arm_max_sensor_skew_ms, 1)}ms`]] as const)
                    : []),
                  [
                    "轨迹重复帧",
                    score?.duplicate_state_frames != null
                      ? `${score.duplicate_state_frames} 帧`
                      : "—",
                  ],
                  ["中途停顿", `${scoreText(score?.mid_stall_s, 2)}s`],
                  ["指纹偏离", `${scoreText(score?.fingerprint_zscore, 2)}σ`],
                  ["关键区晃动", `${scoreText(score?.key_jitter_peak, 4)}`],
                ] as const
              ).map(([label, value]) => (
                <div key={label}>
                  <dt>{label}</dt>
                  <dd>{value}</dd>
                </div>
              ))}
            </dl>
          )}
          {score?.source_tag && score.source_tag !== "default" && (
            <p className="text-xs text-slate-400">
              来源批次：{score.source_tag}
            </p>
          )}
          {score?.is_outlier && (
            <p className="episode-score-review">建议人工复查</p>
          )}
          {!!score?.reasons.length && (
            <details>
              <summary>评分说明</summary>
              <ul>
                {score.reasons.map((reason, index) => (
                  <li key={index}>{reason}</li>
                ))}
              </ul>
            </details>
          )}
          <p>
            已评分 {report?.scored_episodes} / {report?.total_episodes} 段 ·
            均分 {scoreText(report?.mean_score)}
          </p>
        </>
      )}
      <p className="episode-score-note">
        通用质检与 Doctor 评分仅供复查排序，不会自动删除片段。
      </p>
    </section>
  );
}
