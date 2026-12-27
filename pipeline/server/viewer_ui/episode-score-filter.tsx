"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { useFlaggedEpisodes } from "@/context/flagged-episodes-context";
import type { FilterCriteria } from "@/utils/review-flags-store";
import {
  useEpisodeScores,
  type EpisodeScore,
} from "@/components/episode-scores";
import {
  ALL_FILTER_METRICS,
  availableSources,
  buildHistogram,
  metricBounds,
  metricSpec,
  metricStats,
  metricValue,
  outsideMetricRange,
  type FilterMetric,
} from "@/utils/episode-score-filter-model";

interface RecycleState {
  entries: { episode: number }[];
  total_episodes: number;
  operation?: { state: string };
}

interface QcExportStatus {
  job_id: string;
  state: "QUEUED" | "RUNNING" | "COMPLETED" | "FAILED";
  stage?: string;
  progress?: number;
  output_name?: string;
  destination?: string;
  error?: string | null;
  preview_url?: string | null;
  result?: {
    kept_count: number;
    excluded_count: number;
    total_frames: number;
    lossless_copied_video_shards_per_cam: number;
    reencoded_mixed_clips_per_cam: number;
    destination: string;
  } | null;
}

const STAGE_LABELS: Record<string, string> = {
  queued: "排队中…",
  starting: "准备导出…",
  writing_parquet: "正在重写保留的 Parquet 数据…",
  processing_videos: "正在无损复制完整视频分片…",
  encoding_mixed_clips: "正在切片重编码混合视频分片…",
  writing_metadata: "正在重建元数据与全局统计…",
  completed: "导出完成",
};

// Saturated, high-contrast categorical palette designed for light (#ffffff) chart canvases
const SOURCE_COLORS = [
  "#2563eb", // royal blue
  "#d97706", // deep amber
  "#7c3aed", // violet
  "#059669", // emerald
  "#db2777", // magenta
  "#0891b2", // teal
];

function fmtVal(value: number, decimals: number, unit: string) {
  return `${value.toFixed(decimals)}${unit ? ` ${unit}` : ""}`;
}

function HistogramCard({
  cardId,
  title,
  episodes,
  excluded,
  flagged,
  criteria,
  onUpdateCriteria,
  sourceFilter,
  metricOptions,
  defaultMetric,
  onFlag,
}: {
  cardId: string;
  title: string;
  episodes: EpisodeScore[];
  excluded: ReadonlySet<number>;
  flagged: ReadonlySet<number>;
  criteria: FilterCriteria;
  onUpdateCriteria: (updater: (prev: FilterCriteria) => FilterCriteria) => void;
  sourceFilter: string;
  metricOptions: readonly FilterMetric[];
  defaultMetric: FilterMetric;
  onFlag: (ids: number[]) => void;
}) {
  const savedCardMetric = criteria.cardMetrics?.[cardId];
  const initialMetric: FilterMetric =
    savedCardMetric && (metricOptions as readonly string[]).includes(savedCardMetric)
      ? (savedCardMetric as FilterMetric)
      : defaultMetric;
  const [metric, setMetric] = useState<FilterMetric>(initialMetric);

  useEffect(() => {
    if (
      savedCardMetric &&
      (metricOptions as readonly string[]).includes(savedCardMetric)
    ) {
      setMetric(savedCardMetric as FilterMetric);
    }
  }, [savedCardMetric, metricOptions]);

  const spec = metricSpec(metric);
  const bounds = useMemo(
    () => metricBounds(episodes, metric, excluded, sourceFilter || null),
    [episodes, metric, excluded, sourceFilter],
  );
  const stats = useMemo(
    () => metricStats(episodes, metric, excluded, sourceFilter || null),
    [episodes, metric, excluded, sourceFilter],
  );

  const savedRange = criteria.histograms?.[metric];
  const [rangeMin, setRangeMin] = useState(bounds.min);
  const [rangeMax, setRangeMax] = useState(bounds.max);

  useEffect(() => {
    if (
      savedRange &&
      typeof savedRange.min === "number" &&
      typeof savedRange.max === "number" &&
      Number.isFinite(savedRange.min) &&
      Number.isFinite(savedRange.max)
    ) {
      const clampedMin = Math.max(bounds.min, Math.min(savedRange.min, bounds.max));
      const clampedMax = Math.min(bounds.max, Math.max(savedRange.max, clampedMin));
      setRangeMin(clampedMin);
      setRangeMax(clampedMax);
    } else {
      setRangeMin(bounds.min);
      setRangeMax(bounds.max);
    }
  }, [metric, sourceFilter, bounds.min, bounds.max, savedRange?.min, savedRange?.max]);

  const commitRange = useCallback(
    (nextMin: number, nextMax: number) => {
      onUpdateCriteria((prev) => ({
        ...prev,
        cardMetrics: { ...(prev.cardMetrics || {}), [cardId]: metric },
        histograms: {
          ...(prev.histograms || {}),
          [metric]: { min: nextMin, max: nextMax },
        },
      }));
    },
    [onUpdateCriteria, cardId, metric],
  );

  const resetRange = useCallback(() => {
    setRangeMin(bounds.min);
    setRangeMax(bounds.max);
    onUpdateCriteria((prev) => {
      const nextHists = { ...(prev.histograms || {}) };
      delete nextHists[metric];
      return { ...prev, histograms: nextHists };
    });
  }, [bounds.min, bounds.max, onUpdateCriteria, metric]);

  const outsideIds = useMemo(
    () =>
      outsideMetricRange(
        episodes,
        metric,
        rangeMin,
        rangeMax,
        excluded,
        sourceFilter || null,
      ),
    [episodes, metric, rangeMin, rangeMax, excluded, sourceFilter],
  );
  const newOutsideIds = useMemo(
    () => outsideIds.filter((id) => !flagged.has(id)),
    [outsideIds, flagged],
  );

  const histogram = useMemo(() => {
    if (bounds.count <= 0) return [];
    const baseBins = buildHistogram(
      episodes,
      metric,
      bounds,
      rangeMin,
      rangeMax,
      excluded,
      24,
      sourceFilter || null,
    );
    const binCount = baseBins.length;
    if (binCount === 0) return [];
    const spanVal = bounds.max > bounds.min ? bounds.max - bounds.min : 1;
    const widthVal = spanVal / binCount;
    const enriched = baseBins.map((b) => ({
      ...b,
      keptUnflagged: 0,
      flaggedCount: 0,
      newDropCount: 0,
    }));
    for (const row of episodes) {
      if (excluded.has(row.episode_index)) continue;
      if (sourceFilter && row.source_tag !== sourceFilter) continue;
      const v = metricValue(row, metric);
      if (v === null) continue;
      const rawIdx = Math.floor((v - bounds.min) / widthVal);
      const idx = Math.max(0, Math.min(binCount - 1, rawIdx));
      if (flagged.has(row.episode_index)) {
        enriched[idx].flaggedCount += 1;
      } else if (v < rangeMin || v > rangeMax) {
        enriched[idx].newDropCount += 1;
      } else {
        enriched[idx].keptUnflagged += 1;
      }
    }
    return enriched;
  }, [episodes, metric, bounds, rangeMin, rangeMax, excluded, flagged, sourceFilter]);

  const { flaggedTotal, keptUnflaggedTotal } = useMemo(() => {
    let f = 0;
    let k = 0;
    for (const b of histogram) {
      f += b.flaggedCount;
      k += b.keptUnflagged;
    }
    return { flaggedTotal: f, keptUnflaggedTotal: k };
  }, [histogram]);

  const maxBin = useMemo(
    () => Math.max(1, ...histogram.map((b) => b.total)),
    [histogram],
  );
  const span = bounds.max > bounds.min ? bounds.max - bounds.min : 1;
  const leftPct = Math.max(
    0,
    Math.min(100, ((rangeMin - bounds.min) / span) * 100),
  );
  const rightPct = Math.max(
    0,
    Math.min(100, ((bounds.max - rangeMax) / span) * 100),
  );
  const changed =
    bounds.count > 0 &&
    (rangeMin > bounds.min + bounds.step * 0.1 ||
      rangeMax < bounds.max - bounds.step * 0.1);
  const hasSavedCriterion = Boolean(savedRange);

  return (
    <div className="rounded-lg bg-[var(--surface-1)] border border-[var(--border-subtle)] p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <h4 className="text-xs font-semibold text-[var(--text-primary)]">
            {title}
          </h4>
          {hasSavedCriterion && (
            <span className="inline-flex items-center rounded bg-[#ecfdf5] border border-[#a7f3d0] px-1.5 py-0.5 text-[10px] font-medium text-[#047857]">
              已同步标准
            </span>
          )}
        </div>
        {metricOptions.length > 1 && (
          <select
            value={metric}
            onChange={(e) => {
              const nextMetric = e.target.value as FilterMetric;
              setMetric(nextMetric);
              onUpdateCriteria((prev) => ({
                ...prev,
                cardMetrics: { ...(prev.cardMetrics || {}), [cardId]: nextMetric },
              }));
            }}
            className="text-xs rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-2 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
          >
            {metricOptions.map((key) => (
              <option key={key} value={key}>
                {metricSpec(key).label}
              </option>
            ))}
          </select>
        )}
      </div>

      {bounds.count === 0 ? (
        <p className="text-xs text-[var(--text-muted)]">
          当前数据集无此项指标数据。
        </p>
      ) : (
        <>
          <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] font-medium text-[#374151]">
            <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
              <span className="inline-flex items-center gap-1.5">
                <span className="inline-block w-2.5 h-2.5 rounded-xs bg-[#2563eb]" />
                保留
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="inline-block w-2.5 h-2.5 rounded-xs bg-[#f97316]" />
                已标记 ({flaggedTotal})
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="inline-block w-2.5 h-2.5 rounded-xs bg-[#dc2626]" />
                待标范围外
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="inline-block w-3 h-0.5 bg-[#d97706]" />
                阈值线
              </span>
            </div>
            <span className="text-[var(--text-muted)] tabular-nums">
              {fmtVal(bounds.min, spec.decimals, spec.unit)} ~{" "}
              {fmtVal(bounds.max, spec.decimals, spec.unit)}
            </span>
          </div>

          <svg
            viewBox="0 0 248 92"
            className="w-full h-28 rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)]"
            role="img"
            aria-label={`${spec.label}分布直方图`}
          >
            {/* Subtle horizontal gridlines */}
            <line
              x1="4"
              y1="20"
              x2="244"
              y2="20"
              stroke="#eef1f6"
              strokeWidth={1}
            />
            <line
              x1="4"
              y1="48"
              x2="244"
              y2="48"
              stroke="#eef1f6"
              strokeWidth={1}
            />
            <line
              x1="4"
              y1="76"
              x2="244"
              y2="76"
              stroke="#cbd5e1"
              strokeWidth={1}
            />
            {histogram.map((bin, idx) => {
              const keptH = (bin.keptUnflagged / maxBin) * 66;
              const flagH = (bin.flaggedCount / maxBin) * 66;
              const dropH = (bin.newDropCount / maxBin) * 66;
              const x = 4 + idx * 10 + 1;
              return (
                <g key={idx}>
                  {bin.keptUnflagged > 0 && (
                    <rect
                      x={x}
                      y={76 - keptH}
                      width={8}
                      height={keptH}
                      rx={1.5}
                      fill="#2563eb"
                      fillOpacity={0.85}
                    />
                  )}
                  {bin.flaggedCount > 0 && (
                    <rect
                      x={x}
                      y={76 - keptH - flagH}
                      width={8}
                      height={flagH}
                      rx={1.5}
                      fill="#f97316"
                      fillOpacity={0.9}
                    />
                  )}
                  {bin.newDropCount > 0 && (
                    <rect
                      x={x}
                      y={76 - keptH - flagH - dropH}
                      width={8}
                      height={dropH}
                      rx={1.5}
                      fill="#dc2626"
                      fillOpacity={0.9}
                    />
                  )}
                  <title>{`${bin.start.toFixed(spec.decimals)} ~ ${bin.end.toFixed(spec.decimals)} ${spec.unit}：保留 ${bin.keptUnflagged} / 已标记剔除 ${bin.flaggedCount} / 待标范围外 ${bin.newDropCount}`}</title>
                </g>
              );
            })}
            <line
              x1={4 + (leftPct / 100) * 240}
              y1={6}
              x2={4 + (leftPct / 100) * 240}
              y2={78}
              stroke="#d97706"
              strokeWidth={1.6}
              strokeDasharray="3 2"
            />
            <line
              x1={4 + ((100 - rightPct) / 100) * 240}
              y1={6}
              x2={4 + ((100 - rightPct) / 100) * 240}
              y2={78}
              stroke="#d97706"
              strokeWidth={1.6}
              strokeDasharray="3 2"
            />
            <text x="6" y="88" fill="#4b5563" fontSize="8">
              {bounds.min.toFixed(spec.decimals)}
            </text>
            <text x="124" y="88" textAnchor="middle" fill="#4b5563" fontSize="8">
              {((bounds.min + bounds.max) / 2).toFixed(spec.decimals)}{" "}
              {spec.unit}
            </text>
            <text x="242" y="88" textAnchor="end" fill="#4b5563" fontSize="8">
              {bounds.max.toFixed(spec.decimals)}
            </text>
          </svg>

          {stats && (
            <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-[#4b5563] tabular-nums">
              <span>
                中位{" "}
                <strong className="text-[var(--text-primary)]">
                  {fmtVal(stats.median, spec.decimals, spec.unit)}
                </strong>{" "}
                · 均值 {fmtVal(stats.mean, spec.decimals, spec.unit)}
              </span>
              <span>
                P5 {fmtVal(stats.p05, spec.decimals, spec.unit)} / P95{" "}
                {fmtVal(stats.p95, spec.decimals, spec.unit)}
              </span>
            </div>
          )}

          <div className="space-y-2">
            <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[#4b5563]">
              <label className="inline-flex items-center gap-1 tabular-nums">
                <span>下限</span>
                <input
                  type="number"
                  min={bounds.min}
                  max={rangeMax}
                  step={bounds.step}
                  value={Number(rangeMin.toFixed(spec.decimals))}
                  onChange={(e) => {
                    const v = Number(e.target.value);
                    if (Number.isFinite(v)) {
                      const nextMin = Math.max(bounds.min, Math.min(v, rangeMax));
                      setRangeMin(nextMin);
                      commitRange(nextMin, rangeMax);
                    }
                  }}
                  className="w-20 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
                <span>{spec.unit}</span>
              </label>
              <label className="inline-flex items-center gap-1 tabular-nums">
                <span>上限</span>
                <input
                  type="number"
                  min={rangeMin}
                  max={bounds.max}
                  step={bounds.step}
                  value={Number(rangeMax.toFixed(spec.decimals))}
                  onChange={(e) => {
                    const v = Number(e.target.value);
                    if (Number.isFinite(v)) {
                      const nextMax = Math.min(bounds.max, Math.max(v, rangeMin));
                      setRangeMax(nextMax);
                      commitRange(rangeMin, nextMax);
                    }
                  }}
                  className="w-20 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
                <span>{spec.unit}</span>
              </label>
            </div>
            <div className="score-filter-range-track">
              <div className="score-filter-range-rail" />
              <div
                className="score-filter-range-selection"
                style={{ left: `${leftPct}%`, right: `${rightPct}%` }}
              />
              <input
                type="range"
                min={bounds.min}
                max={bounds.max}
                step={bounds.step}
                value={rangeMin}
                aria-label={`${spec.label}最低阈值`}
                style={{ zIndex: leftPct > 50 ? 3 : 2 }}
                onChange={(e) => {
                  const nextMin = Math.min(Number(e.target.value), rangeMax);
                  setRangeMin(nextMin);
                  commitRange(nextMin, rangeMax);
                }}
              />
              <input
                type="range"
                min={bounds.min}
                max={bounds.max}
                step={bounds.step}
                value={rangeMax}
                aria-label={`${spec.label}最高阈值`}
                onChange={(e) => {
                  const nextMax = Math.max(Number(e.target.value), rangeMin);
                  setRangeMax(nextMax);
                  commitRange(rangeMin, nextMax);
                }}
              />
            </div>
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2 text-xs pt-0.5">
            <span className="text-[#4b5563]">
              保留{" "}
              <strong className="text-[var(--text-primary)] tabular-nums">
                {keptUnflaggedTotal}
              </strong>{" "}
              条 · 已标{" "}
              <strong className="text-[#ea580c] tabular-nums">
                {flaggedTotal}
              </strong>{" "}
              条 · 待标{" "}
              <strong className="text-[#dc2626] tabular-nums">
                {newOutsideIds.length}
              </strong>{" "}
              条
            </span>
            <div className="flex items-center gap-2">
              {(changed || hasSavedCriterion) && (
                <button
                  type="button"
                  onClick={resetRange}
                  className="text-[#4b5563] hover:text-[var(--text-primary)] px-1.5 py-0.5 cursor-pointer"
                >
                  重置
                </button>
              )}
              {newOutsideIds.length > 0 ? (
                <button
                  type="button"
                  onClick={() => {
                    commitRange(rangeMin, rangeMax);
                    onFlag(outsideIds);
                  }}
                  className="font-medium bg-[#eff4ff] text-[#1d4ed8] border border-[#bfdbfe] rounded-md px-2.5 py-1 hover:bg-[#dbeafe] transition-colors cursor-pointer"
                >
                  标记 {newOutsideIds.length} 条新范围外
                </button>
              ) : outsideIds.length > 0 ? (
                <span className="text-[11px] font-medium text-[#059669]">
                  范围外 {outsideIds.length} 条均已标记
                </span>
              ) : null}
            </div>
          </div>
        </>
      )}
    </div>
  );
}

function clusterPoints2D(
  pts: { x: number; y: number }[],
  k: number,
): number[] {
  const n = pts.length;
  if (k <= 1 || n <= k) return new Array(n).fill(0);
  const median = (arr: number[]) => {
    const s = [...arr].sort((a, b) => a - b);
    const m = Math.floor(s.length / 2);
    return s.length % 2 === 0 ? (s[m - 1] + s[m]) / 2 : s[m];
  };
  const mx = median(pts.map((p) => p.x));
  const my = median(pts.map((p) => p.y));
  const d0 = pts.map((p) => Math.hypot(p.x - mx, p.y - my));
  const d0Sorted = [...d0].sort((a, b) => a - b);
  const q75 = d0Sorted[Math.floor(0.75 * (n - 1))] || 1e-6;
  let core = pts
    .map((_, i) => i)
    .filter((i) => d0[i] <= Math.max(q75 * 2.5, 1e-6));
  if (core.length < k) core = pts.map((_, i) => i);
  core.sort((a, b) => pts[a].x - pts[b].x);
  const centers = Array.from({ length: k }, (_, i) => {
    const idx =
      core[
        Math.min(
          core.length - 1,
          Math.max(0, Math.round(((i + 0.5) * core.length) / k) - 1),
        )
      ];
    return { x: pts[idx].x, y: pts[idx].y };
  });
  let labels = new Array<number>(n).fill(0);
  for (let iter = 0; iter < 30; iter++) {
    let changed = false;
    const next = new Array<number>(n);
    for (let i = 0; i < n; i++) {
      let bestC = 0;
      let bestD = Infinity;
      for (let c = 0; c < k; c++) {
        const d = Math.hypot(pts[i].x - centers[c].x, pts[i].y - centers[c].y);
        if (d < bestD) {
          bestD = d;
          bestC = c;
        }
      }
      next[i] = bestC;
      if (bestC !== labels[i]) changed = true;
    }
    labels = next;
    if (!changed) break;
    for (let c = 0; c < k; c++) {
      const xs: number[] = [];
      const ys: number[] = [];
      for (let i = 0; i < n; i++) {
        if (labels[i] === c) {
          xs.push(pts[i].x);
          ys.push(pts[i].y);
        }
      }
      if (xs.length > 0) {
        centers[c] = { x: median(xs), y: median(ys) };
      }
    }
  }
  // Relabel by descending cluster size for stable colors
  const counts = new Map<number, number>();
  labels.forEach((c) => counts.set(c, (counts.get(c) ?? 0) + 1));
  const remap = new Map<number, number>();
  [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || a[0] - b[0])
    .forEach(([oldId], idx) => remap.set(oldId, idx));
  return labels.map((c) => remap.get(c) ?? 0);
}

function FingerprintClusterCard({
  episodes,
  excluded,
  flagged,
  criteria,
  onUpdateCriteria,
  sourceFilter,
  onFlag,
}: {
  episodes: EpisodeScore[];
  excluded: ReadonlySet<number>;
  flagged: ReadonlySet<number>;
  criteria: FilterCriteria;
  onUpdateCriteria: (updater: (prev: FilterCriteria) => FilterCriteria) => void;
  sources: string[];
  sourceFilter: string;
  onFlag: (ids: number[]) => void;
}) {
  const savedFp = criteria.fingerprint;
  const [clusterMode, setClusterMode] = useState<string>(
    savedFp?.clusterMode || "auto",
  );
  const zBounds = useMemo(
    () =>
      metricBounds(
        episodes,
        "fingerprint_zscore",
        excluded,
        sourceFilter || null,
      ),
    [episodes, excluded, sourceFilter],
  );
  const [maxZ, setMaxZ] = useState(zBounds.max);

  useEffect(() => {
    if (savedFp?.clusterMode) {
      setClusterMode(savedFp.clusterMode);
    } else if (!savedFp) {
      setClusterMode("auto");
    }
  }, [savedFp?.clusterMode, savedFp]);

  useEffect(() => {
    if (
      savedFp &&
      typeof savedFp.maxZ === "number" &&
      Number.isFinite(savedFp.maxZ)
    ) {
      setMaxZ(Math.max(0, Math.min(savedFp.maxZ, zBounds.max)));
    } else {
      setMaxZ(zBounds.max);
    }
  }, [sourceFilter, zBounds.max, savedFp?.maxZ, savedFp]);

  const commitFp = useCallback(
    (patch: Partial<NonNullable<FilterCriteria["fingerprint"]>>) => {
      onUpdateCriteria((prev) => ({
        ...prev,
        fingerprint: { ...(prev.fingerprint || {}), ...patch },
      }));
    },
    [onUpdateCriteria],
  );

  const outsideIds = useMemo(
    () =>
      outsideMetricRange(
        episodes,
        "fingerprint_zscore",
        0,
        maxZ,
        excluded,
        sourceFilter || null,
      ),
    [episodes, maxZ, excluded, sourceFilter],
  );
  const newOutsideIds = useMemo(
    () => outsideIds.filter((id) => !flagged.has(id)),
    [outsideIds, flagged],
  );
  const outsideSet = useMemo(() => new Set(outsideIds), [outsideIds]);

  const plot = useMemo(() => {
    const valid = episodes.filter(
      (row) =>
        !excluded.has(row.episode_index) &&
        (!sourceFilter || row.source_tag === sourceFilter) &&
        typeof row.fp_x === "number" &&
        Number.isFinite(row.fp_x) &&
        typeof row.fp_y === "number" &&
        Number.isFinite(row.fp_y),
    );
    if (valid.length < 2) return null;
    const xs = valid.map((r) => r.fp_x as number);
    const ys = valid.map((r) => r.fp_y as number);
    const minX = Math.min(...xs);
    const maxX = Math.max(...xs);
    const minY = Math.min(...ys);
    const maxY = Math.max(...ys);
    const spanX = maxX > minX ? maxX - minX : 1;
    const spanY = maxY > minY ? maxY - minY : 1;
    const toX = (x: number) => 20 + ((x - minX) / spanX) * 280;
    const toY = (y: number) => 136 - ((y - minY) / spanY) * 116;

    const assignedClusters: number[] =
      clusterMode === "auto"
        ? valid.map((r) =>
            typeof r.fp_cluster === "number" && Number.isFinite(r.fp_cluster)
              ? r.fp_cluster
              : 0,
          )
        : clusterPoints2D(
            valid.map((r) => ({ x: r.fp_x as number, y: r.fp_y as number })),
            Number(clusterMode),
          );

    const uniqueClusters = [...new Set(assignedClusters)].sort((a, b) => a - b);

    const clusters = uniqueClusters.map((cid) => {
      const members = valid.filter((_, i) => assignedClusters[i] === cid);
      const mxs = members.map((r) => r.fp_x as number).sort((a, b) => a - b);
      const mys = members.map((r) => r.fp_y as number).sort((a, b) => a - b);
      const medX = mxs[Math.floor(mxs.length / 2)];
      const medY = mys[Math.floor(mys.length / 2)];
      const iqrX =
        (mxs[Math.floor(0.75 * (mxs.length - 1))] -
          mxs[Math.floor(0.25 * (mxs.length - 1))]) /
        1.349;
      const iqrY =
        (mys[Math.floor(0.75 * (mys.length - 1))] -
          mys[Math.floor(0.25 * (mys.length - 1))]) /
        1.349;
      const rx = Math.max(10, ((Math.max(iqrX, 0.25) * 1.5) / spanX) * 280);
      const ry = Math.max(10, ((Math.max(iqrY, 0.25) * 1.5) / spanY) * 116);
      const durs = members
        .map((r) => r.duration_s)
        .filter((v): v is number => typeof v === "number")
        .sort((a, b) => a - b);
      const medDur = durs.length ? durs[Math.floor(durs.length / 2)] : null;
      const ids = members.map((r) => r.episode_index);
      const flaggedInCluster = ids.filter((id) => flagged.has(id)).length;
      return {
        cid,
        label: `簇 ${cid + 1}`,
        count: members.length,
        flaggedInCluster,
        ids,
        medDur,
        x: toX(medX),
        y: toY(medY),
        rx,
        ry,
        color: SOURCE_COLORS[cid % SOURCE_COLORS.length],
      };
    });

    const items = valid.map((r, i) => {
      const cid = assignedClusters[i];
      return {
        id: r.episode_index,
        cluster: cid + 1,
        source: r.source_tag || "default",
        z: r.fingerprint_zscore ?? null,
        dur: r.duration_s ?? null,
        cx: toX(r.fp_x as number),
        cy: toY(r.fp_y as number),
        outside: outsideSet.has(r.episode_index),
        isFlagged: flagged.has(r.episode_index),
        color: SOURCE_COLORS[cid % SOURCE_COLORS.length],
      };
    });

    return {
      zeroX: toX(0),
      zeroY: toY(0),
      clusters,
      items,
      flaggedCount: items.filter((pt) => pt.isFlagged).length,
    };
  }, [episodes, excluded, flagged, outsideSet, sourceFilter, clusterMode]);

  const hasSavedFp = Boolean(
    savedFp &&
      (savedFp.maxZ !== undefined ||
        (savedFp.clusterMode && savedFp.clusterMode !== "auto")),
  );

  return (
    <div className="rounded-lg bg-[var(--surface-1)] border border-[var(--border-subtle)] p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <h4 className="text-xs font-semibold text-[var(--text-primary)]">
            ② 数采员行为指纹聚类图（动作风格 / 速度 / 停顿 / 晃动 2D 投影）
          </h4>
          {hasSavedFp && (
            <span className="inline-flex items-center rounded bg-[#ecfdf5] border border-[#a7f3d0] px-1.5 py-0.5 text-[10px] font-medium text-[#047857]">
              已同步标准
            </span>
          )}
        </div>
        <select
          value={clusterMode}
          onChange={(e) => {
            const v = e.target.value;
            setClusterMode(v);
            commitFp({ clusterMode: v });
          }}
          className="text-xs rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-2 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
        >
          <option value="auto">自动聚类</option>
          <option value="2">2 个簇</option>
          <option value="3">3 个簇</option>
          <option value="4">4 个簇</option>
          <option value="5">5 个簇</option>
        </select>
      </div>

      {!plot ? (
        <p className="text-xs text-[var(--text-muted)]">
          当前数据集无指纹投影数据。
        </p>
      ) : (
        <>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] font-medium text-[#4b5563]">
            <span>虚线椭圆 = 1.5σ · 十字 = 簇中心</span>
            <span className="inline-flex items-center gap-1 text-[#ea580c]">
              <span className="inline-block w-2.5 h-2.5 rounded-full bg-[#f97316]" />
              已标记 ({plot.flaggedCount})
            </span>
            <span className="inline-flex items-center gap-1 text-[#dc2626]">
              <span className="inline-block w-2.5 h-2.5 rounded-full border-2 border-[#dc2626]" />
              待标偏离
            </span>
          </div>

          <svg
            viewBox="0 0 320 156"
            className="w-full h-44 rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)]"
            role="img"
            aria-label="数采员行为指纹无监督聚类散点图"
          >
            <line
              x1="20"
              y1={plot.zeroY}
              x2="300"
              y2={plot.zeroY}
              stroke="#e5e7eb"
              strokeDasharray="3 3"
            />
            <line
              x1={plot.zeroX}
              y1="14"
              x2={plot.zeroX}
              y2="142"
              stroke="#e5e7eb"
              strokeDasharray="3 3"
            />
            {plot.clusters.map((c) => (
              <ellipse
                key={`ring-${c.cid}`}
                cx={c.x}
                cy={c.y}
                rx={c.rx}
                ry={c.ry}
                fill={c.color}
                fillOpacity={0.07}
                stroke={c.color}
                strokeOpacity={0.65}
                strokeWidth={1.3}
                strokeDasharray="4 3"
              />
            ))}
            {plot.items.map((pt) => (
              <g key={pt.id}>
                {pt.isFlagged ? (
                  <circle
                    cx={pt.cx}
                    cy={pt.cy}
                    r={5.2}
                    fill="#f97316"
                    fillOpacity={0.22}
                    stroke="#ea580c"
                    strokeWidth={1.6}
                  />
                ) : pt.outside ? (
                  <circle
                    cx={pt.cx}
                    cy={pt.cy}
                    r={5.5}
                    fill="none"
                    stroke="#dc2626"
                    strokeWidth={1.6}
                  />
                ) : null}
                <circle
                  cx={pt.cx}
                  cy={pt.cy}
                  r={3.0}
                  fill={pt.isFlagged ? "#f97316" : pt.color}
                  fillOpacity={pt.isFlagged || pt.outside ? 0.98 : 0.78}
                >
                  <title>{`Episode ${pt.id}${pt.isFlagged ? "【已标记剔除】" : ""} [簇 ${pt.cluster}] (来源: ${pt.source}) · 时长 ${pt.dur != null ? pt.dur.toFixed(1) + "s" : "—"} · 偏离自身簇中心 ${pt.z != null ? pt.z.toFixed(2) + "σ" : "—"}`}</title>
                </circle>
              </g>
            ))}
            {plot.clusters.map((c) => (
              <g key={`center-${c.cid}`}>
                <circle
                  cx={c.x}
                  cy={c.y}
                  r={5.5}
                  fill="#ffffff"
                  fillOpacity={0.92}
                  stroke={c.color}
                  strokeWidth={1.8}
                />
                <line
                  x1={c.x - 3.5}
                  y1={c.y}
                  x2={c.x + 3.5}
                  y2={c.y}
                  stroke={c.color}
                  strokeWidth={1.6}
                />
                <line
                  x1={c.x}
                  y1={c.y - 3.5}
                  x2={c.x}
                  y2={c.y + 3.5}
                  stroke={c.color}
                  strokeWidth={1.6}
                />
                <title>{`${c.label} 中心（${c.count} 条，已标 ${c.flaggedInCluster} 条${c.medDur != null ? `，中位时长 ${c.medDur.toFixed(1)}s` : ""}）`}</title>
              </g>
            ))}
          </svg>

          {plot.clusters.length > 0 && (
            <div className="flex flex-wrap gap-2 text-[11px] font-medium text-[#374151]">
              {plot.clusters.map((c) => (
                <button
                  key={c.cid}
                  type="button"
                  onClick={() => {
                    commitFp({
                      clusterMode,
                      flaggedClusters: [
                        ...new Set([
                          ...(savedFp?.flaggedClusters || []),
                          c.cid,
                        ]),
                      ],
                    });
                    onFlag(c.ids);
                  }}
                  title={`点击一键标记「${c.label}」全部 ${c.count} 条样本`}
                  className={`inline-flex items-center gap-1.5 rounded-md border px-2 py-0.5 transition-colors cursor-pointer ${
                    c.flaggedInCluster === c.count && c.count > 0
                      ? "bg-[#fff7ed] border-[#fdba74] text-[#9a3412]"
                      : "bg-[var(--surface-0)] border-[var(--border-subtle)] hover:border-[var(--border-strong)]"
                  }`}
                >
                  <span
                    className="inline-block w-2.5 h-2.5 rounded-full"
                    style={{ backgroundColor: c.color }}
                  />
                  <span>
                    {c.label} ({c.count}条
                    {c.medDur != null ? ` · ${c.medDur.toFixed(0)}s` : ""}
                    {c.flaggedInCluster > 0 ? ` · 已标${c.flaggedInCluster}` : ""})
                  </span>
                </button>
              ))}
            </div>
          )}

          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[#4b5563]">
            <label className="inline-flex items-center gap-1.5 tabular-nums">
              <span>指纹偏离上限</span>
              <input
                type="number"
                min={0}
                max={zBounds.max}
                step={0.1}
                value={Number(maxZ.toFixed(2))}
                onChange={(e) => {
                  const v = Number(e.target.value);
                  if (Number.isFinite(v)) {
                    const clamped = Math.max(0, Math.min(v, zBounds.max));
                    setMaxZ(clamped);
                    commitFp({ clusterMode, maxZ: clamped });
                  }
                }}
                className="w-20 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
              />
              <span>σ</span>
            </label>
            <input
              type="range"
              min={0}
              max={zBounds.max}
              step={0.05}
              value={maxZ}
              onChange={(e) => {
                const v = Number(e.target.value);
                setMaxZ(v);
                commitFp({ clusterMode, maxZ: v });
              }}
              className="flex-1 min-w-[120px] accent-[#2455eb]"
            />
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2 text-xs pt-0.5">
            <span className="text-[#4b5563]">
              已标{" "}
              <strong className="text-[#ea580c] tabular-nums">
                {plot.flaggedCount}
              </strong>{" "}
              条 · 待标偏离{" "}
              <strong className="text-[#dc2626] tabular-nums">
                {newOutsideIds.length}
              </strong>{" "}
              条
            </span>
            <div className="flex items-center gap-2">
              {(maxZ < zBounds.max - 0.01 || hasSavedFp) && (
                <button
                  type="button"
                  onClick={() => {
                    setMaxZ(zBounds.max);
                    setClusterMode("auto");
                    onUpdateCriteria((prev) => {
                      const next = { ...prev };
                      delete next.fingerprint;
                      return next;
                    });
                  }}
                  className="text-[#4b5563] hover:text-[var(--text-primary)] px-1.5 py-0.5 cursor-pointer"
                >
                  重置
                </button>
              )}
              {newOutsideIds.length > 0 ? (
                <button
                  type="button"
                  onClick={() => {
                    commitFp({ clusterMode, maxZ });
                    onFlag(outsideIds);
                  }}
                  className="font-medium bg-[#eff4ff] text-[#1d4ed8] border border-[#bfdbfe] rounded-md px-2.5 py-1 hover:bg-[#dbeafe] transition-colors cursor-pointer"
                >
                  标记 {newOutsideIds.length} 条新偏离样本
                </button>
              ) : outsideIds.length > 0 ? (
                <span className="text-[11px] font-medium text-[#059669]">
                  偏离 {outsideIds.length} 条均已标记
                </span>
              ) : null}
            </div>
          </div>
        </>
      )}
    </div>
  );
}

type FrameDropMode = "camera" | "sensor" | "alignment" | "trajectory";

function FrameDropOutlierCard({
  episodes,
  excluded,
  flagged,
  criteria,
  onUpdateCriteria,
  sourceFilter,
  hasAlignment,
  hasCameraAlignment,
  hasSensorDetail,
  onFlag,
}: {
  episodes: EpisodeScore[];
  excluded: ReadonlySet<number>;
  flagged: ReadonlySet<number>;
  criteria: FilterCriteria;
  onUpdateCriteria: (updater: (prev: FilterCriteria) => FilterCriteria) => void;
  sourceFilter: string;
  hasAlignment: boolean;
  hasCameraAlignment: boolean;
  hasSensorDetail: boolean;
  onFlag: (ids: number[]) => void;
}) {
  const savedFd = criteria.frameDrop;
  const isModeAllowed = useCallback(
    (m: FrameDropMode | undefined): m is FrameDropMode => {
      if (!m) return false;
      if (m === "trajectory") return true;
      if (m === "camera") return hasCameraAlignment;
      if (m === "sensor") return hasSensorDetail;
      if (m === "alignment") return hasAlignment && !hasCameraAlignment;
      return false;
    },
    [hasAlignment, hasCameraAlignment, hasSensorDetail],
  );
  const defaultMode: FrameDropMode = hasCameraAlignment
    ? "camera"
    : hasAlignment
      ? "alignment"
      : "trajectory";
  const [mode, setMode] = useState<FrameDropMode>(
    isModeAllowed(savedFd?.mode) ? savedFd.mode : defaultMode,
  );
  useEffect(() => {
    if (isModeAllowed(savedFd?.mode)) {
      setMode(savedFd.mode);
    } else {
      setMode(defaultMode);
    }
  }, [isModeAllowed, defaultMode, savedFd?.mode, savedFd]);

  const xKey: FilterMetric =
    mode === "camera"
      ? "camera_reused_frames"
      : mode === "sensor"
        ? "p95_sensor_skew_ms"
        : mode === "alignment"
          ? "reused_output_frames"
          : "duplicate_state_frames";
  const yKey: FilterMetric =
    mode === "camera"
      ? "camera_max_sensor_skew_ms"
      : mode === "sensor"
        ? "arm_max_sensor_skew_ms"
        : mode === "alignment"
          ? "max_sensor_skew_ms"
          : "max_step_jump";
  const xSpec = metricSpec(xKey);
  const ySpec = metricSpec(yKey);

  const xBounds = useMemo(
    () => metricBounds(episodes, xKey, excluded, sourceFilter || null),
    [episodes, xKey, excluded, sourceFilter],
  );
  const yBounds = useMemo(
    () => metricBounds(episodes, yKey, excluded, sourceFilter || null),
    [episodes, yKey, excluded, sourceFilter],
  );

  const defaultXMax = useMemo(() => {
    if (mode === "camera" || mode === "alignment") {
      return Math.min(xBounds.max, 10);
    }
    if (mode === "sensor") {
      return Math.min(xBounds.max, 35);
    }
    return Math.min(xBounds.max, Math.max(10, Math.round(xBounds.max * 0.25)));
  }, [mode, xBounds.max]);
  const defaultYMax = useMemo(() => {
    if (mode === "camera" || mode === "alignment") {
      return Math.min(yBounds.max, 50);
    }
    if (mode === "sensor") {
      return Math.min(yBounds.max, 120);
    }
    return Math.min(yBounds.max, 0.2);
  }, [mode, yBounds.max]);

  const [xMax, setXMax] = useState(defaultXMax);
  const [yMax, setYMax] = useState(defaultYMax);

  useEffect(() => {
    if (
      savedFd &&
      isModeAllowed(savedFd.mode) &&
      savedFd.mode === mode &&
      typeof savedFd.xMax === "number" &&
      typeof savedFd.yMax === "number"
    ) {
      setXMax(Math.max(0, savedFd.xMax));
      setYMax(Math.max(0, savedFd.yMax));
    } else {
      setXMax(defaultXMax);
      setYMax(defaultYMax);
    }
  }, [mode, sourceFilter, defaultXMax, defaultYMax, isModeAllowed, savedFd?.xMax, savedFd?.yMax, savedFd?.mode, savedFd]);

  const commitFd = useCallback(
    (nextMode: FrameDropMode, nextX: number, nextY: number) => {
      onUpdateCriteria((prev) => ({
        ...prev,
        frameDrop: { mode: nextMode, xMax: nextX, yMax: nextY },
      }));
    },
    [onUpdateCriteria],
  );

  const plot = useMemo(() => {
    const valid = episodes.filter(
      (row) =>
        !excluded.has(row.episode_index) &&
        (!sourceFilter || row.source_tag === sourceFilter) &&
        metricValue(row, xKey) !== null &&
        metricValue(row, yKey) !== null,
    );
    if (valid.length === 0) return null;
    const maxX = Math.max(xBounds.max, xMax, 1);
    const maxY = Math.max(yBounds.max, yMax, 0.01);
    const toX = (v: number) => 28 + (Math.max(0, v) / maxX) * 272;
    const toY = (v: number) => 136 - (Math.max(0, v) / maxY) * 118;

    const items = valid.map((row) => {
      const xv = metricValue(row, xKey) as number;
      const yv = metricValue(row, yKey) as number;
      const outside = xv > xMax || yv > yMax;
      const isFlagged = flagged.has(row.episode_index);
      return {
        id: row.episode_index,
        source: row.source_tag || "default",
        xv,
        yv,
        cx: toX(xv),
        cy: toY(yv),
        outside,
        isFlagged,
      };
    });
    const outsideIds = items
      .filter((i) => i.outside)
      .map((i) => i.id)
      .sort((a, b) => a - b);
    const newOutsideIds = items
      .filter((i) => i.outside && !i.isFlagged)
      .map((i) => i.id)
      .sort((a, b) => a - b);
    const flaggedCount = items.filter((i) => i.isFlagged).length;
    const keptUnflagged = items.filter((i) => !i.isFlagged && !i.outside).length;

    return {
      safeX: toX(Math.min(xMax, maxX)),
      safeY: toY(Math.min(yMax, maxY)),
      items,
      outsideIds,
      newOutsideIds,
      flaggedCount,
      keptUnflagged,
    };
  }, [
    episodes,
    excluded,
    flagged,
    sourceFilter,
    xKey,
    yKey,
    xBounds.max,
    yBounds.max,
    xMax,
    yMax,
  ]);

  const hasSavedFd = Boolean(
    savedFd &&
      isModeAllowed(savedFd.mode) &&
      (savedFd.xMax !== undefined || savedFd.yMax !== undefined),
  );

  return (
    <div className="rounded-lg bg-[var(--surface-1)] border border-[var(--border-subtle)] p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <h4 className="text-xs font-semibold text-[var(--text-primary)]">
            ③ 掉帧与重复帧偏离中心图
          </h4>
          {hasSavedFd && (
            <span className="inline-flex items-center rounded bg-[#ecfdf5] border border-[#a7f3d0] px-1.5 py-0.5 text-[10px] font-medium text-[#047857]">
              已同步标准
            </span>
          )}
        </div>
        <select
          value={mode}
          onChange={(e) => {
            const nextMode = e.target.value as FrameDropMode;
            setMode(nextMode);
            onUpdateCriteria((prev) => ({
              ...prev,
              frameDrop: { mode: nextMode },
            }));
          }}
          className="text-xs rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-2 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
        >
          {hasCameraAlignment && (
            <option value="camera">全相机掉帧 vs 相机错位</option>
          )}
          {hasSensorDetail && (
            <option value="sensor">传感器 P95 vs 机械臂主体错位</option>
          )}
          {hasAlignment && !hasCameraAlignment && (
            <option value="alignment">掉帧复用 vs 主体传感器错位</option>
          )}
          <option value="trajectory">轨迹重复帧 vs 单帧最大跳变</option>
        </select>
      </div>
      {(mode === "camera" || mode === "sensor") && (
        <p className="text-[11px] text-[#6b7280] leading-snug -mt-1">
          {mode === "camera"
            ? "按裁剪后保留帧统计，覆盖头+腕部全相机，排除结尾臂停发伪影"
            : "按裁剪后主体帧统计，已剔除录制结尾机械臂停发伪影"}
        </p>
      )}

      {!plot ? (
        <p className="text-xs text-[var(--text-muted)]">
          当前数据集无掉帧/重复帧数据。
        </p>
      ) : (
        <>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] font-medium text-[#374151]">
            <span className="inline-flex items-center gap-1.5">
              <span className="inline-block w-2.5 h-2.5 rounded-full bg-[#2563eb]" />
              正常中心
            </span>
            <span className="inline-flex items-center gap-1.5 text-[#ea580c]">
              <span className="inline-block w-2.5 h-2.5 rounded-full bg-[#f97316]" />
              已标记 ({plot.flaggedCount})
            </span>
            <span className="inline-flex items-center gap-1.5 text-[#dc2626]">
              <span className="inline-block w-2.5 h-2.5 rounded-full bg-[#dc2626]" />
              待标偏离
            </span>
          </div>

          <svg
            viewBox="0 0 320 156"
            className="w-full h-44 rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)]"
            role="img"
            aria-label="掉帧与重复帧偏离中心散点图"
          >
            <rect
              x={28}
              y={plot.safeY}
              width={Math.max(0, plot.safeX - 28)}
              height={Math.max(0, 136 - plot.safeY)}
              fill="#eff6ff"
              fillOpacity={0.9}
              stroke="#2563eb"
              strokeOpacity={0.6}
              strokeDasharray="3 3"
            />
            <line
              x1="28"
              y1="136"
              x2="304"
              y2="136"
              stroke="#9ca3af"
              strokeWidth={1}
            />
            <line
              x1="28"
              y1="16"
              x2="28"
              y2="136"
              stroke="#9ca3af"
              strokeWidth={1}
            />
            <text
              x="166"
              y="151"
              textAnchor="middle"
              fill="#374151"
              fontSize="9"
            >
              {xSpec.label} ({xSpec.unit}) →
            </text>
            <text
              x="12"
              y="76"
              textAnchor="middle"
              fill="#374151"
              fontSize="9"
              transform="rotate(-90 12 76)"
            >
              {ySpec.label} ({ySpec.unit}) →
            </text>
            {plot.items.map((pt) => (
              <g key={pt.id}>
                {pt.isFlagged ? (
                  <circle
                    cx={pt.cx}
                    cy={pt.cy}
                    r={5.0}
                    fill="#f97316"
                    fillOpacity={0.22}
                    stroke="#ea580c"
                    strokeWidth={1.5}
                  />
                ) : pt.outside ? (
                  <circle
                    cx={pt.cx}
                    cy={pt.cy}
                    r={5.2}
                    fill="none"
                    stroke="#dc2626"
                    strokeWidth={1.5}
                  />
                ) : null}
                <circle
                  cx={pt.cx}
                  cy={pt.cy}
                  r={pt.isFlagged || pt.outside ? 3.0 : 2.6}
                  fill={
                    pt.isFlagged
                      ? "#f97316"
                      : pt.outside
                        ? "#dc2626"
                        : "#2563eb"
                  }
                  fillOpacity={pt.isFlagged || pt.outside ? 0.96 : 0.75}
                >
                  <title>{`Episode ${pt.id}${pt.isFlagged ? "【已标记剔除】" : ""} (${pt.source}) · ${xSpec.label}: ${pt.xv.toFixed(xSpec.decimals)} ${xSpec.unit} · ${ySpec.label}: ${pt.yv.toFixed(ySpec.decimals)} ${ySpec.unit}`}</title>
                </circle>
              </g>
            ))}
          </svg>

          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[#4b5563]">
            <label className="inline-flex items-center gap-1 tabular-nums">
              <span>{xSpec.label} ≤</span>
              <input
                type="number"
                min={0}
                max={xBounds.max}
                step={xBounds.step}
                value={Number(xMax.toFixed(xSpec.decimals))}
                onChange={(e) => {
                  const v = Number(e.target.value);
                  if (Number.isFinite(v)) {
                    const nextX = Math.max(0, v);
                    setXMax(nextX);
                    commitFd(mode, nextX, yMax);
                  }
                }}
                className="w-16 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
              />
              <span>{xSpec.unit}</span>
            </label>
            <label className="inline-flex items-center gap-1 tabular-nums">
              <span>{ySpec.label} ≤</span>
              <input
                type="number"
                min={0}
                max={yBounds.max}
                step={yBounds.step}
                value={Number(yMax.toFixed(ySpec.decimals))}
                onChange={(e) => {
                  const v = Number(e.target.value);
                  if (Number.isFinite(v)) {
                    const nextY = Math.max(0, v);
                    setYMax(nextY);
                    commitFd(mode, xMax, nextY);
                  }
                }}
                className="w-16 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
              />
              <span>{ySpec.unit}</span>
            </label>
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2 text-xs pt-0.5">
            <span className="text-[#4b5563]">
              正常{" "}
              <strong className="text-[var(--text-primary)] tabular-nums">
                {plot.keptUnflagged}
              </strong>{" "}
              条 · 已标{" "}
              <strong className="text-[#ea580c] tabular-nums">
                {plot.flaggedCount}
              </strong>{" "}
              条 · 待标{" "}
              <strong className="text-[#dc2626] tabular-nums">
                {plot.newOutsideIds.length}
              </strong>{" "}
              条
            </span>
            <div className="flex items-center gap-2">
              {hasSavedFd && (
                <button
                  type="button"
                  onClick={() => {
                    setXMax(defaultXMax);
                    setYMax(defaultYMax);
                    onUpdateCriteria((prev) => {
                      const next = { ...prev };
                      delete next.frameDrop;
                      return next;
                    });
                  }}
                  className="text-[#4b5563] hover:text-[var(--text-primary)] px-1.5 py-0.5 cursor-pointer"
                >
                  重置
                </button>
              )}
              {plot.newOutsideIds.length > 0 ? (
                <button
                  type="button"
                  onClick={() => {
                    commitFd(mode, xMax, yMax);
                    onFlag(plot.outsideIds);
                  }}
                  className="font-medium bg-[#eff4ff] text-[#1d4ed8] border border-[#bfdbfe] rounded-md px-2.5 py-1 hover:bg-[#dbeafe] transition-colors cursor-pointer"
                >
                  标记 {plot.newOutsideIds.length} 条新偏离点
                </button>
              ) : plot.outsideIds.length > 0 ? (
                <span className="text-[11px] font-medium text-[#059669]">
                  偏离 {plot.outsideIds.length} 条均已标记
                </span>
              ) : null}
            </div>
          </div>
        </>
      )}
    </div>
  );
}

function GripperTransitionsCard({
  episodes,
  excluded,
  sourceFilter,
  onFlag,
}: {
  episodes: EpisodeScore[];
  excluded: ReadonlySet<number>;
  sourceFilter: string;
  onFlag: (ids: number[]) => void;
}) {
  const bounds = useMemo(
    () =>
      metricBounds(
        episodes,
        "gripper_transitions",
        excluded,
        sourceFilter || null,
      ),
    [episodes, excluded, sourceFilter],
  );
  const [rangeMin, setRangeMin] = useState(bounds.min);
  const [rangeMax, setRangeMax] = useState(bounds.max);

  useEffect(() => {
    setRangeMin(bounds.min);
    setRangeMax(bounds.max);
  }, [sourceFilter, bounds.min, bounds.max]);

  const outsideIds = useMemo(
    () =>
      outsideMetricRange(
        episodes,
        "gripper_transitions",
        rangeMin,
        rangeMax,
        excluded,
        sourceFilter || null,
      ),
    [episodes, rangeMin, rangeMax, excluded, sourceFilter],
  );

  const { bars, maxBar, patterns } = useMemo(() => {
    const valid = episodes.filter(
      (row) =>
        !excluded.has(row.episode_index) &&
        (!sourceFilter || row.source_tag === sourceFilter) &&
        typeof row.gripper_transitions === "number" &&
        Number.isFinite(row.gripper_transitions),
    );
    const countMap = new Map<number, { kept: number; dropped: number; ids: number[] }>();
    const patMap = new Map<string, number[]>();
    for (const row of valid) {
      const c = Math.round(row.gripper_transitions as number);
      const entry = countMap.get(c) ?? { kept: 0, dropped: 0, ids: [] };
      const out = c < rangeMin || c > rangeMax;
      if (out) entry.dropped += 1;
      else entry.kept += 1;
      entry.ids.push(row.episode_index);
      countMap.set(c, entry);

      if (row.gripper_pattern) {
        const list = patMap.get(row.gripper_pattern) ?? [];
        list.push(row.episode_index);
        patMap.set(row.gripper_pattern, list);
      }
    }
    const keys = [...countMap.keys()].sort((a, b) => a - b);
    const barItems = keys.map((k) => {
      const e = countMap.get(k)!;
      return {
        value: k,
        kept: e.kept,
        dropped: e.dropped,
        total: e.kept + e.dropped,
        ids: e.ids,
      };
    });
    const patItems = [...patMap.entries()]
      .sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]))
      .map(([pattern, ids]) => ({ pattern, count: ids.length, ids }));
    return {
      bars: barItems,
      maxBar: Math.max(1, ...barItems.map((b) => b.total)),
      patterns: patItems,
    };
  }, [episodes, excluded, sourceFilter, rangeMin, rangeMax]);

  const span = bounds.max > bounds.min ? bounds.max - bounds.min : 1;
  const leftPct = Math.max(
    0,
    Math.min(100, ((rangeMin - bounds.min) / span) * 100),
  );
  const rightPct = Math.max(
    0,
    Math.min(100, ((bounds.max - rangeMax) / span) * 100),
  );
  const changed =
    bounds.count > 0 && (rangeMin > bounds.min || rangeMax < bounds.max);

  return (
    <div className="rounded-lg bg-[var(--surface-1)] border border-[var(--border-subtle)] p-4 space-y-3 lg:col-span-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h4 className="text-xs font-semibold text-[var(--text-primary)]">
          ⑤ 夹爪开合次数分布
        </h4>
        <div className="flex items-center gap-3 text-[11px] font-medium text-[#374151]">
          <span className="inline-flex items-center gap-1.5">
            <span className="inline-block w-2.5 h-2.5 rounded-xs bg-[#2563eb]" />
            保留次数
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="inline-block w-2.5 h-2.5 rounded-xs bg-[#dc2626]" />
            范围外
          </span>
        </div>
      </div>

      {bounds.count === 0 ? (
        <p className="text-xs text-[var(--text-muted)]">
          当前数据集未检测到夹爪通道。
        </p>
      ) : (
        <>
          <svg
            viewBox="0 0 480 96"
            className="w-full h-28 rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)]"
            role="img"
            aria-label="夹爪开合次数分布柱状图"
          >
            <line x1="12" y1="22" x2="468" y2="22" stroke="#eef1f6" strokeWidth={1} />
            <line x1="12" y1="50" x2="468" y2="50" stroke="#eef1f6" strokeWidth={1} />
            <line x1="12" y1="78" x2="468" y2="78" stroke="#cbd5e1" strokeWidth={1} />
            {bars.map((bar, idx) => {
              const slotW = 456 / Math.max(1, bars.length);
              const barW = Math.min(34, Math.max(8, slotW * 0.58));
              const cx = 12 + slotW * (idx + 0.5);
              const x = cx - barW / 2;
              const h = (bar.total / maxBar) * 60;
              const isDrop = bar.dropped > 0;
              return (
                <g
                  key={bar.value}
                  onClick={() => onFlag(bar.ids)}
                  className="cursor-pointer"
                >
                  <rect
                    x={x}
                    y={78 - h}
                    width={barW}
                    height={Math.max(2, h)}
                    rx={2}
                    fill={isDrop ? "#dc2626" : "#2563eb"}
                    fillOpacity={0.86}
                  />
                  <text
                    x={cx}
                    y={Math.max(12, 74 - h)}
                    textAnchor="middle"
                    fill="#374151"
                    fontSize="8.5"
                    fontWeight="600"
                  >
                    {bar.total}
                  </text>
                  <text
                    x={cx}
                    y="91"
                    textAnchor="middle"
                    fill="#4b5563"
                    fontSize="8.5"
                  >
                    {bar.value}次
                  </text>
                  <title>{`开合 ${bar.value} 次：${bar.total} 条样本（点击可一键标记这 ${bar.total} 条）`}</title>
                </g>
              );
            })}
          </svg>

          {patterns.length > 1 && (
            <div className="flex flex-wrap items-center gap-1.5 text-[11px] font-medium text-[#374151]">
              <span className="text-[#6b7280] mr-1">
                各爪开合组合（点击一键标记）：
              </span>
              {patterns.slice(0, 10).map((p) => (
                <button
                  key={p.pattern}
                  type="button"
                  onClick={() => onFlag(p.ids)}
                  title={`点击标记组合为 ${p.pattern} 的 ${p.count} 条样本`}
                  className="rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)] hover:border-[#2563eb] hover:text-[#1d4ed8] px-2 py-0.5 tabular-nums transition-colors cursor-pointer"
                >
                  {p.pattern} ({p.count}条)
                </button>
              ))}
            </div>
          )}

          <div className="space-y-2">
            <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[#4b5563]">
              <label className="inline-flex items-center gap-1 tabular-nums">
                <span>最少开合</span>
                <input
                  type="number"
                  min={bounds.min}
                  max={rangeMax}
                  step={1}
                  value={Math.round(rangeMin)}
                  onChange={(e) => {
                    const v = Math.round(Number(e.target.value));
                    if (Number.isFinite(v))
                      setRangeMin(Math.max(bounds.min, Math.min(v, rangeMax)));
                  }}
                  className="w-16 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
                <span>次</span>
              </label>
              <label className="inline-flex items-center gap-1 tabular-nums">
                <span>最多开合</span>
                <input
                  type="number"
                  min={rangeMin}
                  max={bounds.max}
                  step={1}
                  value={Math.round(rangeMax)}
                  onChange={(e) => {
                    const v = Math.round(Number(e.target.value));
                    if (Number.isFinite(v))
                      setRangeMax(Math.min(bounds.max, Math.max(v, rangeMin)));
                  }}
                  className="w-16 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
                <span>次</span>
              </label>
            </div>
            <div className="score-filter-range-track">
              <div className="score-filter-range-rail" />
              <div
                className="score-filter-range-selection"
                style={{ left: `${leftPct}%`, right: `${rightPct}%` }}
              />
              <input
                type="range"
                min={bounds.min}
                max={bounds.max}
                step={1}
                value={rangeMin}
                aria-label="夹爪开合次数下限"
                style={{ zIndex: leftPct > 50 ? 3 : 2 }}
                onChange={(e) =>
                  setRangeMin(Math.min(Number(e.target.value), rangeMax))
                }
              />
              <input
                type="range"
                min={bounds.min}
                max={bounds.max}
                step={1}
                value={rangeMax}
                aria-label="夹爪开合次数上限"
                onChange={(e) =>
                  setRangeMax(Math.max(Number(e.target.value), rangeMin))
                }
              />
            </div>
          </div>

          <div className="flex items-center justify-between gap-2 text-xs pt-0.5">
            <span className="text-[#4b5563]">
              保留{" "}
              <strong className="text-[var(--text-primary)] tabular-nums">
                {bounds.count - outsideIds.length}
              </strong>{" "}
              条 · 范围外{" "}
              <strong className="text-[#dc2626] tabular-nums">
                {outsideIds.length}
              </strong>{" "}
              条
            </span>
            <div className="flex items-center gap-2">
              {changed && (
                <button
                  type="button"
                  onClick={() => {
                    setRangeMin(bounds.min);
                    setRangeMax(bounds.max);
                  }}
                  className="text-[#4b5563] hover:text-[var(--text-primary)] px-1.5 py-0.5 cursor-pointer"
                >
                  重置
                </button>
              )}
              {outsideIds.length > 0 && (
                <button
                  type="button"
                  onClick={() => onFlag(outsideIds)}
                  className="font-medium bg-[#eff4ff] text-[#1d4ed8] border border-[#bfdbfe] rounded-md px-2.5 py-1 hover:bg-[#dbeafe] transition-colors cursor-pointer"
                >
                  标记 {outsideIds.length} 条范围外
                </button>
              )}
            </div>
          </div>
        </>
      )}
    </div>
  );
}

interface AiReviewItem {
  episode_index: number;
  duration_s?: number;
  overall_score: number | null;
  verdict: "PASS" | "REVIEW" | "REJECT" | "ERROR";
  scores?: Record<string, number>;
  score_max?: Record<string, number>;
  redlines?: {
    video_corrupted?: boolean;
    mid_task_human_intervention?: boolean;
    task_failed?: boolean;
  };
  rubric_version?: number;
  task?: string;
  key_observations?: string[];
  summary?: string;
  tokens?: number;
  cached?: boolean;
  cached_from_job?: string;
  error?: string | null;
}

const AI_SCORE_LABELS: Record<string, string> = {
  grasp_cleanliness: "抓取",
  insertion_smoothness: "流畅",
  bimanual_coordination: "协同",
  pacing_and_hygiene: "节奏",
  task_completion: "完成",
};

interface AiReviewJobSummary {
  job_id: string;
  dataset_id: string;
  provider?: string;
  model: string;
  speed_factor: number;
  prompt?: string;
  state: "QUEUED" | "RUNNING" | "COMPLETED" | "CANCELLED" | "FAILED";
  total: number;
  completed: number;
  failed: number;
  reused?: number;
  progress: number;
  counts?: { pass: number; review: number; reject: number };
  total_tokens?: number;
  rubric_version?: number;
  dataset_tasks?: string[];
  created_at?: number;
  updated_at?: number;
  error?: string | null;
}

interface AiReviewJobState extends AiReviewJobSummary {
  target_ids?: number[];
  results: AiReviewItem[];
}

function formatAiReviewTime(ts?: number): string {
  if (!ts || !Number.isFinite(ts)) return "";
  const d = new Date(ts * 1000);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function formatAiReviewState(state: AiReviewJobSummary["state"]): string {
  switch (state) {
    case "QUEUED":
      return "排队中";
    case "RUNNING":
      return "审核中";
    case "COMPLETED":
      return "已完成";
    case "CANCELLED":
      return "已停止";
    case "FAILED":
      return "失败";
    default:
      return state;
  }
}

function AiVideoReviewCard({
  datasetId,
  totalEpisodes,
  keptCount,
  excludedEpisodes,
  onFlag,
}: {
  datasetId: string;
  totalEpisodes: number;
  keptCount: number;
  excludedEpisodes: number[];
  onFlag: (ids: number[]) => void;
}) {
  const { has, toggle } = useFlaggedEpisodes();
  const [defaultPrompt, setDefaultPrompt] = useState("");
  const [prompt, setPrompt] = useState("");
  const [provider, setProvider] = useState<"agy" | "agy_gemini" | "openai">("agy");
  const [agyAvailable, setAgyAvailable] = useState(false);
  const [hasEnvGeminiKey, setHasEnvGeminiKey] = useState(false);
  const [geminiBaseUrl, setGeminiBaseUrl] = useState("");
  const [baseUrl, setBaseUrl] = useState("https://api.openai.com/v1");
  const [apiKey, setApiKey] = useState("");
  const allowKey = typeof window !== "undefined" && window.location.protocol === "https:";
  const [hasEnvKey, setHasEnvKey] = useState(false);
  const reviewConfigured = provider === "openai"
    ? hasEnvKey || Boolean(apiKey.trim())
    : agyAvailable && (provider === "agy" || hasEnvGeminiKey || Boolean(apiKey.trim()));
  const [agyModel, setAgyModel] = useState("");
  const [model, setModel] = useState("gemini-4-neon-medium");
  const [speedFactor, setSpeedFactor] = useState<number>(2);
  const [scope, setScope] = useState<string>("5");
  const [concurrency, setConcurrency] = useState<number>(5);
  const [reuseCached, setReuseCached] = useState<boolean>(true);
  const [showApiConfig, setShowApiConfig] = useState(false);
  const [scoreCutoff, setScoreCutoff] = useState<number>(70);
  const [job, setJob] = useState<AiReviewJobState | null>(null);
  const [history, setHistory] = useState<AiReviewJobSummary[]>([]);
  const [datasetTasks, setDatasetTasks] = useState<string[]>([]);
  const [loadingHistory, setLoadingHistory] = useState(false);
  const [err, setErr] = useState<string>("");

  useEffect(() => {
    let active = true;
    fetch("/api/ai-review/config", { cache: "no-store" })
      .then((r) => r.json())
      .then((cfg) => {
        if (!active || !cfg) return;
        if (
          cfg.default_provider === "agy" ||
          cfg.default_provider === "agy_gemini" ||
          cfg.default_provider === "openai"
        ) {
          setProvider(cfg.default_provider);
        }
        if (typeof cfg.agy_available === "boolean")
          setAgyAvailable(cfg.agy_available);
        if (typeof cfg.has_env_gemini_key === "boolean")
          setHasEnvGeminiKey(cfg.has_env_gemini_key);
        if (typeof cfg.default_gemini_base_url === "string")
          setGeminiBaseUrl(cfg.default_gemini_base_url);
        if (typeof cfg.default_agy_model === "string")
          setAgyModel(cfg.default_agy_model);
        if (cfg.default_base_url) setBaseUrl(cfg.default_base_url);
        if (cfg.default_model) setModel(cfg.default_model);
        if (typeof cfg.has_env_api_key === "boolean")
          setHasEnvKey(cfg.has_env_api_key);
        if (cfg.default_prompt) {
          setDefaultPrompt(cfg.default_prompt);
          setPrompt((prev) => prev || cfg.default_prompt);
        }
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, []);

  const loadHistory = useCallback(
    async (selectLatest: boolean) => {
      setLoadingHistory(true);
      try {
        const res = await fetch(
          `/api/ai-review/${encodeURIComponent(datasetId)}`,
          { cache: "no-store" },
        );
        if (!res.ok) return;
        const payload = await res.json();
        if (Array.isArray(payload?.history)) {
          setHistory(payload.history);
        }
        if (Array.isArray(payload?.dataset_tasks)) {
          setDatasetTasks(payload.dataset_tasks);
        }
        if (selectLatest && payload?.latest) {
          setJob(payload.latest);
        }
      } catch {
        // ignore transient errors when restoring saved review state
      } finally {
        setLoadingHistory(false);
      }
    },
    [datasetId],
  );

  useEffect(() => {
    setJob(null);
    setErr("");
    void loadHistory(true);
  }, [datasetId, loadHistory]);

  const selectHistoryJob = useCallback(
    async (jobId: string) => {
      if (!jobId) return;
      setErr("");
      setLoadingHistory(true);
      try {
        const res = await fetch(
          `/api/ai-review/${encodeURIComponent(datasetId)}/${encodeURIComponent(jobId)}`,
          { cache: "no-store" },
        );
        const rawText = await res.text();
        let payload: any = {};
        try {
          payload = rawText ? JSON.parse(rawText) : {};
        } catch {
          throw new Error(`加载历史审核记录失败 (HTTP ${res.status})`);
        }
        if (!res.ok) {
          throw new Error(payload.detail || `加载历史审核记录失败 (HTTP ${res.status})`);
        }
        setJob(payload);
      } catch (e) {
        setErr(e instanceof Error ? e.message : "加载历史审核记录失败");
      } finally {
        setLoadingHistory(false);
      }
    },
    [datasetId],
  );

  const isRunning = job?.state === "QUEUED" || job?.state === "RUNNING";
  const activeJobId = job?.job_id ?? null;

  useEffect(() => {
    if (!activeJobId || !isRunning) return;
    let active = true;
    const poll = async () => {
      try {
        const res = await fetch(
          `/api/ai-review/${encodeURIComponent(datasetId)}/${encodeURIComponent(activeJobId)}`,
          { cache: "no-store" },
        );
        const payload = await res.json();
        if (!res.ok) throw new Error(payload.detail || "查询 AI 审核进度失败");
        if (active) {
          setJob(payload);
          if (payload.state !== "QUEUED" && payload.state !== "RUNNING") {
            void loadHistory(false);
          }
        }
      } catch (e) {
        if (active)
          setErr(e instanceof Error ? e.message : "查询 AI 审核进度失败");
      }
    };
    let timer: ReturnType<typeof setTimeout>;
    const schedule = () => {
      clearTimeout(timer);
      if (active && document.visibilityState === "visible") {
        timer = setTimeout(poll, 1500);
      }
    };
    const handleVisibility = () => {
      if (document.visibilityState === "visible") void wrappedPoll();
      else clearTimeout(timer);
    };
    const wrappedPoll = async () => {
      await poll();
      schedule();
    };
    void wrappedPoll();
    document.addEventListener("visibilitychange", handleVisibility);
    return () => {
      active = false;
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", handleVisibility);
    };
  }, [datasetId, activeJobId, isRunning, loadHistory]);

  const submitReview = async (opts?: {
    overridePrompt?: string;
    overrideModel?: string | null;
    overrideSpeed?: number;
    overrideTargets?: number[] | null;
    overrideReuseCached?: boolean;
  }) => {
    setErr("");
    try {
      const targetEpisodes =
        opts?.overrideTargets && opts.overrideTargets.length > 0
          ? opts.overrideTargets
          : null;
      const maxEpisodes =
        targetEpisodes !== null ? null : scope === "all" ? null : Number(scope);
      const resolvedModel =
        opts?.overrideModel !== undefined
          ? opts.overrideModel
          : provider === "openai"
            ? model.trim() || null
            : agyModel.trim() || null;
      if (!window.confirm("将向所选 AI 审核服务发送视频、任务指令和提示词，可能产生费用。确认已获授权并继续？")) return;
      const res = await fetch(
        `/api/ai-review/${encodeURIComponent(datasetId)}`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            excluded_episodes: excludedEpisodes,
            prompt: opts?.overridePrompt ?? prompt,
            provider,
            base_url:
              provider === "openai"
                ? baseUrl.trim() || null
                : provider === "agy_gemini"
                  ? geminiBaseUrl.trim() || null
                  : null,
            api_key: provider === "agy" ? null : apiKey.trim() || null,
            model: resolvedModel,
            speed_factor: opts?.overrideSpeed ?? speedFactor,
            max_episodes: maxEpisodes,
            concurrency,
            reuse_cached: opts?.overrideReuseCached ?? reuseCached,
            target_episodes: targetEpisodes,
          }),
        },
      );
      const rawText = await res.text();
      let payload: any = {};
      try {
        payload = rawText ? JSON.parse(rawText) : {};
      } catch {
        throw new Error(`启动 AI 审核失败 (HTTP ${res.status}): ${rawText.slice(0, 120)}`);
      }
      if (!res.ok) throw new Error(payload.detail || `启动 AI 审核失败 (HTTP ${res.status})`);
      setJob(payload);
      void loadHistory(false);
    } catch (e) {
      setErr(e instanceof Error ? e.message : "启动 AI 审核失败");
    }
  };

  const startReview = () => void submitReview();

  const succeededCount = job
    ? Math.max(0, (job.completed ?? 0) - (job.failed ?? 0))
    : 0;
  const remainingToResume = job
    ? Math.max(0, (job.total ?? 0) - succeededCount)
    : 0;
  const canResume = Boolean(
    job &&
      !isRunning &&
      remainingToResume > 0 &&
      (job.state === "CANCELLED" ||
        job.state === "FAILED" ||
        (job.state === "COMPLETED" && (job.failed ?? 0) > 0)),
  );

  const resumeReview = () => {
    if (!job) return;
    const jobModel =
      job.model && job.model !== "agy-default" ? job.model : null;
    void submitReview({
      overridePrompt: job.prompt || prompt,
      overrideModel: jobModel,
      overrideSpeed: job.speed_factor || speedFactor,
      overrideTargets:
        job.target_ids && job.target_ids.length > 0 ? job.target_ids : null,
      overrideReuseCached: true,
    });
  };

  const cancelReview = async () => {
    if (!job) return;
    try {
      const res = await fetch(
        `/api/ai-review/${encodeURIComponent(datasetId)}/${encodeURIComponent(job.job_id)}/cancel`,
        { method: "POST" },
      );
      const payload = await res.json();
      if (res.ok) {
        setJob(payload);
        void loadHistory(false);
      }
    } catch {
      // ignore
    }
  };

  const results = job?.results || [];
  const belowCutoffIds = useMemo(
    () =>
      results
        .filter(
          (r) =>
            typeof r.overall_score === "number" &&
            r.overall_score < scoreCutoff,
        )
        .map((r) => r.episode_index),
    [results, scoreCutoff],
  );
  const rejectIds = useMemo(
    () =>
      results
        .filter((r) => r.verdict === "REJECT")
        .map((r) => r.episode_index),
    [results],
  );

  const unreviewedNotExcluded = useMemo(() => {
    if (!job || !totalEpisodes || totalEpisodes <= 0) return [];
    const targetList =
      job.target_ids && job.target_ids.length > 0
        ? job.target_ids
        : results.map((r) => r.episode_index);
    // Skip small trial runs (<= 20 episodes) so trial runs never trigger a false warning.
    if (targetList.length <= 20 || targetList.length >= totalEpisodes) return [];
    const targetSet = new Set(targetList);
    const exclSet = new Set(excludedEpisodes);
    const missing: number[] = [];
    for (let i = 0; i < totalEpisodes; i++) {
      if (!targetSet.has(i) && !exclSet.has(i)) {
        missing.push(i);
      }
    }
    return missing;
  }, [job, totalEpisodes, results, excludedEpisodes]);

  return (
    <div className="rounded-lg bg-[var(--surface-1)] border border-[var(--border-strong)] p-4 space-y-3.5 lg:col-span-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <h4 className="text-xs font-semibold text-[var(--text-primary)]">
            ⑤ 第二阶段：AI 视频终审与人工复核（AGY Agent / Google API / OpenAI · 2× 多视角拼接）
          </h4>
          <p className="text-[11px] text-[var(--text-muted)]">
            仅对通过前 4 项硬规则初筛、当前保留的{" "}
            <strong className="text-[var(--text-primary)] tabular-nums">
              {keptCount}
            </strong>{" "}
            条轨迹进行视频完整性检查与打分，按低分优先列出供人工复核，标记后直接从顶部生成最终训练集。
          </p>
        </div>
        <button
          type="button"
          onClick={() => setShowApiConfig((v) => !v)}
          className="text-xs font-medium text-[#374151] bg-[var(--surface-0)] border border-[var(--border-strong)] hover:bg-[var(--surface-2)] rounded-md px-2.5 py-1 transition-colors cursor-pointer"
        >
          {showApiConfig ? "收起引擎配置" : "引擎与接口配置"}
          {provider === "agy"
            ? agyAvailable
              ? " · AGY 订阅"
              : " · 未装 AGY"
            : provider === "agy_gemini"
              ? hasEnvGeminiKey || apiKey.trim()
                ? " · AGY+Google API"
                : " · 待配 Gemini Key"
              : hasEnvKey || apiKey.trim()
                ? " · OpenAI 已配 Key"
                : " · 待配 Key"}
        </button>
      </div>

      {history.length > 0 && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)] px-3 py-2 text-xs">
          <div className="flex flex-wrap items-center gap-2 min-w-0 flex-1">
            <span className="font-medium text-[#374151] shrink-0">
              已保存的诊断记录（{history.length}）
            </span>
            <select
              value={job?.job_id || ""}
              disabled={loadingHistory}
              onChange={(e) => {
                if (e.target.value) void selectHistoryJob(e.target.value);
              }}
              className="min-w-[220px] max-w-full flex-1 rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)]"
            >
              {history.map((h) => {
                const ts = formatAiReviewTime(h.created_at);
                const st = formatAiReviewState(h.state);
                const rej = h.counts?.reject ?? 0;
                const rev = h.counts?.review ?? 0;
                return (
                  <option key={h.job_id} value={h.job_id}>
                    {`${ts ? `${ts} · ` : ""}${st} · ${h.completed}/${h.total} 条（剔除 ${rej} / 复核 ${rev}）· ${h.model}`}
                  </option>
                );
              })}
            </select>
          </div>
          <button
            type="button"
            disabled={loadingHistory}
            onClick={() => void loadHistory(!job)}
            className="text-[11px] font-medium text-[#374151] bg-[var(--surface-1)] border border-[var(--border-strong)] hover:bg-[var(--surface-2)] rounded-md px-2 py-1 transition-colors cursor-pointer shrink-0"
          >
            {loadingHistory ? "刷新中…" : "刷新记录"}
          </button>
        </div>
      )}

      {showApiConfig && (
        <div className="rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)] p-3 space-y-2.5 text-xs">
          <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
            <label className="space-y-1">
              <span className="text-[11px] font-medium text-[#4b5563]">
                审核引擎（Provider）
              </span>
              <select
                value={provider}
                disabled={isRunning}
                onChange={(event) => {
                  setApiKey("");
                  setProvider(event.target.value as "agy" | "agy_gemini" | "openai");
                }}
                className="w-full rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
              >
                <option value="agy">
                  AGY 订阅账号（本机 agy CLI · 含 ffprobe/读视频工具）
                </option>
                <option value="agy_gemini">
                  AGY + Google Gemini API（独立 API Key · 含工具）
                </option>
                <option value="openai">
                  OpenAI 兼容接口（/chat/completions 直连）
                </option>
              </select>
            </label>
            <label className="space-y-1">
              <span className="text-[11px] font-medium text-[#4b5563]">
                模型名称（Model）
              </span>
              <input
                type="text"
                value={provider === "openai" ? model : agyModel}
                onChange={(e) =>
                  provider === "openai"
                    ? setModel(e.target.value)
                    : setAgyModel(e.target.value)
                }
                placeholder={
                  provider === "openai"
                    ? "gemini-4-neon-medium"
                    : "留空使用 agy 默认模型（或填 agy models 列表中的模型名）"
                }
                className="w-full rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
              />
            </label>
          </div>

          {provider === "agy" && (
            <p className="text-[11px] text-[#4b5563]">
              {agyAvailable ? "使用部署配置的审核账号" : "服务端未配置 AGY 审核引擎"}
            </p>
          )}

          {provider === "agy_gemini" && (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              <label className="space-y-1">
                <span className="text-[11px] font-medium text-[#4b5563]">
                  Google Gemini API Key（{allowKey ? "留空使用服务端配置" : "HTTP 仅使用服务端配置"}）
                </span>
                <input
                  type="password"
                  disabled={!allowKey}
                  value={apiKey}
                  onChange={(e) => setApiKey(e.target.value)}
                  placeholder={
                    hasEnvGeminiKey
                      ? "已从服务端环境变量加载"
                      : "AIza...（或后续配置 BODYPIPELINE_GEMINI_API_KEY）"
                  }
                  className="w-full rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
              </label>
              <label className="space-y-1">
                <span className="text-[11px] font-medium text-[#4b5563]">
                  Gemini Base URL（部署配置）
                </span>
                <input
                  type="text"
                  value={geminiBaseUrl}
                  readOnly
                  placeholder="留空默认 https://generativelanguage.googleapis.com"
                  className="w-full rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
              </label>
            </div>
          )}

          {provider === "openai" && (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              <label className="space-y-1">
                <span className="text-[11px] font-medium text-[#4b5563]">
                  OpenAI 兼容 Base URL（部署配置）
                </span>
                <input
                  type="text"
                  value={baseUrl}
                  readOnly
                  placeholder="https://api.openai.com/v1"
                  className="w-full rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
              </label>
              <label className="space-y-1">
                <span className="text-[11px] font-medium text-[#4b5563]">
                  API Key（{allowKey ? "留空使用服务端配置" : "HTTP 仅使用服务端配置"}）
                </span>
                <input
                  type="password"
                  disabled={!allowKey}
                  value={apiKey}
                  onChange={(e) => setApiKey(e.target.value)}
                  placeholder={
                    hasEnvKey
                      ? "已从服务端环境变量加载"
                      : "sk-...（或后续配置 BODYPIPELINE_VLM_API_KEY）"
                  }
                  className="w-full rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
                />
              </label>
            </div>
          )}
        </div>
      )}

      {datasetTasks.length > 0 && (
        <div className="rounded-md bg-[#eff6ff] border border-[#bfdbfe] px-3 py-2 text-[11px] text-[#1e40af] space-y-0.5">
          <div className="font-semibold">
            已自动读取采集任务指令（将随每条视频一并传给 AI）：
          </div>
          {datasetTasks.map((t, idx) => (
            <p key={idx} className="leading-relaxed break-words">
              {datasetTasks.length > 1 ? `${idx + 1}. ` : ""}
              {t}
            </p>
          ))}
        </div>
      )}

      <div className="space-y-1.5">
        <div className="flex items-center justify-between text-xs">
          <label
            htmlFor="ai-review-prompt"
            className="font-medium text-[#374151]"
          >
            质检打分标准提示词（4 项分值封顶 30/30/25/15 + 3 条红线硬算总分）
          </label>
          {defaultPrompt && prompt !== defaultPrompt && (
            <button
              type="button"
              onClick={() => setPrompt(defaultPrompt)}
              className="text-[11px] text-[#2455eb] hover:underline cursor-pointer"
            >
              恢复默认提示词
            </button>
          )}
        </div>
        <textarea
          id="ai-review-prompt"
          rows={4}
          value={prompt}
          disabled={isRunning}
          onChange={(e) => setPrompt(e.target.value)}
          placeholder="请输入本次任务需要 AI 重点筛查的标准，例如：螺丝是否稳妥插到底、是否一次抓稳、有无中途人手干预机械臂或代为操作等…"
          className="w-full rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] p-2.5 text-xs leading-relaxed text-[var(--text-primary)] focus:outline-none focus:border-[var(--accent)]"
        />
      </div>

      <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
        <div className="flex flex-wrap items-center gap-2 text-[#4b5563]">
          <label className="inline-flex items-center gap-1.5">
            <span>视频倍速</span>
            <select
              value={String(speedFactor)}
              disabled={isRunning}
              onChange={(e) => setSpeedFactor(Number(e.target.value))}
              className="rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)]"
            >
              <option value="2">2× 倍速（推荐，省 50%+ token）</option>
              <option value="1">1× 原速</option>
            </select>
          </label>
          <label className="inline-flex items-center gap-1.5">
            <span>审核范围</span>
            <select
              value={scope}
              disabled={isRunning}
              onChange={(e) => setScope(e.target.value)}
              className="rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)]"
            >
              <option value="5">先试跑 5 条（校准提示词）</option>
              <option value="20">试跑 20 条</option>
              <option value="all">全部保留的 {keptCount} 条</option>
            </select>
          </label>
          <label className="inline-flex items-center gap-1.5">
            <span>并发数</span>
            <select
              value={String(concurrency)}
              disabled={isRunning}
              onChange={(e) => setConcurrency(Number(e.target.value))}
              className="rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-2 py-1 text-[var(--text-primary)]"
            >
              <option value="2">2 并发</option>
              <option value="5">5 并发（推荐）</option>
              <option value="10">10 并发（极速）</option>
            </select>
          </label>
          <label className="inline-flex items-center gap-1.5 cursor-pointer select-none text-[#374151]">
            <input
              type="checkbox"
              checked={reuseCached}
              disabled={isRunning}
              onChange={(e) => setReuseCached(e.target.checked)}
              className="rounded border-[var(--border-strong)]"
            />
            <span>复用已有结果（断点续跑 / 仅补跑新增与失败）</span>
          </label>
          <span className="text-[11px] text-[#6b7280] font-mono">
            {provider === "agy"
              ? `agy (${agyModel || "default"})`
              : provider === "agy_gemini"
                ? `agy+gemini (${agyModel || "default"})`
                : `openai (${model || "未填"})`}
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {isRunning && (
            <button
              type="button"
              onClick={cancelReview}
              className="font-medium text-[#dc2626] bg-[#fef2f2] border border-[#fecaca] hover:bg-[#fee2e2] rounded-md px-3 py-1.5 transition-colors cursor-pointer"
            >
              停止审核
            </button>
          )}
          {canResume && (
            <button
              type="button"
              onClick={resumeReview}
              className="font-medium bg-[#059669] text-[#ffffff] hover:bg-[#047857] rounded-md px-3 py-1.5 transition-colors cursor-pointer"
            >
              断点续跑（补跑剩余 {remainingToResume} 条）
            </button>
          )}
          <button
            type="button"
            disabled={!reviewConfigured || isRunning || keptCount <= 0}
            title={reviewConfigured ? undefined : "请先完成审核引擎与密钥配置"}
            onClick={startReview}
            className="font-medium bg-[#2455eb] text-[#ffffff] hover:bg-[#1d4ed8] disabled:opacity-50 rounded-md px-3.5 py-1.5 transition-colors cursor-pointer"
          >
            {isRunning
              ? `正在审核 (${job?.completed ?? 0}/${job?.total ?? 0})…`
              : "开始 AI 视频终审"}
          </button>
        </div>
      </div>

      {err && (
        <p className="text-xs font-medium text-[#dc2626]" role="alert">
          {err}
        </p>
      )}

      {job && (
        <div className="space-y-3 pt-2 border-t border-[var(--border-subtle)]">
          {unreviewedNotExcluded.length > 0 && (
            <div
              className="rounded-md bg-[#fffbeb] border border-[#fde68a] px-3 py-2 text-xs flex flex-wrap items-center justify-between gap-2"
              role="alert"
            >
              <span className="text-[#92400e]">
                注意：有 
                <strong className="font-semibold tabular-nums">
                  {unreviewedNotExcluded.length}
                </strong> 
                条未参与本次 AI 审查的 Episode 当前未被标记剔除（直接导出会将它们一并包含）。
              </span>
              <button
                type="button"
                onClick={() => onFlag(unreviewedNotExcluded)}
                className="font-medium bg-[#d97706] text-[#ffffff] hover:bg-[#b45309] rounded-md px-2.5 py-1 transition-colors cursor-pointer shrink-0"
              >
                一键补标未审查的 {unreviewedNotExcluded.length} 条
              </button>
            </div>
          )}
          <div className="space-y-1.5 text-xs">
            <div className="flex flex-wrap items-center justify-between gap-2 text-[#374151]">
              <span className="font-medium">
                状态：{formatAiReviewState(job.state)}
                {job.created_at ? ` · ${formatAiReviewTime(job.created_at)}` : ""} · 已完成{" "}
                <strong className="tabular-nums">
                  {job.completed}/{job.total}
                </strong>{" "}
                条
                {(job.reused ?? 0) > 0 && (
                  <span className="ml-1.5 font-normal text-[#1d4ed8]">
                    （复用 {job.reused} · 新审 {Math.max(0, job.completed - (job.reused ?? 0))}）
                  </span>
                )}
                {job.counts && (
                  <span className="ml-2 font-normal text-[#4b5563]">
                    （通过{" "}
                    <strong className="text-[#059669]">
                      {job.counts.pass}
                    </strong>{" "}
                    · 待复核{" "}
                    <strong className="text-[#d97706]">
                      {job.counts.review}
                    </strong>{" "}
                    · 建议剔除{" "}
                    <strong className="text-[#dc2626]">
                      {job.counts.reject}
                    </strong>
                    ）
                  </span>
                )}
              </span>
              <div className="flex flex-wrap items-center gap-2">
                {job.prompt &&
                  job.prompt.trim() &&
                  job.prompt.trim() !== prompt.trim() &&
                  !isRunning && (
                    <button
                      type="button"
                      onClick={() => setPrompt(job.prompt || "")}
                      className="text-[11px] text-[#2455eb] hover:underline cursor-pointer"
                    >
                      载入该次提示词
                    </button>
                  )}
                {typeof job.total_tokens === "number" && job.total_tokens > 0 && (
                  <span className="text-[11px] text-[#6b7280] tabular-nums">
                    累计消耗 {job.total_tokens.toLocaleString()} tokens
                  </span>
                )}
              </div>
            </div>
            <div className="w-full h-2 rounded-full bg-[var(--surface-2)] overflow-hidden">
              <div
                className="h-full bg-[#2455eb] transition-all"
                style={{
                  width: `${Math.max(3, Math.round((job.progress || 0) * 100))}%`,
                }}
              />
            </div>
            {job.error && (
              <p className="text-[#dc2626] font-medium">{job.error}</p>
            )}
          </div>

          {results.length > 0 && (
            <>
              <div className="flex flex-wrap items-center justify-between gap-2 rounded-md bg-[var(--surface-0)] border border-[var(--border-subtle)] px-3 py-2 text-xs">
                <div className="flex flex-wrap items-center gap-2 text-[#374151]">
                  <span>按 AI 分数一键标记：低于</span>
                  <input
                    type="number"
                    min={0}
                    max={100}
                    step={5}
                    value={scoreCutoff}
                    onChange={(e) => {
                      const v = Number(e.target.value);
                      if (Number.isFinite(v))
                        setScoreCutoff(Math.max(0, Math.min(100, v)));
                    }}
                    className="w-16 rounded-md bg-[var(--surface-1)] border border-[var(--border-strong)] px-1.5 py-0.5 text-[var(--text-primary)] tabular-nums"
                  />
                  <span>分</span>
                  <button
                    type="button"
                    disabled={belowCutoffIds.length === 0}
                    onClick={() => onFlag(belowCutoffIds)}
                    className="font-medium bg-[#eff4ff] text-[#1d4ed8] border border-[#bfdbfe] hover:bg-[#dbeafe] disabled:opacity-40 rounded-md px-2.5 py-1 transition-colors cursor-pointer"
                  >
                    标记 {belowCutoffIds.length} 条低分样本
                  </button>
                </div>
                {rejectIds.length > 0 && (
                  <button
                    type="button"
                    onClick={() => onFlag(rejectIds)}
                    className="font-medium bg-[#fef2f2] text-[#dc2626] border border-[#fecaca] hover:bg-[#fee2e2] rounded-md px-2.5 py-1 transition-colors cursor-pointer"
                  >
                    标记全部 REJECT ({rejectIds.length} 条)
                  </button>
                )}
              </div>

              <div className="max-h-96 overflow-y-auto rounded-md border border-[var(--border-subtle)] bg-[var(--surface-0)] divide-y divide-[var(--border-subtle)]">
                {results.map((item) => {
                  const isFlagged = has(item.episode_index);
                  const score = item.overall_score;
                  const scoreColor =
                    score == null
                      ? "bg-[#f3f4f6] text-[#6b7280]"
                      : score >= 80
                        ? "bg-[#ecfdf5] text-[#065f46] border border-[#a7f3d0]"
                        : score >= 60
                          ? "bg-[#fffbeb] text-[#92400e] border border-[#fde68a]"
                          : "bg-[#fef2f2] text-[#991b1b] border border-[#fecaca]";
                  return (
                    <div
                      key={item.episode_index}
                      className="p-3 flex flex-col sm:flex-row sm:items-start justify-between gap-2.5 text-xs"
                    >
                      <div className="space-y-1 flex-1 min-w-0">
                        <div className="flex flex-wrap items-center gap-2">
                          <a
                            href={`/bp/${encodeURIComponent(datasetId)}/episode_${item.episode_index}`}
                            target="_blank"
                            rel="noreferrer"
                            className="font-semibold text-[#2455eb] hover:underline tabular-nums"
                          >
                            Episode #{item.episode_index} ↗
                          </a>
                          <span
                            className={`inline-flex items-center rounded px-1.5 py-0.5 text-[11px] font-semibold tabular-nums ${scoreColor}`}
                          >
                            {score != null ? `${score} 分` : "失败"}
                          </span>
                          <span className="text-[11px] font-medium text-[#4b5563]">
                            {item.verdict}
                          </span>
                          {item.cached && (
                            <span className="inline-flex items-center rounded px-1.5 py-0.5 text-[10px] font-medium bg-[#eff6ff] text-[#1d4ed8] border border-[#bfdbfe]">
                              复用缓存
                            </span>
                          )}
                          {item.redlines?.video_corrupted && (
                            <span className="inline-flex items-center rounded px-1.5 py-0.5 text-[10px] font-semibold bg-[#fef2f2] text-[#b91c1c] border border-[#fecaca]">
                              红线：画面异常 (≤30)
                            </span>
                          )}
                          {item.redlines?.mid_task_human_intervention && (
                            <span className="inline-flex items-center rounded px-1.5 py-0.5 text-[10px] font-semibold bg-[#fef2f2] text-[#b91c1c] border border-[#fecaca]">
                              红线：中途人工干预 (≤30)
                            </span>
                          )}
                          {item.redlines?.task_failed && (
                            <span className="inline-flex items-center rounded px-1.5 py-0.5 text-[10px] font-semibold bg-[#fff7ed] text-[#c2410c] border border-[#fed7aa]">
                              红线：任务未完成 (≤40)
                            </span>
                          )}
                          {item.duration_s != null && (
                            <span className="text-[11px] text-[#6b7280] tabular-nums">
                              {item.duration_s}s
                            </span>
                          )}
                        </div>
                        {item.error ? (
                          <p className="text-[#dc2626]">{item.error}</p>
                        ) : (
                          <>
                            {item.scores && Object.keys(item.scores).length > 0 && (
                              <div className="flex flex-wrap items-center gap-1.5 pt-0.5">
                                {Object.entries(item.scores).map(([k, v]) => {
                                  const maxPts = item.score_max?.[k] ?? 5;
                                  const ratio = maxPts > 0 ? Number(v) / maxPts : 1;
                                  const pillCls =
                                    ratio < 0.6
                                      ? "bg-[#fef2f2] text-[#991b1b] border-[#fecaca]"
                                      : ratio < 0.8
                                        ? "bg-[#fffbeb] text-[#92400e] border-[#fde68a]"
                                        : "bg-[var(--surface-1)] text-[#374151] border-[var(--border-subtle)]";
                                  return (
                                    <span
                                      key={k}
                                      className={`inline-flex items-center rounded border px-1.5 py-0.5 text-[10px] font-medium tabular-nums ${pillCls}`}
                                    >
                                      {AI_SCORE_LABELS[k] || k} {v}/{maxPts}
                                    </span>
                                  );
                                })}
                              </div>
                            )}
                            {item.summary && (
                              <p className="text-[var(--text-primary)] font-medium">
                                {item.summary}
                              </p>
                            )}
                            {item.key_observations &&
                              item.key_observations.length > 0 && (
                                <ul className="list-disc pl-4 space-y-0.5 text-[11px] text-[#4b5563]">
                                  {item.key_observations.map((obs, idx) => (
                                    <li key={idx}>{obs}</li>
                                  ))}
                                </ul>
                              )}
                          </>
                        )}
                      </div>
                      <button
                        type="button"
                        onClick={() => toggle(item.episode_index)}
                        className={`shrink-0 rounded-md px-2.5 py-1 text-xs font-medium border transition-colors cursor-pointer ${
                          isFlagged
                            ? "bg-[#dc2626] text-[#ffffff] border-[#dc2626]"
                            : "bg-[var(--surface-0)] text-[#374151] border-[var(--border-strong)] hover:border-[#dc2626] hover:text-[#dc2626]"
                        }`}
                      >
                        {isFlagged ? "已标记剔除（点此取消）" : "标记剔除"}
                      </button>
                    </div>
                  );
                })}
              </div>
            </>
          )}
        </div>
      )}
    </div>
  );
}

export function EpisodeScoreFilter({ repoId }: { repoId: string }) {
  const { result, retry } = useEpisodeScores(repoId);
  const { flagged, criteria, addMany, clear, setCriteria, syncStatus } = useFlaggedEpisodes();
  const [sourceFilter, setSourceFilter] = useState<string>(
    criteria.sourceFilter || "",
  );
  useEffect(() => {
    setSourceFilter(criteria.sourceFilter || "");
  }, [criteria.sourceFilter]);
  const [outputName, setOutputName] = useState<string>("");
  const [exportJob, setExportJob] = useState<QcExportStatus | null>(null);
  const [exportError, setExportError] = useState<string>("");
  const [recycle, setRecycle] = useState<RecycleState | null>(null);
  const [recycleError, setRecycleError] = useState("");
  const datasetId = repoId.split("/")[1] || repoId;

  useEffect(() => {
    let active = true;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const schedule = () => {
      clearTimeout(timer);
      if (active && document.visibilityState === "visible") {
        timer = setTimeout(load, 5000);
      }
    };
    const load = async () => {
      if (controller.signal.aborted) return;
      try {
        const response = await fetch(
          `/api/recycle/${encodeURIComponent(repoId.split("/")[1])}`,
          {
            cache: "no-store",
            signal: controller.signal,
          },
        );
        const payload = await response.json();
        if (!response.ok)
          throw new Error(payload.detail || "无法读取回收站状态");
        if (active) {
          setRecycle(payload);
          setRecycleError("");
        }
      } catch (error) {
        if (active)
          setRecycleError(
            error instanceof Error ? error.message : "无法读取回收站状态",
          );
      } finally {
        schedule();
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
      controller.abort();
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", handleVisibility);
    };
  }, [repoId]);

  const excluded = useMemo(
    () => new Set(recycle?.entries.map((row) => row.episode) || []),
    [recycle],
  );
  const cleaning = ["pending", "running"].includes(
    recycle?.operation?.state || "",
  );
  const ready =
    result.state === "COMPLETED" &&
    !!recycle &&
    !recycleError &&
    !cleaning &&
    result.report?.total_episodes === recycle.total_episodes;

  const episodes = useMemo(
    () => (ready ? result.report?.episodes || [] : []),
    [ready, result.report],
  );
  const sources = useMemo(() => availableSources(episodes), [episodes]);
  const hasAlignment = Boolean(
    result.report?.universal_qc?.has_alignment_report,
  );
  const supportsShards = result.report?.universal_qc?.has_episode_shards !== false;
  const hasCameraAlignment = useMemo(
    () =>
      episodes.some(
        (ep) =>
          typeof ep.camera_max_sensor_skew_ms === "number" &&
          Number.isFinite(ep.camera_max_sensor_skew_ms),
      ),
    [episodes],
  );
  const hasSensorDetail = useMemo(
    () =>
      episodes.some(
        (ep) =>
          typeof ep.p95_sensor_skew_ms === "number" &&
          Number.isFinite(ep.p95_sensor_skew_ms) &&
          typeof ep.arm_max_sensor_skew_ms === "number" &&
          Number.isFinite(ep.arm_max_sensor_skew_ms),
      ),
    [episodes],
  );
  const extraMetrics = useMemo<FilterMetric[]>(
    () =>
      ALL_FILTER_METRICS.filter(
        (m) =>
          (m.group === "key_jitter" && m.key !== "gripper_transitions") ||
          m.group === "doctor",
      ).map((m) => m.key),
    [],
  );

  const combinedExcluded = useMemo(() => {
    const merged = new Set<number>(excluded);
    flagged.forEach((id) => merged.add(id));
    return [...merged].sort((a, b) => a - b);
  }, [excluded, flagged]);

  const keptCount = Math.max(0, episodes.length - combinedExcluded.length);
  const isExporting =
    exportJob?.state === "QUEUED" || exportJob?.state === "RUNNING";

  useEffect(() => {
    if (!exportJob || !isExporting) return;
    let active = true;
    const poll = async () => {
      try {
        const res = await fetch(
          `/api/qc-export/${encodeURIComponent(datasetId)}/${encodeURIComponent(exportJob.job_id)}`,
          { cache: "no-store" },
        );
        const payload = await res.json();
        if (!res.ok) throw new Error(payload.detail || "无法查询导出进度");
        if (active) setExportJob(payload);
      } catch (err) {
        if (active) {
          setExportError(
            err instanceof Error ? err.message : "查询导出进度失败",
          );
        }
      }
    };
    let timer: ReturnType<typeof setTimeout>;
    const schedule = () => {
      clearTimeout(timer);
      if (active && document.visibilityState === "visible") {
        timer = setTimeout(wrappedPoll, 1200);
      }
    };
    const handleVisibility = () => {
      if (document.visibilityState === "visible") void wrappedPoll();
      else clearTimeout(timer);
    };
    const wrappedPoll = async () => {
      await poll();
      schedule();
    };
    void wrappedPoll();
    document.addEventListener("visibilitychange", handleVisibility);
    return () => {
      active = false;
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", handleVisibility);
    };
  }, [datasetId, exportJob, isExporting]);

  const startExport = async () => {
    setExportError("");
    try {
      const res = await fetch(
        `/api/qc-export/${encodeURIComponent(datasetId)}`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            excluded_episodes: combinedExcluded,
            output_name: outputName.trim() || null,
          }),
        },
      );
      const payload = await res.json();
      if (!res.ok) throw new Error(payload.detail || "启动导出失败");
      setExportJob(payload);
    } catch (err) {
      setExportError(err instanceof Error ? err.message : "启动导出失败");
    }
  };

  return (
    <section
      className="score-filter bg-[var(--surface-0)] rounded-lg p-5 border border-[var(--border-strong)] space-y-4"
      aria-labelledby="score-filter-title"
    >
      <div className="score-filter-heading flex flex-wrap items-center justify-between gap-2">
        <div>
          <h3
            id="score-filter-title"
            className="text-sm font-semibold text-[var(--text-primary)]"
          >
            通用质检可视化看板与阈值筛选
          </h3>
          <p className="text-xs text-[var(--text-muted)]">
            时长分布 · 数采员指纹聚类 · 掉帧/重复帧偏离中心 · 关键区晃动（标记后支持一键生成独立新数据集，不修改原数据）
          </p>
        </div>
        {sources.length > 1 && (
          <label className="score-filter-metric text-xs text-[#4b5563]">
            数采员/批次
            <select
              value={sourceFilter}
              onChange={(e) => {
                const v = e.target.value;
                setSourceFilter(v);
                setCriteria((prev) => ({ ...prev, sourceFilter: v }));
              }}
            >
              <option value="">全部来源 ({episodes.length})</option>
              {sources.map((tag) => (
                <option key={tag} value={tag}>
                  {tag}
                </option>
              ))}
            </select>
          </label>
        )}
      </div>

      {result.state === "FAILED" ? (
        <p className="text-xs text-[#dc2626]" role="alert">
          {result.error || "评分失败"}{" "}
          <button
            type="button"
            className="text-[#2455eb] underline cursor-pointer"
            onClick={retry}
          >
            重试评分
          </button>
        </p>
      ) : !ready ? (
        <p className="text-xs text-[var(--text-muted)]" role="status">
          {recycleError
            ? `${recycleError}，正在重试…`
            : cleaning
              ? "正在永久清理数据，完成后更新质检报告。"
              : "正在加载通用质检与 Episode 评分…"}
        </p>
      ) : (
        <div className="space-y-4">
          {/* One-click Non-destructive Export Bar */}
          <div className="rounded-lg bg-[#f8fafc] border border-[var(--border-strong)] p-4 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div className="text-xs text-[#374151] flex flex-wrap items-center gap-x-2 gap-y-1">
                <span>
                  总计{" "}
                  <strong className="font-semibold text-[var(--text-primary)] tabular-nums">
                    {episodes.length}
                  </strong>{" "}
                  条
                </span>
                <span className="text-[#9ca3af]">·</span>
                <span>
                  已标记剔除{" "}
                  <strong className="font-semibold text-[#dc2626] tabular-nums">
                    {combinedExcluded.length}
                  </strong>{" "}
                  条
                  <span
                    className={`ml-1.5 inline-flex items-center rounded border px-1.5 py-0.5 text-[10px] font-medium ${syncStatus === "云端同步" ? "bg-[#ecfdf5] border-[#a7f3d0] text-[#047857]" : "text-[#b45309]"}`}
                    title="标记与筛选条件在此服务内共享"
                  >
                    {syncStatus}
                  </span>
                </span>
                <span className="text-[#9ca3af]">·</span>
                <span>
                  将生成保留{" "}
                  <strong className="font-semibold text-[#059669] tabular-nums">
                    {keptCount}
                  </strong>{" "}
                  条的新数据集（原数据严格只读）
                </span>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <input
                  type="text"
                  value={outputName}
                  onChange={(e) => setOutputName(e.target.value)}
                  placeholder="新数据集名称（留空自动命名）"
                  disabled={isExporting}
                  className="text-xs w-56 rounded-md bg-[var(--surface-0)] border border-[var(--border-strong)] px-2.5 py-1.5 text-[var(--text-primary)] placeholder:text-[var(--text-faint)] focus:outline-none focus:border-[var(--accent)]"
                />
                {flagged.size > 0 && (
                  <button
                    type="button"
                    disabled={isExporting}
                    onClick={clear}
                    className="text-xs font-medium text-[#4b5563] hover:text-[var(--text-primary)] bg-[var(--surface-0)] border border-[var(--border-strong)] hover:bg-[var(--surface-2)] rounded-md px-2.5 py-1.5 transition-colors cursor-pointer"
                  >
                    清空标记 ({flagged.size})
                  </button>
                )}
                <button
                  type="button"
                  disabled={!supportsShards || isExporting || keptCount <= 0 || syncStatus !== "云端同步"}
                  onClick={startExport}
                  className="text-xs font-medium bg-[#059669] text-[#ffffff] hover:bg-[#047857] disabled:opacity-50 rounded-md px-3.5 py-1.5 transition-colors cursor-pointer"
                >
                  {isExporting
                    ? "正在生成新数据集…"
                    : "一键生成新数据集（不改旧数据）"}
                </button>
              </div>
            </div>

            {!supportsShards && (
              <p className="text-xs text-[var(--text-muted)]">
                当前数据集可筛选和标记；独立导出与 AI 视频终审仅支持 LeRobot v3.0 分片数据集。
              </p>
            )}
            {exportError && (
              <p className="text-xs font-medium text-[#dc2626]" role="alert">
                {exportError}
              </p>
            )}

            {exportJob && (
              <div className="text-xs space-y-2 pt-2 border-t border-[var(--border-subtle)]">
                {isExporting && (
                  <div className="space-y-1.5">
                    <div className="flex items-center justify-between text-[#374151] font-medium">
                      <span>
                        {STAGE_LABELS[exportJob.stage || "queued"] ||
                          exportJob.stage}
                      </span>
                      <span className="tabular-nums">
                        {Math.round((exportJob.progress || 0) * 100)}%
                      </span>
                    </div>
                    <div className="w-full h-2 rounded-full bg-[var(--surface-2)] overflow-hidden">
                      <div
                        className="h-full bg-[#059669] transition-all"
                        style={{
                          width: `${Math.max(5, Math.round((exportJob.progress || 0) * 100))}%`,
                        }}
                      />
                    </div>
                  </div>
                )}
                {exportJob.state === "FAILED" && (
                  <p className="font-medium text-[#dc2626]" role="alert">
                    导出失败：{exportJob.error || "未知错误"}
                  </p>
                )}
                {exportJob.state === "COMPLETED" && exportJob.result && (
                  <div className="rounded-md bg-[#ecfdf5] border border-[#a7f3d0] px-3.5 py-2.5 flex flex-wrap items-center justify-between gap-3">
                    <div className="space-y-0.5">
                      <p className="font-medium text-[#065f46]">
                        新数据集已生成（保留 {exportJob.result.kept_count} 条 /
                        剔除 {exportJob.result.excluded_count} 条 /{" "}
                        {exportJob.result.total_frames.toLocaleString()} 帧，原数据集未修改）
                      </p>
                      <p className="text-[11px] text-[#374151] font-mono break-all">
                        路径：{exportJob.result.destination}
                      </p>
                    </div>
                    {exportJob.preview_url && (
                      <a
                        href={exportJob.preview_url}
                        className="text-xs font-medium bg-[#2455eb] text-[#ffffff] hover:bg-[#1d4ed8] rounded-md px-3 py-1.5 transition-colors shrink-0"
                      >
                        打开新数据集预览 →
                      </a>
                    )}
                  </div>
                )}
              </div>
            )}
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
            {/* Card 1: Duration & Mid-stall Distribution */}
            <HistogramCard
              cardId="time"
              title="① 数据时间分布（时长 / 中途停顿）"
              episodes={episodes}
              excluded={excluded}
              flagged={flagged}
              criteria={criteria}
              onUpdateCriteria={setCriteria}
              sourceFilter={sourceFilter}
              metricOptions={["duration_s", "mid_stall_s"]}
              defaultMetric="duration_s"
              onFlag={addMany}
            />

            {/* Card 2: Operator Fingerprint 2D Cluster */}
            <FingerprintClusterCard
              episodes={episodes}
              excluded={excluded}
              flagged={flagged}
              criteria={criteria}
              onUpdateCriteria={setCriteria}
              sources={sources}
              sourceFilter={sourceFilter}
              onFlag={addMany}
            />

            {/* Card 3: Frame Drops & Duplicates Outlier Scatter */}
            <FrameDropOutlierCard
              episodes={episodes}
              excluded={excluded}
              flagged={flagged}
              criteria={criteria}
              onUpdateCriteria={setCriteria}
              sourceFilter={sourceFilter}
              hasAlignment={hasAlignment}
              hasCameraAlignment={hasCameraAlignment}
              hasSensorDetail={hasSensorDetail}
              onFlag={addMany}
            />

            {/* Card 4: Global & Key-region Jitter + Doctor Scores */}
            <HistogramCard
              cardId="jitter"
              title="④ 全局平均晃动与 Doctor 评分"
              episodes={episodes}
              excluded={excluded}
              flagged={flagged}
              criteria={criteria}
              onUpdateCriteria={setCriteria}
              sourceFilter={sourceFilter}
              metricOptions={extraMetrics}
              defaultMetric="global_jitter_rms"
              onFlag={addMany}
            />

            {/* Card 5: Stage-2 AI Video Review & Human Audit */}
            {supportsShards && <AiVideoReviewCard
              datasetId={datasetId}
              totalEpisodes={episodes.length}
              keptCount={keptCount}
              excludedEpisodes={combinedExcluded}
              onFlag={addMany}
            />}
          </div>
        </div>
      )}
    </section>
  );
}
