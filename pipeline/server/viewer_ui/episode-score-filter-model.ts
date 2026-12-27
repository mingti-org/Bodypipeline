import type { EpisodeScore } from "@/components/episode-scores";

export const SCORE_METRICS = [
  ["overall_score", "总分"],
  ["smoothness", "平滑度"],
  ["coverage", "动作覆盖"],
  ["consistency", "一致性"],
  ["length_score", "长度"],
] as const;

export type ScoreMetric = (typeof SCORE_METRICS)[number][0];

export type MetricGroup =
  | "frame_drop"
  | "duration"
  | "fingerprint"
  | "key_jitter"
  | "doctor";

export interface FilterMetricSpec {
  key: FilterMetric;
  label: string;
  group: MetricGroup;
  groupLabel: string;
  unit: string;
  decimals: number;
  fixedRange?: readonly [number, number];
  requiresScoredStatus?: boolean;
}

export const UNIVERSAL_QC_METRICS = [
  {
    key: "camera_reused_frames",
    label: "全相机掉帧复用",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "帧",
    decimals: 0,
  },
  {
    key: "camera_max_sensor_skew_ms",
    label: "相机时钟错位",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "ms",
    decimals: 1,
  },
  {
    key: "p95_sensor_skew_ms",
    label: "传感器 P95 错位",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "ms",
    decimals: 1,
  },
  {
    key: "arm_max_sensor_skew_ms",
    label: "机械臂主体错位",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "ms",
    decimals: 1,
  },
  {
    key: "reused_output_frames",
    label: "掉帧复用帧数",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "帧",
    decimals: 0,
  },
  {
    key: "duplicate_state_frames",
    label: "轨迹重复帧数",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "帧",
    decimals: 0,
  },
  {
    key: "max_sensor_skew_ms",
    label: "主体传感器错位",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "ms",
    decimals: 1,
  },
  {
    key: "max_step_jump",
    label: "单帧最大跳变",
    group: "frame_drop",
    groupLabel: "掉帧与重复帧",
    unit: "rad",
    decimals: 3,
  },
  {
    key: "duration_s",
    label: "Episode 时长分布",
    group: "duration",
    groupLabel: "数据时间分布",
    unit: "s",
    decimals: 1,
  },
  {
    key: "mid_stall_s",
    label: "中途最长停顿",
    group: "duration",
    groupLabel: "数据时间分布",
    unit: "s",
    decimals: 2,
  },
  {
    key: "fingerprint_zscore",
    label: "数采员指纹偏离度",
    group: "fingerprint",
    groupLabel: "数采员指纹筛查",
    unit: "σ",
    decimals: 2,
  },
  {
    key: "global_jitter_rms",
    label: "全局平均晃动",
    group: "key_jitter",
    groupLabel: "轨迹抖动筛查",
    unit: "rad",
    decimals: 4,
  },
  {
    key: "key_jitter_peak",
    label: "关键区峰值晃动",
    group: "key_jitter",
    groupLabel: "轨迹抖动筛查",
    unit: "rad",
    decimals: 4,
  },
  {
    key: "key_oscillation_rate",
    label: "关键区微振荡频次",
    group: "key_jitter",
    groupLabel: "轨迹抖动筛查",
    unit: "次/s",
    decimals: 2,
  },
  {
    key: "gripper_transitions",
    label: "夹爪开合次数",
    group: "key_jitter",
    groupLabel: "夹爪开合筛查",
    unit: "次",
    decimals: 0,
  },
] as const satisfies readonly FilterMetricSpec[];

export type UniversalQcMetric = (typeof UNIVERSAL_QC_METRICS)[number]["key"];
export type FilterMetric = ScoreMetric | UniversalQcMetric;

const DOCTOR_SPECS: readonly FilterMetricSpec[] = SCORE_METRICS.map(
  ([key, label]) => ({
    key,
    label,
    group: "doctor",
    groupLabel: "Doctor 综合评分",
    unit: "分",
    decimals: 1,
    fixedRange: [0, 100] as const,
    requiresScoredStatus: true,
  }),
);

export const ALL_FILTER_METRICS: readonly FilterMetricSpec[] = [
  ...UNIVERSAL_QC_METRICS,
  ...DOCTOR_SPECS,
];

const SPEC_MAP = new Map<FilterMetric, FilterMetricSpec>(
  ALL_FILTER_METRICS.map((spec) => [spec.key, spec]),
);

export function metricSpec(metric: FilterMetric): FilterMetricSpec {
  return SPEC_MAP.get(metric) ?? DOCTOR_SPECS[0];
}

export function scoreValue(row: EpisodeScore, metric: ScoreMetric) {
  const value = row[metric];
  return row.status === "SCORED" &&
    typeof value === "number" &&
    Number.isFinite(value)
    ? value
    : null;
}

export function metricValue(row: EpisodeScore, metric: FilterMetric): number | null {
  const spec = metricSpec(metric);
  if (spec.requiresScoredStatus && row.status !== "SCORED") return null;
  const value = row[metric];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

export function availableSources(episodes: EpisodeScore[]): string[] {
  const counts = new Map<string, number>();
  for (const row of episodes) {
    const tag = row.source_tag?.trim();
    if (tag) counts.set(tag, (counts.get(tag) ?? 0) + 1);
  }
  return [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([tag]) => tag);
}

export function metricBounds(
  episodes: EpisodeScore[],
  metric: FilterMetric,
  excluded?: ReadonlySet<number>,
  sourceFilter?: string | null,
): { min: number; max: number; step: number; count: number } {
  const spec = metricSpec(metric);
  if (spec.fixedRange) {
    const count = episodes.filter((row) => {
      if (excluded?.has(row.episode_index)) return false;
      if (sourceFilter && row.source_tag !== sourceFilter) return false;
      return metricValue(row, metric) !== null;
    }).length;
    return { min: spec.fixedRange[0], max: spec.fixedRange[1], step: 0.1, count };
  }

  let lo = Infinity;
  let hi = -Infinity;
  let count = 0;
  for (const row of episodes) {
    if (excluded?.has(row.episode_index)) continue;
    if (sourceFilter && row.source_tag !== sourceFilter) continue;
    const v = metricValue(row, metric);
    if (v === null) continue;
    count += 1;
    if (v < lo) lo = v;
    if (v > hi) hi = v;
  }
  if (count === 0) {
    return { min: 0, max: 1, step: 0.1, count: 0 };
  }
  const span = hi - lo;
  const minBound = lo === hi ? Math.max(0, lo - 1) : lo;
  const maxBound = lo === hi ? hi + 1 : hi;
  const step =
    spec.decimals === 0
      ? 1
      : span > 0
        ? Math.max(10 ** -spec.decimals, Number((span / 200).toPrecision(1)))
        : 10 ** -spec.decimals;
  return { min: minBound, max: maxBound, step, count };
}

export interface MetricSummaryStats {
  count: number;
  mean: number;
  median: number;
  p05: number;
  p95: number;
  min: number;
  max: number;
}

export function metricStats(
  episodes: EpisodeScore[],
  metric: FilterMetric,
  excluded?: ReadonlySet<number>,
  sourceFilter?: string | null,
): MetricSummaryStats | null {
  const vals: number[] = [];
  for (const row of episodes) {
    if (excluded?.has(row.episode_index)) continue;
    if (sourceFilter && row.source_tag !== sourceFilter) continue;
    const v = metricValue(row, metric);
    if (v !== null) vals.push(v);
  }
  if (vals.length === 0) return null;
  vals.sort((a, b) => a - b);
  const sum = vals.reduce((acc, x) => acc + x, 0);
  const pct = (p: number) => {
    const idx = Math.min(
      vals.length - 1,
      Math.max(0, Math.floor((p / 100) * (vals.length - 1))),
    );
    return vals[idx];
  };
  const mid = Math.floor(vals.length / 2);
  const median =
    vals.length % 2 === 0 ? (vals[mid - 1] + vals[mid]) / 2 : vals[mid];
  return {
    count: vals.length,
    mean: sum / vals.length,
    median,
    p05: pct(5),
    p95: pct(95),
    min: vals[0],
    max: vals[vals.length - 1],
  };
}

export function outsideScoreRange(
  episodes: EpisodeScore[],
  metric: ScoreMetric,
  min: number,
  max: number,
  excluded: ReadonlySet<number>,
) {
  if (
    !Number.isFinite(min) ||
    !Number.isFinite(max) ||
    min < 0 ||
    max > 100 ||
    min > max
  )
    return [];
  return episodes
    .filter((row) => {
      if (excluded.has(row.episode_index)) return false;
      const value = scoreValue(row, metric);
      return value !== null && (value < min || value > max);
    })
    .map((row) => row.episode_index)
    .sort((a, b) => a - b);
}

export function outsideMetricRange(
  episodes: EpisodeScore[],
  metric: FilterMetric,
  min: number,
  max: number,
  excluded: ReadonlySet<number>,
  sourceFilter?: string | null,
): number[] {
  const spec = metricSpec(metric);
  if (!Number.isFinite(min) || !Number.isFinite(max) || min > max) return [];
  if (spec.fixedRange && (min < spec.fixedRange[0] || max > spec.fixedRange[1]))
    return [];
  return episodes
    .filter((row) => {
      if (excluded.has(row.episode_index)) return false;
      if (sourceFilter && row.source_tag !== sourceFilter) return false;
      const value = metricValue(row, metric);
      return value !== null && (value < min || value > max);
    })
    .map((row) => row.episode_index)
    .sort((a, b) => a - b);
}

export interface HistogramBin {
  start: number;
  end: number;
  keptCount: number;
  droppedCount: number;
  total: number;
}

export function buildHistogram(
  episodes: EpisodeScore[],
  metric: FilterMetric,
  bounds: { min: number; max: number },
  rangeMin: number,
  rangeMax: number,
  excluded: ReadonlySet<number>,
  binCount = 24,
  sourceFilter?: string | null,
): HistogramBin[] {
  const nBins = Math.max(1, Math.floor(binCount));
  const lo = bounds.min;
  const hi = bounds.max > bounds.min ? bounds.max : bounds.min + 1;
  const width = (hi - lo) / nBins;
  const bins: HistogramBin[] = Array.from({ length: nBins }, (_, i) => ({
    start: lo + i * width,
    end: lo + (i + 1) * width,
    keptCount: 0,
    droppedCount: 0,
    total: 0,
  }));
  for (const row of episodes) {
    if (excluded.has(row.episode_index)) continue;
    if (sourceFilter && row.source_tag !== sourceFilter) continue;
    const v = metricValue(row, metric);
    if (v === null) continue;
    const rawIdx = Math.floor((v - lo) / width);
    const idx = Math.min(nBins - 1, Math.max(0, rawIdx));
    const outside = v < rangeMin || v > rangeMax;
    if (outside) bins[idx].droppedCount += 1;
    else bins[idx].keptCount += 1;
    bins[idx].total += 1;
  }
  return bins;
}
