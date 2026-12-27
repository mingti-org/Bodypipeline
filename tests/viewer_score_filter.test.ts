import { expect, test } from "bun:test";
import type { EpisodeScore } from "../pipeline/server/viewer_ui/episode-scores";
import {
  availableSources,
  buildHistogram,
  metricBounds,
  metricStats,
  outsideMetricRange,
  outsideScoreRange,
  scoreValue,
  SCORE_METRICS,
  UNIVERSAL_QC_METRICS,
} from "../pipeline/server/viewer_ui/episode-score-filter-model";

function episode(
  id: number,
  score: number | null,
  extra: Partial<EpisodeScore> = {},
): EpisodeScore {
  return {
    episode_index: id,
    status: score === null ? "UNSCORABLE" : "SCORED",
    overall_score: score,
    smoothness: score,
    coverage: score,
    consistency: score,
    length_score: score,
    is_outlier: false,
    reasons: [],
    ...extra,
  };
}

const excluded = new Set<number>();

test("flag targets are outside the retained range; both endpoints are retained", () => {
  const rows = [
    episode(0, 0),
    episode(1, 59.9),
    episode(2, 60),
    episode(3, 80),
    episode(4, 80.1),
    episode(5, 100),
  ];
  expect(outsideScoreRange(rows, "overall_score", 60, 80, excluded)).toEqual([
    0, 1, 4, 5,
  ]);
  expect(outsideScoreRange(rows, "overall_score", 0, 100, excluded)).toEqual(
    [],
  );
  expect(outsideScoreRange(rows, "overall_score", 60, 60, excluded)).toEqual([
    0, 1, 3, 4, 5,
  ]);
});

test("invalid or reversed ranges produce no bulk flag targets", () => {
  for (const [min, max] of [
    [-1, 100],
    [0, 101],
    [80, 60],
    [NaN, 100],
    [0, Infinity],
    [-Infinity, 100],
  ]) {
    expect(
      outsideScoreRange([episode(0, 70)], "overall_score", min, max, excluded),
    ).toEqual([]);
  }
});

test("missing, nonfinite and unscorable scores are excluded rather than treated as zero", () => {
  const rows = [
    episode(0, 0),
    episode(1, null),
    episode(2, NaN),
    episode(3, Infinity),
    episode(4, 80, { status: "UNSCORABLE" }),
    episode(5, 80, { overall_score: null }),
  ];
  expect(outsideScoreRange(rows, "overall_score", 60, 100, excluded)).toEqual([
    0,
  ]);
  for (const row of rows.slice(1))
    expect(scoreValue(row, "overall_score")).toBeNull();
});

test("each subscore is independent; unassessed consistency is skipped", () => {
  const rows = [
    episode(0, 90, { smoothness: 20, consistency: null }),
    episode(1, 50, { smoothness: 95, consistency: 0 }),
  ];
  expect(outsideScoreRange(rows, "overall_score", 80, 100, excluded)).toEqual([
    1,
  ]);
  expect(outsideScoreRange(rows, "smoothness", 80, 100, excluded)).toEqual([0]);
  expect(outsideScoreRange(rows, "consistency", 1, 100, excluded)).toEqual([1]);
  for (const [metric] of SCORE_METRICS) {
    expect(
      outsideScoreRange([episode(2, 10)], metric, 20, 100, excluded),
    ).toEqual([2]);
  }
});

test("batch targets cover the full dataset, exclude recycle entries, sort IDs and leave input unchanged", () => {
  const rows = Array.from({ length: 150 }, (_, id) =>
    episode(id, id < 140 ? 95 : 10),
  ).reverse();
  const original = structuredClone(rows);
  const recycle = new Set([141, 145, 149]);
  expect(outsideScoreRange(rows, "overall_score", 20, 100, recycle)).toEqual([
    140, 142, 143, 144, 146, 147, 148,
  ]);
  expect(rows).toEqual(original);
  expect([...recycle]).toEqual([141, 145, 149]);
  expect(outsideScoreRange([], "overall_score", 20, 100, recycle)).toEqual([]);
});

test("universal QC metrics compute bounds, histogram, stats, and source-scoped threshold filtering", () => {
  const rows = [
    episode(0, 80, {
      source_tag: "collector_A",
      duration_s: 15.0,
      reused_output_frames: 0,
      fingerprint_zscore: 0.6,
      key_jitter_peak: 0.012,
    }),
    episode(1, 85, {
      source_tag: "collector_A",
      duration_s: 38.0,
      reused_output_frames: 2,
      fingerprint_zscore: 0.9,
      key_jitter_peak: 0.015,
    }),
    episode(2, 70, {
      source_tag: "collector_B",
      duration_s: 62.0,
      reused_output_frames: 45,
      fingerprint_zscore: 3.4,
      key_jitter_peak: 0.052,
    }),
  ];

  expect(UNIVERSAL_QC_METRICS.length).toBeGreaterThanOrEqual(9);
  expect(availableSources(rows)).toEqual(["collector_A", "collector_B"]);

  const durBounds = metricBounds(rows, "duration_s", excluded);
  expect(durBounds.min).toBe(15.0);
  expect(durBounds.max).toBe(62.0);
  expect(durBounds.count).toBe(3);

  const stats = metricStats(rows, "duration_s", excluded);
  expect(stats?.median).toBe(38.0);

  // Filter duration outside [20, 55] -> flags ep 0 and ep 2
  expect(outsideMetricRange(rows, "duration_s", 20, 55, excluded)).toEqual([
    0, 2,
  ]);
  // Filter scoped to collector_B only -> flags ep 2 only
  expect(
    outsideMetricRange(rows, "duration_s", 20, 55, excluded, "collector_B"),
  ).toEqual([2]);
  // Filter reused_output_frames <= 10 -> flags ep 2
  expect(
    outsideMetricRange(rows, "reused_output_frames", 0, 10, excluded),
  ).toEqual([2]);
  // Filter key_jitter_peak <= 0.03 -> flags ep 2
  expect(
    outsideMetricRange(rows, "key_jitter_peak", 0, 0.03, excluded),
  ).toEqual([2]);

  const bins = buildHistogram(rows, "duration_s", durBounds, 20, 55, excluded, 6);
  expect(bins.reduce((s, b) => s + b.keptCount, 0)).toBe(1);
  expect(bins.reduce((s, b) => s + b.droppedCount, 0)).toBe(2);
});

test("camera_reused_frames and camera_max_sensor_skew_ms filter per-sensor metrics accurately", () => {
  const rows = [
    episode(0, 72, {
      reused_output_frames: 0,
      camera_reused_frames: 1,
      camera_max_sensor_skew_ms: 15.2,
      arm_max_sensor_skew_ms: 68.0,
      p95_sensor_skew_ms: 12.1,
    }),
    episode(1, 70, {
      reused_output_frames: 0,
      camera_reused_frames: 17,
      camera_max_sensor_skew_ms: 33.4,
      arm_max_sensor_skew_ms: 45.0,
      p95_sensor_skew_ms: 9.2,
    }),
    episode(2, 68, {
      reused_output_frames: 4,
      camera_reused_frames: 6,
      camera_max_sensor_skew_ms: 82.5,
      arm_max_sensor_skew_ms: 145.0,
      p95_sensor_skew_ms: 42.0,
    }),
  ];

  expect(
    outsideMetricRange(rows, "camera_reused_frames", 0, 10, excluded),
  ).toEqual([1]);
  expect(
    outsideMetricRange(rows, "camera_max_sensor_skew_ms", 0, 50, excluded),
  ).toEqual([2]);
  expect(
    outsideMetricRange(rows, "p95_sensor_skew_ms", 0, 35, excluded),
  ).toEqual([2]);
  expect(
    outsideMetricRange(rows, "arm_max_sensor_skew_ms", 0, 120, excluded),
  ).toEqual([2]);
});
