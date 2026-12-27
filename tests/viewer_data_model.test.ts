import { expect, test } from "bun:test";
import {
  buildNumericChartRow,
  clampEpisodeTime,
  episodeClock,
  episodeTimeForFrame,
  episodeTimeForMediaTime,
  extractFrameTimestamps,
  filterEpisodeRows,
  followerNeedsCorrection,
  frameForEpisodeTime,
  isAtEpisodeEnd,
  mediaTimeForEpisodeTime,
  numericFeatureSpecs,
  numericVector,
} from "../pipeline/server/viewer_ui/episode-data-model";
import {
  describeUnavailableColumns,
  missingRequiredColumns,
  selectExistingColumns,
} from "../pipeline/server/viewer_ui/parquet-data-model";
import { buildSignalChannels } from "../pipeline/server/viewer_ui/chart-model";

test("schema intersection drops optional language columns and keeps required errors distinct", () => {
  const requested = [
    "index",
    "timestamp",
    "action",
    "observation.state",
    "language_instruction",
    "language_persistent",
    "language_events",
  ];
  const available = [
    "index",
    "timestamp",
    "action",
    "observation.state",
    "observation.joint_velocity",
  ];
  const selection = selectExistingColumns(requested, available);
  expect(selection.columns).toEqual([
    "index",
    "timestamp",
    "action",
    "observation.state",
  ]);
  expect(selection.missing).toEqual([
    "language_instruction",
    "language_persistent",
    "language_events",
  ]);
  expect(missingRequiredColumns(["index", "timestamp"], selection.columns)).toEqual(
    [],
  );
  expect(missingRequiredColumns(["index", "timestamp"], ["index"])).toEqual([
    "timestamp",
  ]);
  expect(
    describeUnavailableColumns({
      source: "data/chunk-000/file-000.parquet",
      episodeId: 7,
      required: ["index", "timestamp"],
      available: ["index"],
    }),
  ).toContain("Episode 7");
});

test("numeric dtypes, typed arrays, nested names and unknown fields are normalized", () => {
  for (const dtype of [
    "float32",
    "float64",
    "int8",
    "int16",
    "int32",
    "int64",
    "uint8",
    "uint16",
    "uint32",
    "uint64",
    "bool",
  ]) {
    const specs = numericFeatureSpecs(
      { value: { dtype, shape: [1] } },
      [],
    );
    expect(specs).toHaveLength(1);
  }
  expect(numericVector(new Float32Array([1, NaN, 3]))).toEqual([1, null, 3]);
  expect(numericVector(new BigInt64Array([1n, 2n]))).toEqual([1, 2]);
  expect(numericVector([true, false, 2])).toEqual([1, 0, 2]);
  expect(numericVector(new DataView(new ArrayBuffer(8)))).toBeNull();

  const features = {
    action: { dtype: "float32", shape: [2], names: { motors: ["left", "right"] } },
    "observation.velocity": { dtype: "float64", shape: [2] },
    scalar: { dtype: "uint16", shape: [] },
  };
  const specs = numericFeatureSpecs(features, ["scalar"]);
  const row = buildNumericChartRow(
    {
      action: new Float64Array([0.5, 1.5]),
      "observation.velocity": new Float32Array([2, 3]),
      extra: 9,
      timestamp: 1.25,
    },
    specs,
    " | ",
    1.25,
  );
  expect(row).toEqual({
    timestamp: 1.25,
    "action | left": 0.5,
    "action | right": 1.5,
    "observation.velocity | 0": 2,
    "observation.velocity | 1": 3,
    extra: 9,
  });
  const channels = buildSignalChannels([[row!]]);
  expect(channels.flatMap((c) => c.series.map((s) => s.family))).toEqual(
    expect.arrayContaining(["position", "velocity", "feature:extra"]),
  );
});

test("technical ownership columns never become unknown signal charts", () => {
  const specs = numericFeatureSpecs(
    {
      "observation.state": { dtype: "float32", shape: [2] },
    },
    ["index", "episode_index", "task_index"],
  );
  const row = buildNumericChartRow(
    {
      timestamp: 1.5,
      index: 42,
      frame_index: 3,
      episode_index: 1,
      episode_chunk: 0,
      task_index: 2,
      "sensor.temperature": 36.5,
      "observation.state": new Float32Array([0.25, -0.5]),
    },
    specs,
    " | ",
    1.5,
    ["index", "episode_index", "task_index"],
  );
  expect(row).toEqual({
    timestamp: 1.5,
    "observation.state | 0": 0.25,
    "observation.state | 1": -0.5,
    "sensor.temperature": 36.5,
  });
});
test("v3 row selection rejects neighbor episodes and impossible ownership", () => {
  const shard = Array.from({ length: 8 }, (_, index) => ({
    index,
    episode_index: Math.floor(index / 3),
    timestamp: index / 50,
  }));
  const selected = filterEpisodeRows(shard, {
    fromIndex: 3,
    toIndex: 6,
    episodeId: 1,
    expectedLength: 3,
  });
  expect(selected.map((row) => row.index)).toEqual([3, 4, 5]);

  expect(() =>
    filterEpisodeRows(shard, {
      fromIndex: 3,
      toIndex: 6,
      episodeId: 1,
      expectedLength: 2,
    }),
  ).toThrow("行数不符");

  const episodeOnly = [
    { episode_index: 1, timestamp: 0 },
    { episode_index: 2, timestamp: 1 },
  ];
  expect(
    filterEpisodeRows(episodeOnly, {
      fromIndex: 0,
      toIndex: 1,
      episodeId: 1,
    }),
  ).toHaveLength(1);
  expect(() =>
    filterEpisodeRows([{ timestamp: 0 }], {
      fromIndex: 0,
      toIndex: 1,
      episodeId: 1,
    }),
  ).toThrow("无法证明行归属");
  expect(
    extractFrameTimestamps([
      { timestamp: 0.2 },
      { timestamp: 0 },
      { timestamp: "bad" },
    ]),
  ).toEqual([0, 0.2]);
});

test("episode clock caps seeks at the last frame and maps per-camera offsets", () => {
  const clock = episodeClock({
    length: 100,
    fps: 50,
    videoFrom: 2,
    videoTo: 4,
  });
  expect(clock.duration).toBe(2);
  expect(clock.lastFrameTime).toBeCloseTo(1.98);
  expect(clampEpisodeTime(99, clock)).toBeCloseTo(1.98);
  expect(frameForEpisodeTime(1.98, clock)).toBe(99);
  expect(episodeTimeForFrame(99, clock)).toBeCloseTo(1.98);

  const primary = { start: 2, end: 4 };
  const follower = { start: 20, end: 23 };
  expect(mediaTimeForEpisodeTime(primary, 1.98, clock)).toBeCloseTo(3.981);
  expect(mediaTimeForEpisodeTime(follower, 1.98, clock)).toBeCloseTo(21.981);
  expect(mediaTimeForEpisodeTime(follower, 50, clock)).toBeCloseTo(21.981);
  expect(
    mediaTimeForEpisodeTime(primary, 1.98, clock),
  ).toBeGreaterThan(3.98);
  expect(mediaTimeForEpisodeTime(primary, 1.98, clock)).toBeLessThan(4);
  expect(episodeTimeForMediaTime(primary, 3.98, clock)).toBeCloseTo(1.98);
  expect(isAtEpisodeEnd(primary, 3.98, clock)).toBe(true);
  expect(isAtEpisodeEnd(primary, 3.95, clock)).toBe(false);
  expect(followerNeedsCorrection(1.0, 1.1, 0.2)).toBe(false);
  expect(followerNeedsCorrection(1.0, 1.3, 0.2)).toBe(true);
});
