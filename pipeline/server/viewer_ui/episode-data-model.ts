/**
 * Viewer data and episode-clock rules shared by the built-in Visualizer and
 * unit tests. These helpers are independent of robot vendors, joint counts,
 * React state, and DOM events.
 */

export type FeatureLike = {
  dtype?: unknown;
  shape?: unknown;
  names?: unknown;
  component_names?: unknown;
};

export type NumericFeatureSpec = {
  key: string;
  isVector: boolean;
  names: string[];
};

export type EpisodeRowBounds = {
  fromIndex: number;
  toIndex: number;
  episodeId: number;
  expectedLength?: number;
};

export type EpisodeClock = {
  fps: number;
  frameCount: number;
  duration: number;
  lastFrameTime: number;
};

export type CameraTiming = {
  start: number;
  end: number;
};

const NUMERIC_DTYPES = new Set([
  "float16",
  "float32",
  "float64",
  "float",
  "double",
  "int8",
  "int16",
  "int32",
  "int64",
  "uint8",
  "uint16",
  "uint32",
  "uint64",
  "bool",
  "boolean",
]);

const TECHNICAL_COLUMNS = new Set([
  "timestamp",
  "index",
  "frame_index",
  "episode_index",
  "episode_chunk",
  "task_index",
  "next.reward",
  "next.done",
  "next.truncated",
  "subtask_index",
]);

export function isNumericDType(dtype: unknown): boolean {
  return typeof dtype === "string" && NUMERIC_DTYPES.has(dtype.toLowerCase());
}

export function finiteNumber(value: unknown): number | null {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "bigint") {
    const converted = Number(value);
    return Number.isFinite(converted) ? converted : null;
  }
  return null;
}

export function finiteInteger(value: unknown): number | null {
  const number = finiteNumber(value);
  return number !== null && Number.isSafeInteger(number) ? number : null;
}

export function isVectorLike(value: unknown): value is ArrayLike<unknown> {
  if (Array.isArray(value)) return true;
  if (!ArrayBuffer.isView(value)) return false;
  return !(value instanceof DataView);
}

export function numericValue(value: unknown): number | null {
  if (typeof value === "boolean") return value ? 1 : 0;
  return finiteNumber(value);
}

/**
 * Convert a scalar/vector cell to numbers. Invalid vector positions stay
 * `null` so a channel is not fabricated from another index.
 */
export function numericVector(value: unknown): Array<number | null> | null {
  if (!isVectorLike(value)) return null;
  const result: Array<number | null> = new Array(value.length);
  for (let index = 0; index < value.length; index += 1) {
    result[index] = numericValue(value[index]);
  }
  return result;
}

function flattenStringNames(value: unknown, output: string[]): void {
  if (typeof value === "string") {
    output.push(value);
    return;
  }
  if (isVectorLike(value)) {
    for (let index = 0; index < value.length; index += 1) {
      flattenStringNames(value[index], output);
    }
    return;
  }
  if (value && typeof value === "object") {
    for (const nested of Object.values(value as Record<string, unknown>)) {
      flattenStringNames(nested, output);
    }
  }
}

export function featureNames(feature: FeatureLike): string[] {
  const fromNames: string[] = [];
  flattenStringNames(feature.names, fromNames);
  if (fromNames.length > 0) return fromNames;
  const fromComponents: string[] = [];
  flattenStringNames(feature.component_names, fromComponents);
  return fromComponents;
}

export function numericFeatureSpecs(
  features: Record<string, FeatureLike>,
  excluded: readonly string[],
): NumericFeatureSpec[] {
  const excludedSet = new Set(excluded);
  const specs: NumericFeatureSpec[] = [];
  for (const [key, feature] of Object.entries(features)) {
    if (excludedSet.has(key) || !isNumericDType(feature?.dtype)) continue;
    const shape = Array.isArray(feature.shape)
      ? feature.shape.filter((value): value is number => typeof value === "number")
      : [];
    const isVector = shape.length === 1 && shape[0] > 0;
    if (shape.length > 1) continue;
    specs.push({ key, isVector, names: featureNames(feature) });
  }
  return specs;
}

export function seriesKey(
  featureKey: string,
  component: string,
  delimiter: string,
): string {
  return `${featureKey}${delimiter}${component}`;
}

export function buildNumericChartRow(
  row: Record<string, unknown>,
  specs: readonly NumericFeatureSpec[],
  delimiter: string,
  timestamp: number | null,
  excluded: readonly string[] = [],
): Record<string, number> | null {
  const output: Record<string, number> = {};
  const known = new Set<string>();
  const excludedSet = new Set(excluded);
  if (timestamp !== null && Number.isFinite(timestamp)) {
    output.timestamp = timestamp;
  }
  for (const spec of specs) {
    known.add(spec.key);
    const raw = row[spec.key];
    if (raw === undefined || raw === null) continue;
    if (spec.isVector || isVectorLike(raw)) {
      const values = numericVector(raw);
      if (!values) continue;
      for (let index = 0; index < values.length; index += 1) {
        const value = values[index];
        if (value === null) continue;
        const component = spec.names[index] ?? String(index);
        output[seriesKey(spec.key, component, delimiter)] = value;
      }
      continue;
    }
    const value = numericValue(raw);
    if (value !== null) output[spec.key] = value;
  }
  // Preserve numeric fields that are present in the file but absent from
  // info.json, under their own unknown feature family rather than dropping.
  for (const [key, raw] of Object.entries(row)) {
    if (
      known.has(key) ||
      excludedSet.has(key) ||
      TECHNICAL_COLUMNS.has(key)
    )
      continue;
    if (raw === undefined || raw === null) continue;
    if (isVectorLike(raw)) {
      const values = numericVector(raw);
      if (!values) continue;
      values.forEach((value, index) => {
        if (value !== null) {
          output[seriesKey(key, String(index), delimiter)] = value;
        }
      });
      continue;
    }
    const value = numericValue(raw);
    if (value !== null) output[key] = value;
  }
  return output.timestamp === undefined ? null : output;
}

export function extractFrameTimestamps(
  rows: readonly Record<string, unknown>[],
): number[] {
  return rows
    .map((row) => finiteNumber(row.timestamp))
    .filter((value): value is number => value !== null)
    .sort((a, b) => a - b);
}

/**
 * Select only rows proven to belong to one episode. A failed row-range read
 * must never treat a shared shard as the requested episode.
 */
export function filterEpisodeRows(
  rows: readonly Record<string, unknown>[],
  bounds: EpisodeRowBounds,
): Record<string, unknown>[] {
  const from = finiteInteger(bounds.fromIndex);
  const to = finiteInteger(bounds.toIndex);
  const episode = finiteInteger(bounds.episodeId);
  if (from === null || to === null || episode === null || to <= from) {
    throw new Error(
      `Episode ${bounds.episodeId} 的索引范围无效：[${bounds.fromIndex}, ${bounds.toIndex})`,
    );
  }
  const hasIndex = rows.some((row) => finiteInteger(row.index) !== null);
  let selected: Record<string, unknown>[];
  if (hasIndex) {
    selected = rows.filter((row) => {
      const value = finiteInteger(row.index);
      return value !== null && value >= from && value < to;
    });
  } else {
    const hasEpisode = rows.some(
      (row) => finiteInteger(row.episode_index) !== null,
    );
    if (!hasEpisode) {
      throw new Error(
        `Episode ${episode} 缺少 index 或 episode_index，无法证明行归属`,
      );
    }
    selected = rows.filter(
      (row) => finiteInteger(row.episode_index) === episode,
    );
  }
  if (
    bounds.expectedLength !== undefined &&
    bounds.expectedLength > 0 &&
    selected.length !== bounds.expectedLength
  ) {
    throw new Error(
      `Episode ${episode} 行数不符：期望 ${bounds.expectedLength}，实际 ${selected.length}`,
    );
  }
  return selected;
}

export function episodeClock(input: {
  length?: number | bigint;
  fps?: number;
  videoFrom?: number;
  videoTo?: number;
}): EpisodeClock {
  const fps =
    typeof input.fps === "number" && Number.isFinite(input.fps) && input.fps > 0
      ? input.fps
      : 30;
  const mediaSpan = Math.max(
    0,
    (finiteNumber(input.videoTo) ?? 0) - (finiteNumber(input.videoFrom) ?? 0),
  );
  const length = finiteInteger(input.length) ?? 0;
  const duration =
    length > 0
      ? length / fps
      : mediaSpan > 0
        ? mediaSpan
        : Math.max(0, length / fps);
  const frameCount =
    length > 0
      ? length
      : Math.max(1, Math.round(duration * fps));
  const lastByFrames = Math.max(0, (frameCount - 1) / fps);
  const lastByMedia =
    mediaSpan > 0 ? Math.max(0, mediaSpan - 1 / fps) : lastByFrames;
  const lastFrameTime = Math.min(lastByFrames, lastByMedia);
  return { fps, frameCount, duration, lastFrameTime };
}

export function clampEpisodeTime(time: number, clock: EpisodeClock): number {
  if (!Number.isFinite(time)) return 0;
  return Math.max(0, Math.min(clock.lastFrameTime, time));
}

export function frameForEpisodeTime(
  time: number,
  clock: EpisodeClock,
): number {
  const clamped = clampEpisodeTime(time, clock);
  return Math.max(
    0,
    Math.min(clock.frameCount - 1, Math.round(clamped * clock.fps)),
  );
}

export function episodeTimeForFrame(
  frame: number,
  clock: EpisodeClock,
): number {
  const clampedFrame = Math.max(
    0,
    Math.min(clock.frameCount - 1, Math.round(frame)),
  );
  return Math.min(clock.lastFrameTime, clampedFrame / clock.fps);
}

export function mediaTimeForEpisodeTime(
  camera: CameraTiming,
  time: number,
  clock: EpisodeClock,
): number {
  const start = Number.isFinite(camera.start) ? camera.start : 0;
  const end = Number.isFinite(camera.end) ? camera.end : start + clock.duration;
  const relative = clampEpisodeTime(time, clock);
  // Browser media clocks round seeks to sub-frame precision. Seeking exactly
  // to a frame's PTS can present the previous frame; a sub-millisecond guard
  // keeps the requested frame while never reaching the next segment.
  const guard = Math.min(0.001, 0.05 / clock.fps);
  const lastMedia = Math.max(start, end - 1e-4);
  return Math.max(start, Math.min(lastMedia, start + relative + guard));
}

export function episodeTimeForMediaTime(
  camera: CameraTiming,
  mediaTime: number,
  clock: EpisodeClock,
): number {
  const start = Number.isFinite(camera.start) ? camera.start : 0;
  return clampEpisodeTime(mediaTime - start, clock);
}

export function isAtEpisodeEnd(
  camera: CameraTiming,
  mediaTime: number,
  clock: EpisodeClock,
  tolerance = 0.5 / clock.fps,
): boolean {
  const start = Number.isFinite(camera.start) ? camera.start : 0;
  return mediaTime >= start + clock.lastFrameTime - tolerance;
}

export function followerNeedsCorrection(
  primaryEpisodeTime: number,
  followerEpisodeTime: number,
  tolerance: number,
): boolean {
  return Math.abs(primaryEpisodeTime - followerEpisodeTime) > tolerance;
}

export function frameIndexForPresentedTime(
  presentedEpisodeTime: number,
  clock: EpisodeClock,
): number {
  return Math.max(
    0,
    Math.min(
      clock.frameCount - 1,
      Math.floor(presentedEpisodeTime * clock.fps + 1e-6),
    ),
  );
}
