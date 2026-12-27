"""Schema-aware, episode-scoped data loading for the pinned Viewer."""

from __future__ import annotations

from pathlib import Path

DATA_MARKER = "// bodypipeline: schema-aware episode data v2"

IMPORTS = (
    'import { pick } from "@/utils/pick";\n'
    + DATA_MARKER
    + "\n"
    "import {\n"
    "  buildNumericChartRow,\n"
    "  episodeClock,\n"
    "  extractFrameTimestamps,\n"
    "  filterEpisodeRows,\n"
    "  finiteNumber,\n"
    "  isNumericDType,\n"
    "  numericFeatureSpecs,\n"
    '} from "@/utils/episode-data-model";\n'
    'import { describeParquetReadFailure } from "@/utils/parquet-data-model";\n'
)

HELPERS = '''function collectSeriesNames(rows: Record<string, number>[]): string[] {
  const keys = new Set<string>();
  for (const row of rows) {
    for (const key of Object.keys(row)) {
      if (key !== "timestamp") keys.add(key);
    }
  }
  return ["timestamp", ...keys];
}

function toPlainNested(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(toPlainNested);
  if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
    return Array.from(value as unknown as ArrayLike<unknown>, toPlainNested);
  }
  return value;
}

'''

EPISODE_LENGTHS_V21 = r'''function summarizeEpisodeLengths(
  allEpisodes: { index: number; length: number }[],
  fps: number,
): EpisodeLengthStats | null {
  if (allEpisodes.length === 0 || !Number.isFinite(fps) || fps <= 0) return null;
  const episodes = allEpisodes
    .filter((episode) => Number.isSafeInteger(episode.index) && episode.length > 0)
    .map((episode) => ({
      episodeIndex: episode.index,
      frames: episode.length,
      lengthSeconds: Math.round((episode.length / fps) * 100) / 100,
    }))
    .sort((left, right) => left.episodeIndex - right.episodeIndex);
  if (episodes.length === 0) return null;
  const lengths = episodes.map((episode) => episode.lengthSeconds);
  const sortedLengths = [...lengths].sort((left, right) => left - right);
  const sum = lengths.reduce((total, length) => total + length, 0);
  const mean = sum / lengths.length;
  const middle = Math.floor(sortedLengths.length / 2);
  const median = sortedLengths.length % 2 === 0
    ? (sortedLengths[middle - 1] + sortedLengths[middle]) / 2
    : sortedLengths[middle];
  const variance = lengths.reduce((total, length) => total + (length - mean) ** 2, 0) / lengths.length;
  const minimum = sortedLengths[0];
  const maximum = sortedLengths[sortedLengths.length - 1];
  const binCount = maximum === minimum ? 1 : Math.min(30, Math.ceil(Math.sqrt(lengths.length)));
  const binWidth = maximum === minimum ? 1 : (maximum - minimum) / binCount;
  const bins = Array.from({ length: binCount }, () => 0);
  for (const length of lengths) {
    const index = Math.min(binCount - 1, Math.floor((length - minimum) / binWidth));
    bins[index] += 1;
  }
  return {
    shortestEpisodes: [...episodes].sort((left, right) => left.lengthSeconds - right.lengthSeconds).slice(0, 5),
    longestEpisodes: [...episodes].sort((left, right) => right.lengthSeconds - left.lengthSeconds).slice(0, 5),
    allEpisodeLengths: episodes,
    meanEpisodeLength: Math.round(mean * 100) / 100,
    medianEpisodeLength: Math.round(median * 100) / 100,
    stdEpisodeLength: Math.round(Math.sqrt(variance) * 100) / 100,
    episodeLengthHistogram: bins.map((count, index) => {
      const start = minimum + index * binWidth;
      const end = maximum === minimum ? minimum : start + binWidth;
      return {
        binLabel: maximum === minimum
          ? `${minimum.toFixed(1)}s`
          : `${start.toFixed(1)}–${end.toFixed(1)}s`,
        count,
      };
    }),
  };
}

export async function loadAllEpisodeLengthsV21(
  repoId: string,
  version: string,
  fps: number,
): Promise<EpisodeLengthStats | null> {
  try {
    const url = buildVersionedUrl(repoId, version, "meta/episodes.jsonl");
    const response = await fetch(url, { cache: "no-store" });
    if (!response.ok) return null;
    const allEpisodes: { index: number; length: number }[] = [];
    for (const line of (await response.text()).split("\n")) {
      if (!line.trim()) continue;
      const row = JSON.parse(line) as {
        episode_index?: unknown;
        length?: unknown;
      };
      const index = Number(row.episode_index);
      const length = Number(row.length);
      if (!Number.isSafeInteger(index) || index < 0 || !Number.isFinite(length) || length <= 0) {
        continue;
      }
      allEpisodes.push({ index, length });
    }
    return summarizeEpisodeLengths(allEpisodes, fps);
  } catch {
    return null;
  }
}

export async function loadAllEpisodeLengths(
  repoId: string,
  version: string,
  fps: number,
  expectedEpisodes = Number.POSITIVE_INFINITY,
): Promise<EpisodeLengthStats | null> {
  if (version === "v3.0") {
    return loadAllEpisodeLengthsV3(repoId, version, fps, expectedEpisodes);
  }
  if (version === "v2.1") {
    return loadAllEpisodeLengthsV21(repoId, version, fps);
  }
  return null;
}
'''

V2 = r'''async function getEpisodeDataV2(
  repoId: string,
  version: string,
  info: DatasetMetadata,
  episodeId: number,
): Promise<EpisodeData> {
  const fps = Number.isFinite(info.fps) && info.fps > 0 ? info.fps : 30;
  const chunkSize = Math.max(1, info.chunks_size || 1000);
  const episode_chunk = Math.floor(episodeId / chunkSize);

  const datasetInfo: DatasetDisplayInfo = {
    repoId,
    total_frames: info.total_frames,
    total_episodes: info.total_episodes,
    fps,
    robot_type: null,
    codebase_version: version,
    total_tasks: 0,
    dataset_size_mb: 0,
    cameras: [],
  };

  const episodes =
    process.env.EPISODES === undefined
      ? Array.from({ length: datasetInfo.total_episodes }, (_, i) => i)
      : process.env.EPISODES.split(/\\s+/)
          .map((x) => parseInt(x.trim(), 10))
          .filter((x) => !isNaN(x));

  const videosInfo =
    info.video_path !== null
      ? Object.entries(info.features)
          .filter(([, value]) => value.dtype === "video")
          .map(([key, value]) => {
            const videoPath = formatStringWithVars(info.video_path!, {
              video_key: key,
              episode_chunk: episode_chunk
                .toString()
                .padStart(PADDING.CHUNK_INDEX, "0"),
              episode_index: episodeId
                .toString()
                .padStart(PADDING.EPISODE_INDEX, "0"),
            });
            return {
              filename: key,
              url: buildVersionedUrl(repoId, version, videoPath),
              isGrayscale: isGrayscaleShape(value.shape),
            };
          })
      : [];

  const excludedColumns = EXCLUDED_COLUMNS.V2 as readonly string[];
  const specs = numericFeatureSpecs(info.features, excludedColumns);
  const windowedFeatureKeys = Object.entries(info.features)
    .filter(([key, feature]) => isWindowedSeriesFeature(feature, key))
    .map(([key]) => key);
  const parquetUrl = buildVersionedUrl(
    repoId,
    version,
    formatStringWithVars(info.data_path, {
      episode_chunk: episode_chunk
        .toString()
        .padStart(PADDING.CHUNK_INDEX, "0"),
      episode_index: episodeId.toString().padStart(PADDING.EPISODE_INDEX, "0"),
    }),
  );

  let allData: Record<string, unknown>[] = [];
  let chartError: string | undefined;
  try {
    const arrayBuffer = await fetchParquetFile(parquetUrl);
    allData = await readParquetAsObjects(
      arrayBuffer,
      Array.from(
        new Set([
          "timestamp",
          "index",
          "episode_index",
          "episode_chunk",
          "frame_index",
          "task",
          "task_index",
          "language_instruction",
          "language_persistent",
          "language_events",
          ...specs.map((spec) => spec.key),
          ...windowedFeatureKeys,
        ]),
      ),
      {
        requiredColumns: ["timestamp"],
        source: parquetUrl,
        episodeId,
      },
    );
  } catch (error) {
    const raw = error instanceof Error ? error.message : String(error);
    chartError =
      raw.includes("Episode ") || raw.includes("Parquet 读取失败")
        ? raw
        : describeParquetReadFailure({ source: parquetUrl, episodeId, error });
  }

  const rawTimestamps = extractFrameTimestamps(allData);
  const baseTimestamp = rawTimestamps[0] ?? 0;
  const rows = allData.map((row, index) => {
    const raw = finiteNumber(row.timestamp);
    return {
      ...row,
      timestamp: raw !== null ? Math.max(0, raw - baseTimestamp) : index / fps,
    };
  });
  const frameTimestamps = extractFrameTimestamps(rows);
  const languageAtoms = extractLanguageAtoms(rows);
  const clock = episodeClock({ length: rows.length, fps });

  let task: string | undefined;
  if (rows.length > 0) {
    const firstRow = rows[0];
    const languageInstructions: string[] = [];
    if (typeof firstRow.language_instruction === "string") {
      languageInstructions.push(firstRow.language_instruction);
    }
    let instructionNum = 2;
    while (
      typeof firstRow[`language_instruction_${instructionNum}`] === "string"
    ) {
      languageInstructions.push(
        firstRow[`language_instruction_${instructionNum}`] as string,
      );
      instructionNum++;
    }
    if (languageInstructions.length > 0) {
      task = languageInstructions.join("\\n");
    }
  }

  if (!task && rows.length > 0 && typeof rows[0].task === "string") {
    task = rows[0].task;
  }

  if (!task && rows.length > 0) {
    try {
      const tasksUrl = buildVersionedUrl(repoId, version, "meta/tasks.jsonl");
      const tasksResponse = await fetch(tasksUrl, { cache: "no-store" });
      if (tasksResponse.ok) {
        const tasksData = (await tasksResponse.text())
          .split("\\n")
          .filter((line) => line.trim())
          .map((line) => JSON.parse(line));
        const taskIndexNum = finiteNumber(rows[0].task_index);
        if (tasksData.length > 0 && taskIndexNum !== null) {
          const taskData = tasksData.find(
            (entry: Record<string, unknown>) =>
              finiteNumber(entry.task_index) === taskIndexNum,
          );
          if (taskData?.task) task = String(taskData.task);
        }
      }
    } catch {
      // Optional task metadata.
    }
  }

  const chartData: Record<string, number>[] = [];
  for (let index = 0; index < rows.length; index += 1) {
    const timestamp = finiteNumber(rows[index].timestamp) ?? index / fps;
    const built = buildNumericChartRow(
      rows[index],
      specs,
      SERIES_NAME_DELIMITER,
      timestamp,
      excludedColumns,
    );
    if (built) chartData.push(built);
  }
  const sampledChartData = evenlySampleArray(chartData, MAX_EPISODE_POINTS);
  const windowed = buildWindowedGroups(rows, info, MAX_EPISODE_POINTS);
  const seriesNames = collectSeriesNames(sampledChartData);
  const chartGroups = processChartDataGroups(seriesNames, sampledChartData);
  const chartDataGroups = [
    ...chartGroups.map((group) =>
      sampledChartData.map((row) => {
        const grouped = groupRowBySuffix(pick(row, [...group, "timestamp"]));
        return {
          ...grouped,
          timestamp:
            typeof grouped.timestamp === "number" ? grouped.timestamp : 0,
        };
      }),
    ),
    ...windowed.groups,
  ];

  const ignoredColumns = Object.entries(info.features)
    .filter(
      ([key, value]) =>
        isNumericDType(value.dtype) &&
        value.shape.length > 1 &&
        !excludedColumns.includes(key) &&
        !windowed.successfulKeys.has(key),
    )
    .map(([key]) => key);

  return {
    datasetInfo,
    episodeId,
    videosInfo,
    chartDataGroups,
    flatChartData: sampledChartData,
    episodes,
    ignoredColumns,
    duration: clock.duration,
    lastFrameTime: clock.lastFrameTime,
    chartError,
    task,
    languageAtoms,
    frameTimestamps,
  };
}
'''

V3 = r'''async function getEpisodeDataV3(
  repoId: string,
  version: string,
  info: DatasetMetadata,
  episodeId: number,
): Promise<EpisodeData> {
  const fps = Number.isFinite(info.fps) && info.fps > 0 ? info.fps : 30;
  const datasetInfo: DatasetDisplayInfo = {
    repoId,
    total_frames: info.total_frames,
    total_episodes: info.total_episodes,
    fps,
    robot_type: null,
    codebase_version: version,
    total_tasks: 0,
    dataset_size_mb: 0,
    cameras: [],
  };
  const episodes = Array.from({ length: info.total_episodes }, (_, i) => i);
  const episodeMetadata = await loadEpisodeMetadataV3Simple(
    repoId,
    version,
    episodeId,
  );
  const videosInfo = extractVideoInfoV3WithSegmentation(
    repoId,
    version,
    info,
    episodeMetadata,
  );
  const mediaFrom = finiteNumber(episodeMetadata.video_from_timestamp) ?? 0;
  const mediaTo = finiteNumber(episodeMetadata.video_to_timestamp);
  const clock = episodeClock({
    length: episodeMetadata.length,
    fps,
    videoFrom: mediaFrom,
    videoTo: mediaTo ?? undefined,
  });

  let loaded: Awaited<ReturnType<typeof loadEpisodeDataV3>>;
  let chartError: string | undefined;
  try {
    loaded = await loadEpisodeDataV3(repoId, version, info, episodeMetadata);
  } catch (error) {
    chartError = error instanceof Error ? error.message : String(error);
    loaded = {
      chartDataGroups: [],
      flatChartData: [],
      ignoredColumns: [],
      task: episodeMetadata.tasks?.join("\\n"),
      languageAtoms: [],
      frameTimestamps: [],
    };
  }

  return {
    datasetInfo,
    episodeId,
    videosInfo,
    chartDataGroups: loaded.chartDataGroups,
    flatChartData: loaded.flatChartData,
    episodes,
    ignoredColumns: loaded.ignoredColumns,
    duration: clock.duration,
    lastFrameTime: clock.lastFrameTime,
    chartError,
    task: loaded.task,
    languageAtoms: loaded.languageAtoms,
    frameTimestamps: loaded.frameTimestamps,
  };
}
'''

LOAD_V3 = r'''async function loadEpisodeDataV3(
  repoId: string,
  version: string,
  info: DatasetMetadata,
  episodeMetadata: EpisodeMetadataV3,
): Promise<{
  chartDataGroups: ChartRow[][];
  flatChartData: Record<string, number>[];
  ignoredColumns: string[];
  task?: string;
  languageAtoms?: import("@/types/language.types").LanguageAtom[];
  frameTimestamps?: number[];
}> {
  const fps = Number.isFinite(info.fps) && info.fps > 0 ? info.fps : 30;
  const dataChunkIndex = bigIntToNumber(episodeMetadata.data_chunk_index, 0);
  const dataFileIndex = bigIntToNumber(episodeMetadata.data_file_index, 0);
  const dataPath = buildV3DataPath(dataChunkIndex, dataFileIndex);
  const dataUrl = buildVersionedUrl(repoId, version, dataPath);
  const episodeId = bigIntToNumber(episodeMetadata.episode_index, 0);
  const excludedColumns = EXCLUDED_COLUMNS.V3 as readonly string[];
  const specs = numericFeatureSpecs(info.features, excludedColumns);
  const windowedKeys = Object.entries(info.features)
    .filter(([key, feature]) => isWindowedSeriesFeature(feature, key))
    .map(([key]) => key);
  const requestedColumns = Array.from(
    new Set([
      "index",
      "timestamp",
      "episode_index",
      "task_index",
      "language_instruction",
      "language_instruction_2",
      "language_instruction_3",
      "language_persistent",
      "language_events",
      ...specs.map((spec) => spec.key),
      ...windowedKeys,
    ]),
  );

  const fromIndex = bigIntToNumber(episodeMetadata.dataset_from_index, 0);
  let toIndex = bigIntToNumber(episodeMetadata.dataset_to_index, fromIndex);
  const expectedLength =
    episodeMetadata.length > 0
      ? episodeMetadata.length
      : Math.max(0, toIndex - fromIndex);
  if (toIndex <= fromIndex && expectedLength > 0) {
    toIndex = fromIndex + expectedLength;
  }

  let selectedRows: Record<string, unknown>[] = [];
  try {
    const parquetFile = await fetchParquetFile(dataUrl);
    const preview = await readParquetAsObjects(parquetFile, ["index"], {
      rowStart: 0,
      rowEnd: 1,
      requiredColumns: ["timestamp"],
      source: dataPath,
      episodeId,
    });
    const fileStart = finiteNumber(preview[0]?.index);
    if (fileStart !== null) {
      const localFrom = Math.max(0, fromIndex - fileStart);
      const localTo = Math.max(localFrom, toIndex - fileStart);
      selectedRows = await readParquetAsObjects(
        parquetFile,
        requestedColumns,
        {
          rowStart: localFrom,
          rowEnd: localTo,
          requiredColumns: ["timestamp"],
          source: dataPath,
          episodeId,
        },
      );
    }
    if (selectedRows.length === 0) {
      selectedRows = await readParquetAsObjects(parquetFile, requestedColumns, {
        requiredColumns: ["timestamp"],
        source: dataPath,
        episodeId,
      });
    }
    const hasOwnershipColumns = selectedRows.some(
      (row) =>
        finiteNumber(row.index) !== null ||
        finiteNumber(row.episode_index) !== null,
    );
    if (hasOwnershipColumns) {
      selectedRows = filterEpisodeRows(selectedRows, {
        fromIndex,
        toIndex,
        episodeId,
        expectedLength: expectedLength > 0 ? expectedLength : undefined,
      });
    } else if (expectedLength > 0 && selectedRows.length !== expectedLength) {
      throw new Error(
        `Episode ${episodeId} 行数不符：期望 ${expectedLength}，实际 ${selectedRows.length}`,
      );
    }
  } catch (error) {
    const raw = error instanceof Error ? error.message : String(error);
    if (raw.includes("Episode ") || raw.includes("Parquet 读取失败")) {
      throw error;
    }
    throw new Error(
      describeParquetReadFailure({ source: dataPath, episodeId, error }),
    );
  }

  const rawTimestamps = extractFrameTimestamps(selectedRows);
  const baseTimestamp = rawTimestamps[0] ?? 0;
  const rows = selectedRows.map((row, index) => {
    const raw = finiteNumber(row.timestamp);
    return {
      ...row,
      timestamp: raw !== null ? Math.max(0, raw - baseTimestamp) : index / fps,
    };
  });
  const frameTimestamps = extractFrameTimestamps(rows);
  const episodeData = evenlySampleArray(rows, MAX_EPISODE_POINTS);

  if (episodeData.length === 0) {
    return {
      chartDataGroups: [],
      flatChartData: [],
      ignoredColumns: [],
      task: episodeMetadata.tasks?.join("\\n"),
      languageAtoms: extractLanguageAtoms(rows),
      frameTimestamps,
    };
  }

  const { chartDataGroups, flatChartData, ignoredColumns } =
    processEpisodeDataForCharts(episodeData, info);
  const windowed = buildWindowedGroups(rows, info, MAX_EPISODE_POINTS);

  let task: string | undefined;
  if (episodeMetadata.tasks && episodeMetadata.tasks.length > 0) {
    task = episodeMetadata.tasks.join("\\n");
  }
  if (!task) {
    const languageInstructions: string[] = [];
    const extractInstructions = (row: Record<string, unknown>) => {
      if (typeof row.language_instruction === "string") {
        languageInstructions.push(row.language_instruction);
      }
      let num = 2;
      while (typeof row[`language_instruction_${num}`] === "string") {
        languageInstructions.push(row[`language_instruction_${num}`] as string);
        num++;
      }
    };
    extractInstructions(episodeData[0]);
    if (languageInstructions.length === 0 && episodeData.length > 1) {
      for (const index of [
        Math.floor(episodeData.length / 2),
        episodeData.length - 1,
      ]) {
        extractInstructions(episodeData[index]);
        if (languageInstructions.length > 0) break;
      }
    }
    if (languageInstructions.length > 0) {
      task = languageInstructions.join("\\n");
    }
  }
  if (!task) {
    try {
      const tasksUrl = buildVersionedUrl(repoId, version, "meta/tasks.parquet");
      const tasksBuffer = await fetchParquetFile(tasksUrl);
      const tasksData = await readParquetAsObjects(tasksBuffer, []);
      const taskIndexNum = finiteNumber(episodeData[0].task_index);
      if (tasksData.length > 0 && taskIndexNum !== null) {
        const taskData = tasksData.find(
          (row) => finiteNumber(row.task_index) === taskIndexNum,
        );
        const rawTask = taskData?.__index_level_0__ ?? taskData?.task;
        task = typeof rawTask === "string" ? rawTask : undefined;
      }
    } catch {
      // Optional task metadata.
    }
  }

  return {
    chartDataGroups: [...chartDataGroups, ...windowed.groups],
    flatChartData,
    ignoredColumns: ignoredColumns.filter(
      (key) => !windowed.successfulKeys.has(key),
    ),
    task,
    languageAtoms: extractLanguageAtoms(rows),
    frameTimestamps,
  };
}
'''

PROCESS = r'''function processEpisodeDataForCharts(
  episodeData: Record<string, unknown>[],
  info: DatasetMetadata,
): {
  chartDataGroups: ChartRow[][];
  flatChartData: Record<string, number>[];
  ignoredColumns: string[];
} {
  const fps = Number.isFinite(info.fps) && info.fps > 0 ? info.fps : 30;
  const excludedColumns = EXCLUDED_COLUMNS.V3 as readonly string[];
  const specs = numericFeatureSpecs(info.features, excludedColumns);
  const chartData: Record<string, number>[] = [];
  for (let index = 0; index < episodeData.length; index += 1) {
    const row = episodeData[index] ?? {};
    const timestamp = finiteNumber(row.timestamp) ?? index / fps;
    const built = buildNumericChartRow(
      row,
      specs,
      SERIES_NAME_DELIMITER,
      timestamp,
      excludedColumns,
    );
    if (built) chartData.push(built);
  }

  const seriesNames = collectSeriesNames(chartData);
  const chartGroups = processChartDataGroups(seriesNames, chartData);
  const chartDataGroups = chartGroups.map((group) =>
    chartData.map((row) => {
      const grouped = groupRowBySuffix(pick(row, [...group, "timestamp"]));
      return {
        ...grouped,
        timestamp:
          typeof grouped.timestamp === "number" ? grouped.timestamp : 0,
      };
    }),
  );

  const ignoredColumns = [
    ...Object.entries(info.features)
      .filter(
        ([, value]) => isNumericDType(value.dtype) && value.shape.length > 2,
      )
      .map(([key]) => key),
    ...excludedColumns,
  ];

  return { chartDataGroups, flatChartData: chartData, ignoredColumns };
}
'''

WINDOWED = r'''function buildWindowedGroups(
  rows: Record<string, unknown>[],
  info: DatasetMetadata,
  maxPoints: number,
): {
  groups: WindowedChartRow[][];
  successfulKeys: Set<string>;
} {
  const groups: WindowedChartRow[][] = [];
  const successfulKeys = new Set<string>();
  for (const [key, feature] of Object.entries(info.features)) {
    if (!isWindowedSeriesFeature(feature, key)) continue;
    const normalized = rows.map((row) => ({
      ...row,
      [key]: toPlainNested(row[key]),
    }));
    const result = buildWindowedChartGroups(
      key,
      feature,
      normalized,
      maxPoints,
    );
    if (result.error) {
      console.warn(result.error);
      continue;
    }
    successfulKeys.add(key);
    groups.push(...result.groups);
  }
  return { groups, successfulKeys };
}
'''

PROGRESS = r'''async function loadEpisodeProgressGroup(
  repoId: string,
  version: string,
  episodeId: number,
): Promise<((episodeDuration: number) => ChartRow[]) | null> {
  let candidates: readonly string[] = PROGRESS_PARQUET_CANDIDATES;
  if (repoId.startsWith("bp/")) {
    try {
      const response = await fetch(
        `/api/preview-assets/${encodeURIComponent(repoId.slice(3))}`,
        { cache: "no-store" },
      );
      if (!response.ok) return null;
      const manifest = (await response.json()) as {
        progress_files?: unknown;
      };
      if (!Array.isArray(manifest.progress_files)) return null;
      const present = new Set(
        manifest.progress_files.filter(
          (name): name is string => typeof name === "string",
        ),
      );
      candidates = PROGRESS_PARQUET_CANDIDATES.filter((name) =>
        present.has(name),
      );
    } catch {
      // The optional progress overlay must not block the core episode.
      return null;
    }
  }
  for (const progressPath of candidates) {
    const progressUrl = buildVersionedUrl(repoId, version, progressPath);
    try {
      const progressBuffer = await fetchParquetFile(progressUrl);
      const progressRows = await readParquetAsObjects(progressBuffer, []);
      if (progressRows.length === 0) continue;

      const hasEpisodeIndex = progressRows.some(
        (row) => toFiniteNumber(row["episode_index"]) !== null,
      );
      const targetRows = hasEpisodeIndex
        ? progressRows.filter(
            (row) => toFiniteNumber(row["episode_index"]) === episodeId,
          )
        : progressRows;
      if (targetRows.length === 0) continue;

      const progressColumn = pickProgressColumn(targetRows);
      if (!progressColumn) continue;

      const orderedPoints: Array<{ order: number; progress: number }> = [];
      for (let i = 0; i < targetRows.length; i++) {
        const row = targetRows[i];
        const progressValue = toFiniteNumber(row[progressColumn]);
        if (progressValue === null) continue;

        const order =
          toFiniteNumber(row["index"]) ??
          toFiniteNumber(row["frame_index"]) ??
          i;
        orderedPoints.push({ order, progress: progressValue });
      }

      if (orderedPoints.length === 0) continue;
      orderedPoints.sort((a, b) => a.order - b.order);

      const sampledPoints = evenlySampleArray(
        orderedPoints,
        MAX_EPISODE_POINTS,
      );
      const progressKey = buildProgressSeriesKey(progressColumn);
      const denominator = Math.max(sampledPoints.length - 1, 1);

      return (episodeDuration: number) => {
        const duration = Math.max(episodeDuration, 0);
        return sampledPoints.map((point, idx) => ({
          timestamp:
            sampledPoints.length === 1 ? 0 : (idx / denominator) * duration,
          [progressKey]: point.progress,
        }));
      };
    } catch {
      // Optional file: ignore and try next candidate.
    }
  }

  return null;
}
'''

EPISODE_METADATA_ITERATOR = r'''async function* iterateEpisodeMetadataFilesV3(
  repoId: string,
  version: string,
  expectedEpisodes: number = Number.POSITIVE_INFINITY,
): AsyncGenerator<Record<string, unknown>[], void, unknown> {
  let chunkIndex = 0;
  let fileIndex = 0;
  const seenEpisodes = new Set<number>();
  if (Number.isFinite(expectedEpisodes) && expectedEpisodes <= 0) return;

  while (true) {
    const path = buildV3EpisodesMetadataPath(chunkIndex, fileIndex);
    const url = buildVersionedUrl(repoId, version, path);
    let rows: Record<string, unknown>[];
    try {
      const buf = await fetchParquetFile(url);
      rows = await readParquetAsObjects(buf, []);
    } catch {
      if (fileIndex === 0) return;
      chunkIndex++;
      fileIndex = 0;
      continue;
    }

    if (rows.length === 0) {
      if (fileIndex === 0) return;
      chunkIndex++;
      fileIndex = 0;
      continue;
    }

    yield rows;
    for (const row of rows) {
      const episode = toFiniteNumber(row["episode_index"]);
      if (
        episode !== null &&
        Number.isSafeInteger(episode) &&
        episode >= 0
      ) {
        seenEpisodes.add(episode);
      }
    }
    if (seenEpisodes.size >= expectedEpisodes) return;
    fileIndex++;
  }
}
'''


def _replace_function(
    text: str, signature: str, next_signature: str, body: str
) -> str:
    marker = "\n" + signature
    if text.count(marker) != 1:
        raise RuntimeError(f"Unexpected Viewer data anchor: {signature}")
    start = text.index(marker) + 1
    end = text.find("\n" + next_signature, start)
    if end < 0:
        raise RuntimeError(f"Unexpected Viewer data boundary: {next_signature}")
    return text[:start] + body + text[end + 1 :]


def patch_data_loading(cache: Path):
    source = cache / "source"
    path = source / "src/app/[org]/[dataset]/[episode]/fetch-data.ts"
    text = path.read_text()
    if DATA_MARKER not in text:
        anchor = 'import { pick } from "@/utils/pick";\n'
        if text.count(anchor) != 1:
            raise RuntimeError("Unexpected Viewer data imports")
        text = text.replace(anchor, IMPORTS, 1)
    type_anchor = "  duration: number;\n  task?: string;"
    if type_anchor in text:
        text = text.replace(
            type_anchor,
            "  duration: number;\n"
            "  lastFrameTime?: number;\n"
            "  chartError?: string;\n"
            "  task?: string;",
            1,
        )
    if "function v3ChartDuration(" in text:
        start = text.index("function v3ChartDuration(")
        end = text.index("function toFiniteNumber(", start)
        text = text[:start] + HELPERS + text[end:]
    elif "function collectSeriesNames(" not in text:
        anchor = "function toFiniteNumber("
        if text.count(anchor) != 1:
            raise RuntimeError("Unexpected Viewer data helper anchor")
        text = text.replace(anchor, HELPERS + anchor, 1)

    text = _replace_function(
        text,
        "function buildWindowedGroups(",
        "function collectSeriesNames(",
        WINDOWED,
    )
    text = _replace_function(
        text,
        "async function loadEpisodeProgressGroup(",
        "function buildSampledEpisodeSet(",
        PROGRESS,
    )
    iterator_signature = "async function* iterateEpisodeMetadataFilesV3("
    if "export " + iterator_signature in text:
        iterator_signature = "export " + iterator_signature
        iterator_body = "export " + EPISODE_METADATA_ITERATOR
    else:
        iterator_body = EPISODE_METADATA_ITERATOR
    text = _replace_function(
        text,
        iterator_signature,
        "async function loadEpisodeMetadataV3Simple(",
        iterator_body,
    )
    length_signature = (
        "export async function loadAllEpisodeLengthsV3(\n"
        "  repoId: string,\n"
        "  version: string,\n"
        "  fps: number,\n"
        "): Promise<EpisodeLengthStats | null> {"
    )
    length_replacement = (
        "export async function loadAllEpisodeLengthsV3(\n"
        "  repoId: string,\n"
        "  version: string,\n"
        "  fps: number,\n"
        "  expectedEpisodes: number = Number.POSITIVE_INFINITY,\n"
        "): Promise<EpisodeLengthStats | null> {"
    )
    if text.count(length_signature) != 1:
        raise RuntimeError("Unexpected Viewer episode length signature")
    text = text.replace(length_signature, length_replacement, 1)
    length_start = text.index(
        "    const allEpisodes: { index: number; length: number }[] = [];"
    )
    length_end = text.index(
        "\n    if (allEpisodes.length === 0) return null;", length_start
    )
    text = (
        text[:length_start]
        + "    const allEpisodes: { index: number; length: number }[] = [];\n"
        "    for await (const rows of iterateEpisodeMetadataFilesV3(\n"
        "      repoId,\n"
        "      version,\n"
        "      expectedEpisodes,\n"
        "    )) {\n"
        "      for (const row of rows) {\n"
        "        const parsed = parseEpisodeRowSimple(row);\n"
        "        allEpisodes.push({\n"
        "          index: parsed.episode_index,\n"
        "          length: parsed.length,\n"
        "        });\n"
        "      }\n"
        "    }"
        + text[length_end:]
    )
    replacements = (
        (
            "for await (const rows of iterateEpisodeMetadataFilesV3(repoId, version)) {\n"
            "      for (const row of rows) {\n"
            "        const epIdx = Number(row[\"episode_index\"] ?? 0);",
            "for await (const rows of iterateEpisodeMetadataFilesV3(\n"
            "      repoId,\n"
            "      version,\n"
            "      info.total_episodes,\n"
            "    )) {\n"
            "      for (const row of rows) {\n"
            "        const epIdx = Number(row[\"episode_index\"] ?? 0);",
        ),
        (
            "for await (const rows of iterateEpisodeMetadataFilesV3(repoId, version)) {\n"
            "      for (const row of rows) {\n"
            "        const parsed = parseEpisodeRowSimple(row);",
            "for await (const rows of iterateEpisodeMetadataFilesV3(\n"
            "      repoId,\n"
            "      version,\n"
            "      info.total_episodes,\n"
            "    )) {\n"
            "      for (const row of rows) {\n"
            "        const parsed = parseEpisodeRowSimple(row);",
        ),
    )
    for before, after in replacements:
        if text.count(before) != 1:
            raise RuntimeError("Unexpected Viewer episode metadata call site")
        text = text.replace(before, after, 1)
    length_anchor = "export async function loadAllEpisodeFrameInfo("
    if "export async function loadAllEpisodeLengthsV21(" not in text:
        if text.count(length_anchor) != 1:
            raise RuntimeError("Unexpected Viewer episode length insertion point")
        text = text.replace(length_anchor, EPISODE_LENGTHS_V21 + "\n\n" + length_anchor, 1)
    actions = source / "src/app/[org]/[dataset]/[episode]/actions.ts"
    if actions.is_file():
        action_text = actions.read_text()
        action_text = action_text.replace(
            "loadAllEpisodeLengthsV3(repoId, version, info.fps)",
            "loadAllEpisodeLengthsV3(repoId, version, info.fps, info.total_episodes)",
        )
        action_text = action_text.replace("loadAllEpisodeLengthsV3,", "loadAllEpisodeLengths,")
        action_text = action_text.replace(
            "  if (version !== \"v3.0\") return null;\n"
            "  return loadAllEpisodeLengthsV3(repoId, version, info.fps, info.total_episodes);",
            "  return loadAllEpisodeLengths(repoId, version, info.fps, info.total_episodes);",
        )
        actions.write_text(action_text)
    episode_viewer = source / "src/app/[org]/[dataset]/[episode]/episode-viewer.tsx"
    if episode_viewer.is_file():
        viewer_text = episode_viewer.read_text()
        viewer_text = viewer_text.replace("loadAllEpisodeLengthsV3,", "loadAllEpisodeLengths,")
        viewer_text = viewer_text.replace(
            "        .then(({ version, info }) => {\n"
            "          if (version !== \"v3.0\") return null;\n"
            "          return loadAllEpisodeLengthsV3(repoId, version, info.fps);\n"
            "        })",
            "        .then(({ version, info }) =>\n"
            "          loadAllEpisodeLengths(repoId, version, info.fps, info.total_episodes),\n"
            "        )",
        )
        episode_viewer.write_text(viewer_text)
    text = _replace_function(
        text,
        "async function getEpisodeDataV2(",
        "async function getEpisodeDataV3(",
        V2,
    )
    text = _replace_function(
        text,
        "async function getEpisodeDataV3(",
        "async function loadEpisodeDataV3(",
        V3,
    )
    text = _replace_function(
        text,
        "async function loadEpisodeDataV3(",
        "export function extractLanguageAtoms(",
        LOAD_V3,
    )
    text = _replace_function(
        text,
        "function processEpisodeDataForCharts(",
        "function extractVideoInfoV3WithSegmentation(",
        PROCESS,
    )
    path.write_text(text)
