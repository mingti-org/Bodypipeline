import {
  asyncBufferFromUrl,
  cachedAsyncBuffer,
  parquetMetadataAsync,
  parquetRead,
  parquetReadObjects,
  parquetSchema,
  type AsyncBuffer,
  type FileMetaData,
} from "hyparquet";
import { authHeaders } from "./auth";
import { decompress as zstdDecompress } from "./fzstd.mjs";
import {
  describeUnavailableColumns,
  missingRequiredColumns,
  selectExistingColumns,
} from "./parquet-data-model";

export interface DatasetMetadata {
  codebase_version: string;
  robot_type: string;
  total_episodes: number;
  total_frames: number;
  total_tasks: number;
  total_videos: number;
  total_chunks: number;
  chunks_size: number;
  fps: number;
  splits: Record<string, string>;
  data_path: string;
  video_path: string;
  bodypipeline_revision?: string;
  features: Record<
    string,
    {
      dtype: string;
      shape: number[];
      names: string[] | Record<string, unknown> | null;
      info?: Record<string, unknown>;
      sampling_rate_hz?: number;
      sample_offsets_seconds?: number[];
      window_anchor?: string;
      component_names?: string[];
    }
  >;
}

export async function fetchJson<T>(url: string): Promise<T> {
  const res = await fetch(url, {
    cache: "no-store",
    headers: authHeaders(),
  });
  if (!res.ok) {
    throw new Error(
      `Failed to fetch JSON ${url}: ${res.status} ${res.statusText}`,
    );
  }
  return res.json() as Promise<T>;
}

export function formatStringWithVars(
  format: string,
  vars: Record<string, string | number>,
): string {
  return format.replace(/{(\w+)(?::\d+d)?}/g, (_, key) => String(vars[key]));
}

type ParquetFile = ArrayBuffer | AsyncBuffer;

type ReadOptions = {
  rowStart?: number;
  rowEnd?: number;
  requiredColumns?: string[];
  source?: string;
  episodeId?: number | string;
};

type ParquetLayout = {
  file: AsyncBuffer;
  metadata: FileMetaData;
  columns: string[];
};

const MAX_PARQUET_CACHE_ENTRIES = 24;
const parquetFileCache = new Map<string, AsyncBuffer>();
const parquetLayoutCache = new WeakMap<object, Promise<ParquetLayout>>();

const compressors = {
  ZSTD: (input: Uint8Array, outputLength: number): Uint8Array => {
    const exact = zstdDecompress(input);
    if (exact.length === outputLength) return exact;
    return zstdDecompress(input, new Uint8Array(outputLength));
  },
};

function asAsyncBuffer(fileBuffer: ParquetFile): AsyncBuffer {
  if (fileBuffer instanceof ArrayBuffer) {
    return {
      byteLength: fileBuffer.byteLength,
      slice: (start: number, end?: number) =>
        Promise.resolve(fileBuffer.slice(start, end)),
    };
  }
  return fileBuffer;
}

async function parquetLayout(fileBuffer: ParquetFile): Promise<ParquetLayout> {
  const cacheKey =
    typeof fileBuffer === "object" && fileBuffer !== null ? fileBuffer : null;
  if (cacheKey) {
    const cached = parquetLayoutCache.get(cacheKey);
    if (cached) return cached;
  }
  const file = asAsyncBuffer(fileBuffer);
  const promise = (async () => {
    const metadata = await parquetMetadataAsync(file);
    return {
      file,
      metadata,
      columns: parquetSchema(metadata).children.map(
        (child) => child.element.name,
      ),
    };
  })();
  if (cacheKey) parquetLayoutCache.set(cacheKey, promise);
  try {
    return await promise;
  } catch (error) {
    if (cacheKey) parquetLayoutCache.delete(cacheKey);
    throw error;
  }
}

async function preparedRead(
  fileBuffer: ParquetFile,
  requested: string[],
  options?: ReadOptions,
) {
  const layout = await parquetLayout(fileBuffer);
  const required = options?.requiredColumns ?? [];
  if (required.length > 0 && missingRequiredColumns(required, layout.columns).length > 0) {
    throw new Error(
      describeUnavailableColumns({
        source: options?.source,
        episodeId: options?.episodeId,
        required,
        available: layout.columns,
      }) ?? "缺少必要列",
    );
  }
  if (requested.length === 0) {
    return {
      file: layout.file,
      metadata: layout.metadata,
      columns: undefined,
    };
  }
  const selection = selectExistingColumns(requested, layout.columns);
  return {
    file: layout.file,
    metadata: layout.metadata,
    columns: selection.columns,
  };
}

export async function fetchParquetFile(url: string): Promise<ParquetFile> {
  const cached = parquetFileCache.get(url);
  if (cached) {
    parquetFileCache.delete(url);
    parquetFileCache.set(url, cached);
    return cached;
  }

  const file = await asyncBufferFromUrl({
    url,
    requestInit: { cache: "no-store", headers: authHeaders() },
  });
  const wrapped = cachedAsyncBuffer(file);
  parquetFileCache.set(url, wrapped);
  while (parquetFileCache.size > MAX_PARQUET_CACHE_ENTRIES) {
    const oldest = parquetFileCache.keys().next().value;
    if (oldest === undefined) break;
    parquetFileCache.delete(oldest);
  }
  return wrapped;
}

// Read specific columns from the Parquet file
export async function readParquetColumn(
  fileBuffer: ParquetFile,
  columns: string[],
  options?: ReadOptions,
): Promise<unknown[][]> {
  const prepared = await preparedRead(fileBuffer, columns, options);
  return new Promise((resolve, reject) => {
    let settled = false;
    const fail = (error: unknown) => {
      if (settled) return;
      settled = true;
      reject(error);
    };
    parquetRead({
      file: prepared.file,
      metadata: prepared.metadata,
      columns: prepared.columns,
      rowStart: options?.rowStart,
      rowEnd: options?.rowEnd,
      compressors,
      onComplete: (data: unknown[][]) => {
        if (settled) return;
        settled = true;
        resolve(data);
      },
    }).catch(fail);
  });
}

export async function readParquetAsObjects(
  fileBuffer: ParquetFile,
  columns: string[] = [],
  options?: ReadOptions,
): Promise<Record<string, unknown>[]> {
  const prepared = await preparedRead(fileBuffer, columns, options);
  return (await parquetReadObjects({
    file: prepared.file,
    metadata: prepared.metadata,
    columns: prepared.columns,
    rowStart: options?.rowStart,
    rowEnd: options?.rowEnd,
    compressors,
  })) as Record<string, unknown>[];
}

// Convert a 2D array to a CSV string
export function arrayToCSV(data: (number | string)[][]): string {
  return data.map((row) => row.join(",")).join("\n");
}

type ColumnInfo = { key: string; value: string[] };

export function getRows(currentFrameData: unknown[], columns: ColumnInfo[]) {
  if (!currentFrameData || currentFrameData.length === 0) {
    return [];
  }

  const rows: Array<Array<{ isNull: true } | unknown>> = [];
  const nRows = Math.max(...columns.map((column) => column.value.length));
  let rowIndex = 0;

  while (rowIndex < nRows) {
    const row: Array<{ isNull: true } | unknown> = [];
    const nullCell = { isNull: true };
    let idx = rowIndex;

    for (const column of columns) {
      const nColumn = column.value.length;
      row.push(rowIndex < nColumn ? currentFrameData[idx] : nullCell);
      idx += nColumn;
    }

    rowIndex += 1;
    rows.push(row);
  }

  return rows;
}

// bodypipeline: invalidate replaced shared shards
export function invalidateParquetCache(repoId: string) {
  for (const key of parquetFileCache.keys()) {
    if (key.includes("/" + repoId + "/")) parquetFileCache.delete(key);
  }
}
